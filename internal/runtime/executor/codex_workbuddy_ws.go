package executor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type workBuddyRouteKey struct{}

const wbWSLimit = 16
const wbWSIdle = 150 * time.Second
const wbMaxWSMessage = 64 << 20
const wbMaxUpgradeBody = 64 << 10

// Use both limits. Gorilla counts the bytes in the incoming frames, whereas
// NextReader exposes the decompressed message to the application.
func readWorkBuddyMessage(conn *websocket.Conn, max int64) (int, []byte, error) {
	kind, reader, err := conn.NextReader()
	if err != nil {
		return kind, nil, err
	}
	b, err := io.ReadAll(io.LimitReader(reader, max+1))
	if int64(len(b)) > max {
		return kind, nil, websocket.ErrReadLimit
	}
	return kind, b, err
}

// Preserve request-local statuses (notably 413) instead of recasting them
// as an ambiguous 502. Unknown delivery must not start another model turn.
func workBuddyTransportError(err error) error {
	var scoped cliproxyexecutor.RequestScopedError
	if errors.Is(err, websocket.ErrReadLimit) {
		return mapCodexWebsocketReadError(&websocket.CloseError{Code: websocket.CloseMessageTooBig})
	}
	if err == nil || (errors.As(err, &scoped) && scoped.IsRequestScoped()) {
		return err
	}
	return &cliproxyexecutor.UpstreamWebsocketTurnError{Cause: err}
}

// Only recognize the validated WorkBuddy conversation. Client-supplied request
// IDs, changing trace headers and caller-wide cache keys are not session IDs.
func (e *CodexAutoExecutor) workBuddyRoute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) string {
	if ctx == nil || auth == nil || auth.Provider != "codex" || auth.ID == "" || opts.ExecutionLifecycle != nil ||
		opts.SourceFormat != sdktranslator.FormatOpenAI || helps.PayloadRequestPath(opts) != "/v1/chat/completions" ||
		opts.Headers.Get("X-Client-Product") != "WorkBuddy" || !strings.HasPrefix(req.Model, "gpt-") ||
		cliproxyexecutor.DownstreamWebsocket(ctx) || cliproxyexecutor.RequiredUpstreamWebsocket(ctx) ||
		executionSessionIDFromOptions(opts) != "" || opts.Alt != "" || codexAuthUsesAPIKey(auth) ||
		codexUseSIWCForRequest(ctx, auth, opts.Headers) || isCodexOpenAIImageRequest(opts) ||
		os.Getenv("CLIPROXY_WORKBUDDY_TRANSPORT") == "http" {
		return ""
	}
	ctx = helps.EnsureSessionContext(ctx, opts, req.Payload)
	conversation := helps.CodexWorkBuddySessionUUID(ctx, req.Metadata, opts.Headers)
	if conversation == "" {
		return ""
	}
	credential, base := codexCredsForRequest(ctx, auth, opts.Headers)
	if credential == "" || (base != "" && strings.TrimSuffix(base, "/") != "https://chatgpt.com/backend-api/codex") {
		return ""
	}
	account, _ := auth.Metadata["account_id"].(string)
	h := sha256.New()
	for _, part := range []string{auth.ID, credential, account, executionProxyURL(ctx, e.wsExec.cfg, auth), conversation, req.Model} {
		fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return fmt.Sprintf("workbuddy:%x", h.Sum(nil))
}

// All fields are protected by the owning session's reqMu. Never retain a
// request context or a translated prompt in the idle session.
type workBuddySocket struct {
	lastResponse string
	outer        string
	batch        bool
	plain        bool
	conn         *websocket.Conn
	history      helps.WorkBuddyDelta
	inlineTools  bool
	timer        *time.Timer
	epoch        uint64
	completed    bool
}

// The owner runs a single turn. Concurrent branches bypass the socket and
// independently stream the complete request on the HTTP/2 pool.
func (e *CodexWebsocketsExecutor) claimWorkBuddy(id string) *codexWebsocketSession {
	store := e.sessionStore()
	store.mu.Lock()
	defer store.mu.Unlock()
	sess := store.sessions[id]
	if sess == nil {
		count := 0
		for _, v := range store.sessions {
			if v != nil && v.wb != nil {
				count++
			}
		}
		if count >= wbWSLimit {
			return nil
		}
		if store.sessions == nil {
			store.sessions = make(map[string]*codexWebsocketSession)
		}
		sess = &codexWebsocketSession{sessionID: id, upstreamDisconnectCh: make(chan error, 1), wb: &workBuddySocket{}}
		store.sessions[id] = sess
	}
	if sess.wb == nil || !sess.reqMu.TryLock() {
		return nil
	}
	wb := sess.wb
	wb.epoch++
	wb.completed = false
	if wb.timer != nil {
		wb.timer.Stop()
		wb.timer = nil
	}
	return sess
}

func (store *codexWebsocketSessionStore) expireWorkBuddy(sess *codexWebsocketSession, epoch uint64) {
	store.mu.Lock()
	if store.sessions[sess.sessionID] != sess || !sess.reqMu.TryLock() {
		store.mu.Unlock()
		return
	}
	if sess.wb.epoch != epoch {
		sess.reqMu.Unlock()
		store.mu.Unlock()
		return
	}
	delete(store.sessions, sess.sessionID)
	store.mu.Unlock()
	closeCodexWebsocketSession(sess, "workbuddy_idle")
	sess.reqMu.Unlock()
}

func (e *CodexWebsocketsExecutor) releaseWorkBuddy(sess *codexWebsocketSession, canceled bool) {
	wb := sess.wb
	sess.connMu.Lock()
	sess.turnContext = nil
	live := sess.conn
	sess.connMu.Unlock()
	store := e.sessionStore()
	if canceled || !wb.completed || live == nil || wb.conn != live {
		// A late frame on an abandoned socket must never become the next
		// HTTP client's first event. Drop this socket even if no data arrived.
		wb.history.Reset()
		store.mu.Lock()
		if store.sessions[sess.sessionID] == sess {
			delete(store.sessions, sess.sessionID)
		}
		store.mu.Unlock()
		closeCodexWebsocketSession(sess, "workbuddy_abandoned")
		return
	}
	epoch := wb.epoch
	wb.timer = time.AfterFunc(wbWSIdle, func() { store.expireWorkBuddy(sess, epoch) })
}

func (w *workBuddySocket) wire(conn *websocket.Conn, body []byte, policy wbToolPolicy) ([]byte, string, bool, helps.WorkBuddyTurn) {
	reused := conn != nil && w.conn == conn
	batch := policy.batch != nil
	if !reused || w.batch != batch || w.plain != policy.plain {
		w.history.Reset()
		w.outer = ""
		w.inlineTools = false
		w.conn = conn
	}
	w.batch, w.plain = batch, policy.plain
	if os.Getenv("CLIPROXY_WORKBUDDY_TRANSPORT") == "ws-full" {
		w.history.Reset()
	}
	wire, mode, turn := w.history.PrepareTurn(body)
	if batch {
		framed, ok := wbBatchWire(wire, mode, w.outer)
		if !ok && mode != "full" {
			// A multimodal tool result cannot be JSON-packed without loss.
			// Keep the original history and use the plain path for this turn.
			w.history.Reset()
			w.outer = ""
			mode = "full"
		}
		if ok {
			w.inlineTools = true
			return framed, mode, reused, turn
		}
		w.batch = false
		w.inlineTools = false
		return body, "full", reused, turn
	}
	if policy.plain {
		wire, w.inlineTools = wbToolFrame(wire, mode != "full", reused && w.inlineTools)
	}
	return wire, mode, reused, turn
}

func wbMissingResponse(payload []byte) bool {
	switch ojson.GetBytesNoCopy(payload, "type").String() {
	case "error", "response.failed":
		for _, field := range []string{"error.code", "response.error.code", "code"} {
			if ojson.GetBytesNoCopy(payload, field).String() == "previous_response_not_found" {
				return true
			}
		}
	}
	return false
}

// A dial failure cannot have submitted a response.create. Preserve the
// existing auth/quota failover rather than retrying those on another protocol.
func wbDialFallback(ctx context.Context, r *http.Response) bool {
	return ctx.Err() == nil && (r == nil || r.StatusCode == http.StatusBadRequest || r.StatusCode == http.StatusGatewayTimeout)
}
