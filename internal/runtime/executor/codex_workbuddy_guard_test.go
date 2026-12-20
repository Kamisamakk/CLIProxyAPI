package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestWorkBuddyLateFramesAndWrongParent(t *testing.T) {
	for _, s := range []string{
		`{"type":"response.completed","response":{"id":"old"}}`,
		`{"type":"response.output_text.delta","output_index":0,"delta":"late"}`,
		`{"type":"response.created","response":{"id":"next","previous_response_id":"wrong"}}`,
		`{"type":"response.cancelled"}`,
	} {
		g := &wbFrameGuard{parent: "old"}
		g.events.PreviousResponseID = "old"
		if err := g.observe([]byte(s)); !coreauth.IsRequestStopError(err) {
			t.Fatal("untrusted frame accepted")
		}
	}
	g := &wbFrameGuard{parent: "old"}
	g.events.PreviousResponseID = "old"
	for _, s := range []string{
		`{"type":"codex.rate_limits"}`,
		`{"type":"response.created","sequence_number":0,"response":{"id":"next","previous_response_id":"old"}}`,
		`{"type":"response.output_item.added","sequence_number":1,"output_index":0,"item":{"type":"function_call","id":"fc","name":"tool","call_id":"id","arguments":""}}`,
	} {
		if err := g.observe([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.observe([]byte(`{"type":"error","error":{"code":"previous_response_not_found"}}`)); !coreauth.IsRequestStopError(err) {
		t.Fatal("cannot replay after generation")
	}
}

// These faults happen after accepting a create but before publishing a valid
// batch. Neither the bootstrap loop nor the async stream may leak a tool.
func TestWorkBuddyWebSocketFaultBoundary(t *testing.T) {
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "")
	for _, fault := range []string{"wrong_id", "duplicate_seq", "binary", "disconnect", "late_rejection"} {
		t.Run(fault, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ctx = context.WithValue(ctx, workBuddyRouteKey{}, "fault-session")
			var httpAttempts, creates atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !websocket.IsWebSocketUpgrade(r) {
					httpAttempts.Add(1)
					http.Error(w, "unexpected replay", 400)
					return
				}
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer func() { _ = conn.Close() }()
				if _, _, err = conn.ReadMessage(); err != nil {
					return
				}
				creates.Add(1)
				for _, s := range []string{
					`{"type":"response.created","sequence_number":0,"response":{"id":"one","status":"in_progress"}}`,
					`{"type":"response.output_item.added","sequence_number":1,"output_index":0,"item":{"type":"function_call","id":"fc","name":"workbuddy_batch","call_id":"id","arguments":""}}`,
				} {
					if conn.WriteMessage(websocket.TextMessage, []byte(s)) != nil {
						return
					}
				}
				switch fault {
				case "wrong_id":
					_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"two","output":[]}}`))
				case "duplicate_seq":
					_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.function_call_arguments.delta","sequence_number":1,"output_index":0,"delta":"{"}`))
				case "binary":
					_ = conn.WriteMessage(websocket.BinaryMessage, []byte("oops"))
				case "late_rejection":
					_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","error":{"type":"invalid_request_error","param":"input[0].tools.0","message":"unsupported additional_tools"}}`))
				case "disconnect":
					return
				}
			}))
			defer server.Close()
			e := NewCodexAutoExecutor(&config.Config{})
			e.wsExec.store = &codexWebsocketSessionStore{}
			defer e.wsExec.closeAllExecutionSessions("done")
			auth := &coreauth.Auth{ID: "testing", Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "mock", "base_url": server.URL}}
			req := coreexec.Request{Model: "gpt-6.3-astra", Payload: []byte(wbToolRequest + `]} `)}
			opts := coreexec.Options{SourceFormat: translator.FormatOpenAI, Stream: true, OriginalRequest: req.Payload}
			res, err := e.wsExec.ExecuteStream(ctx, auth, req, opts)
			if res != nil {
				for chunk := range res.Chunks {
					if len(chunk.Payload) > 0 {
						t.Fatal("partial data escaped from a corrupted batch")
					}
					if chunk.Err != nil {
						err = chunk.Err
					}
				}
			}
			if !(coreauth.IsRequestStopError(err) || coreexec.IsUpstreamWebsocketTurnError(err)) {
				t.Fatalf("unexpected error %v", err)
			}
			if creates.Load() != 1 || httpAttempts.Load() != 0 {
				t.Fatal("unexpected replay")
			}
			e.wsExec.store.mu.Lock()
			n := len(e.wsExec.store.sessions)
			e.wsExec.store.mu.Unlock()
			if n != 0 {
				t.Fatal("poisoned socket still available")
			}
		})
	}
}
