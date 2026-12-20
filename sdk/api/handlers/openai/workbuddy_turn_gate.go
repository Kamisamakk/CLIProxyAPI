package openai

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
)

const (
	wbMaxQueue    = 8
	wbQueueBytes  = 128 << 20
	wbReceiptTTL  = 15 * time.Minute
	wbMaxReceipts = 4096
)

var (
	wbDuplicate          = errors.New("This WorkBuddy tool turn was already released or its delivery is uncertain. Check the client tool history before starting a new turn.")
	wbBusy               = errors.New("WorkBuddy conversation queue is full. Wait for the current turn to finish.")
	wbReceiptUnavailable = errors.New("Cannot confirm WorkBuddy tool delivery state. No new tools were released.")
	wbBadResults         = errors.New("Missing, duplicate or mismatched WorkBuddy tool result. Return each requested call ID exactly once.")
	wbTurns              = wbTurnGate{now: time.Now}
)

type wbDigest [sha256.Size]byte
type wbTurnIdentity struct {
	lane    wbDigest
	receipt string
}

func wbOneHeader(h http.Header, k string) string {
	if a := h.Values(k); len(a) == 1 && len(a[0]) <= 512 {
		return strings.TrimSpace(a[0])
	}
	return ""
}

// WorkBuddy reuses trace, root and conversation-request IDs across many steps.
// Correlate individual attempts only within one authenticated conversation and
// agent. No credential, prompt, call payload, or identifier is persisted.
func wbIdentify(c *gin.Context, body []byte, model string) (wbTurnIdentity, bool) {
	if c == nil || c.Request == nil || c.Request.Method != http.MethodPost || c.Request.URL.Path != "/v1/chat/completions" ||
		!strings.HasPrefix(model, "gpt-") || wbOneHeader(c.Request.Header, "X-Client-Product") != "WorkBuddy" {
		return wbTurnIdentity{}, false
	}
	h := c.Request.Header
	raw := wbOneHeader(h, "X-Conversation-Id")
	conversation, err := uuid.Parse(raw)
	if err != nil || len(raw) != 36 || conversation == uuid.Nil {
		return wbTurnIdentity{}, false
	}
	info, ok := session.ExtractSessionInfo(h, body, nil)
	suffix, match := strings.CutPrefix(info.SessionID, "conv:"+raw)
	if !ok || !match || (suffix != "" && !strings.HasPrefix(suffix, ":agent:")) {
		return wbTurnIdentity{}, false
	}
	caller := c.GetString("userApiKey")
	if caller == "" {
		return wbTurnIdentity{}, false
	}
	lane := sha256.New()
	for _, part := range []string{caller, conversation.String(), suffix} {
		fmt.Fprintf(lane, "%d:%s", len(part), part)
	}
	var id wbTurnIdentity
	copy(id.lane[:], lane.Sum(nil))
	for _, header := range []string{"Idempotency-Key", "X-Conversation-Message-Id", "X-Request-Id"} {
		token := wbOneHeader(h, header)
		if token == "" {
			continue
		}
		digest := sha256.New()
		digest.Write(id.lane[:])
		fmt.Fprintf(digest, "%s:%d:%s", header, len(token), token)
		// An explicit idempotency key names one operation even if the body changes.
		// A message ID alone can span a tool loop, so bind ordinary IDs to the body.
		if header != "Idempotency-Key" {
			digest.Write(body)
		}
		id.receipt = "wb:tool-release:v1:" + hex.EncodeToString(digest.Sum(nil))
		break
	}
	return id, true
}

type wbWaiter struct {
	ready chan struct{}
	size  int
}
type wbLane struct {
	owner   *wbWaiter
	pending []*wbWaiter
}
type wbTurnGate struct {
	mu     sync.Mutex
	lanes  map[wbDigest]*wbLane
	queued int
	now    func() time.Time
	recent map[string]time.Time
}

type wbLease struct {
	gate *wbTurnGate
	key  wbTurnIdentity
	w    *wbWaiter
	kv   wbReceiptStore
}
type wbReceiptStore interface {
	KVGet(context.Context, string) ([]byte, bool, error)
	KVSetNX(context.Context, string, []byte, time.Duration) (bool, error)
}

func wbLocalStore() (wbReceiptStore, error) {
	client, _, err := kvstore.CurrentKVClient()
	// This is a local safeguard. Never forward receipt keys to a Home server.
	if local, ok := client.(*kvstore.BoltStore); ok && local != nil {
		return local, nil
	}
	if err != nil {
		return nil, wbReceiptUnavailable
	}
	return nil, nil
}

// Waiters are FIFO within a conversation and agent. A canceled waiter owns no
// slot, even when cancellation races with hand-off to the next owner.
func (g *wbTurnGate) acquire(ctx context.Context, id wbTurnIdentity, size int, kv wbReceiptStore) (*wbLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := &wbWaiter{ready: make(chan struct{}), size: size}
	g.mu.Lock()
	if g.lanes == nil {
		g.lanes = make(map[wbDigest]*wbLane)
	}
	lane := g.lanes[id.lane]
	if lane == nil {
		g.lanes[id.lane] = &wbLane{owner: w}
		close(w.ready)
	} else {
		if len(lane.pending) >= wbMaxQueue || size < 0 || size > wbQueueBytes-g.queued {
			g.mu.Unlock()
			return nil, wbBusy
		}
		g.queued += size
		lane.pending = append(lane.pending, w)
	}
	g.mu.Unlock()
	lease := &wbLease{gate: g, key: id, w: w, kv: kv}
	select {
	case <-w.ready:
	case <-ctx.Done():
		lease.release()
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		lease.release()
		return nil, err
	}
	if id.receipt != "" {
		var exists bool
		if kv != nil {
			_, seen, err := kv.KVGet(ctx, id.receipt)
			if err != nil {
				lease.release()
				return nil, wbReceiptUnavailable
			}
			exists = seen
		} else {
			g.mu.Lock()
			exists = g.recent[id.receipt].After(g.now())
			g.mu.Unlock()
		}
		if exists {
			lease.release()
			return nil, wbDuplicate
		}
	}
	return lease, nil
}

func (l *wbLease) release() {
	g := l.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	lane := g.lanes[l.key.lane]
	if lane == nil {
		return
	}
	if lane.owner != l.w {
		for i, w := range lane.pending {
			if w == l.w {
				g.queued -= w.size
				lane.pending = append(lane.pending[:i], lane.pending[i+1:]...)
				break
			}
		}
		return
	}
	if len(lane.pending) == 0 {
		delete(g.lanes, l.key.lane)
		return
	}
	next := lane.pending[0]
	lane.pending = lane.pending[1:]
	g.queued -= next.size
	lane.owner = next
	close(next.ready)
}

// Commit before the first write that can expose a tool. An HTTP flush is not
// a client acknowledgement, so failed writes cannot clear this marker.
func (l *wbLease) markTools(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k := l.key.receipt
	if k == "" {
		return nil
	}
	if l.kv != nil {
		ok, err := l.kv.KVSetNX(ctx, k, []byte{1}, wbReceiptTTL)
		if err != nil {
			return wbReceiptUnavailable
		}
		if !ok {
			return wbDuplicate
		}
		return nil
	}
	g := l.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if g.recent == nil {
		g.recent = make(map[string]time.Time)
	}
	if g.recent[k].After(now) {
		return wbDuplicate
	}
	if len(g.recent) >= wbMaxReceipts {
		for key, until := range g.recent {
			if !until.After(now) {
				delete(g.recent, key)
			}
		}
		if len(g.recent) >= wbMaxReceipts {
			return wbReceiptUnavailable
		}
	}
	g.recent[k] = now.Add(wbReceiptTTL)
	return nil
}

// Check only a trailing WorkBuddy-issued batch. Earlier history may be
// compacted and legacy tools may have different calling conventions.
func wbCheckTail(raw []byte) error {
	if !bytes.Contains(raw, []byte("call_wb_")) {
		return nil
	}
	var last ojson.Result
	var ids map[string]bool
	bad, owned := false, false
	ojson.GetBytesNoCopy(raw, "messages").ForEach(func(_, m ojson.Result) bool {
		if m.Get("role").Str != "tool" {
			last = m
			ids = nil
			bad, owned = false, false
			return true
		}
		if ids == nil {
			ids = make(map[string]bool)
		}
		id := m.Get("tool_call_id").Str
		if id == "" || ids[id] {
			bad = true
		}
		ids[id] = true
		owned = owned || strings.HasPrefix(id, "call_wb_")
		return true
	})
	last.Get("tool_calls").ForEach(func(_, call ojson.Result) bool {
		id := call.Get("id").Str
		owned = owned || strings.HasPrefix(id, "call_wb_")
		if !ids[id] {
			bad = true
		}
		delete(ids, id)
		return true
	})
	if owned && (bad || len(ids) > 0 || last.Get("role").Str != "assistant") {
		return wbBadResults
	}
	return nil
}
