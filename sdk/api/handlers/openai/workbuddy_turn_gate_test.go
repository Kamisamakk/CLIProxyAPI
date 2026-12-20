package openai

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
)

type wbEntered struct {
	context.Context
	queued chan struct{}
	once   sync.Once
}

func (c *wbEntered) Done() <-chan struct{} {
	c.once.Do(func() { close(c.queued) })
	return c.Context.Done()
}

func TestWorkBuddyQueueCancellationAndBackpressure(t *testing.T) {
	gate := wbTurnGate{now: time.Now}
	var id wbTurnIdentity
	ctx := t.Context()
	first, err := gate.acquire(ctx, id, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		n int
		l *wbLease
		e error
	}
	got := make(chan result, wbMaxQueue)
	var cancelWaiter context.CancelFunc
	for n := 0; n < wbMaxQueue; n++ {
		w := &wbEntered{Context: ctx, queued: make(chan struct{})}
		if n == 1 {
			w.Context, cancelWaiter = context.WithCancel(ctx)
		}
		go func() { lease, err := gate.acquire(w, id, 30, nil); got <- result{n, lease, err} }()
		<-w.queued
	}
	if _, err := gate.acquire(ctx, id, 1, nil); !errors.Is(err, wbBusy) {
		t.Fatal("unbounded queue")
	}
	parallel := id
	parallel.lane[0] = 1
	other, err := gate.acquire(ctx, parallel, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	other.release()
	cancelWaiter()
	canceled := <-got
	if canceled.n != 1 || !errors.Is(canceled.e, context.Canceled) {
		t.Fatal("canceled waiter became active")
	}
	if _, err := gate.acquire(ctx, id, wbQueueBytes, nil); !errors.Is(err, wbBusy) {
		t.Fatal("byte limit bypassed")
	}
	first.release()
	for next := 0; next < wbMaxQueue; next++ {
		if next == 1 {
			continue
		}
		r := <-got
		if r.e != nil || r.n != next {
			t.Fatalf("expected position %d got %d", next, r.n)
		}
		r.l.release()
	}
	if gate.queued != 0 || len(gate.lanes) != 0 {
		t.Fatal("gate not drained")
	}
}

func TestWorkBuddyKeyScope(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("userApiKey", "caller-a")
	c.Request = wbDeliveryRequest(t.Context(), "req-1")
	c.Request.Header.Set("X-Conversation-Request-Id", "root")
	get := func() wbTurnIdentity {
		key, ok := wbIdentify(c, []byte(wbDeliveryBody), wbDeliveryModel)
		if !ok {
			t.Fatal("unidentified")
		}
		return key
	}
	base := get()
	if base.receipt == "" || strings.Contains(base.receipt, "req-1") {
		t.Fatal("plaintext or missing identifier")
	}
	c.Request.Header.Set("X-Request-Id", "req-2")
	if b := get(); b.receipt == base.receipt || b.lane != base.lane {
		t.Fatal("root IDs are not request IDs")
	}
	c.Request.Header.Set("X-Request-Id", "req-1")
	c.Request.Header.Set("X-Agent-Id", "worker-b")
	if get().lane == base.lane {
		t.Fatal("agent scope")
	}
	c.Request.Header.Del("X-Agent-Id")
	c.Set("userApiKey", "caller-b")
	if get().lane == base.lane || get().receipt == base.receipt {
		t.Fatal("caller scope")
	}
	c.Set("userApiKey", "caller-a")
	c.Request.Header.Del("X-Request-Id")
	if get().receipt != "" {
		t.Fatal("task identity used as receipt")
	}
	c.Request.Header.Set("X-Conversation-Message-Id", "m")
	msgKey := get()
	c.Request.Header.Set("X-Request-Id", "new-transport-attempt")
	if get() != msgKey {
		t.Fatal("request retry lost its stable message key")
	}
	changed, _ := wbIdentify(c, []byte(`{"model":"gpt-delivery-test","stream":true,"messages":[]}`), wbDeliveryModel)
	if changed.receipt == get().receipt {
		t.Fatal("new history treated as retry")
	}
	c.Request.Header.Set("Idempotency-Key", "one")
	a := get()
	c.Request.Header.Set("X-Request-Id", "rotated")
	if a != get() {
		t.Fatal("lost explicit key")
	}
	c.Request.Header.Set("X-Client-Product", "Other")
	if _, ok := wbIdentify(c, nil, wbDeliveryModel); ok {
		t.Fatal("other client affected")
	}
}

func TestWorkBuddyReceiptSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipts.db")
	id := wbTurnIdentity{receipt: "wb:test"}
	ctx := t.Context()
	for run := 0; run < 2; run++ {
		db, err := kvstore.OpenBoltStore(path)
		if err != nil {
			t.Fatal(err)
		}
		g := wbTurnGate{now: time.Now}
		l, err := g.acquire(ctx, id, 3, db)
		if run == 0 {
			if err != nil {
				t.Fatal(err)
			}
			if err := l.markTools(ctx); err != nil {
				t.Fatal(err)
			}
			if !errors.Is(l.markTools(ctx), wbDuplicate) {
				t.Fatal("not atomic")
			}
			l.release()
		} else if !errors.Is(err, wbDuplicate) {
			t.Fatal("lost receipt on restart")
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
func TestWorkBuddyMemoryReceiptExpiresAndNoTextReceipt(t *testing.T) {
	now := time.Now()
	g := wbTurnGate{now: func() time.Time { return now }}
	id := wbTurnIdentity{receipt: "t"}
	ctx := t.Context()
	l, _ := g.acquire(ctx, id, 3, nil)
	l.release()
	l, e := g.acquire(ctx, id, 3, nil)
	if e != nil {
		t.Fatal("text-only response blocked")
	}
	if e := l.markTools(ctx); e != nil {
		t.Fatal(e)
	}
	l.release()
	if _, e = g.acquire(ctx, id, 3, nil); !errors.Is(e, wbDuplicate) {
		t.Fatal("duplicate accepted")
	}
	now = now.Add(wbReceiptTTL)
	l, e = g.acquire(ctx, id, 3, nil)
	if e != nil {
		t.Fatal("expired key blocked")
	}
	l.release()
}
func TestWorkBuddyResultIntegrity(t *testing.T) {
	const prefix = `{"messages":[{"role":"assistant","tool_calls":[{"id":"call_wb_a"},{"id":"call_wb_b"}]},`
	const a = `{"role":"tool","tool_call_id":"call_wb_a","content":"a"}`
	const b = `{"role":"tool","tool_call_id":"call_wb_b","content":"b"}`
	if !errors.Is(wbCheckTail([]byte(strings.TrimSuffix(prefix, ",")+"]}")), wbBadResults) {
		t.Fatal("accepted a pending batch with no results")
	}
	for _, tail := range []string{a + "," + b, b + "," + a} {
		if err := wbCheckTail([]byte(prefix + tail + "]}")); err != nil {
			t.Fatal("valid order refused")
		}
	}
	for _, tail := range []string{a, b, b + "," + b, a + "," + strings.Replace(b, "wb_b", "wb_z", 1)} {
		if !errors.Is(wbCheckTail([]byte(prefix+tail+"]}")), wbBadResults) {
			t.Fatal("bad tool results admitted")
		}
	}
}
