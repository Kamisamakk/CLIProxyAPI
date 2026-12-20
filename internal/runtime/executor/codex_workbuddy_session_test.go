package executor

import (
	"fmt"
	"testing"
)

func TestWorkBuddySocketCapacityAndExpiry(t *testing.T) {
	e := NewCodexWebsocketsExecutor(nil)
	e.store = &codexWebsocketSessionStore{}
	defer e.closeAllExecutionSessions("test_finished")
	for i := 0; i < wbWSLimit; i++ {
		sess := e.claimWorkBuddy(fmt.Sprintf("wb-test-%d", i))
		if sess == nil {
			t.Fatalf("unavailable socket slot %d", i)
		}
		sess.reqMu.Unlock()
	}
	if e.claimWorkBuddy("overflow") != nil {
		t.Fatal("exceeded connection bound")
	}
	s := e.claimWorkBuddy("wb-test-0")
	if s == nil || e.claimWorkBuddy("wb-test-0") != nil {
		t.Fatal("one owner per socket required")
	}
	// Neither a stale timer nor an expiry firing while the next turn is active
	// may detach a live socket.
	e.store.expireWorkBuddy(s, s.wb.epoch)
	s.reqMu.Unlock()
	e.store.expireWorkBuddy(s, s.wb.epoch-1)
	if e.store.sessions[s.sessionID] != s {
		t.Fatal("premature eviction")
	}
	e.store.expireWorkBuddy(s, s.wb.epoch)
	fresh := e.claimWorkBuddy(s.sessionID)
	if fresh == nil || fresh == s {
		t.Fatal("session slot not reclaimed")
	}
	fresh.reqMu.Unlock()
	e.store.expireWorkBuddy(s, s.wb.epoch)
	if e.store.sessions[s.sessionID] != fresh {
		t.Fatal("old timer evicted replacement")
	}
}
