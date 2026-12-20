package executor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestWorkBuddyOversizeAndDelivery(t *testing.T) {
	for _, e := range []error{websocket.ErrReadLimit, mapCodexWebsocketReadError(&websocket.CloseError{Code: 1009})} {
		err := workBuddyTransportError(e)
		var code interface{ StatusCode() int }
		if !errors.As(err, &code) || code.StatusCode() != 413 || shouldRetryCodexWebsocketSend(err) {
			t.Fatal("expected request-scoped 413")
		}
	}
	if err := workBuddyTransportError(io.ErrUnexpectedEOF); !cliproxyexecutor.IsUpstreamWebsocketTurnError(err) || shouldRetryCodexWebsocketSend(err) {
		t.Fatal("uncertain delivery must not replay")
	}
	if !wbMissingResponse([]byte(`{"type":"response.failed","response":{"error":{"code":"previous_response_not_found"}}}`)) || wbMissingResponse([]byte(`{"type":"error","error":{"code":"server_error"}}`)) {
		t.Fatal("wrong fallback policy")
	}
}

func TestWorkBuddyCappedHandshake(t *testing.T) {
	r := &http.Response{StatusCode: 502, Body: io.NopCloser(bytes.NewReader(make([]byte, wbMaxUpgradeBody+100)))}
	ctx := context.WithValue(t.Context(), workBuddyRouteKey{}, "test")
	if n := len(recordWebsocketUpgradeRejection(ctx, nil, helps.UpstreamRequestLog{}, r)); n != wbMaxUpgradeBody {
		t.Fatalf("got %d rejection bytes", n)
	}
}
func TestWorkBuddyInflatedLimit(t *testing.T) {
	upgrader := websocket.Upgrader{EnableCompression: true}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.WriteMessage(websocket.TextMessage, bytes.Repeat([]byte("a"), 1024))
		_ = conn.WriteMessage(websocket.TextMessage, bytes.Repeat([]byte("b"), 8192))
	}))
	defer server.Close()
	dialer := websocket.Dialer{EnableCompression: true}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	conn.SetReadLimit(1024)
	if _, b, err := readWorkBuddyMessage(conn, 1024); err != nil || len(b) != 1024 {
		t.Fatalf("at limit: %d %v", len(b), err)
	}
	if _, b, err := readWorkBuddyMessage(conn, 1024); !errors.Is(err, websocket.ErrReadLimit) || b != nil {
		t.Fatalf("oversize: %d %v", len(b), err)
	}
}

func TestWorkBuddyTimingEvents(t *testing.T) {
	s := &wbTurnStats{sent: time.Now()}
	s.observe([]byte(`{"type":"response.created"}`))
	if s.event.IsZero() || !s.output.IsZero() || wbElapsed(s.sent, s.text) != -1 {
		t.Fatal("handshake counted as output")
	}
	s.observe([]byte(`{"type":"response.reasoning_summary_text.delta","delta":"note"}`))
	first := s.output
	if first.IsZero() || !s.text.IsZero() || !s.tool.IsZero() {
		t.Fatal("unexpected reasoning timing")
	}
	s.observe([]byte(`{"type":"response.function_call_arguments.delta","delta":"{"}`))
	s.observe([]byte(`{"type":"response.output_text.delta","delta":"ok"}`))
	if s.tool.IsZero() || s.text.IsZero() || s.output != first {
		t.Fatal("missing or overwritten event")
	}
}
