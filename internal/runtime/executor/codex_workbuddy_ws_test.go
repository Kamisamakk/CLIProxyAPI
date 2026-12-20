package executor

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const wbToolRequest = `{"model":"gpt-6.3-astra","stream":true,"reasoning_effort":"high","service_tier":"default",
	"prompt_cache_key":"wb-tools-cache","parallel_tool_calls":true,
	"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{"q":{"type":"string"}}}}}],
	"messages":[{"role":"user","content":"Look up a and b"}`

const wbToolHistory = `,{"role":"assistant","content":null,"tool_calls":[
	{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"a\"}"}},
	{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"b\"}"}}]},
	{"role":"tool","tool_call_id":"call_b","content":"B"},
	{"role":"tool","tool_call_id":"call_a","content":"A"}`

func workBuddyToolFrames() []string {
	const a = `{"type":"function_call","id":"fc_a","call_id":"call_a","name":"lookup","arguments":"{\"q\":\"a\"}","status":"completed"}`
	const b = `{"type":"function_call","id":"fc_b","call_id":"call_b","name":"lookup","arguments":"{\"q\":\"b\"}","status":"completed"}`
	return []string{
		`{"type":"response.created","response":{"id":"resp_tools","status":"in_progress","model":"gpt-6.3-astra","output":[]}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_a","call_id":"call_a","name":"lookup","arguments":""}}`,
		`{"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"fc_b","call_id":"call_b","name":"lookup","arguments":""}}`,
		`{"type":"response.function_call_arguments.delta","output_index":1,"item_id":"fc_b","delta":"{\"q\":\"b\"}"}`,
		`{"type":"response.function_call_arguments.delta","output_index":0,"item_id":"fc_a","delta":"{\"q\":\"a\"}"}`,
		`{"type":"response.output_item.done","output_index":0,"item":` + a + `}`,
		`{"type":"response.output_item.done","output_index":1,"item":` + b + `}`,
		`{"type":"response.completed","response":{"id":"resp_tools","status":"completed","model":"gpt-6.3-astra","output":[` + a + `,` + b + `],"usage":{"input_tokens":12,"output_tokens":8,"total_tokens":20}}}`,
	}
}

func TestWorkBuddyWebsocketTools(t *testing.T) {
	t.Setenv("CLIPROXY_WORKBUDDY_TRANSPORT", "")
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "inline")
	for _, tc := range []struct {
		name          string
		cancelSecond  bool
		buffer        bool
		missingParent bool
	}{
		{name: "continue"},
		{name: "buffered", buffer: true},
		{name: "cancel_then_restart", cancelSecond: true},
		{name: "missing_parent_before_output", missingParent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			// Simulate the context created by the authenticated WorkBuddy router.
			ctx = context.WithValue(ctx, workBuddyRouteKey{}, "workbuddy-test-session")
			second, cancelSecond := context.WithCancel(ctx)
			defer cancelSecond()
			type capture struct {
				socket int32
				body   []byte
			}
			got := make(chan capture, 4)
			var sockets, creates, fallbacks atomic.Int32
			upgrader := websocket.Upgrader{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !websocket.IsWebSocketUpgrade(r) {
					raw, errRead := io.ReadAll(r.Body)
					if !tc.missingParent || fallbacks.Add(1) != 1 || errRead != nil ||
						ojson.GetBytes(raw, "previous_response_id").Exists() || ojson.GetBytes(raw, "input.#").Int() != 5 {
						t.Errorf("unexpected HTTP replay: %q (%v)", raw, errRead)
					}
					w.Header().Set("Content-Type", "text/event-stream")
					for _, frame := range standardCodexWSFrames("result") {
						_, _ = io.WriteString(w, "data: "+frame+"\n\n")
					}
					return
				}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Errorf("expected WebSocket upgrade: %v", err)
					return
				}
				defer func() { _ = conn.Close() }()
				socket := sockets.Add(1)
				for {
					_, raw, errRead := conn.ReadMessage()
					if errRead != nil {
						return
					}
					n := creates.Add(1)
					select {
					case got <- capture{socket, raw}:
					case <-ctx.Done():
						return
					}
					var frames []string
					switch {
					case n == 1:
						frames = workBuddyToolFrames()
					case n == 2 && tc.cancelSecond:
						// A create was already sent. Cancel before a terminal response.
						cancelSecond()
						continue
					case n == 2 && tc.missingParent:
						frames = []string{`{"type":"error","status":400,"error":{"code":"previous_response_not_found"}}`}
					default:
						frames = standardCodexWSFrames("result")
					}
					for _, frame := range frames {
						if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(frame)); errWrite != nil {
							return
						}
					}
				}
			}))
			defer server.Close()
			cfg := &config.Config{}
			cfg.Codex.StreamBootstrapBuffering = tc.buffer
			e := NewCodexAutoExecutor(cfg)
			e.wsExec.store = &codexWebsocketSessionStore{}
			defer e.wsExec.closeAllExecutionSessions("test_finished")
			auth := &cliproxyauth.Auth{
				ID: "mock-wb", Provider: "codex", ProxyURL: "direct",
				Attributes: map[string]string{"api_key": "test", "base_url": server.URL},
			}
			send := func(turn context.Context, history string) (capture, string) {
				t.Helper()
				req := cliproxyexecutor.Request{Model: "gpt-6.3-astra", Payload: []byte(wbToolRequest + history + `]}`)}
				opts := cliproxyexecutor.Options{
					SourceFormat: sdktranslator.FormatOpenAI, Stream: true, OriginalRequest: req.Payload,
					Headers:  http.Header{"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {"12fc51c7-213c-43d4-a060-4320a904da1a"}},
					Metadata: map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/chat/completions"},
				}
				s, err := e.wsExec.ExecuteStream(turn, auth, req, opts)
				if err != nil && turn.Err() == nil {
					t.Fatalf("execute stream: %v", err)
				}
				var out bytes.Buffer
				if s != nil {
					if s.Headers.Get("Upgrade") != "" {
						t.Fatal("leaked upstream upgrade header")
					}
					for chunk := range s.Chunks {
						if chunk.Err != nil && turn.Err() == nil {
							t.Fatalf("unexpected chunk error: %v", chunk.Err)
						}
						out.Write(chunk.Payload)
					}
				}
				select {
				case c := <-got:
					frame := ojson.GetBytes(c.body, "@this")
					if frame.Get("type").String() != "response.create" || frame.Get("prompt_cache_key").String() != "wb-tools-cache" ||
						frame.Get("reasoning.effort").String() != "high" || frame.Get("service_tier").String() == "priority" {
						t.Fatalf("unexpected upstream options: %s", c.body)
					}
					return c, out.String()
				case <-ctx.Done():
					t.Fatal("no upstream create")
				}
				return capture{}, ""
			}
			first, tools := send(ctx, "")
			if ojson.GetBytes(first.body, "previous_response_id").Exists() || ojson.GetBytes(first.body, "input.#").Int() != 2 ||
				ojson.GetBytes(first.body, "input.0.type").Str != "additional_tools" || ojson.GetBytes(first.body, "input.0.tools.0.name").Str != "lookup" ||
				ojson.GetBytes(first.body, "tools").Exists() || !ojson.GetBytes(first.body, "parallel_tool_calls").Bool() {
				t.Fatalf("first turn was not full: %s", first.body)
			}
			if !strings.Contains(tools, `"finish_reason":"tool_calls"`) ||
				strings.Count(tools, `"id":"call_a"`) != 1 || strings.Count(tools, `"id":"call_b"`) != 1 {
				t.Fatalf("bad tool call stream: %s", tools)
			}
			next, reply := send(second, wbToolHistory)
			if first.socket != next.socket || ojson.GetBytes(next.body, "previous_response_id").String() != "resp_tools" {
				t.Fatalf("second turn lost the connection or parent: %s", next.body)
			}
			items := ojson.GetBytes(next.body, "input").Array()
			if len(items) != 2 || ojson.GetBytes(next.body, "tools").Exists() {
				t.Fatalf("expected only tool results: %s", next.body)
			}
			pending := map[string]string{"call_a": "A", "call_b": "B"}
			for _, item := range items {
				id := item.Get("call_id").String()
				if value, ok := pending[id]; !ok || item.Get("type").String() != "function_call_output" || item.Get("output").String() != value {
					t.Fatalf("bad tool result: %s", item.Raw)
				}
				delete(pending, id)
			}
			if tc.cancelSecond {
				if second.Err() != context.Canceled || ctx.Err() != nil {
					t.Fatal("expected only the second stream to be canceled")
				}
				restart, final := send(ctx, wbToolHistory)
				if restart.socket == next.socket || ojson.GetBytes(restart.body, "previous_response_id").Exists() || ojson.GetBytes(restart.body, "input.#").Int() != 6 ||
					ojson.GetBytes(restart.body, "input.0.tools.0.name").Str != "lookup" {
					t.Fatalf("canceled socket or incomplete history reused: %s", restart.body)
				}
				reply = final
			}
			if !strings.Contains(reply, `"content":"result"`) || strings.Count(reply, `"finish_reason":"stop"`) != 1 {
				t.Fatalf("missing terminal response: %s", reply)
			}
			if creates.Load() != sockets.Load()+1 {
				t.Fatalf("unexpected creates=%d sockets=%d", creates.Load(), sockets.Load())
			}
			if tc.missingParent && fallbacks.Load() != 1 {
				t.Fatal("expected one complete replay after explicit rejection")
			}
		})
	}
}

func TestWorkBuddyWebsocketBusyUsesHTTP(t *testing.T) {
	srv, ws, httpCalls := newMockCodexHTTPToWSServer(t, func([]byte, http.Header) []string {
		return standardCodexWSFrames("should not be reached")
	}, 0, nil)
	e := NewCodexAutoExecutor(&config.Config{})
	e.wsExec.store = &codexWebsocketSessionStore{}
	defer e.wsExec.closeAllExecutionSessions("test_finished")
	const conversation = "workbuddy-busy"
	held := e.wsExec.claimWorkBuddy(conversation)
	if held == nil {
		t.Fatal("could not claim test session")
	}
	defer held.reqMu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, workBuddyRouteKey{}, conversation)
	auth := &cliproxyauth.Auth{ID: "mock-wb", Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "test", "base_url": srv.URL}}
	req := cliproxyexecutor.Request{Model: "gpt-6.3-astra", Payload: []byte(wbToolRequest + `]}`)}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, Stream: true, OriginalRequest: req.Payload}
	result, err := e.wsExec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	if httpCalls.Load() != 1 || ws.Load() != 0 {
		t.Fatalf("busy route: http=%d ws=%d", httpCalls.Load(), ws.Load())
	}
}
