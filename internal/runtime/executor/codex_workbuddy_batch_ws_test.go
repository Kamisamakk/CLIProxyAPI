package executor

import (
	"bytes"
	"context"
	"errors"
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

// Always put a valid call first. No partial declaration or argument chunk may
// reach the client until the second call has also been validated.
func wbBatchUpstreamFrames(t *testing.T, second string) []string {
	t.Helper()
	const prefix = `{"calls":[{"name":"lookup","arguments":{"q":"a"}},`
	suffix := second + `]}`
	item := ojson.NewDocString(`{"type":"function_call","id":"fc_outer","call_id":"outer_call","name":"workbuddy_batch","arguments":"","status":"in_progress"}`)
	start := `{"type":"response.output_item.added","output_index":0,"item":` + item.String() + `}`
	if item.Set("status", "completed") != nil || item.Set("arguments", prefix+suffix) != nil {
		t.Fatal("mock tool response")
	}
	delta := func(text string) string {
		d := ojson.NewDocString(`{"type":"response.function_call_arguments.delta","output_index":0,"item_id":"fc_outer"}`)
		if d.Set("delta", text) != nil {
			t.Fatal("mock argument delta")
		}
		return d.String()
	}
	return []string{
		`{"type":"response.created","response":{"id":"resp_batch","status":"in_progress","model":"gpt-6.3-astra","output":[]}}`,
		start, delta(prefix), delta(suffix),
		`{"type":"response.output_item.done","output_index":0,"item":` + item.String() + `}`,
		`{"type":"response.completed","response":{"id":"resp_batch","status":"completed","model":"gpt-6.3-astra","output":[` + item.String() + `],"usage":{"input_tokens":19,"output_tokens":25,"total_tokens":44}}}`,
	}
}

// Reassemble the same streamed tool fragments a Chat client receives, without
// executing any tool. Replies below are fixed synthetic values.
func wbBatchChatIDs(t *testing.T, chunks [][]byte) [2]string {
	t.Helper()
	var ids, names, args [2]string
	var stops int
	for _, payload := range chunks {
		chunk := ojson.ParseBytes(payload)
		for _, call := range chunk.Get("choices.0.delta.tool_calls").Array() {
			index := call.Get("index")
			n := index.Int()
			if index.Type != ojson.Number || n < 0 || n >= 2 {
				t.Fatal("invalid Chat tool index")
			}
			ids[n] += call.Get("id").Str
			names[n] += call.Get("function.name").Str
			args[n] += call.Get("function.arguments").Str
		}
		if chunk.Get("choices.0.finish_reason").Str == "tool_calls" {
			stops++
			if chunk.Get("usage.total_tokens").Int() != 44 {
				t.Fatal("lost terminal usage")
			}
		}
	}
	if stops != 1 || ids[0] == "" || ids[1] == "" || ids[0] == ids[1] ||
		names != [2]string{"lookup", "lookup"} || args != [2]string{`{"q":"a"}`, `{"q":"b"}`} {
		t.Fatal("expected two independent, complete Chat tool calls")
	}
	return ids
}

func TestWorkBuddyBatchWebsocket(t *testing.T) {
	t.Setenv("CLIPROXY_WORKBUDDY_TRANSPORT", "")
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "")
	for _, tc := range []struct {
		name, second string
		reject       bool
	}{
		{"success", `{"name":"lookup","arguments":{"q":"b"}}`, false},
		{"forbidden", `{"name":"undeclared","arguments":{"q":"b"}}`, true},
		{"invalid_arguments", `{"name":"lookup","arguments":["b"]}`, true},
	} {
		for _, buffered := range []bool{false, true} {
			label := tc.name
			if buffered {
				label += "_buffered"
			}
			t.Run(label, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				ctx = context.WithValue(ctx, workBuddyRouteKey{}, "workbuddy-test-batch")
				initial := wbBatchUpstreamFrames(t, tc.second)
				requests := make(chan []byte, 3)
				var upgrades, creates, posts atomic.Int32
				upgrader := websocket.Upgrader{}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if !websocket.IsWebSocketUpgrade(r) {
						posts.Add(1)
						http.Error(w, "unexpected HTTP fallback", http.StatusBadRequest)
						return
					}
					conn, err := upgrader.Upgrade(w, r, nil)
					if err != nil {
						t.Errorf("mock upgrade failed: %v", err)
						return
					}
					defer func() { _ = conn.Close() }()
					upgrades.Add(1)
					for {
						_, wire, errRead := conn.ReadMessage()
						if errRead != nil {
							return
						}
						n := creates.Add(1)
						select {
						case requests <- wire:
						case <-ctx.Done():
							return
						}
						frames := initial
						if n > 1 {
							frames = standardCodexWSFrames("result")
						}
						for _, f := range frames {
							if conn.WriteMessage(websocket.TextMessage, []byte(f)) != nil {
								return
							}
						}
					}
				}))
				defer server.Close()
				cfg := &config.Config{}
				cfg.Codex.StreamBootstrapBuffering = buffered
				e := NewCodexAutoExecutor(cfg)
				e.wsExec.store = &codexWebsocketSessionStore{}
				defer e.wsExec.closeAllExecutionSessions("test_finished")
				auth := &cliproxyauth.Auth{ID: "mock-wb-batch", Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "test", "base_url": server.URL}}
				send := func(history string) (ojson.Result, [][]byte, error) {
					t.Helper()
					req := cliproxyexecutor.Request{Model: "gpt-6.3-astra", Payload: []byte(wbToolRequest + history + `]}`)}
					opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, Stream: true, OriginalRequest: req.Payload,
						Headers:  http.Header{"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {"2ebd6785-bf9b-4ad5-a686-3186e3bb4508"}},
						Metadata: map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/chat/completions"}}
					result, err := e.wsExec.ExecuteStream(ctx, auth, req, opts)
					var chunks [][]byte
					if result != nil {
						for chunk := range result.Chunks {
							if chunk.Err != nil {
								err = chunk.Err
							}
							if len(chunk.Payload) == 0 {
								continue
							}
							if bytes.Contains(chunk.Payload, []byte("workbuddy_batch")) || bytes.Contains(chunk.Payload, []byte("outer_call")) {
								t.Fatal("outer batch leaked to Chat")
							}
							chunks = append(chunks, bytes.Clone(chunk.Payload))
						}
					}
					if ctx.Err() != nil {
						t.Fatal("mock stream timeout")
					}
					select {
					case wire := <-requests:
						return ojson.ParseBytes(wire), chunks, err
					default:
						t.Fatalf("no upstream create, error %v", err)
					}
					return ojson.Result{}, nil, nil
				}
				first, chunks, err := send("")
				if first.Get("input.0.tools.0.name").Str != "workbuddy_batch" || first.Get("input.0.type").Str != "additional_tools" ||
					first.Get("tools").Exists() || first.Get("parallel_tool_calls").Type != ojson.False ||
					first.Get("reasoning.effort").Str != "high" || first.Get("service_tier").Str == "priority" {
					t.Fatal("expected one batched declaration and the original effort")
				}
				if tc.reject {
					var failure *cliproxyauth.Error
					if !errors.As(err, &failure) || !failure.IsRequestScoped() || failure.HTTPStatus != http.StatusUnprocessableEntity ||
						len(chunks) != 0 || creates.Load() != 1 || upgrades.Load() != 1 || posts.Load() != 0 {
						t.Fatal("invalid batch must fail atomically without tool dispatch or replay")
					}
					return
				}
				if err != nil {
					t.Fatalf("initial stream failed: %v", err)
				}
				ids := wbBatchChatIDs(t, chunks)
				history := strings.NewReplacer("call_a", ids[0], "call_b", ids[1]).Replace(wbToolHistory)
				follow, reply, err := send(history)
				if err != nil {
					t.Fatalf("tool result stream: %v", err)
				}
				if follow.Get("previous_response_id").Str != "resp_batch" || follow.Get("input.#").Int() != 1 ||
					follow.Get("input.0.type").Str != "function_call_output" || follow.Get("input.0.call_id").Str != "outer_call" ||
					follow.Get("input.0.output").Str != `["A","B"]` || follow.Get("tools").Exists() {
					t.Fatal("inverse-order Chat results were not reassembled into a single parent-linked output")
				}
				final := bytes.Join(reply, nil)
				if !bytes.Contains(final, []byte(`"content":"result"`)) || bytes.Count(final, []byte(`"finish_reason":"stop"`)) != 1 ||
					creates.Load() != 2 || upgrades.Load() != 1 || posts.Load() != 0 {
					t.Fatal("the two turns should complete on one socket with no retries")
				}
			})
		}
	}
}
