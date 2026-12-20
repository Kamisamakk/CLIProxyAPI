package executor

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
)

func TestWorkBuddyInlineTools(t *testing.T) {
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "")
	body := []byte(`{"model":"gpt-6.3-astra","reasoning":{"effort":"max"},"parallel_tool_calls":true,"store":false,"instructions":"","tools":[{"type":"function","name":"lookup","parameters":{"type":"object"},"description":"` + strings.Repeat("abc", 30000) + `"}],"input":[{"type":"message","role":"user","content":"hello"}]}`)
	original := bytes.Clone(body)
	first, ok := wbToolFrame(body, false, false)
	if !ok || !bytes.Equal(body, original) || !ojson.ValidBytes(first) || !ojson.GetBytes(first, "parallel_tool_calls").Bool() ||
		ojson.GetBytes(first, "input.0.tools").Raw != ojson.GetBytes(body, "tools").Raw || ojson.GetBytes(first, "input.1").Raw != ojson.GetBytes(body, "input.0").Raw || ojson.GetBytes(first, "tools").Exists() {
		t.Fatal("declaration changed")
	}
	var w workBuddySocket
	conn := &websocket.Conn{}
	_, mode, reused, proof := w.wire(conn, body, wbToolPolicy{plain: true})
	if mode != "full" || reused || !w.inlineTools {
		t.Fatal("first frame")
	}
	done := []byte(`{"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[{"type":"function_call","call_id":"k","name":"lookup","arguments":"{}"}]}}`)
	w.history.CompleteTurn(proof, done)
	follow := append(bytes.Clone(body[:len(body)-2]), []byte(`,{"type":"function_call","call_id":"k","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"k","output":"ok"}]}`)...)
	wire, mode, reused, _ := w.wire(conn, follow, wbToolPolicy{plain: true})
	if len(wire) > 512 || mode != "tool_delta" || !reused || ojson.GetBytes(wire, "input.#").Int() != 1 || ojson.GetBytes(wire, "previous_response_id").Str != "resp_1" || ojson.GetBytes(wire, "tools").Exists() || ojson.GetBytes(wire, "reasoning.effort").Str != "max" {
		t.Fatal("non-minimal or invalid tool frame")
	}
	changed := bytes.Replace(follow, []byte("abcabc"), []byte("defdef"), 1)
	wire, mode, _, _ = w.wire(conn, changed, wbToolPolicy{plain: true})
	if mode != "full" || ojson.GetBytes(wire, "input.0.tools").Raw != ojson.GetBytes(changed, "tools").Raw {
		t.Fatal("tool mutation must resend declarations")
	}
	for _, alternate := range []string{
		strings.Replace(string(body), "6.3-astra", "6.2-astra", 1),
		strings.Replace(string(body), "function", "custom", 1),
		strings.Replace(string(body), `"instructions":""`, `"instructions":"fixed"`, 1),
		strings.Replace(string(body), `"store":false`, `"tool_choice":"required"`, 1),
	} {
		if b, ok := wbToolFrame([]byte(alternate), false, false); ok || string(b) != alternate {
			t.Fatal("unsupported tool declaration changed")
		}
	}
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "repeat")
	if b, ok := wbToolFrame(body, false, false); ok || !bytes.Equal(body, b) {
		t.Fatal("repeat mode did not opt out")
	}
}

func TestWorkBuddyExplicitToolRejection(t *testing.T) {
	if !wbToolsUnsupported([]byte(`{"type":"error","error":{"type":"invalid_request_error","param":"input[0]","message":"unknown additional_tools"}}`)) {
		t.Fatal("missed explicit rejection")
	}
	for _, p := range []string{
		`{"type":"error","error":{"type":"server_error","message":"additional_tools"}}`,
		`{"type":"error","error":{"type":"invalid_request_error","message":"other parameter"}}`,
		`{"type":"response.completed","response":{"error":{"type":"invalid_request_error","message":"additional_tools"}}}`,
	} {
		if wbToolsUnsupported([]byte(p)) {
			t.Fatal("unsafe replay")
		}
	}
}
