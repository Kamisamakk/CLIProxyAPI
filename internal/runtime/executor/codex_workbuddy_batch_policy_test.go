package executor

import (
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
)

func TestWorkBuddyBatchPolicy(t *testing.T) {
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "")
	chat := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"system","content":"Rules"},{"role":"user","content":"Question"}],"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}]}`)
	doc := ojson.NewDocString(`{"model":"gpt-6.3-astra","instructions":"","parallel_tool_calls":true,"reasoning":{"effort":"max","summary":"auto"},"tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],"input":[{"role":"developer","type":"message","content":[{"type":"input_text","text":"Rules"}]}]}`)
	if !wbPolicy(chat, doc, false).batch["lookup"] || wbPolicy(chat, doc, true).batch != nil {
		t.Fatal("batch eligibility mismatch")
	}
	for _, k := range []string{"response_format", "verbosity", "audio", "instructions", "tool_search", "text"} {
		request := ojson.NewDoc(chat)
		_ = request.Set(k, "custom")
		if wbPolicy(request.Bytes(), doc, false).batch != nil {
			t.Fatalf("cannot wrap request with %s", k)
		}
	}
	wbLiteDefaults(doc)
	full, ok := wbBatchWire(doc.Bytes(), "full", "")
	if !ok || ojson.GetBytes(full, "reasoning.effort").Str != "max" || ojson.GetBytes(full, "service_tier").Exists() || ojson.GetBytes(full, "input.1.content.0.text").Str != "Rules" || ojson.GetBytes(full, "input.0.tools.0.name").Str != "workbuddy_batch" || ojson.GetBytes(full, "parallel_tool_calls").Bool() {
		t.Fatal("lite payload mismatch")
	}
	if ojson.GetBytes(full, "instructions").Exists() || ojson.GetBytes(full, "tools").Exists() || !doc.Get("tools").IsArray() {
		t.Fatal("underlying proof changed")
	}
	if _, ok := wbBatchWire([]byte(`{"input":[{"type":"function_call_output","output":[]}]}`), "tool_delta", "outer"); ok {
		t.Fatal("non-string result packed")
	}
	policy := wbPolicy(chat, doc, false)
	if policy.normalized(doc).batch == nil {
		t.Fatal("matching tool list was lost")
	}
	_ = doc.Set("tools.0.name", "changed")
	if policy.normalized(doc).batch != nil {
		t.Fatal("renamed tool escaped final validation")
	}
	_ = doc.Set("tools.0.name", "lookup")
	_ = doc.Set("parallel_tool_calls", false)
	if policy.normalized(doc).batch != nil {
		t.Fatal("late serial override ignored")
	}
	if wbPolicy(chat, doc, false).batch != nil {
		t.Fatal("serial request packed")
	}
}
func TestWorkBuddyBatchBackoffTiming(t *testing.T) {
	var b wbBatchBackoff
	now := time.Now()
	b.disable("a", now)
	if !b.blocked("a", now) || b.blocked("b", now) || b.blocked("a", now.Add(11*time.Minute)) {
		t.Fatal("backoff scope")
	}
	if !wbBatchRejected([]byte(`{"type":"error","error":{"type":"invalid_request_error","param":"input[0].tools[0]"}}`)) || wbBatchRejected([]byte(`{"type":"error","error":{"type":"server_error","param":"parallel_tool_calls"}}`)) {
		t.Fatal("bad fallback")
	}
	s := &wbTurnStats{batch: true, sent: now}
	s.observe([]byte(`{"type":"response.function_call_arguments.delta","delta":"{"}`))
	if !s.output.IsZero() || !s.tool.IsZero() {
		t.Fatal("hidden batch counted")
	}
	s.batchReady()
	if s.output.IsZero() || s.tool.IsZero() {
		t.Fatal("batch release timing missing")
	}
}
