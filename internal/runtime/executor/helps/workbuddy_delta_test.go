package helps

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const (
	wbInitial  = `{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]}`
	wbFinal    = `{"id":"msg_1","type":"message","role":"assistant","phase":"final_answer","status":"completed","content":[{"type":"output_text","text":"answer","annotations":[],"logprobs":[]}]}`
	wbAnswer   = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}`
	wbNext     = `{"type":"message","role":"user","content":[{"type":"input_text","text":"next"}]}`
	wbThought  = `{"type":"reasoning","id":"rs_1","summary":[],"content":[],"encrypted_content":"opaque"}`
	wbProgress = `{"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"progress"}]}`
	wbCallA    = `{"type":"function_call","call_id":"a","name":"file","arguments":"{\"path\":\"a\"}"}`
	wbCallB    = `{"type":"function_call","call_id":"b","name":"list","arguments":"{}"}`
	wbResultA  = `{"type":"function_call_output","call_id":"a","output":"one"}`
	wbResultB  = `{"type":"function_call_output","call_id":"b","output":[{"type":"input_text","text":"two"}]}`
)

func wbBody(items ...string) []byte {
	return []byte(`{"model":"gpt-test","instructions":"same","input":[` + strings.Join(items, ",") + `],"tools":[],"reasoning":{"effort":"high"},"parallel_tool_calls":true,"stream":true,"store":false}`)
}

func wbTerminal(items ...string) []byte {
	return []byte(`{"type":"response.completed","response":{"id":"resp_1","status":"completed","error":null,"output":[` + strings.Join(items, ",") + `]}}`)
}

func wbExpectFull(t *testing.T, d *WorkBuddyDelta, body []byte) {
	t.Helper()
	want := bytes.Clone(body)
	if wire, mode := d.Prepare(body); mode != "full" || !bytes.Equal(wire, want) || !bytes.Equal(body, want) {
		t.Fatalf("expected unchanged full request, got %s", mode)
	}
}

func wbExpectDelta(t *testing.T, d *WorkBuddyDelta, body []byte, mode, id string, tail ...string) {
	t.Helper()
	want := bytes.Clone(body)
	wire, got := d.Prepare(body)
	if got != mode || !bytes.Equal(body, want) || !ojson.ValidBytes(wire) {
		t.Fatalf("expected %s and immutable full body, got %s", mode, got)
	}
	if ojson.GetBytes(wire, "previous_response_id").Str != id || ojson.GetBytes(wire, "input").Raw != "["+strings.Join(tail, ",")+"]" {
		t.Fatal("unexpected continuation ID or suffix")
	}
	doc := ojson.NewDoc(wire)
	if doc.Delete("previous_response_id") != nil || doc.SetRaw("input", ojson.GetBytes(body, "input").Raw) != nil || !bytes.Equal(doc.Bytes(), want) {
		t.Fatal("continuation changed other request fields")
	}
}

func TestWorkBuddyDeltaHistory(t *testing.T) {
	var d WorkBuddyDelta
	body := wbBody(wbInitial)
	terminal := wbTerminal(wbThought, wbProgress, wbFinal)
	follow := wbBody(wbInitial, wbAnswer, wbNext)
	wbExpectFull(t, &d, follow)
	d.Complete(body, terminal)
	clear(body)
	clear(terminal)
	wbExpectDelta(t, &d, follow, "delta", "resp_1", wbNext)
	wbExpectDelta(t, &d, wbBody(wbInitial, wbThought, wbAnswer, wbNext), "delta", "resp_1", wbNext)
	wbExpectFull(t, &d, wbBody(wbInitial, strings.ReplaceAll(wbThought, "opaque", "changed"), wbAnswer, wbNext))
	wbExpectFull(t, &d, wbBody(wbInitial, wbAnswer))
	wbExpectFull(t, &d, wbBody(wbInitial, wbNext))
	wbExpectFull(t, &d, wbBody(wbInitial, wbAnswer, wbResultA))
	for _, change := range [][2]string{
		{"first", "edited"}, {"answer", "changed"}, {"gpt-test", "other"}, {"high", "low"}, {"same", "changed"},
		{`"tools":[]`, `"tools":[{}]`}, {`"stream":true`, `"stream":false`},
		{`"store":false`, `"store":false,"future":true`}, {`"store":false`, `"store":false,"previous_response_id":"manual"`},
		{`"input":`, `"input":[],"input":`}, {`"store":false`, `"store":false,"store":false`},
	} {
		wbExpectFull(t, &d, bytes.Replace(follow, []byte(change[0]), []byte(change[1]), 1))
	}
	d.Complete(follow, bytes.Replace(wbTerminal(wbFinal), []byte("resp_1"), []byte("resp_2"), 1))
	wbExpectFull(t, &d, follow)
	wbExpectDelta(t, &d, wbBody(wbInitial, wbAnswer, wbNext, wbAnswer, wbNext), "delta", "resp_2", wbNext)
	d.Reset()
	wbExpectFull(t, &d, follow)
}

func TestWorkBuddyDeltaParallelTools(t *testing.T) {
	var d WorkBuddyDelta
	first := strings.Replace(wbCallA, "{", `{"id":"fc_1","status":"completed",`, 1)
	d.Complete(wbBody(wbInitial), wbTerminal(wbProgress, wbThought, first, wbCallB))
	for _, results := range [][]string{{wbResultA, wbResultB}, {wbResultB, wbResultA}} {
		full := wbBody(wbInitial, wbThought, wbCallA, wbCallB, results[0], results[1])
		wbExpectDelta(t, &d, full, "tool_delta", "resp_1", results...)
		wbExpectDelta(t, &d, wbBody(wbInitial, wbCallA, wbCallB, results[0], results[1]), "tool_delta", "resp_1", results...)
	}
	for _, batch := range [][]string{
		{wbResultA}, {wbResultB, wbResultB}, {wbResultA, wbResultB, wbResultA}, {wbResultA, wbNext},
		{wbResultA, strings.Replace(wbResultB, `"b"`, `"unknown"`, 1)},
		{wbResultA, `{"type":"function_call_output","call_id":"b"}`},
		{wbResultA, `{"type":"function_call_output","call_id":"b","call_id":"a","output":"bad"}`},
	} {
		wbExpectFull(t, &d, wbBody(append([]string{wbInitial, wbCallA, wbCallB}, batch...)...))
	}
	for _, altered := range []string{
		strings.Replace(wbCallA, "path", "dir", 1),
		strings.Replace(wbCallA, "file", "other", 1),
		strings.Replace(wbCallA, `"a"`, `"other"`, 1),
		strings.Replace(first, "fc_1", "fc_2", 1),
		strings.Replace(first, "completed", "incomplete", 1),
		wbCallB,
	} {
		wbExpectFull(t, &d, wbBody(wbInitial, altered, wbCallB, wbResultA, wbResultB))
	}
	wbExpectFull(t, &d, wbBody(wbInitial, wbCallB, wbCallA, wbResultB, wbResultA))
	d.Complete(wbBody(wbInitial, wbCallA, wbResultA), wbTerminal(wbCallA))
	wbExpectFull(t, &d, wbBody(wbInitial, wbCallA, wbResultA, wbCallA, wbResultA))
}

func TestWorkBuddyDeltaRejectInvalidBaseline(t *testing.T) {
	var d WorkBuddyDelta
	for _, invalid := range [][]byte{
		nil, []byte("{"), wbTerminal(), wbTerminal(wbThought), wbTerminal(wbProgress), wbTerminal(wbCallA, wbCallA),
		wbTerminal(`{"type":"web_search_call"}`), wbTerminal(`{"type":"function_call","call_id":"missing"}`),
		bytes.Replace(wbTerminal(wbFinal), []byte("response.completed"), []byte("response.failed"), 1),
		bytes.Replace(wbTerminal(wbFinal), []byte(`"status":"completed"`), []byte(`"status":"incomplete"`), 1),
		bytes.Replace(wbTerminal(wbFinal), []byte(`"error":null`), []byte(`"error":{}`), 1),
	} {
		d.Complete(wbBody(wbInitial), wbTerminal(wbFinal))
		d.Complete(wbBody(wbInitial), invalid)
		if d.responseID != "" {
			t.Fatal("invalid terminal retained a continuation")
		}
	}
	d.Complete(wbBody(wbInitial), wbTerminal(wbFinal))
	for _, invalid := range [][]byte{nil, []byte("{"), []byte(`{"input":{}}`), wbBody(), wbBody(wbInitial)} {
		wbExpectFull(t, &d, invalid)
	}
}

func TestWorkBuddyDeltaLongHistory(t *testing.T) {
	var d WorkBuddyDelta
	first := strings.Replace(wbInitial, "first", strings.Repeat("A", 1<<20), 1)
	d.Complete(wbBody(first), wbTerminal(wbCallA))
	wbExpectDelta(t, &d, wbBody(first, wbCallA, wbResultA), "tool_delta", "resp_1", wbResultA)
}
