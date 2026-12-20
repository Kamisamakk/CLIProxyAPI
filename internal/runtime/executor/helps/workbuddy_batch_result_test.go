package helps

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const wbLookup = `{"name":"lookup","arguments":{}}`

func wbOuterCall(t *testing.T, args string) string {
	t.Helper()
	doc := ojson.NewDocString(`{"type":"function_call","name":"workbuddy_batch","status":"completed","call_id":"client_private","id":"fc_parent"}`)
	if doc.Set("arguments", args) != nil {
		t.Fatal("fixture construction failed")
	}
	return doc.String()
}

func TestWorkBuddyBatchResultProjection(t *testing.T) {
	const body = `{"calls":[{"name":"lookup","arguments":{"key":"alpha","n":9007199254740993}},{"name":"lookup","arguments":{}},{"name":"read","arguments":{"a":[{"x":1}]}}]}`
	allowed := map[string]bool{"lookup": true, "read": true}
	src := ojson.NewDoc(wbTerminal(wbThought, wbProgress, wbOuterCall(t, body), wbFinal))
	if src.SetRaw("response.usage", `{"output_tokens":37}`) != nil {
		t.Fatal("fixture construction failed")
	}
	terminal := src.Bytes()
	original := bytes.Clone(terminal)
	projected, frames, outer, ok := WorkBuddyBatchResult(terminal, allowed)
	if !ok || outer != "client_private" || len(frames) != 3 || !bytes.Equal(terminal, original) {
		t.Fatal("projection failed or modified input")
	}
	repeat, _, _, ok := WorkBuddyBatchResult(terminal, allowed)
	if !ok || !bytes.Equal(projected, repeat) {
		t.Fatal("nondeterministic identifiers")
	}
	result := ojson.ParseBytes(projected)
	items := result.Get("response.output").Array()
	if len(items) != 6 || result.Get("response.usage.output_tokens").Int() != 37 || result.Get("response.id").Str != "resp_1" ||
		items[0].Raw != wbThought || items[1].Raw != wbProgress || items[5].Raw != wbFinal {
		t.Fatal("lost metadata or non-tool output")
	}
	calls := ojson.Get(body, "calls").Array()
	seen := make(map[string]bool)
	for i, frame := range frames {
		item := items[i+2]
		id := item.Get("call_id").Str
		data := ojson.ParseBytes(frame)
		if !ojson.ValidBytes(frame) || data.Get("type").Str != "response.output_item.done" || data.Get("output_index").Int() != int64(i+2) ||
			data.Get("item").Raw != item.Raw || item.Get("type").Str != "function_call" || item.Get("status").Str != "completed" ||
			item.Get("name").Str != calls[i].Get("name").Str || item.Get("arguments").Str != calls[i].Get("arguments").Raw ||
			id == "" || seen[id] || strings.Contains(id, "private") || strings.Contains(id, "alpha") {
			t.Fatalf("invalid call at %d", i)
		}
		seen[id] = true
	}
	clear(frames[0])
	if !bytes.Equal(projected, repeat) || !ojson.ValidBytes(frames[1]) {
		t.Fatal("frame storage is shared")
	}
}

func TestWorkBuddyBatchResultHistory(t *testing.T) {
	body := wbBody(wbInitial)
	var history WorkBuddyDelta
	_, _, turn := history.PrepareTurn(body)
	first := wbOuterCall(t, `{"calls":[`+wbLookup+`,{"name":"lookup","arguments":{"i":2}}]}`)
	projected, _, _, ok := WorkBuddyBatchResult(wbTerminal(first), map[string]bool{"lookup": true})
	if !ok {
		t.Fatal("valid tool batch rejected")
	}
	history.CompleteTurn(turn, projected)
	items := ojson.GetBytes(projected, "response.output").Array()
	var calls, outputs [2]string
	for i, item := range items {
		fn := ojson.NewDocString(item.Raw)
		if fn.Delete("id") != nil || fn.Delete("status") != nil {
			t.Fatal("fixture construction failed")
		}
		calls[i] = fn.String()
		ret := ojson.NewDocString(`{"type":"function_call_output","output":"ok"}`)
		if ret.Set("call_id", item.Get("call_id").Str) != nil {
			t.Fatal("fixture construction failed")
		}
		outputs[i] = ret.String()
	}
	wbExpectDelta(t, &history, wbBody(wbInitial, calls[0], calls[1], outputs[1], outputs[0]), "tool_delta", "resp_1", outputs[0], outputs[1])
}

func TestWorkBuddyBatchResultTextAndBounds(t *testing.T) {
	text := wbTerminal(wbThought, wbFinal)
	got, frames, outer, ok := WorkBuddyBatchResult(text, nil)
	if !ok || !bytes.Equal(text, got) || &text[0] != &got[0] || frames != nil || outer != "" {
		t.Fatal("text must pass unchanged")
	}
	var entries []string
	for i := 0; i < 17; i++ {
		entries = append(entries, `{"name":"lookup","arguments":{"key":`+strconv.Itoa(i)+`}}`)
		if len(entries) == 1 || len(entries) >= 16 {
			args := `{"calls":[` + strings.Join(entries, ",") + `]}`
			_, entriesOut, _, valid := WorkBuddyBatchResult(wbTerminal(wbOuterCall(t, args)), map[string]bool{"lookup": true})
			if valid != (len(entries) <= 16) || (valid && len(entriesOut) != len(entries)) || (!valid && entriesOut != nil) {
				t.Fatalf("invalid count %d", len(entries))
			}
		}
	}
}

func TestWorkBuddyBatchResultRejectsEntireBatch(t *testing.T) {
	allowed := map[string]bool{"lookup": true, "read": false, wbBatchName: true}
	reject := func(terminal []byte) {
		t.Helper()
		projected, frames, id, ok := WorkBuddyBatchResult(terminal, allowed)
		if ok || projected != nil || frames != nil || id != "" {
			t.Fatal("invalid batch exposed a partial result")
		}
	}
	for _, raw := range []string{
		"", `{}`, `{"calls":[]}`, `{"calls":[` + wbLookup + `],"extra":true}`,
		`{"calls":[` + wbLookup + `],"calls":[]}`,
		`{"calls":[` + wbLookup + `,` + wbLookup + `]}`,
		`{"calls":[{"name":"lookup","arguments":{"a":1,"b":2}},{"name":"lookup","arguments":{"b":2,"a":1}}]}`,
		`{"calls":[{"name":"lookup","arguments":{"a":1,"\u0061":2}}]}`,
		`{"calls":[{"name":"lookup","arguments":{"a":[{"k":0,"k":1}]}}]}`,
		`{"calls":[{"name":"lookup","name":"lookup","arguments":{}}]}`,
		`{"calls":[{"name":"lookup","extra":false,"arguments":{}}]}`,
		`{"calls":[{"name":"workbuddy_batch","arguments":{}}]}`,
		`{"calls":[{"name":"lookup","arguments":[] }]}`,
		`{"calls":[{"name":"lookup","arguments":"{}"}]}`,
		`{"calls":[{"name":"lookup","arguments":null}]}`,
		`{"calls":[` + wbLookup + `,{"name":"read","arguments":{}}]}`,
		`{"calls":[` + wbLookup + `,{"name":"undeclared","arguments":{}}]}`,
	} {
		reject(wbTerminal(wbOuterCall(t, raw)))
	}
	good := wbOuterCall(t, `{"calls":[`+wbLookup+`]}`)
	for _, bad := range [][]byte{
		nil, wbTerminal(), wbTerminal(wbCallA), wbTerminal(good, good), wbTerminal(good, wbCallA), wbTerminal(good, `{"type":"web_search_call"}`),
		wbTerminal(strings.Replace(good, `"call_id":`, `"call_id":"other","call_id":`, 1)),
		wbTerminal(strings.Replace(good, "client_private", "", 1)),
		wbTerminal(strings.Replace(good, "completed", "in_progress", 1)),
		bytes.Replace(wbTerminal(good), []byte("response.completed"), []byte("response.failed"), 1),
		bytes.Replace(wbTerminal(good), []byte(`"error":null`), []byte(`"error":{}`), 1),
	} {
		reject(bad)
	}
}
