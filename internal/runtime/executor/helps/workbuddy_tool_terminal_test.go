package helps

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

func TestWorkBuddyToolTerminalPrivateRepair(t *testing.T) {
	partialA := `{"type":"function_call","call_id":"a","status":"completed","name":"file","arguments":""}`
	partialB := `{"type":"function_call","call_id":"b","name":null}`
	terminal := wbTerminal(wbThought, partialA, partialB)
	original := bytes.Clone(terminal)
	// Index and fallback order are deliberately different from terminal order.
	repaired := WorkBuddyToolTerminal(terminal, map[int64][]byte{0: []byte(wbCallB)}, [][]byte{[]byte(wbCallA)})
	if !bytes.Equal(terminal, original) || !ojson.ValidBytes(repaired) {
		t.Fatal("mutated client response or lost continuation")
	}
	output := ojson.GetBytes(repaired, "response.output").Array()
	if len(output) != 3 || output[0].Raw != wbThought || output[1].Get("status").Str != "completed" ||
		output[1].Get("arguments").Str != `{"path":"a"}` || output[2].Get("name").Str != "list" || output[2].Get("arguments").Str != "{}" {
		t.Fatalf("incorrect terminal repair: %s", repaired)
	}
	var delta WorkBuddyDelta
	delta.Complete(wbBody(wbInitial), repaired)
	// Return the original call order, even when results completed in reverse.
	wbExpectDelta(t, &delta, wbBody(wbInitial, wbCallA, wbCallB, wbResultB, wbResultA), "tool_delta", "resp_1", wbResultA, wbResultB)
}

func TestWorkBuddyToolTerminalNoRewrite(t *testing.T) {
	for _, tc := range []struct {
		terminal []byte
		done     [][]byte
	}{
		{wbTerminal(wbCallA, wbCallB), [][]byte{[]byte(wbCallB), []byte(wbCallA)}},
		{wbTerminal(wbCallA), nil},
		{wbTerminal(wbFinal), [][]byte{[]byte(wbFinal)}},
	} {
		got := WorkBuddyToolTerminal(tc.terminal, nil, tc.done)
		if !bytes.Equal(got, tc.terminal) || &got[0] != &tc.terminal[0] {
			t.Fatal("complete, consistent output should be returned unchanged")
		}
	}
}

func TestWorkBuddyToolTerminalConflicts(t *testing.T) {
	a := []byte(wbCallA)
	b := []byte(wbCallB)
	partial := `{"type":"function_call","call_id":"a","name":"file"}`
	withID := func(id string) string { return strings.Replace(wbCallA, "{", `{"id":"`+id+`",`, 1) }
	for _, tc := range []struct {
		name           string
		terminal       []byte
		indexed, extra []byte
	}{
		{"name", wbTerminal(strings.Replace(wbCallA, "file", "different", 1)), a, nil},
		{"args", wbTerminal(strings.Replace(wbCallA, "path", "other", 1)), a, nil},
		{"item_id", wbTerminal(withID("fc1")), []byte(withID("fc2")), nil},
		{"duplicate_terminal", wbTerminal(wbCallA, wbCallA), a, nil},
		{"duplicate_done", wbTerminal(wbCallA), a, a},
		{"extra_done", wbTerminal(wbCallA), a, b},
		{"extra_terminal", wbTerminal(wbCallA, wbCallB), a, nil},
		{"missing_call", wbTerminal(wbFinal), b, nil},
		{"missing_done", wbTerminal(partial), nil, nil},
		{"incomplete_done", wbTerminal(partial), []byte(partial), nil},
		{"invalid_done", wbTerminal(partial), []byte(`{"type":"function_call"`), nil},
		{"mismatch", wbTerminal(partial), b, nil},
		{"duplicate_key", wbTerminal(strings.Replace(partial, `"call_id":"a"`, `"call_id":"a","call_id":"a"`, 1)), a, nil},
		{"bad_type", wbTerminal(`{"type":"function_call","call_id":"a","arguments":{}}`), a, nil},
		{"unexpected_kind", wbTerminal(`{"type":"custom_tool_call","call_id":"a"}`), a, nil},
		{"not_completed", bytes.Replace(wbTerminal(partial), []byte("response.completed"), []byte("response.incomplete"), 1), a, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var indexed map[int64][]byte
			var extra [][]byte
			if tc.indexed != nil {
				indexed = map[int64][]byte{1: tc.indexed}
			}
			if tc.extra != nil {
				extra = [][]byte{tc.extra}
			}
			got := WorkBuddyToolTerminal(tc.terminal, indexed, extra)
			if got != nil {
				t.Fatalf("ambiguous response survived: %s", got)
			}
			var delta WorkBuddyDelta
			body := wbBody(wbInitial)
			delta.Complete(body, wbTerminal(wbCallA))
			delta.Complete(body, got)
			wbExpectFull(t, &delta, wbBody(wbInitial, wbCallA, wbResultA))
		})
	}
}
