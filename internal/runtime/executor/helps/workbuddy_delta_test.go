package helps

import (
	"bytes"
	"strconv"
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
	if wire, mode, _ := d.PrepareTurn(body); mode != "full" || !bytes.Equal(wire, want) || !bytes.Equal(body, want) {
		t.Fatal("the prepared path did not preserve the full request")
	}
}

func wbExpectDelta(t *testing.T, d *WorkBuddyDelta, body []byte, mode, id string, tail ...string) {
	t.Helper()
	want := bytes.Clone(body)
	wire, got := d.Prepare(body)
	if got != mode || !bytes.Equal(body, want) || !ojson.ValidBytes(wire) {
		t.Fatalf("expected %s and immutable full body, got %s", mode, got)
	}
	if prepared, actual, turn := d.PrepareTurn(body); actual != mode || turn.count == 0 || !bytes.Equal(prepared, wire) {
		t.Fatal("prepared path changed the incremental request")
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
		wbExpectDelta(t, &d, full, "tool_delta", "resp_1", wbResultA, wbResultB)
		wbExpectDelta(t, &d, wbBody(wbInitial, wbCallA, wbCallB, results[0], results[1]), "tool_delta", "resp_1", wbResultA, wbResultB)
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

func TestWorkBuddyDeltaValidatedSpans(t *testing.T) {
	var d WorkBuddyDelta
	d.Complete(wbBody(wbInitial), wbTerminal(wbFinal))
	full := wbBody(wbInitial, wbAnswer, wbNext)
	for _, changed := range []struct{ from, to string }{
		{"same", "diff"}, {"first", "FIRST"}, {"high", "HIGH"},
		{"next", "\xff"}, {"next", "unescaped\nnewline"},
		{"next", "next\"},{}],\"extra\":true,\"input\":[{\"text\":\"next"},
	} {
		wbExpectFull(t, &d, bytes.Replace(full, []byte(changed.from), []byte(changed.to), 1))
	}
	// A large suffix takes the general parser and must seed the next turn too.
	large := strings.Replace(wbNext, "next", strings.Repeat("a", 80<<10), 1)
	body := wbBody(wbInitial, wbAnswer, large)
	wbExpectDelta(t, &d, body, "delta", "resp_1", large)
	_, _, turn := d.PrepareTurn(body)
	d.CompleteTurn(turn, wbTerminal(wbFinal))
	wbExpectDelta(t, &d, wbBody(wbInitial, wbAnswer, large, wbAnswer, wbNext), "delta", "resp_1", wbNext)
}

func TestWorkBuddyDeltaPreparedTurn(t *testing.T) {
	var d WorkBuddyDelta
	first := wbBody(wbInitial)
	_, mode, turn := d.PrepareTurn(first)
	if mode != "full" || turn.count == 0 {
		t.Fatal("missing proof for first full request")
	}
	clear(first)
	d.CompleteTurn(turn, wbTerminal(wbCallA, wbCallB))
	second := wbBody(wbInitial, wbCallA, wbCallB, wbResultB, wbResultA)
	want, _ := d.Prepare(second)
	got, mode, turn := d.PrepareTurn(second)
	if mode != "tool_delta" || !bytes.Equal(got, want) {
		t.Fatal("prepared tool batch does not match legacy output")
	}
	clear(second)
	d.CompleteTurn(turn, wbTerminal(wbFinal))
	third := wbBody(wbInitial, wbCallA, wbCallB, wbResultB, wbResultA, wbAnswer, wbNext)
	wbExpectDelta(t, &d, third, "delta", "resp_1", wbNext)
	d.CompleteTurn(turn, wbTerminal(wbCallB))
	if d.responseID != "" {
		t.Fatal("repeated tool ID accepted")
	}
	d.CompleteTurn(turn, wbTerminal(wbFinal))
	d.CompleteTurn(WorkBuddyTurn{}, wbTerminal(wbFinal))
	wbExpectFull(t, &d, third)
	d.CompleteTurn(turn, nil)
	wbExpectFull(t, &d, third)
}

// The mutable cursor belongs to one simulated conversation. Each round
// appends two tool results in reverse order to the previous completed turn.
func BenchmarkWorkBuddyDelta(b *testing.B) {
	const rounds = 4
	var bodies, events [rounds + 1][]byte
	tools := []byte(`"tools":[{"type":"function","name":"lookup","description":"` + strings.Repeat("tool definition ", 6400) + `"}]`)
	history := []string{wbInitial}
	line := strings.Repeat(`from module import object\n`, 480)
	for i := 0; i < 128; i++ {
		id := "history_" + strconv.Itoa(i)
		history = append(history,
			`{"type":"function_call","call_id":"`+id+`","name":"lookup","arguments":"{}"}`,
			`{"type":"function_call_output","call_id":"`+id+`","output":"`+line+`"}`)
	}
	for n := range bodies {
		bodies[n] = bytes.Replace(wbBody(history...), []byte(`"tools":[]`), tools, 1)
		s := strconv.Itoa(n)
		a := strings.Replace(wbCallA, `"a"`, `"a`+s+`"`, 1)
		c := strings.Replace(wbCallB, `"b"`, `"b`+s+`"`, 1)
		events[n] = bytes.Replace(wbTerminal(a, c), []byte("resp_1"), []byte("resp_"+s), 1)
		history = append(history, a, c,
			strings.Replace(wbResultB, `"b"`, `"b`+s+`"`, 1),
			strings.Replace(wbResultA, `"a"`, `"a`+s+`"`, 1))
	}
	var initial WorkBuddyDelta
	initial.Complete(bodies[0], events[0])
	b.Run("Prepare", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(bodies[1])))
		for b.Loop() {
			if _, mode := initial.Prepare(bodies[1]); mode != "tool_delta" {
				b.Fatal(mode)
			}
		}
	})
	b.Run("Complete", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(bodies[1])))
		var d WorkBuddyDelta
		for b.Loop() {
			d.Complete(bodies[1], events[1])
			if d.responseID == "" {
				b.Fatal("lost proof")
			}
		}
	})
	b.Run("FourTurns", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(rounds * len(bodies[1])))
		for b.Loop() {
			d := initial
			for i := 1; i <= rounds; i++ {
				if _, mode := d.Prepare(bodies[i]); mode != "tool_delta" {
					b.Fatal(mode)
				}
				d.Complete(bodies[i], events[i])
			}
		}
	})
	b.Run("FourPreparedTurns", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(rounds * len(bodies[1])))
		for b.Loop() {
			d := initial
			for i := 1; i <= rounds; i++ {
				_, mode, turn := d.PrepareTurn(bodies[i])
				if mode != "tool_delta" {
					b.Fatal(mode)
				}
				d.CompleteTurn(turn, events[i])
			}
		}
	})
}
