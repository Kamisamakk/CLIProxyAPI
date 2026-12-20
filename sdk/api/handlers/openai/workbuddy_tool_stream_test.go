package openai

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const (
	wbChatStart  = `{"id":"r","object":"chat.completion.chunk","model":"gpt-test","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"type":"function","id":"call_a","function":{"name":"lookup","arguments":"{\"a\":"}}]},"finish_reason":null}]}`
	wbChatNext   = `{"id":"r","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`
	wbChatSecond = `{"id":"r","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":1,"type":"function","id":"call_b","function":{"name":"fetch","arguments":"{\"k\":\"a\\nb\"}"}}]},"finish_reason":null}]}`
	wbChatEnd    = `{"id":"r","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls","native_finish_reason":"tool_calls"}]}`
	wbChatUsage  = `{"id":"r","choices":[],"usage":{"total_tokens":20}}`
	wbChatText   = `{"id":"r","choices":[{"index":0,"delta":{"role":"assistant","content":"text"}}]}`
	wbChatReason = `{"id":"r","choices":[{"index":0,"delta":{"reasoning_content":"thinking"}}]}`
	wbChatStop   = `{"id":"r","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
)

func TestWorkBuddyToolStreamParallel(t *testing.T) {
	var stream workBuddyToolStream
	for _, raw := range []string{wbChatText, wbChatStart, wbChatSecond, wbChatReason, wbChatNext, wbChatEnd, wbChatUsage} {
		chunk := []byte(raw)
		immediate, err := stream.Push(chunk)
		if err != nil {
			t.Fatal(err)
		}
		if raw == wbChatText || raw == wbChatReason {
			if !bytes.Equal(chunk, immediate) {
				t.Fatal("non-tool data was lost")
			}
		} else if len(immediate) > 0 {
			t.Fatal("tool data escaped before successful close")
		}
		clear(chunk)
	}
	if !stream.HasTools() {
		t.Fatal("missing buffered tools")
	}
	wire, err := stream.Finish()
	if err != nil || !stream.HasTools() {
		t.Fatal("failed to finish tools", err)
	}
	frames := strings.Split(strings.TrimSuffix(string(wire), "\n\n"), "\n\n")
	if len(frames) != 3 || strings.Contains(string(wire), "[DONE]") {
		t.Fatal("wrong SSE frame count")
	}
	for _, frame := range frames {
		if !strings.HasPrefix(frame, "data: ") || !ojson.Valid(frame[6:]) || strings.ContainsAny(frame, "\r\n") {
			t.Fatal("not a single valid data event")
		}
	}
	first := ojson.Parse(frames[0][6:])
	delta := first.Get("choices.0.delta")
	calls := delta.Get("tool_calls").Array()
	if len(calls) != 2 || delta.Get("role").Str != "assistant" || first.Get("id").Str != "r" || first.Get("model").Str != "gpt-test" ||
		first.Get("choices.0.finish_reason").Type != ojson.Null || first.Get("usage").Exists() {
		t.Fatal("tool envelope changed")
	}
	if calls[0].Get("index").Raw != "0" || calls[0].Get("id").Str != "call_a" || calls[0].Get("function.name").Str != "lookup" ||
		calls[0].Get("function.arguments").Str != `{"a":1}` ||
		calls[1].Get("index").Raw != "1" || calls[1].Get("id").Str != "call_b" || calls[1].Get("function.name").Str != "fetch" ||
		calls[1].Get("function.arguments").Str != `{"k":"a\nb"}` {
		t.Fatal("call identity or arguments changed")
	}
	if frames[1] != "data: "+wbChatEnd || frames[2] != "data: "+wbChatUsage {
		t.Fatal("missing terminal or usage")
	}
	if wire, err = stream.Finish(); err == nil || len(wire) > 0 {
		t.Fatal("batch emitted twice")
	}
}

func TestWorkBuddyToolStreamText(t *testing.T) {
	var stream workBuddyToolStream
	for _, raw := range []string{wbChatText, wbChatReason, wbChatStop, wbChatUsage} {
		got, err := stream.Push([]byte(raw))
		if err != nil || string(got) != raw {
			t.Fatal("non-tool stream changed")
		}
	}
	if wire, err := stream.Finish(); err != nil || len(wire) > 0 || stream.HasTools() {
		t.Fatal("unexpected aggregate")
	}
}

func TestWorkBuddyToolStreamMixed(t *testing.T) {
	var stream workBuddyToolStream
	mixed := strings.Replace(wbChatStart, `"role":"assistant"`, `"role":"assistant","content":"before"`, 1)
	immediate, err := stream.Push([]byte(mixed))
	if err != nil || ojson.GetBytes(immediate, "choices.0.delta.content").Str != "before" || bytes.Contains(immediate, []byte("tool_calls")) {
		t.Fatal("mixed text was lost or leaked tools")
	}
	end := strings.Replace(wbChatNext, `"index":0,"delta"`, `"index":0,"finish_reason":"tool_calls","delta"`, 1)
	end = strings.Replace(end, `"delta":{`, `"delta":{"content":"after",`, 1)
	end = strings.Replace(end, `"choices":`, `"usage":{"total_tokens":1},"choices":`, 1)
	if got, err := stream.Push([]byte(end)); err != nil || len(got) > 0 {
		t.Fatal("unexpected early terminal")
	}
	wire, err := stream.Finish()
	if err != nil {
		t.Fatal(err)
	}
	frames := strings.Split(strings.TrimSuffix(string(wire), "\n\n"), "\n\n")
	if len(frames) != 2 || strings.Count(string(wire), `"call_a"`) != 1 {
		t.Fatal("tool batch duplicated")
	}
	last := ojson.Parse(frames[1][6:])
	if last.Get("choices.0.delta.content").Str != "after" || last.Get("usage.total_tokens").Int() != 1 || last.Get("choices.0.finish_reason").Str != "tool_calls" {
		t.Fatal("terminal data lost")
	}
}

func TestWorkBuddyToolStreamRejectsMalformedBatch(t *testing.T) {
	replace := func(raw, from, to string) string { return strings.Replace(raw, from, to, 1) }
	for name, seq := range map[string][]string{
		"empty":                  {},
		"missing finish":         {wbChatText},
		"truncated":              {wbChatStart, wbChatNext},
		"partial arguments":      {wbChatStart, wbChatEnd},
		"missing declaration":    {wbChatNext, wbChatEnd},
		"duplicate announcement": {wbChatStart, wbChatStart},
		"duplicate id":           {wbChatStart, replace(wbChatSecond, "call_b", "call_a")},
		"index gap":              {wbChatSecond, wbChatEnd},
		"duplicate fragment":     {wbChatStart, wbChatNext, wbChatNext, wbChatEnd},
		"wrong id":               {wbChatStart, replace(wbChatNext, `"function":`, `"id":"other","function":`)},
		"wrong turn":             {wbChatStart, replace(wbChatNext, `"id":"r"`, `"id":"other"`)},
		"wrong name":             {wbChatStart, replace(wbChatNext, `"arguments":`, `"name":"other","arguments":`)},
		"bad name":               {replace(wbChatStart, "lookup", `bad\nname`)},
		"wrong type":             {replace(wbChatStart, `"type":"function"`, `"type":"custom"`)},
		"input array":            {replace(replace(wbChatSecond, `"index":1`, `"index":0`), `"{\"k\":\"a\\nb\"}"`, `"[]"`), wbChatEnd},
		"duplicate arg key":      {wbChatStart, replace(wbChatNext, `"1}"`, `"1,\"a\":2}"`), wbChatEnd},
		"duplicate envelope key": {replace(wbChatStart, `"id":"call_a"`, `"id":"call_a","\u0069d":"b"`)},
		"bad index":              {replace(wbChatSecond, `"index":1`, `"index":1.5`)},
		"large index":            {replace(wbChatSecond, `"index":1`, `"index":64`)},
		"wrong reason":           {wbChatStart, wbChatNext, wbChatStop},
		"length":                 {wbChatStart, wbChatNext, replace(wbChatEnd, "tool_calls", "length")},
		"missing tools":          {wbChatEnd},
		"duplicate finish":       {wbChatStart, wbChatNext, wbChatEnd, wbChatEnd},
		"late chunk":             {wbChatStart, wbChatNext, wbChatEnd, wbChatText},
		"server error":           {wbChatStart, wbChatNext, wbChatEnd, `{"error":{"message":"never-log"}}`},
		"bad JSON":               {wbChatStart, "{"},
		"oversize":               {wbChatStart, replace(wbChatNext, "1}", strings.Repeat(" ", wbMaxChatArgument)+"1}")},
	} {
		t.Run(name, func(t *testing.T) {
			var stream workBuddyToolStream
			for _, raw := range seq {
				got, err := stream.Push([]byte(raw))
				if bytes.Contains(got, []byte("tool_calls")) {
					t.Fatal("partial tool leaked")
				}
				if err != nil {
					break
				}
			}
			if wire, err := stream.Finish(); err == nil || len(wire) != 0 || stream.HasTools() || stream.calls != nil || stream.head != nil {
				t.Fatal("invalid stream was not discarded")
			}
			if wire, err := stream.Push([]byte(wbChatEnd)); err == nil || len(wire) > 0 {
				t.Fatal("error state recovered")
			}
		})
	}
}
