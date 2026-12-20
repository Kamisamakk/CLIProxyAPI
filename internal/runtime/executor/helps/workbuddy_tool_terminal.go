package helps

import (
	"strconv"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

// WorkBuddyToolTerminal builds private continuation evidence from one turn.
// It never edits the terminal delivered to clients. Nil invalidates the proof
// when the stream and the completion disagree; it does not trigger a retry.
func WorkBuddyToolTerminal(terminal []byte, byIndex map[int64][]byte, fallback [][]byte) []byte {
	if len(byIndex)+len(fallback) > 512 || !utf8.Valid(terminal) || !ojson.ValidBytes(terminal) {
		return nil
	}
	event := util.ParseGJSONBytesNoCopy(terminal)
	resp := event.Get("response")
	out := resp.Get("output")
	if !wbDeltaObject(event) || event.Get("type").Str != "response.completed" ||
		!wbDeltaObject(resp) || !wbDeltaCompleted(resp) || !out.IsArray() ||
		event.Get("error").Type != ojson.Null || resp.Get("error").Type != ojson.Null ||
		resp.Get("incomplete_details").Type != ojson.Null {
		return nil
	}

	// The two collections may be interleaved or reordered. An output index
	// alone cannot establish the identity of a parallel tool call.
	done := make(map[string]ojson.Result)
	collect := func(raw []byte) bool {
		if !utf8.Valid(raw) || !ojson.ValidBytes(raw) {
			return false
		}
		item := util.ParseGJSONBytesNoCopy(raw)
		if item.Get("type").Str != "function_call" {
			return wbNonToolOutput(item)
		}
		call := item.Get("call_id").Str
		if _, ok := wbDeltaProjection(item); !ok || done[call].Exists() {
			return false
		}
		done[call] = item
		return true
	}
	for _, raw := range byIndex {
		if !collect(raw) {
			return nil
		}
	}
	for _, raw := range fallback {
		if !collect(raw) {
			return nil
		}
	}

	var doc *ojson.Doc
	seen := make(map[string]bool)
	streamedTools := len(done) != 0
	for index, item := range out.Array() {
		if index >= 512 {
			return nil
		}
		if item.Get("type").Str != "function_call" {
			if !wbNonToolOutput(item) {
				return nil
			}
			continue
		}
		call := item.Get("call_id").Str
		if !wbDeltaID(call) || seen[call] {
			return nil
		}
		seen[call] = true
		if !streamedTools {
			// Some upstreams include complete calls only in the terminal.
			if _, ok := wbDeltaProjection(item); !ok {
				return nil
			}
			continue
		}

		source, ok := done[call]
		if !ok || !wbDeltaCompleted(item) || !wbDeltaObject(item, "type", "id", "status", "call_id", "name", "arguments") {
			return nil
		}
		delete(done, call)
		if id, other := item.Get("id"), source.Get("id"); id.Exists() && (!wbDeltaID(id.Str) || (other.Exists() && other.Str != id.Str)) {
			return nil
		}
		for _, field := range []string{"name", "arguments"} {
			current, confirmed := item.Get(field), source.Get(field)
			if current.Type != ojson.Null && current.Type != ojson.String {
				return nil
			}
			if current.Str != "" {
				if current.Str != confirmed.Str {
					return nil
				}
				continue
			}
			if doc == nil {
				doc = ojson.NewDoc(terminal)
			}
			if err := doc.SetRaw("response.output."+strconv.Itoa(index)+"."+field, confirmed.Raw); err != nil {
				return nil
			}
		}
	}
	if len(done) != 0 {
		return nil
	}
	if doc == nil {
		return terminal
	}
	return doc.Bytes()
}

func wbNonToolOutput(item ojson.Result) bool {
	kind := item.Get("type").Str
	return (kind == "message" || kind == "reasoning") && !item.Get("call_id").Exists() && wbDeltaObject(item)
}
