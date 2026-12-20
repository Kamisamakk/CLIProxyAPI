package helps

import (
	"crypto/sha256"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

// WorkBuddyDelta is a continuation proof for one serialized WebSocket session.
// Only the response handle and fingerprints survive a turn. An empty proof always
// sends the original body. The owner must reset it when the connection changes.
type WorkBuddyDelta struct {
	responseID       string
	settings, prefix [sha256.Size]byte
	count            int
	output           []wbDeltaItem
	pending          map[[sha256.Size]byte]bool
}

type wbDeltaItem struct {
	value, id [sha256.Size]byte
	optional  bool
}

// Reset discards the previous response, including any pending tool calls.
func (d *WorkBuddyDelta) Reset() { *d = WorkBuddyDelta{} }

// Complete records only a successful terminal event. body is the full translated
// request even if a previous_response_id and a suffix were sent on the wire.
func (d *WorkBuddyDelta) Complete(body, terminal []byte) {
	d.Reset()
	if !ojson.ValidBytes(terminal) || !utf8.Valid(terminal) {
		return
	}
	event := util.ParseGJSONBytesNoCopy(terminal)
	resp := event.Get("response")
	id := resp.Get("id").Str
	out := resp.Get("output")
	if !wbDeltaObject(event) || event.Get("type").Str != "response.completed" ||
		!wbDeltaObject(resp) || !wbDeltaID(id) || !out.IsArray() ||
		!wbDeltaCompleted(resp) || resp.Get("error").Type != ojson.Null ||
		resp.Get("incomplete_details").Type != ojson.Null || event.Get("error").Type != ojson.Null {
		return
	}
	next := WorkBuddyDelta{responseID: strings.Clone(id)}
	visible := false
	for _, item := range out.Array() {
		part, ok := wbDeltaProjection(item)
		if !ok || len(next.output) >= 512 {
			return
		}
		visible = visible || !part.optional
		next.output = append(next.output, part)
		if item.Get("type").Str == "function_call" {
			call := sha256.Sum256([]byte(item.Get("call_id").Str))
			if next.pending[call] {
				return
			}
			if next.pending == nil {
				next.pending = make(map[[sha256.Size]byte]bool)
			}
			next.pending[call] = true
		}
	}
	if !visible {
		return
	}
	input, settings := wbDeltaRequest(body)
	if len(input) == 0 {
		return
	}
	// Reusing a historical call ID would make the next tool batch ambiguous.
	if len(next.pending) > 0 {
		for _, item := range input {
			if call := item.Get("call_id").Str; call != "" && next.pending[sha256.Sum256([]byte(call))] {
				return
			}
		}
	}
	next.settings = settings
	next.count = len(input)
	next.prefix = sha256.Sum256(wbDeltaSpan(body, input))
	*d = next
}

// Prepare never sends, retries, or consumes a turn. A mismatch leaves the
// caller's request byte-for-byte intact, including any explicit continuation.
func (d *WorkBuddyDelta) Prepare(body []byte) ([]byte, string) {
	if d.responseID == "" {
		return body, "full"
	}
	input, settings := wbDeltaRequest(body)
	if settings != d.settings || len(input) <= d.count ||
		sha256.Sum256(wbDeltaSpan(body, input[:d.count])) != d.prefix {
		return body, "full"
	}
	tail := input[d.count:]
	for _, want := range d.output {
		if len(tail) == 0 {
			return body, "full"
		}
		// Chat omits reasoning and commentary. If replayed, an exact copy is safe.
		if want.optional {
			if sha256.Sum256(wbDeltaSpan(body, tail[:1])) == want.value {
				tail = tail[1:]
			}
			continue
		}
		got, ok := wbDeltaProjection(tail[0])
		if !ok || got.optional || got.value != want.value ||
			(got.id != [sha256.Size]byte{} && got.id != want.id) {
			return body, "full"
		}
		tail = tail[1:]
	}
	mode := "delta"
	if len(d.pending) > 0 {
		if !d.toolResultsMatch(tail) {
			return body, "full"
		}
		mode = "tool_delta"
	} else if len(tail) != 1 || !wbDeltaUserMessage(tail[0]) {
		return body, "full"
	}
	// Keep tool results in arrival order. Strip only the verified prefix.
	doc := ojson.NewDoc(body)
	if doc.SetRaw("input", "["+string(wbDeltaSpan(body, tail))+"]") != nil ||
		doc.Set("previous_response_id", d.responseID) != nil {
		return body, "full"
	}
	return doc.Bytes(), mode
}

func (d *WorkBuddyDelta) toolResultsMatch(items []ojson.Result) bool {
	if len(items) != len(d.pending) {
		return false
	}
	seen := make(map[[sha256.Size]byte]bool, len(items))
	for _, item := range items {
		result := item.Get("output")
		if !wbDeltaObject(item, "type", "call_id", "output") || item.Get("type").Str != "function_call_output" ||
			(result.Type != ojson.String && !result.IsArray()) {
			return false
		}
		call := sha256.Sum256([]byte(item.Get("call_id").Str))
		if !d.pending[call] || seen[call] {
			return false
		}
		seen[call] = true
	}
	return true
}

func wbDeltaUserMessage(item ojson.Result) bool {
	if !wbDeltaObject(item, "type", "role", "content") || item.Get("type").Str != "message" || item.Get("role").Str != "user" {
		return false
	}
	content := item.Get("content")
	return content.Str != "" || (content.IsArray() && len(content.Array()) > 0)
}

func wbDeltaCompleted(item ojson.Result) bool {
	status := item.Get("status")
	return !status.Exists() || status.Str == "completed"
}

func wbDeltaID(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	for _, c := range s {
		if c < '!' || c > '~' {
			return false
		}
	}
	return true
}

// wbDeltaProjection removes only known response metadata lost in Chat translation.
// Unknown output types, changed arguments and rewritten call IDs require full input.
func wbDeltaProjection(item ojson.Result) (wbDeltaItem, bool) {
	var part wbDeltaItem
	if !wbDeltaCompleted(item) {
		return part, false
	}
	if id := item.Get("id"); id.Exists() {
		if !wbDeltaID(id.Str) {
			return part, false
		}
		part.id = sha256.Sum256([]byte(id.Str))
	}
	switch item.Get("type").Str {
	case "reasoning":
		if !wbDeltaObject(item, "type", "id", "status", "summary", "content", "encrypted_content") {
			return part, false
		}
		part.optional = true
	case "message":
		if !wbDeltaObject(item, "type", "id", "status", "role", "content", "phase") ||
			item.Get("role").Str != "assistant" {
			return part, false
		}
		phase := item.Get("phase")
		if phase.Exists() && phase.Str != "final_answer" && phase.Str != "commentary" {
			return part, false
		}
		content := item.Get("content")
		if !content.IsArray() {
			return part, false
		}
		var text strings.Builder
		for _, node := range content.Array() {
			if !wbDeltaObject(node, "type", "text", "annotations", "logprobs") ||
				node.Get("type").Str != "output_text" || node.Get("text").Type != ojson.String {
				return part, false
			}
			text.WriteString(node.Get("text").Str)
		}
		if text.Len() == 0 {
			return part, false
		}
		part.optional = phase.Str == "commentary"
		if !part.optional {
			part.value = sha256.Sum256([]byte("message\x00" + text.String()))
		}
	case "function_call":
		call, name, args := item.Get("call_id").Str, item.Get("name").Str, item.Get("arguments")
		if !wbDeltaObject(item, "type", "id", "status", "call_id", "name", "arguments") ||
			!wbDeltaID(call) || !wbDeltaID(name) || args.Type != ojson.String || args.Str == "" {
			return part, false
		}
		part.value = sha256.Sum256([]byte("call\x00" + call + "\x00" + name + "\x00" + args.Str))
	default:
		return part, false
	}
	if part.optional {
		part.value = sha256.Sum256([]byte(item.Raw))
	}
	return part, true
}

// wbDeltaObject rejects duplicate keys and unsupported fields on translated items.
func wbDeltaObject(node ojson.Result, allowed ...string) bool {
	if !node.IsObject() {
		return false
	}
	seen := make(map[string]bool)
	ok := true
	node.ForEach(func(k, _ ojson.Result) bool {
		ok = !seen[k.Str] && (len(allowed) == 0 || slices.Contains(allowed, k.Str))
		seen[k.Str] = true
		return ok
	})
	return ok
}

// Work from no-copy spans while inspecting multi-megabyte requests. Settings
// include every field except input, including unknown future request options.
func wbDeltaRequest(body []byte) ([]ojson.Result, [sha256.Size]byte) {
	var digest [sha256.Size]byte
	if !ojson.ValidBytes(body) || !utf8.Valid(body) {
		return nil, digest
	}
	root := util.ParseGJSONBytesNoCopy(body)
	if !root.IsObject() {
		return nil, digest
	}
	var input ojson.Result
	fields := make(map[string]ojson.Result)
	var names []string
	ok := true
	root.ForEach(func(k, v ojson.Result) bool {
		switch k.Str {
		case "input":
			ok = !input.Exists() && v.IsArray() && k.Raw == "\"input\""
			input = v
		case "previous_response_id", "conversation", "type":
			ok = false
		default:
			_, duplicate := fields[k.Str]
			ok = !duplicate && !strings.ContainsRune(k.Str, 0)
			fields[k.Str] = v
			names = append(names, k.Str)
		}
		return ok
	})
	if !ok || !input.Exists() || fields["model"].Str == "" {
		return nil, digest
	}
	slices.Sort(names)
	h := sha256.New()
	for _, name := range names {
		v := fields[name]
		h.Write([]byte(name))
		h.Write([]byte{0})
		h.Write(body[v.Index : v.Index+len(v.Raw)])
		h.Write([]byte{0})
	}
	h.Sum(digest[:0])
	return input.Array(), digest
}

func wbDeltaSpan(body []byte, items []ojson.Result) []byte {
	last := items[len(items)-1]
	return body[items[0].Index : last.Index+len(last.Raw)]
}
