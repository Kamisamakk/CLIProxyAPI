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
	responseID string
	last       WorkBuddyTurn
	output     []wbDeltaItem
	pending    map[[sha256.Size]byte]int // one-based position in the issued batch
}

type wbDeltaItem struct {
	value, id [sha256.Size]byte
	optional  bool
}

// WorkBuddyTurn is the opaque proof for a single prepared request. It holds
// digests only. The caller keeps it until the corresponding terminal event.
type WorkBuddyTurn struct {
	settings, prefix      [sha256.Size]byte
	count                 int
	calls                 [][sha256.Size]byte
	start, end, suffixLen int
	before, after         [sha256.Size]byte
}

// Reset discards the previous response, including any pending tool calls.
func (d *WorkBuddyDelta) Reset() { *d = WorkBuddyDelta{} }

// Complete records only a successful terminal event. body is the full translated
// request even if a previous_response_id and a suffix were sent on the wire.
func (d *WorkBuddyDelta) Complete(body, terminal []byte) {
	var turn WorkBuddyTurn
	var scratch [8]ojson.Result
	d.scan(body, &turn, scratch[:0])
	d.CompleteTurn(turn, terminal)
}

// CompleteTurn commits the proof from PrepareTurn on the same connection.
// A zero proof or a failed terminal invalidates the continuation.
func (d *WorkBuddyDelta) CompleteTurn(turn WorkBuddyTurn, terminal []byte) {
	d.Reset()
	if turn.count == 0 || !ojson.ValidBytes(terminal) || !utf8.Valid(terminal) {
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
			if next.pending[call] != 0 {
				return
			}
			if next.pending == nil {
				next.pending = make(map[[sha256.Size]byte]int)
			}
			next.pending[call] = len(next.pending) + 1
		}
	}
	if !visible {
		return
	}
	// A historical call ID reused by the new response would be ambiguous.
	if len(next.pending) > 0 {
		for _, call := range turn.calls {
			if next.pending[call] != 0 {
				return
			}
		}
	}
	next.last = turn
	*d = next
}

// Prepare never sends, retries, or consumes a turn. A mismatch leaves the
// caller's request byte-for-byte intact, including any explicit continuation.
func (d *WorkBuddyDelta) Prepare(body []byte) ([]byte, string) {
	return d.prepare(body, nil)
}

// PrepareTurn additionally snapshots the complete request for CompleteTurn.
// Use it for both full and incremental requests to avoid a second parsing pass.
func (d *WorkBuddyDelta) PrepareTurn(body []byte) ([]byte, string, WorkBuddyTurn) {
	var turn WorkBuddyTurn
	wire, mode := d.prepare(body, &turn)
	return wire, mode, turn
}

func (d *WorkBuddyDelta) prepare(body []byte, turn *WorkBuddyTurn) ([]byte, string) {
	if d.responseID == "" && turn == nil {
		return body, "full"
	}
	var scratch [8]ojson.Result
	tail := d.scan(body, turn, scratch[:0])
	if len(tail) == 0 {
		return body, "full"
	}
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
	var input string
	if len(d.pending) > 0 {
		var ok bool
		if input, ok = d.orderedResults(tail); !ok {
			return body, "full"
		}
		mode = "tool_delta"
	} else if len(tail) != 1 || !wbDeltaUserMessage(tail[0]) {
		return body, "full"
	}
	// Only the wire suffix is reordered. The proof always covers the original
	// client history, including its ordering, for the next prefix comparison.
	if input == "" {
		input = "[" + string(wbDeltaSpan(body, tail)) + "]"
	}
	doc := ojson.NewDoc(body)
	if doc.SetRaw("input", input) != nil ||
		doc.Set("previous_response_id", d.responseID) != nil {
		return body, "full"
	}
	return doc.Bytes(), mode
}

func (d *WorkBuddyDelta) orderedResults(items []ojson.Result) (string, bool) {
	if len(items) != len(d.pending) {
		return "", false
	}
	sorted := make([]string, len(items))
	changed := false
	for i, item := range items {
		result := item.Get("output")
		if !wbDeltaObject(item, "type", "call_id", "output") || item.Get("type").Str != "function_call_output" ||
			(result.Type != ojson.String && !result.IsArray()) {
			return "", false
		}
		call := sha256.Sum256([]byte(item.Get("call_id").Str))
		position := d.pending[call] - 1
		if position < 0 || sorted[position] != "" {
			return "", false
		}
		sorted[position] = item.Raw
		changed = changed || position != i
	}
	if !changed {
		return "", true
	}
	return "[" + strings.Join(sorted, ",") + "]", true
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

// Cap per-session call digests at 256 KiB. Above this limit the turn is sent
// in full and cannot seed a continuation.
const wbMaxCallIDs = 8192

// On the usual append-only path, authenticate the previous JSON in three
// spans: before input[0], the old items, and everything after the last item.
// Only the comma and newly inserted items need parsing. Offsets are from a
// validated request. Different layouts use the general parser below.
func (d *WorkBuddyDelta) appended(body []byte, turn *WorkBuddyTurn, tail []ojson.Result) ([]ojson.Result, bool) {
	prev := &d.last
	end := len(body) - prev.suffixLen
	if end <= prev.end+1 || end-prev.end > 64<<10 || body[prev.end] != ',' || body[end-1] != '}' ||
		sha256.Sum256(body[:prev.start]) != prev.before || sha256.Sum256(body[end:]) != prev.after {
		return nil, false
	}
	h := sha256.New()
	h.Write(body[prev.start:prev.end])
	var prefix [sha256.Size]byte
	h.Sum(prefix[:0])
	if prefix != prev.prefix {
		return nil, false
	}
	// Bound the scratch copy independently of the size of the previous input.
	added := "[" + string(body[prev.end+1:end]) + "]"
	if !utf8.ValidString(added) || !ojson.Valid(added) {
		return nil, false
	}
	maxTail := len(d.output) + max(1, len(d.pending))
	ojson.Parse(added).ForEach(func(_, item ojson.Result) bool {
		item.Index += prev.end
		tail = append(tail, item)
		return len(tail) <= maxTail
	})
	if len(tail) == 0 || len(tail) > maxTail || tail[len(tail)-1].Index+len(tail[len(tail)-1].Raw) != end {
		return nil, false
	}
	if turn != nil {
		*turn = *prev
		turn.count += len(tail)
		turn.end = end
		h.Write(body[prev.end:end])
		h.Sum(turn.prefix[:0])
		// Copy on append: the previous proof stays valid before completion.
		for _, item := range tail {
			if id := item.Get("call_id").Str; id != "" {
				if len(turn.calls) >= wbMaxCallIDs {
					*turn = WorkBuddyTurn{}
					return nil, true
				}
				if len(turn.calls) == len(prev.calls) {
					turn.calls = make([][sha256.Size]byte, len(prev.calls), len(prev.calls)+len(tail))
					copy(turn.calls, prev.calls)
				}
				turn.calls = append(turn.calls, sha256.Sum256([]byte(id)))
			}
		}
	}
	return tail, true
}

// scan checks the previous prefix and hashes the new baseline with a single
// digest pass. Materialize only the possible continuation, never the full array.
func (d *WorkBuddyDelta) scan(body []byte, turn *WorkBuddyTurn, tail []ojson.Result) []ojson.Result {
	if d.responseID != "" {
		if items, ok := d.appended(body, turn, tail); ok {
			return items
		}
	}
	input, settings := wbDeltaRequest(body)
	match := d.responseID != "" && settings == d.last.settings
	if !input.IsArray() || (!match && turn == nil) {
		return nil
	}
	var start, end, split, count int
	maxTail := len(d.output) + max(1, len(d.pending))

	input.ForEach(func(_, item ojson.Result) bool {
		if count == 0 {
			start = item.Index
		}
		end = item.Index + len(item.Raw)
		count++
		if count == d.last.count {
			split = end
		} else if count > d.last.count && match {
			if len(tail) == maxTail {
				match = false
			} else {
				tail = append(tail, item)
			}
		}
		if turn != nil {
			if id := item.Get("call_id").Str; id != "" {
				if len(turn.calls) >= wbMaxCallIDs {
					count = 0
					return false
				}
				if turn.calls == nil {
					turn.calls = make([][sha256.Size]byte, 0, min(max(8, len(body)/(6<<10)), wbMaxCallIDs))
				}
				turn.calls = append(turn.calls, sha256.Sum256([]byte(id)))
			}
		}
		return match || turn != nil
	})
	if count == 0 {
		return nil
	}
	if turn != nil {
		turn.settings, turn.count = settings, count
		turn.start, turn.end, turn.suffixLen = start, end, len(body)-end
		turn.before, turn.after = sha256.Sum256(body[:start]), sha256.Sum256(body[end:])
	}
	if !match || count <= d.last.count {
		if turn != nil {
			turn.prefix = sha256.Sum256(body[start:end])
		}
		return nil
	}
	h := sha256.New()
	h.Write(body[start:split])
	var prefix [sha256.Size]byte
	h.Sum(prefix[:0])
	if turn != nil {
		h.Write(body[split:end])
		h.Sum(turn.prefix[:0])
	}
	if prefix != d.last.prefix {
		return nil
	}
	return tail
}

// Work from no-copy spans while inspecting multi-megabyte requests. Settings
// include every field except input, including unknown future request options.
func wbDeltaRequest(body []byte) (ojson.Result, [sha256.Size]byte) {
	var digest [sha256.Size]byte
	if !ojson.ValidBytes(body) || !utf8.Valid(body) {
		return ojson.Result{}, digest
	}
	root := util.ParseGJSONBytesNoCopy(body)
	if !root.IsObject() {
		return ojson.Result{}, digest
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
		return ojson.Result{}, digest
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
	return input, digest
}

func wbDeltaSpan(body []byte, items []ojson.Result) []byte {
	last := items[len(items)-1]
	return body[items[0].Index : last.Index+len(last.Raw)]
}
