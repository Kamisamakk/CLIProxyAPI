package helps

import (
	"crypto/sha256"
	"errors"
	"hash"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

var (
	errWBFrame      = errors.New("invalid WorkBuddy response frame")
	errWBOrder      = errors.New("out-of-order WorkBuddy response event")
	errWBIdentity   = errors.New("inconsistent WorkBuddy response identity")
	errWBArguments  = errors.New("conflicting WorkBuddy tool data")
	errWBIncomplete = errors.New("incomplete WorkBuddy tool call")
)

// WorkBuddyEvents verifies one ordinary Responses stream, including the
// bootstrap frames. Use a new value for each create; do not feed synthetic
// Chat projections back into it. Only IDs, names and digests are retained.
type WorkBuddyEvents struct {
	PreviousResponseID string

	responseID                  string
	sequence                    int64
	numbered, started, terminal bool
	failure                     error
	items                       []*wbEventItem
	indexes                     map[int64]*wbEventItem
	ids, calls                  map[string]*wbEventItem
}

type wbEventItem struct {
	index                        int64
	id, call, kind, name         string
	added, done, final, argsDone bool
	deltas                       hash.Hash
	digest                       [sha256.Size]byte
	confirmed                    bool
}

// Observe returns a payload-free error on contradiction. A failed stream
// stays failed, even if a subsequent frame looks like a valid terminal.
func (s *WorkBuddyEvents) Observe(frame []byte) error {
	if s.failure == nil {
		s.failure = s.observe(frame)
	}
	return s.failure
}

func (s *WorkBuddyEvents) observe(frame []byte) error {
	if !utf8.Valid(frame) || !ojson.ValidBytes(frame) {
		return errWBFrame
	}
	event := util.ParseGJSONBytesNoCopy(frame)
	if !wbDeltaObject(event) {
		return errWBFrame
	}
	typ := event.Get("type").Str
	if !strings.HasPrefix(typ, "response.") {
		// Transport metadata, quota frames and upstream errors belong to
		// their own handlers. They do not participate in response sequencing.
		return nil
	}
	if s.terminal || (typ == "response.created" && s.started) {
		return errWBOrder
	}
	s.started = true
	if seq := event.Get("sequence_number"); seq.Exists() && seq.Type != ojson.Null {
		n, err := strconv.ParseInt(seq.Raw, 10, 64)
		if err != nil || n < 0 || (s.numbered && n <= s.sequence) {
			return errWBOrder
		}
		s.numbered, s.sequence = true, n
	}
	resp := event.Get("response")
	if resp.Exists() && resp.Type != ojson.Null && !wbDeltaObject(resp) {
		return errWBFrame
	}
	id, ok := wbEventID(event.Get("response_id"), resp.Get("id"))
	if !ok || (id != "" && (id == s.PreviousResponseID || !wbBindEventID(&s.responseID, id))) {
		return errWBIdentity
	}
	switch typ {
	case "response.failed", "response.cancelled", "response.canceled":
		s.terminal = true
		return nil
	case "response.completed", "response.done", "response.incomplete":
		s.terminal = true
		return s.finish(resp, typ == "response.incomplete")
	case "response.output_item.added", "response.output_item.done":
		item := event.Get("item")
		if !wbDeltaObject(item) {
			return errWBFrame
		}
		return s.track(typ, event, item, -1)
	default:
		if !event.Get("output_index").Exists() && !event.Get("item_id").Exists() && !event.Get("call_id").Exists() &&
			!strings.HasPrefix(typ, "response.function_call_arguments.") && !strings.HasPrefix(typ, "response.custom_tool_call_input.") {
			return nil
		}
		return s.track(typ, event, ojson.Result{}, -1)
	}
}

func wbBindEventID(dst *string, id string) bool {
	if id == "" {
		return true
	}
	if *dst == "" {
		*dst = strings.Clone(id)
	}
	return *dst == id
}

func wbEventID(a, b ojson.Result) (string, bool) {
	if a.Exists() && a.Type != ojson.Null && a.Type != ojson.String || b.Exists() && b.Type != ojson.Null && b.Type != ojson.String {
		return "", false
	}
	if a.Str == "" {
		return b.Str, b.Str == "" || wbDeltaID(b.Str)
	}
	return a.Str, wbDeltaID(a.Str) && (b.Str == "" || b.Str == a.Str)
}

func (s *WorkBuddyEvents) track(typ string, event, item ojson.Result, position int64) error {
	const added = "response.output_item.added"
	const done = "response.output_item.done"
	const final = "terminal"
	kind := item.Get("type").Str
	switch typ {
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		kind = "function_call"
	case "response.custom_tool_call_input.delta", "response.custom_tool_call_input.done":
		kind = "custom_tool_call"
	case "response.output_text.delta", "response.output_text.done":
		kind = "message"
	}
	index := int64(-1)
	if i := event.Get("output_index"); i.Exists() && i.Type != ojson.Null {
		n, err := strconv.ParseInt(i.Raw, 10, 64)
		if err != nil || n < 0 {
			return errWBIdentity
		}
		index = n
	}
	id, ok := wbEventID(event.Get("item_id"), item.Get("id"))
	if !ok {
		return errWBIdentity
	}
	call, ok := wbEventID(event.Get("call_id"), item.Get("call_id"))
	if !ok {
		return errWBIdentity
	}
	slot := s.indexes[index]
	for _, alias := range []*wbEventItem{s.ids[id], s.calls[call]} {
		if alias != nil {
			if slot != nil && slot != alias {
				return errWBIdentity
			}
			slot = alias
		}
	}
	// An ID wins over the completion's array order. Otherwise the
	// corresponding output index may disambiguate missing terminal IDs.
	if slot == nil && typ == final {
		slot = s.indexes[position]
	}
	if slot != nil && kind == "" {
		kind = slot.kind
	}
	tool := kind == "function_call" || kind == "custom_tool_call"
	if slot == nil && index < 0 && id == "" && call == "" && !tool {
		return nil
	}
	// Some providers omit one or more locators. Never send an unlabelled
	// fragment to the last of several concurrently open calls.
	if slot == nil && tool && typ != added {
		for _, other := range s.items {
			if other.final || (other.done && typ != final) || other.kind != kind ||
				(index >= 0 && other.index >= 0 && index != other.index) ||
				(id != "" && other.id != "" && id != other.id) || (call != "" && other.call != "" && call != other.call) {
				continue
			}
			if slot != nil {
				return errWBIdentity
			}
			slot = other
		}
	}
	if slot == nil {
		if len(s.items) >= 512 {
			return errWBFrame
		}
		if s.indexes == nil {
			s.indexes = make(map[int64]*wbEventItem)
			s.ids = make(map[string]*wbEventItem)
			s.calls = make(map[string]*wbEventItem)
		}
		slot = &wbEventItem{index: -1}
		s.items = append(s.items, slot)
	}
	if (index >= 0 && slot.index >= 0 && index != slot.index) || !wbBindEventID(&slot.id, id) ||
		!wbBindEventID(&slot.call, call) || !wbBindEventID(&slot.kind, kind) {
		return errWBIdentity
	}
	if index >= 0 {
		slot.index = index
		s.indexes[index] = slot
	}
	if id != "" {
		s.ids[slot.id] = slot
	}
	if call != "" {
		s.calls[slot.call] = slot
	}
	if slot.final || (slot.done && typ != final) {
		return errWBOrder
	}
	switch typ {
	case added:
		if slot.added || slot.argsDone || slot.deltas != nil {
			return errWBOrder
		}
		slot.added = true
	case done:
		slot.done = true
	case final:
		slot.final = true
	}
	if !tool {
		return nil
	}
	name, ok := wbEventID(event.Get("name"), item.Get("name"))
	if !ok || !wbBindEventID(&slot.name, name) {
		return errWBArguments
	}
	custom := kind == "custom_tool_call"
	field := "arguments"
	if custom {
		field = "input"
	}
	switch typ {
	case added, done, final:
		if typ != added && !wbDeltaCompleted(item) {
			return errWBIncomplete
		}
		return slot.verify(item.Get(field), custom)
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		if slot.argsDone || slot.confirmed {
			return errWBOrder
		}
		delta := event.Get("delta")
		if delta.Type != ojson.String {
			return errWBArguments
		}
		if delta.Str != "" {
			if slot.deltas == nil {
				slot.deltas = sha256.New()
			}
			slot.deltas.Write([]byte(delta.Str))
		}
	case "response.function_call_arguments.done", "response.custom_tool_call_input.done":
		if slot.argsDone {
			return errWBOrder
		}
		slot.argsDone = true
		return slot.verify(event.Get(field), custom)
	}
	return nil
}

// Keep the exact decoded byte sequence. JSON-equivalent but changed arguments
// cannot be substituted for fragments the Chat client already received.
func (i *wbEventItem) verify(v ojson.Result, custom bool) error {
	if !v.Exists() || v.Type == ojson.Null || (v.Type == ojson.String && v.Str == "") {
		return nil
	}
	if v.Type != ojson.String {
		return errWBArguments
	}
	digest := sha256.Sum256([]byte(v.Str))
	if i.confirmed {
		if i.digest != digest {
			return errWBArguments
		}
		return nil
	}
	if i.deltas != nil {
		var emitted [sha256.Size]byte
		i.deltas.Sum(emitted[:0])
		if emitted != digest {
			return errWBArguments
		}
	}
	if !custom {
		obj := ojson.Parse(v.Str)
		if !ojson.Valid(v.Str) || !obj.IsObject() || !wbBatchUnique(obj, 0) {
			return errWBArguments
		}
	}
	i.digest, i.confirmed, i.deltas = digest, true, nil
	return nil
}

func (s *WorkBuddyEvents) finish(response ojson.Result, incomplete bool) error {
	out := response.Get("output")
	if out.Exists() && out.Type != ojson.Null && !out.IsArray() {
		return errWBFrame
	}
	hasOutput := false
	var err error
	if out.IsArray() {
		out.ForEach(func(position, item ojson.Result) bool {
			hasOutput = true
			if !wbDeltaObject(item) {
				err = errWBFrame
				return false
			}
			err = s.track("terminal", ojson.Result{}, item, position.Int())
			return err == nil
		})
	}
	if err != nil {
		return err
	}
	for _, i := range s.items {
		if i.kind != "function_call" && i.kind != "custom_tool_call" {
			continue
		}
		if incomplete || !wbDeltaCompleted(response) || i.call == "" || i.name == "" || !i.confirmed ||
			(!i.done && !i.final) || (hasOutput && !i.final) {
			return errWBIncomplete
		}
	}
	return nil
}
