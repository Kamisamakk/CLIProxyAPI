package openai

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

const (
	wbMaxChatCalls     = 64
	wbMaxChatArgument  = 1 << 20
	wbMaxChatArguments = 4 << 20
	wbMaxChatChunk     = 8 << 20
)

var errWBChatStream = errors.New("incomplete or invalid WorkBuddy Chat stream")

// workBuddyToolStream belongs to one downstream Chat response. Only completed,
// validated batches are released. Text and reasoning are never held for a tool.
type workBuddyToolStream struct {
	id                                    string
	calls                                 map[int]*wbChatCall
	ids                                   map[string]bool
	size                                  int
	head, terminal, usage                 []byte
	sawTools, role, ended, closed, failed bool
}

type wbChatCall struct {
	id, name string
	args     strings.Builder
}

func (s *workBuddyToolStream) HasTools() bool { return s.sawTools }

func (s *workBuddyToolStream) fail() ([]byte, error) {
	*s = workBuddyToolStream{failed: true}
	return nil, errWBChatStream
}

// Push takes one bare Chat JSON chunk and returns only immediately deliverable
// JSON. It must never see a downstream SSE prefix or sentinel.
func (s *workBuddyToolStream) Push(chunk []byte) ([]byte, error) {
	if s.failed || s.closed || len(chunk) > wbMaxChatChunk || !utf8.Valid(chunk) || !ojson.ValidBytes(chunk) {
		return s.fail()
	}
	root := util.ParseGJSONBytesNoCopy(chunk)
	if !root.IsObject() || root.Get("error").Type != ojson.Null || !wbChatUnique(root, 0) {
		return s.fail()
	}
	if id := root.Get("id"); id.Exists() {
		if id.Type != ojson.String || len(id.Str) > 256 || (s.id != "" && id.Str != s.id) {
			return s.fail()
		}
		if s.id == "" {
			s.id = strings.Clone(id.Str)
		}
	}
	choices := root.Get("choices")
	usage := root.Get("usage")
	if !choices.IsArray() || (usage.Type != ojson.Null && !usage.IsObject()) {
		return s.fail()
	}
	if s.ended {
		if !usage.IsObject() || choices.Get("0").Exists() || s.usage != nil {
			return s.fail()
		}
		if s.sawTools {
			s.usage = bytes.Clone(chunk)
			return nil, nil
		}
		s.usage = []byte{}
		return chunk, nil
	}
	choice := choices.Get("0")
	index := choice.Get("index")
	delta := choice.Get("delta")
	if !choice.IsObject() || choices.Get("1").Exists() || (index.Exists() && index.Raw != "0") ||
		(delta.Type != ojson.Null && !delta.IsObject()) || delta.Get("function_call").Exists() {
		return s.fail()
	}
	if role := delta.Get("role"); role.Type != ojson.Null && role.Str != "assistant" {
		return s.fail()
	}
	tools := delta.Get("tool_calls")
	if tools.Type != ojson.Null && !tools.IsArray() {
		return s.fail()
	}
	withTools := tools.IsArray() && tools.Get("0").Exists()
	if withTools && !s.collect(tools) {
		return s.fail()
	}
	finish := choice.Get("finish_reason")
	if finish.Type != ojson.Null {
		switch finish.Str {
		case "tool_calls":
			if !s.sawTools {
				return s.fail()
			}
		case "stop", "length", "content_filter":
			if s.sawTools {
				return s.fail()
			}
		default:
			return s.fail()
		}
		s.ended = true
	}
	if !s.sawTools {
		return chunk, nil
	}
	if withTools && s.head == nil {
		// Copy only envelope metadata. Fragments can be backed by reused buffers.
		head := ojson.NewDoc(chunk)
		if head.SetRaw("choices.0.delta", "{}") != nil || head.SetRaw("choices.0.finish_reason", "null") != nil ||
			head.SetRaw("choices.0.native_finish_reason", "null") != nil || head.Delete("usage") != nil {
			return s.fail()
		}
		s.head = head.Bytes()
	}
	if s.ended {
		if withTools {
			end := ojson.NewDoc(chunk)
			if end.Delete("choices.0.delta.tool_calls") != nil {
				return s.fail()
			}
			s.terminal = end.Bytes()
		} else {
			s.terminal = bytes.Clone(chunk)
		}
		return nil, nil
	}
	if !withTools {
		return chunk, nil
	}
	// A tool announcement may also carry real text. Keep it flowing without
	// exposing the function ID, name, or partial arguments.
	other := usage.IsObject()
	delta.ForEach(func(k, v ojson.Result) bool {
		if k.Str != "tool_calls" && k.Str != "role" && v.Type != ojson.Null {
			other = true
		}
		return true
	})
	if !other {
		s.role = s.role || delta.Get("role").Str == "assistant"
		return nil, nil
	}
	text := ojson.NewDoc(chunk)
	if text.Delete("choices.0.delta.tool_calls") != nil {
		return s.fail()
	}
	return text.Bytes(), nil
}

func (s *workBuddyToolStream) collect(tools ojson.Result) bool {
	if s.calls == nil {
		s.calls = make(map[int]*wbChatCall)
		s.ids = make(map[string]bool)
	}
	var seen uint64
	ok := true
	tools.ForEach(func(_, tool ojson.Result) bool {
		index, err := strconv.ParseUint(tool.Get("index").Raw, 10, 8)
		if err != nil || index >= wbMaxChatCalls || seen&(uint64(1)<<index) != 0 || !s.fragment(int(index), tool) {
			ok = false
			return false
		}
		seen |= uint64(1) << index
		return true
	})
	s.sawTools = true
	return ok
}

func (s *workBuddyToolStream) fragment(index int, tool ojson.Result) bool {
	f := tool.Get("function")
	kind, id, name, args := tool.Get("type"), tool.Get("id"), f.Get("name"), f.Get("arguments")
	if !tool.IsObject() || !f.IsObject() || (kind.Exists() && kind.Str != "function") || (args.Exists() && args.Type != ojson.String) {
		return false
	}
	call := s.calls[index]
	if call == nil {
		if !wbChatIdentifier(id.Str, 256) || !wbChatIdentifier(name.Str, 128) || s.ids[id.Str] {
			return false
		}
		call = &wbChatCall{id: strings.Clone(id.Str), name: strings.Clone(name.Str)}
		s.ids[call.id] = true
		s.calls[index] = call
	} else if id.Exists() || name.Exists() || args.Str == "" {
		return false
	}
	if len(args.Str) > wbMaxChatArgument-call.args.Len() || len(args.Str) > wbMaxChatArguments-s.size {
		return false
	}
	call.args.WriteString(args.Str)
	s.size += len(args.Str)
	return true
}

func wbChatIdentifier(value string, limit int) bool {
	if value == "" || len(value) > limit {
		return false
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' || c == ':') {
			return false
		}
	}
	return true
}

func wbChatUnique(v ojson.Result, depth int) bool {
	if depth > 64 {
		return false
	}
	if !v.IsObject() && !v.IsArray() {
		return true
	}
	var keys map[string]bool
	if v.IsObject() {
		keys = make(map[string]bool)
	}
	valid := true
	v.ForEach(func(k, child ojson.Result) bool {
		if keys != nil {
			if keys[k.Str] {
				valid = false
				return false
			}
			keys[k.Str] = true
		}
		valid = wbChatUnique(child, depth+1)
		return valid
	})
	return valid
}

// Finish returns one write containing the full tool delta, its original
// terminal chunk, and any trailing usage. The handler owns the [DONE] marker.
func (s *workBuddyToolStream) Finish() ([]byte, error) {
	if s.failed || s.closed || !s.ended {
		return s.fail()
	}
	s.closed = true
	if !s.sawTools {
		return nil, nil
	}
	if len(s.terminal) == 0 || len(s.head) == 0 {
		return s.fail()
	}
	doc := ojson.NewDoc(s.head)
	if s.role && doc.Set("choices.0.delta.role", "assistant") != nil {
		return s.fail()
	}
	if doc.SetRaw("choices.0.delta.tool_calls", "[]") != nil {
		return s.fail()
	}
	for i := 0; i < len(s.calls); i++ {
		call := s.calls[i]
		if call == nil {
			return s.fail()
		}
		args := call.args.String()
		if !ojson.Valid(args) {
			return s.fail()
		}
		obj := ojson.Parse(args)
		if !obj.IsObject() || !wbChatUnique(obj, 0) {
			return s.fail()
		}
		path := "choices.0.delta.tool_calls." + strconv.Itoa(i)
		if doc.SetRaw(path, `{"type":"function","function":{}}`) != nil || doc.Set(path+".index", i) != nil ||
			doc.Set(path+".id", call.id) != nil || doc.Set(path+".function.name", call.name) != nil ||
			doc.Set(path+".function.arguments", args) != nil {
			return s.fail()
		}
	}
	var buf bytes.Buffer
	for _, part := range [][]byte{doc.Bytes(), s.terminal, s.usage} {
		if len(part) == 0 {
			continue
		}
		buf.WriteString("data: ")
		if json.Compact(&buf, part) != nil {
			return s.fail()
		}
		buf.WriteString("\n\n")
	}
	*s = workBuddyToolStream{closed: true, sawTools: true}
	return buf.Bytes(), nil
}
