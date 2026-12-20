package executor

import (
	"bytes"
	"maps"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
)

type wbToolPolicy struct {
	plain bool
	batch map[string]bool
}

// Avoid repeatedly asking the same conversation to use an unsupported
// protocol. Only the already-scoped session digest and expiry are retained.
type wbBatchBackoff struct {
	mu    sync.Mutex
	until map[string]time.Time
}

func (b *wbBatchBackoff) disable(key string, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.until == nil {
		b.until = make(map[string]time.Time)
	}
	for id, until := range b.until {
		if !until.After(now) {
			delete(b.until, id)
		}
	}
	if len(b.until) < 64 {
		b.until[key] = now.Add(10 * time.Minute)
	}
}

func (b *wbBatchBackoff) blocked(key string, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.until[key].After(now)
}

// Only an explicit pre-generation rejection of the envelope permits fallback.
func wbBatchRejected(b []byte) bool {
	root := ojson.GetBytesNoCopy(b, "@this")
	var detail ojson.Result
	switch root.Get("type").Str {
	case "error":
		detail = root.Get("error")
	case "response.failed":
		detail = root.Get("response.error")
	default:
		return false
	}
	if detail.Get("type").Str != "invalid_request_error" {
		return false
	}
	switch detail.Get("param").Str {
	case "parallel_tool_calls", "text.verbosity", "reasoning.context", "client_metadata.ws_request_header_x_openai_internal_codex_responses_lite":
		return true
	}
	return strings.HasPrefix(detail.Get("param").Str, "input[0].tools") ||
		strings.Contains(detail.Get("message").Str, "Responses-Lite")
}

// Identify the protocol before payload rules. Never pack a strict, deferred,
// forced, hosted, structured, or serial-only tool request. In particular do not
// base this decision solely on translated tools, which may have lost metadata.
func wbPolicy(raw []byte, doc *ojson.Doc, customRules bool) wbToolPolicy {
	var policy wbToolPolicy
	if customRules || doc.Get("model").Str != "gpt-6.3-astra" {
		return policy
	}
	tools := doc.Get("tools")
	policy.plain = helps.WorkBuddyPlainChatTools(raw, tools)
	if !policy.plain || os.Getenv("CLIPROXY_WORKBUDDY_TOOLS") != "" || doc.Get("parallel_tool_calls").Type != ojson.True {
		return policy
	}
	if doc.Get("instructions").Str != "" || doc.Get("previous_response_id").Exists() ||
		doc.Get("text.format").Exists() || doc.Get("client_metadata").Exists() {
		return policy
	}
	root := ojson.GetBytesNoCopy(raw, "@this")
	compatible := true
	root.ForEach(func(k, _ ojson.Result) bool {
		switch k.Str {
		case "instructions", "previous_response_id", "text", "response_format", "verbosity", "client_metadata", "conversation", "n", "logit_bias", "logprobs", "audio", "modalities":
			compatible = false
		}
		return compatible
	})
	if !compatible {
		return policy
	}
	policy.batch = helps.WorkBuddyBatchNames(tools)
	return policy
}

// Schema normalization or a model's transport policy can further restrict the
// request. Do not turn a removed, renamed or serial-only tool back into a batch.
func (p wbToolPolicy) normalized(doc *ojson.Doc) wbToolPolicy {
	if p.batch == nil {
		return p
	}
	if doc.Get("parallel_tool_calls").Type != ojson.True ||
		!maps.Equal(p.batch, helps.WorkBuddyBatchNames(doc.Get("tools"))) {
		return wbToolPolicy{}
	}
	return p
}

// The business payload remains a Chat-compatible projection with the original
// tool list; WSS framing below supplies the single declarative Lite operation.
func wbLiteDefaults(doc *ojson.Doc) {
	if !doc.Get("tool_choice").Exists() {
		_ = doc.Set("tool_choice", "auto")
	}
	if !doc.Get("reasoning.context").Exists() {
		_ = doc.Set("reasoning.context", "all_turns")
	}
	if !doc.Get("text.verbosity").Exists() {
		_ = doc.Set("text.verbosity", "low")
	}
}

// Assemble a single Responses function result from individually correlated
// Chat outputs. Only validated string results from orderedResults reach here.
func wbBatchOutputs(input ojson.Result, outer string) ([]byte, bool) {
	if outer == "" || !input.IsArray() {
		return nil, false
	}
	var results []string
	valid := true
	input.ForEach(func(_, item ojson.Result) bool {
		v := item.Get("output")
		if len(results) >= 16 || item.Get("type").Str != "function_call_output" || v.Type != ojson.String {
			valid = false
			return false
		}
		results = append(results, v.Raw)
		return true
	})
	if !valid || len(results) == 0 {
		return nil, false
	}
	doc := ojson.NewDocString(`[{"type":"function_call_output"}]`)
	if doc.Set("0.call_id", outer) != nil || doc.Set("0.output", "["+strings.Join(results, ",")+"]") != nil {
		return nil, false
	}
	return doc.Bytes(), true
}

func wbBatchWire(body []byte, mode, outer string) ([]byte, bool) {
	doc := ojson.NewDoc(body)
	input := doc.Get("input")
	if !input.IsArray() || !input.Get("0").Exists() || doc.Get("instructions").Str != "" {
		return body, false
	}
	switch mode {
	case "full":
		declaration, ok := helps.WorkBuddyBatchDeclaration(doc.Get("tools"))
		if !ok {
			return body, false
		}
		var next bytes.Buffer
		next.Grow(len(input.Raw) + len(declaration) + 1)
		next.WriteByte('[')
		next.Write(declaration)
		next.WriteByte(',')
		next.WriteString(input.Raw[1:])
		if doc.SetRawBytes("input", next.Bytes()) != nil {
			return body, false
		}
	case "tool_delta":
		joined, ok := wbBatchOutputs(input, outer)
		if !ok || doc.SetRawBytes("input", joined) != nil {
			return body, false
		}
	case "delta":
		if outer != "" {
			return body, false
		}
	default:
		return body, false
	}
	if doc.Delete("tools") != nil || doc.Set("parallel_tool_calls", false) != nil ||
		doc.Set("client_metadata.ws_request_header_x_openai_internal_codex_responses_lite", "true") != nil {
		return body, false
	}
	if doc.Get("instructions").Exists() && doc.Delete("instructions") != nil {
		return body, false
	}
	return doc.Bytes(), true
}

func wbHiddenBatchFrame(payload []byte, kind string) bool {
	switch kind {
	case "response.output_item.added", "response.output_item.done":
		t := ojson.GetBytesNoCopy(payload, "item.type").Str
		return t == "function_call" || t == "custom_tool_call"
	}
	return strings.HasPrefix(kind, "response.function_call_arguments.") || strings.HasPrefix(kind, "response.custom_tool_call_input.")
}

// The ordinary Chat translator expects one added/done pair for each function.
// These are emitted together only after every call has been validated.
func wbChatFunctionFrames(items [][]byte) [][]byte {
	var frames [][]byte
	for _, item := range items {
		added := ojson.NewDoc(item)
		if added.Set("type", "response.output_item.added") != nil || added.Set("item.status", "in_progress") != nil || added.Set("item.arguments", "") != nil {
			return nil
		}
		frames = append(frames, added.Bytes(), item)
	}
	return frames
}

func (w *workBuddySocket) recordTurn(proof helps.WorkBuddyTurn, terminal []byte, byIndex map[int64][]byte, fallback [][]byte, allowed map[string]bool) ([][]byte, bool) {
	verified := helps.WorkBuddyToolTerminal(terminal, byIndex, fallback)
	w.outer = ""
	var frames [][]byte
	if allowed != nil && wbContainsCall(terminal, byIndex, fallback) {
		var ok bool
		verified, frames, w.outer, ok = helps.WorkBuddyBatchResult(verified, allowed)
		if !ok {
			return nil, false
		}
		if len(frames) > 0 {
			frames = wbChatFunctionFrames(frames)
			if len(frames) == 0 {
				return nil, false
			}
		}
	}
	w.history.CompleteTurn(proof, verified)
	w.lastResponse = strings.Clone(ojson.GetBytesNoCopy(terminal, "response.id").Str)
	// A terminal without an identity can still deliver text. It cannot safely
	// anchor a subsequent request on this socket.
	w.completed = w.lastResponse != ""
	return frames, true
}

// Plain final text may include new metadata unsupported by the continuation
// verifier. Deliver such responses normally, without seeding another delta.
func wbContainsCall(terminal []byte, indexed map[int64][]byte, extra [][]byte) bool {
	isCall := func(item ojson.Result) bool {
		switch item.Get("type").Str {
		case "function_call", "custom_tool_call":
			return true
		}
		return false
	}
	for _, v := range indexed {
		if isCall(ojson.GetBytesNoCopy(v, "@this")) {
			return true
		}
	}
	for _, v := range extra {
		if isCall(ojson.GetBytesNoCopy(v, "@this")) {
			return true
		}
	}
	found := false
	ojson.GetBytesNoCopy(terminal, "response.output").ForEach(func(_, v ojson.Result) bool { found = isCall(v); return !found })
	return found
}
