package executor

import (
	"bytes"
	"os"
	"strings"

	"github.com/MoeForge/moego/ojson"
)

const wbInlineMin = 8 << 10
const wbSmallInstructionMax = 4 << 10

// Small, unambiguous Chat system messages can use the Responses instructions
// field. Never hoist client user/developer content, mixed roles, or long prompts
// which would otherwise be inherited from the previous response for free.
func wbShortInstructions(doc *ojson.Doc, chat []byte) *ojson.Doc {
	if os.Getenv("CLIPROXY_WORKBUDDY_TOOLS") != "" || doc.Get("model").Str != "gpt-6.3-astra" ||
		doc.Get("instructions").Str != "" || doc.Get("input.0.role").Str != "developer" {
		return doc
	}
	tools := doc.Get("tools")
	if len(tools.Raw) >= wbInlineMin || !tools.IsArray() || !wbPlainFunctions(tools) {
		return doc
	}
	if v := doc.Get("tool_choice"); v.Exists() && v.Str != "auto" {
		return doc
	}
	root := ojson.GetBytesNoCopy(chat, "@this")
	if root.Get("instructions").Exists() {
		return doc
	}
	messages := root.Get("messages")
	first := messages.Get("0")
	content := first.Get("content")
	if !messages.IsArray() || first.Get("role").Str != "system" || content.Type != ojson.String ||
		len(content.Str) > wbSmallInstructionMax || strings.TrimSpace(content.Str) == "" ||
		!messages.Get("1").Exists() || !first.IsObject() || len(first.Map()) != 2 {
		return doc
	}
	sole := true
	n := 0
	messages.ForEach(func(_, item ojson.Result) bool {
		role := item.Get("role").Str
		if n > 0 && (role == "developer" || role == "system") {
			sole = false
		}
		n++
		return sole
	})
	if !sole {
		return doc
	}
	input := doc.Get("input")
	leading := input.Get("0")
	if !input.IsArray() || !input.Get("1").Exists() || leading.Get("type").Str != "message" ||
		leading.Get("content.0.type").Str != "input_text" || leading.Get("content.0.text").Str != content.Str ||
		leading.Get("content.1").Exists() {
		return doc
	}
	out := ojson.NewDoc(bytes.Clone(doc.Bytes()))
	if out.SetRaw("instructions", content.Raw) != nil || out.Delete("input.0") != nil {
		return doc
	}
	return out
}

// Use a developer additional_tools input item for flat Chat function tools
// on the verified Codex route. Preserve the caller's parallel-tool policy.
// This changes only transport framing: deltas are still proven against the
// complete, finalized request including every byte of the tool definitions.
func wbToolFrame(body []byte, delta bool, inherited bool) ([]byte, bool) {
	if delta && !inherited {
		return body, false
	}
	doc := ojson.NewDoc(body)
	if !delta {
		if os.Getenv("CLIPROXY_WORKBUDDY_TOOLS") == "repeat" ||
			doc.Get("model").Str != "gpt-6.3-astra" ||
			doc.Get("previous_response_id").Exists() || doc.Get("conversation").Exists() ||
			doc.Get("additional_tools").Exists() || doc.Get("tool_search").Exists() ||
			doc.Get("client_metadata.ws_request_header_x_openai_internal_codex_responses_lite").Exists() {
			return body, false
		}
		if v := doc.Get("instructions"); v.Exists() && (v.Type != ojson.String || v.Str != "") {
			return body, false
		}
		if v := doc.Get("tool_choice"); v.Exists() && v.Str != "auto" {
			return body, false
		}
		tools := doc.Get("tools")
		if (len(tools.Raw) < wbInlineMin && os.Getenv("CLIPROXY_WORKBUDDY_TOOLS") != "inline") || !tools.IsArray() || !wbPlainFunctions(tools) {
			return body, false
		}
		input := doc.Get("input")
		if !input.IsArray() || !input.Get("0").Exists() || strings.Contains(input.Raw, "\"additional_tools\"") {
			return body, false
		}
		block := ojson.NewDocString(`{"type":"additional_tools","role":"developer"}`)
		if block.SetRaw("tools", tools.Raw) != nil {
			return body, false
		}
		var next bytes.Buffer
		next.Grow(len(input.Raw) + len(tools.Raw) + 80)
		next.WriteByte('[')
		next.Write(block.Bytes())
		next.WriteByte(',')
		next.WriteString(input.Raw[1:])
		if doc.SetRawBytes("input", next.Bytes()) != nil {
			return body, false
		}
	}
	if doc.Delete("tools") != nil {
		return body, false
	}
	if v := doc.Get("instructions"); v.Exists() && v.Type == ojson.String && v.Str == "" {
		if doc.Delete("instructions") != nil {
			return body, false
		}
	}
	return doc.Bytes(), true
}

func wbPlainFunctions(tools ojson.Result) bool {
	seen := make(map[string]bool)
	valid := true
	tools.ForEach(func(_, v ojson.Result) bool {
		name := v.Get("name").Str
		valid = v.Get("type").Str == "function" && name != "" && !seen[name] &&
			!v.Get("defer_loading").Exists() && !v.Get("namespace").Exists() &&
			v.Get("parameters").IsObject()
		if valid {
			seen[name] = true
		}
		return valid
	})
	return valid && len(seen) > 0
}

// A server which explicitly rejects the declaration has not executed it.
// Never guess this from transient errors, lost connections, or partial output.
func wbToolsUnsupported(payload []byte) bool {
	kind := ojson.GetBytesNoCopy(payload, "type").Str
	if kind != "error" && kind != "response.failed" {
		return false
	}
	err := ojson.GetBytesNoCopy(payload, "error")
	if !err.IsObject() {
		err = ojson.GetBytesNoCopy(payload, "response.error")
	}
	if err.Get("type").Str != "invalid_request_error" {
		return false
	}
	param := err.Get("param").Str
	return (param == "input" || strings.HasPrefix(param, "input[0]") || param == "additional_tools" || param == "") &&
		strings.Contains(err.Get("message").Str, "additional_tools")
}
