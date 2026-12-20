package helps

import (
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

// WorkBuddyPlainChatTools permits a transport optimization only when every
// original declaration is an ordinary Chat function. Flattening can discard
// activation metadata, so checking only the translated tools is insufficient.
// A false result leaves the normal Chat translation in control.
func WorkBuddyPlainChatTools(raw []byte, translated ojson.Result) bool {
	if !translated.IsArray() || !translated.Get("0").Exists() || !ojson.Valid(translated.Raw) ||
		!utf8.Valid(raw) || !ojson.ValidBytes(raw) {
		return false
	}
	root := util.ParseGJSONBytesNoCopy(raw)
	if !root.IsObject() {
		return false
	}
	// Inspect top-level controls without materializing or walking messages.
	var tools ojson.Result
	fields := make(map[string]bool)
	ok := true
	root.ForEach(func(k, v ojson.Result) bool {
		if fields[k.Str] {
			ok = false
			return false
		}
		fields[k.Str] = true
		switch k.Str {
		case "tools":
			tools = v
			ok = v.IsArray()
		case "tool_choice":
			ok = v.Str == "auto"
		case "parallel_tool_calls":
			ok = v.Type == ojson.True || v.Type == ojson.False
		case "additional_tools", "functions", "function_call", "tool_search", "allowed_tools",
			"defer_loading", "deferLoading", "namespace", "nameSpace":
			ok = false
		}
		return ok
	})
	if !ok || !tools.IsArray() {
		return false
	}

	flat := translated.Array()
	seen := make(map[string]bool, len(flat))
	n := 0
	tools.ForEach(func(_, declaration ojson.Result) bool {
		if n >= len(flat) || !wbDeltaObject(declaration, "type", "function") || declaration.Get("type").Str != "function" {
			ok = false
			return false
		}
		fn := declaration.Get("function")
		dest := flat[n]
		n++
		name := fn.Get("name").Str
		if !wbDeltaObject(fn, "name", "description", "parameters", "strict") ||
			!wbDeltaObject(dest, "type", "name", "description", "parameters", "strict") ||
			dest.Get("type").Str != "function" || name == "" || seen[name] || name != dest.Get("name").Str ||
			!fn.Get("parameters").IsObject() || !dest.Get("parameters").IsObject() {
			ok = false
			return false
		}
		// Parameter schemas may have been sanitized by the standard normalizer.
		// Preserve the declaration and Chat's implicit strict=false semantics.
		seen[name] = true
		a, b := fn.Get("description"), dest.Get("description")
		if a.Type != ojson.String && a.Exists() || b.Type != ojson.String && b.Exists() || a.Str != b.Str {
			ok = false
			return false
		}
		a, b = fn.Get("strict"), dest.Get("strict")
		ok = (!a.Exists() || a.Type == ojson.True || a.Type == ojson.False) &&
			(!b.Exists() || b.Type == ojson.True || b.Type == ojson.False) && a.Bool() == b.Bool()
		return ok
	})
	return ok && n > 0 && n == len(flat)
}
