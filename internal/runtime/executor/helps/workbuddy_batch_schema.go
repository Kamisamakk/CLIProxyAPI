package helps

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
)

const (
	wbBatchName   = "workbuddy_batch"
	wbBatchItems  = "tools.0.parameters.properties.calls.items"
	wbBatchBranch = `{"type":"object","description":"","properties":{"name":{"type":"string","enum":[]},"arguments":{}},"required":["name","arguments"],"additionalProperties":false}`
)

// WorkBuddyBatchDeclaration wraps the complete set of client functions or
// declines the entire conversion. No partial tool list can escape on failure.
func WorkBuddyBatchDeclaration(tools ojson.Result) ([]byte, bool) {
	definitions, names := wbBatchDefinitions(tools)
	if names == nil {
		return nil, false
	}
	doc := ojson.NewDocString(`{"type":"additional_tools","role":"developer","tools":[{"type":"function","name":"workbuddy_batch","description":"Call the given client tools. Group independent calls in one batch; order is preserved. Use one call when a later operation needs its result.","parameters":{"type":"object","properties":{"calls":{"type":"array","minItems":1,"maxItems":16,"items":{}}},"required":["calls"],"additionalProperties":false}}]}`)
	if len(definitions) > 1 && doc.SetRaw(wbBatchItems, `{"anyOf":[]}`) != nil {
		return nil, false
	}
	for i, def := range definitions {
		path := wbBatchItems
		if len(definitions) > 1 {
			path += ".anyOf." + strconv.Itoa(i)
		}
		if doc.SetRaw(path, wbBatchBranch) != nil ||
			doc.Set(path+".description", def.Get("description").Str) != nil ||
			doc.Set(path+".properties.name.enum.0", def.Get("name").Str) != nil ||
			doc.SetRaw(path+".properties.arguments", def.Get("parameters").Raw) != nil {
			return nil, false
		}
	}
	return doc.Bytes(), true
}

// WorkBuddyBatchNames returns a detached allowlist using exactly the same
// eligibility checks as the declaration. Nil means use the original tools.
func WorkBuddyBatchNames(tools ojson.Result) map[string]bool {
	_, names := wbBatchDefinitions(tools)
	return names
}

func wbBatchDefinitions(tools ojson.Result) ([]ojson.Result, map[string]bool) {
	if !tools.IsArray() || len(tools.Raw) > 512<<10 || !utf8.ValidString(tools.Raw) || !ojson.Valid(tools.Raw) {
		return nil, nil
	}
	var defs []ojson.Result
	names := make(map[string]bool)
	nodes := 4096
	valid := true
	tools.ForEach(func(_, def ojson.Result) bool {
		name := def.Get("name").Str
		schema := def.Get("parameters")
		desc := def.Get("description")
		strict := def.Get("strict")
		if len(defs) >= 128 || !wbDeltaObject(def, "type", "name", "description", "parameters", "strict") ||
			def.Get("type").Str != "function" || !wbBatchFunctionName(name) || names[name] ||
			(desc.Exists() && desc.Type != ojson.String) || (strict.Exists() && strict.Type != ojson.False) ||
			schema.Get("type").Str != "object" || !wbBatchSchema(schema, 0, &nodes) {
			valid = false
			return false
		}
		names[strings.Clone(name)] = true
		defs = append(defs, def)
		return true
	})
	if !valid || len(defs) == 0 {
		return nil, nil
	}
	return defs, names
}

func wbBatchFunctionName(s string) bool {
	if len(s) == 0 || len(s) > 64 || s == wbBatchName {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// Embedding a schema changes its JSON pointer base. Accept only self-contained
// shapes, keeping the original schema bytes (including its dialect annotation).
// Reject references, identity keywords, and unsupported applicators at any depth.
func wbBatchSchema(schema ojson.Result, depth int, remaining *int) bool {
	if depth > 12 || *remaining <= 0 || !wbDeltaObject(schema) {
		return false
	}
	*remaining--
	ok := true
	schema.ForEach(func(key, v ojson.Result) bool {
		switch key.Str {
		case "$schema":
			switch strings.TrimSuffix(v.Str, "#") {
			case "http://json-schema.org/draft-07/schema", "https://json-schema.org/draft-07/schema",
				"https://json-schema.org/draft/2019-09/schema", "https://json-schema.org/draft/2020-12/schema":
				ok = depth == 0
			default:
				ok = false
			}
		case "type":
			switch v.Str {
			case "object", "string", "number", "integer", "boolean", "null", "array":
			default:
				ok = false
			}
		case "title", "description", "format", "pattern":
			ok = v.Type == ojson.String
		case "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf":
			ok = v.Type == ojson.Number
		case "minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties":
			ok = v.Type == ojson.Number && v.Num >= 0 && float64(v.Int()) == v.Num
		case "default", "const":
			ok = v.Type != ojson.JSON
		case "uniqueItems":
			ok = v.Type == ojson.True || v.Type == ojson.False
		case "items":
			ok = wbBatchSchema(v, depth+1, remaining)
		case "additionalProperties":
			ok = v.Type == ojson.False || v.Type == ojson.True || wbBatchSchema(v, depth+1, remaining)
		case "properties":
			ok = wbDeltaObject(v)
			if ok {
				v.ForEach(func(_, sub ojson.Result) bool {
					ok = wbBatchSchema(sub, depth+1, remaining)
					return ok
				})
			}
		case "required", "enum", "anyOf":
			ok = v.IsArray()
			count := 0
			if ok {
				v.ForEach(func(_, elem ojson.Result) bool {
					count++
					switch key.Str {
					case "required":
						ok = elem.Type == ojson.String
					case "enum":
						ok = elem.Type != ojson.JSON
					case "anyOf":
						ok = wbBatchSchema(elem, depth+1, remaining)
					}
					return ok
				})
			}
			ok = ok && (key.Str == "required" || count > 0)
		default:
			ok = false
		}
		return ok
	})
	return ok
}
