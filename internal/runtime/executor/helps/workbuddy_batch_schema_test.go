package helps

import (
	"strconv"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const wbSchemaFixture = `{"type":"function","name":"lookup","description":"Read \"one\"\nitem.","strict":false,"parameters":{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"id":{"anyOf":[{"type":"array","items":{"type":"string"},"minItems":1},{"type":"string","enum":["a","b"]}]},"settings":{"type":"object","additionalProperties":{"type":"string"}}},"required":["id"],"additionalProperties":false}}`

func TestWorkBuddyBatchSchema(t *testing.T) {
	for _, count := range []int{1, 2, 26} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			input := ojson.NewDocString(`[]`)
			for n := 0; n < count; n++ {
				path := strconv.Itoa(n)
				if input.SetRaw(path, wbSchemaFixture) != nil || input.Set(path+".name", "lookup_"+path) != nil {
					t.Fatal("fixture construction")
				}
			}
			tools := ojson.Parse(input.String())
			names := WorkBuddyBatchNames(tools)
			wire, ok := WorkBuddyBatchDeclaration(tools)
			if !ok || len(names) != count || !ojson.ValidBytes(wire) {
				t.Fatal("invalid tool declaration")
			}
			root := ojson.ParseBytes(wire)
			batch := root.Get("tools.0")
			if root.Get("type").Str != "additional_tools" || root.Get("role").Str != "developer" ||
				root.Get("tools.#").Int() != 1 || batch.Get("name").Str != "workbuddy_batch" || batch.Get("type").Str != "function" ||
				batch.Get("description").Str != "Call the given client tools. Group independent calls in one batch; order is preserved. Use one call when a later operation needs its result." {
				t.Fatal("unexpected batch framing")
			}
			params := batch.Get("parameters")
			calls := params.Get("properties.calls")
			if params.Get("type").Str != "object" || params.Get("required").Raw != `["calls"]` || params.Get("additionalProperties").Type != ojson.False ||
				calls.Get("type").Str != "array" || calls.Get("minItems").Int() != 1 || calls.Get("maxItems").Int() != 16 {
				t.Fatal("invalid calls schema")
			}
			items := calls.Get("items")
			branches := []ojson.Result{items}
			if count > 1 {
				branches = items.Get("anyOf").Array()
			} else if items.Get("anyOf").Exists() {
				t.Fatal("unnecessary union for single tool")
			}
			if len(branches) != count {
				t.Fatal("branch count")
			}
			for n, source := range tools.Array() {
				item := branches[n]
				name := source.Get("name").Str
				if !names[name] || item.Get("type").Str != "object" || item.Get("description").Str != source.Get("description").Str ||
					item.Get("properties.name.type").Str != "string" || item.Get("properties.name.enum.#").Int() != 1 || item.Get("properties.name.enum.0").Str != name ||
					item.Get("properties.arguments").Raw != source.Get("parameters").Raw ||
					item.Get("additionalProperties").Type != ojson.False || item.Get("required").Raw != `["name","arguments"]` {
					t.Fatalf("changed declaration at %d", n)
				}
			}
		})
	}
}

func TestWorkBuddyBatchSchemaFailsClosed(t *testing.T) {
	for _, raw := range []string{
		`null`, `{}`, `[]`, `[`, `[{"type":"web_search"}]`,
		`[{"type":"function","name":"x","parameters":null}]`,
		`[{"type":"function","name":"x","parameters":{"type":"array"}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object"},"strict":true}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object"},"strict":null}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object"},"unknown":true}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object"},"name":"y"}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","type":"object"}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","properties":{"a":{"anyOf":[{"type":"string"},{"$ref":"#/x"}]}}}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","properties":{"a":{"type":"array","items":{"\u0024ref":"#/x"}}}}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","additionalProperties":{"$defs":{}}}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","$schema":"unknown"}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","oneOf":[{},{}]}}]`,
		`[{"type":"function","name":"x","parameters":{"type":"object","anyOf":[]}}]`,
		`[{"type":"function","name":"workbuddy_batch","parameters":{"type":"object"}}]`,
		`[{"type":"function","name":"bad\nname","parameters":{"type":"object"}}]`,
		"[" + wbSchemaFixture + "," + wbSchemaFixture + "]",
		"[" + wbSchemaFixture + `,{"type":"function","name":"bad","parameters":{"type":"object","$ref":"#/x"}}]`,
		"[" + strings.Repeat(" ", 512<<10) + wbSchemaFixture + "]",
	} {
		tools := ojson.Parse(raw)
		if wire, ok := WorkBuddyBatchDeclaration(tools); ok || wire != nil || WorkBuddyBatchNames(tools) != nil {
			t.Fatalf("unsupported input accepted: %.160s", raw)
		}
	}
}
