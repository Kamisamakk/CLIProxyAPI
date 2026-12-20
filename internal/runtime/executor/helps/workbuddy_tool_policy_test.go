package helps

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const (
	wbPlainFn = `{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}`
	wbFlatFn  = `{"type":"function","name":"lookup","parameters":{"type":"object"},"strict":false}`
)

func TestWorkBuddyPlainChatTools(t *testing.T) {
	raw := []byte(`{"messages":[{"role":"user","content":"defer_loading and namespace are just words"}],"parallel_tool_calls":true,"tool_choice":"auto","tools":[` + wbPlainFn + `,{"type":"function","function":{"name":"mcp__example__search","description":"search","parameters":{"properties":{"namespace":{"type":"string"}}},"strict":true}}]}`)
	flat := ojson.Parse("[" + wbFlatFn + `,{"type":"function","name":"mcp__example__search","description":"search","strict":true,"parameters":{"properties":{"namespace":{"type":"string"}}}}]`)
	original := bytes.Clone(raw)
	if !WorkBuddyPlainChatTools(raw, flat) || !bytes.Equal(raw, original) {
		t.Fatal("ordinary mixed strict settings, optional description or schema properties rejected")
	}
	explicit := strings.Replace(wbPlainFn, `"name"`, `"strict":false,"name"`, 1)
	if !WorkBuddyPlainChatTools([]byte(`{"tools":[`+explicit+`]}`), ojson.Parse("["+wbFlatFn+"]")) {
		t.Fatal("explicit false rejected")
	}
}

func TestWorkBuddyPlainChatToolsRejectsAmbiguity(t *testing.T) {
	good := `{"tools":[` + wbPlainFn + `]}`
	flat := "[" + wbFlatFn + "]"
	check := func(raw, translated string) {
		t.Helper()
		if WorkBuddyPlainChatTools([]byte(raw), ojson.Parse(translated)) {
			t.Fatalf("unexpected eligible declarations: %s -> %s", raw, translated)
		}
	}
	for _, field := range []string{`"defer_loading":true`, `"defer_loading":false`, `"namespace":"hidden"`, `"nameSpace":"hidden"`, `"tool_search":{}`, `"future_policy":true`, `"defer\u005floading":true`} {
		check(strings.Replace(good, `"function":{`, `"function":{`+field+",", 1), flat)
		check(strings.Replace(good, `"type":"function"`, field+`,"type":"function"`, 1), flat)
		check(good, strings.Replace(flat, `"name":`, field+`,"name":`, 1))
	}
	for _, field := range []string{`"functions":[]`, `"additional_tools":[]`, `"tool_choice":"required"`, `"tool_choice":{"type":"function"}`, `"tool_search":true`, `"tools":[]`, `"parallel_tool_calls":"true"`} {
		check(strings.Replace(good, "{", "{"+field+",", 1), flat)
	}
	for _, bad := range []string{
		"", `{}`, `{"tools":null}`, `{"tools":[]}`, good + "!",
		strings.Replace(good, `"name":`, `"name":"shadow","name":`, 1),
		strings.Replace(good, `"name":`, `"description":null,"name":`, 1),
		strings.Replace(good, `"name":`, `"strict":"false","name":`, 1),
		strings.Replace(good, `"name":`, `"strict":true,"name":`, 1),
		strings.Replace(good, `"name":`, `"description":"altered","name":`, 1),
		strings.Replace(good, `"function"`, `"custom"`, 1),
		strings.Replace(good, `{"type":"object"}`, `null`, 1),
		`{"tools":[` + wbPlainFn + `,{"type":"web_search"}]}`,
	} {
		check(bad, flat)
	}
	for _, bad := range []string{"", `{}`, `null`, `[]`, "[" + wbFlatFn + "," + wbFlatFn + "]", strings.Replace(flat, "lookup", "another", 1),
		strings.Replace(flat, "false", "true", 1), strings.Replace(flat, "false", "null", 1), strings.Replace(flat, `"name":`, `"name":"shadow","name":`, 1),
		strings.Replace(flat, `{"type":"object"}`, `null`, 1),
	} {
		check(good, bad)
	}
	check(`{"tools":[`+wbPlainFn+","+wbPlainFn+`]}`, "["+wbFlatFn+","+wbFlatFn+"]")
	check(`{"tools":[`+wbPlainFn+","+strings.Replace(wbPlainFn, "lookup", "read", 1)+`]}`, "["+strings.Replace(wbFlatFn, "lookup", "read", 1)+","+wbFlatFn+"]")
}

func BenchmarkWorkBuddyPlainChatTools(b *testing.B) {
	raw := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("x", 2<<20) + `"}],"tools":[` + wbPlainFn + `]}`)
	flat := ojson.Parse("[" + wbFlatFn + "]")
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if !WorkBuddyPlainChatTools(raw, flat) {
			b.Fatal("registration rejected")
		}
	}
}
