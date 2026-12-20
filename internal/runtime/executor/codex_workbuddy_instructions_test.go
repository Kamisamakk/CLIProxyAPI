package executor

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

func TestWorkBuddyShortInstructions(t *testing.T) {
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "")
	chat := []byte(`{"messages":[{"role":"system","content":"A \\ test\n你好"},{"role":"user","content":"U"}]}`)
	body := []byte(`{"model":"gpt-6.3-astra","instructions":"","tools":[{"type":"function","name":"lookup","parameters":{}}],"input":[{"type":"message","role":"developer","content":[{"type":"input_text","text":"A \\ test\n你好"}]},{"type":"message","role":"user","content":"U"}],"reasoning":{"effort":"max"},"parallel_tool_calls":true}`)
	original := bytes.Clone(body)
	doc := ojson.NewDoc(body)
	out := wbShortInstructions(doc, chat)
	if out == doc || out.Get("instructions").Str != ojson.GetBytes(chat, "messages.0.content").Str || out.Get("input.#").Int() != 1 || out.Get("input.0.role").Str != "user" || !bytes.Equal(body, original) {
		t.Fatal("system extraction mismatch")
	}
	for _, key := range []string{"reasoning", "parallel_tool_calls", "tools"} {
		if out.Get(key).Raw != doc.Get(key).Raw {
			t.Fatal("unrelated request option changed")
		}
	}
	if b, ok := wbToolFrame(out.Bytes(), false, false); ok || !bytes.Equal(b, out.Bytes()) {
		t.Fatal("small tools moved")
	}
	for _, bad := range []string{
		strings.Replace(string(chat), "system", "user", 1),
		strings.Replace(string(chat), `"role":"user"`, `"role":"developer"`, 1),
		strings.Replace(string(chat), `"role":"user"`, `"role":"system"`, 1),
		strings.Replace(string(chat), `"role":"system"`, `"role":"system","name":"app"`, 1),
		strings.Replace(string(chat), "你好", "different", 1),
		strings.Replace(string(chat), `"messages":`, `"instructions":"demo","messages":`, 1),
	} {
		if wbShortInstructions(doc, []byte(bad)) != doc {
			t.Fatal("unsafe system relocation")
		}
	}
	for _, alt := range []string{
		strings.Replace(string(body), "lookup", strings.Repeat("b", wbInlineMin), 1),
		strings.Replace(string(body), `"instructions":""`, `"instructions":"custom"`, 1),
		strings.Replace(string(body), "developer", "user", 1),
		strings.Replace(string(body), `"function"`, `"custom"`, 1),
	} {
		d := ojson.NewDocString(alt)
		if wbShortInstructions(d, chat) != d {
			t.Fatal("ineligible payload changed")
		}
	}
	t.Setenv("CLIPROXY_WORKBUDDY_TOOLS", "repeat")
	if wbShortInstructions(doc, chat) != doc {
		t.Fatal("failed to honor repeat policy")
	}
}
