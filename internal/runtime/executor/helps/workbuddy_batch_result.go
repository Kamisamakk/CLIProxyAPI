package helps

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

// WorkBuddyBatchResult validates a completed, reconciled upstream event before
// exposing any Chat tool calls. It only projects data. The client still owns
// approval, execution and the return of each individual tool result.
func WorkBuddyBatchResult(terminal []byte, allowed map[string]bool) (projected []byte, frames [][]byte, outerID string, ok bool) {
	if !utf8.Valid(terminal) || !ojson.ValidBytes(terminal) {
		return nil, nil, "", false
	}
	event := util.ParseGJSONBytesNoCopy(terminal)
	resp := event.Get("response")
	out := resp.Get("output")
	if event.Get("type").Str != "response.completed" || !wbDeltaID(resp.Get("id").Str) ||
		!wbDeltaCompleted(resp) || !out.IsArray() || !wbBatchUnique(event, 0) ||
		event.Get("error").Type != ojson.Null || resp.Get("error").Type != ojson.Null ||
		resp.Get("incomplete_details").Type != ojson.Null {
		return nil, nil, "", false
	}
	items := out.Array()
	at := -1
	text := false
	for i, item := range items {
		if _, valid := wbDeltaProjection(item); !valid {
			return nil, nil, "", false
		}
		switch item.Get("type").Str {
		case "message":
			text = true
		case "reasoning":
		case "function_call":
			if at != -1 || item.Get("name").Str != wbBatchName {
				return nil, nil, "", false
			}
			at = i
		default:
			return nil, nil, "", false
		}
	}
	if at < 0 {
		if !text {
			return nil, nil, "", false
		}
		return terminal, nil, "", true
	}

	batch := items[at]
	calls := wbBatchCalls(batch.Get("arguments").Str, allowed)
	if len(calls) == 0 || len(items)+len(calls)-1 > 512 {
		return nil, nil, "", false
	}
	outerID = strings.Clone(batch.Get("call_id").Str)
	output := make([][]byte, 0, len(items)+len(calls)-1)
	frames = make([][]byte, 0, len(calls))
	for i, item := range items {
		if i != at {
			output = append(output, []byte(item.Raw))
			continue
		}
		for n, call := range calls {
			// Keep IDs independent of tool names and user-supplied argument values.
			sum := sha256.Sum256([]byte("workbuddy-batch\x00" + outerID + "\x00" + strconv.Itoa(n)))
			suffix := hex.EncodeToString(sum[:16])
			fn := ojson.NewDocString(`{"type":"function_call","status":"completed"}`)
			if fn.Set("id", "fc_wb_"+suffix) != nil || fn.Set("call_id", "call_wb_"+suffix) != nil ||
				fn.Set("name", call.Get("name").Str) != nil || fn.Set("arguments", call.Get("arguments").Raw) != nil {
				return nil, nil, "", false
			}
			raw := fn.Bytes()
			frame := ojson.NewDocString(`{"type":"response.output_item.done"}`)
			if frame.Set("output_index", len(output)) != nil || frame.SetRawBytes("item", raw) != nil {
				return nil, nil, "", false
			}
			output = append(output, raw)
			frames = append(frames, frame.Bytes())
		}
	}
	doc := ojson.NewDoc(terminal)
	if doc.SetRawBytes("response.output", common.JoinRawArray(output)) != nil {
		return nil, nil, "", false
	}
	return doc.Bytes(), frames, outerID, true
}

// Reject duplicate keys at every level, including inside argument arrays.
// Escaped keys are compared by decoded value. Bound recursive descent.
func wbBatchUnique(v ojson.Result, depth int) bool {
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
	v.ForEach(func(key, child ojson.Result) bool {
		if keys != nil {
			if keys[key.Str] {
				valid = false
				return false
			}
			keys[key.Str] = true
		}
		valid = wbBatchUnique(child, depth+1)
		return valid
	})
	return valid
}

func wbBatchCalls(raw string, allowed map[string]bool) []ojson.Result {
	if len(allowed) == 0 || !utf8.ValidString(raw) || !ojson.Valid(raw) {
		return nil
	}
	root := ojson.Parse(raw)
	calls := root.Get("calls")
	if !wbDeltaObject(root, "calls") || !calls.IsArray() {
		return nil
	}
	var validated []ojson.Result
	seen := make(map[[sha256.Size]byte]bool)
	valid := true
	calls.ForEach(func(_, call ojson.Result) bool {
		name := call.Get("name").Str
		args := call.Get("arguments")
		if len(validated) >= 16 || !wbDeltaObject(call, "name", "arguments") ||
			!wbBatchFunctionName(name) || !allowed[name] || !args.IsObject() || !wbBatchUnique(args, 0) {
			valid = false
			return false
		}
		// Compare decoded keys and values independent of object order. The wire
		// argument string itself is taken from the original, never re-encoded.
		var value map[string]any
		decoder := json.NewDecoder(strings.NewReader(args.Raw))
		decoder.UseNumber()
		if decoder.Decode(&value) != nil {
			valid = false
			return false
		}
		canonical, err := json.Marshal(value)
		if err != nil {
			valid = false
			return false
		}
		id := sha256.Sum256(append([]byte(name+"\x00"), canonical...))
		if seen[id] {
			valid = false
			return false
		}
		seen[id] = true
		validated = append(validated, call)
		return true
	})
	if !valid {
		return nil
	}
	return validated
}
