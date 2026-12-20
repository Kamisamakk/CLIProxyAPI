package helps

import (
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const (
	wbCreated = `{"type":"response.created","response":{"id":"resp_now"},"sequence_number":0}`
	wbAddedA  = `{"type":"response.output_item.added","output_index":0,"item":{"id":"one","type":"function_call","name":"read","call_id":"ca","arguments":""}}`
	wbAddedB  = `{"type":"response.output_item.added","output_index":1,"item":{"id":"two","type":"function_call","name":"read","call_id":"cb","arguments":""}}`
	wbDeltaA  = `{"type":"response.function_call_arguments.delta","response_id":"resp_now","output_index":0,"item_id":"one","delta":"{}"}`
	wbDeltaB  = `{"type":"response.function_call_arguments.delta","item_id":"two","delta":"{\"key\":1}"}`
	wbArgsA   = `{"type":"response.function_call_arguments.done","output_index":0,"item_id":"one","arguments":"{}"}`
	wbItemA   = `{"type":"function_call","id":"one","name":"read","call_id":"ca","arguments":"{}"}`
	wbItemB   = `{"type":"function_call","id":"two","name":"read","call_id":"cb","arguments":"{\"key\":1}"}`
	wbDoneA   = `{"type":"response.output_item.done","output_index":0,"item":` + wbItemA + `}`
	wbDoneB   = `{"type":"response.output_item.done","output_index":1,"item":` + wbItemB + `}`
	wbEndA    = `{"type":"response.completed","response":{"id":"resp_now","status":"completed","output":[` + wbItemA + `]}}`
	wbEndAB   = `{"type":"response.completed","response":{"id":"resp_now","status":"completed","output":[` + wbItemA + `,` + wbItemB + `]}}`
	wbEmpty   = `{"type":"response.completed","response":{"id":"resp_now","status":"completed","output":[]}}`
)

func wbObserveOK(t *testing.T, s *WorkBuddyEvents, frames ...string) {
	t.Helper()
	for i, f := range frames {
		buf := []byte(f)
		if err := s.Observe(buf); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		clear(buf) // A caller may release or reuse its frame immediately.
	}
}

func TestWorkBuddyEventsInterleaved(t *testing.T) {
	var stream WorkBuddyEvents
	wbObserveOK(t, &stream, wbCreated, wbAddedA, wbAddedB,
		`{"type":"response.function_call_arguments.delta","sequence_number":4,"item_id":"one","delta":"{"}`,
		wbDeltaB, wbDoneB,
		`{"type":"codex.rate_limits","rate_limits":[]}`,
		`{"type":"response.function_call_arguments.delta","sequence_number":10,"output_index":0,"delta":"}"}`,
		wbArgsA, wbDoneA, wbEndAB)
}

func TestWorkBuddyEventsCompatible(t *testing.T) {
	for name, frames := range map[string][]string{
		"done_only":             {wbDoneB, wbDoneA, wbEndAB},
		"reordered_terminal":    {wbAddedA, wbAddedB, wbDoneB, wbDoneA, strings.Replace(wbEndAB, wbItemA+","+wbItemB, wbItemB+","+wbItemA, 1)},
		"terminal_only":         {wbEndAB},
		"terminal_supplements":  {wbCreated, wbAddedA, wbDeltaA, wbEndA},
		"completed_omits_items": {wbDoneA, wbEmpty},
		"terminal_omits_args":   {wbDoneA, strings.Replace(wbEndA, `,"arguments":"{}"`, "", 1)},
		"unlabelled_single":     {wbAddedA, `{"type":"response.function_call_arguments.delta","delta":"{}"}`, wbDoneA, wbEndA},
		"message":               {`{"type":"codex.rate_limits"}`, `{"type":"response.created"}`, `{"type":"response.output_text.delta","item_id":"msg","output_index":1,"delta":"ok"}`, `{"type":"response.output_item.done","output_index":1,"item":{"id":"msg","type":"message"}}`, `{"type":"response.done"}`},
		"failed":                {wbAddedA, `{"type":"response.failed","response":{"error":{"code":"previous_response_not_found"}}}`},
		"custom_tool": {`{"type":"response.output_item.added","output_index":0,"item":{"type":"custom_tool_call","name":"patch","call_id":"patch1"}}`,
			`{"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"sample"}`,
			`{"type":"response.output_item.done","output_index":0,"item":{"type":"custom_tool_call","name":"patch","call_id":"patch1","input":"sample"}}`,
			wbEmpty},
	} {
		t.Run(name, func(t *testing.T) { wbObserveOK(t, &WorkBuddyEvents{}, frames...) })
	}
}

func TestWorkBuddyEventsReject(t *testing.T) {
	for name, frames := range map[string][]string{
		"bad_json":                  {`{"type":`},
		"duplicate_create":          {wbCreated, `{"type":"response.created"}`},
		"late_create":               {wbAddedA, wbCreated},
		"duplicate_number":          {wbCreated, `{"type":"response.in_progress","sequence_number":0}`},
		"decreasing_number":         {`{"type":"response.created","sequence_number":5}`, `{"type":"response.in_progress","sequence_number":4}`},
		"wrong_response":            {wbCreated, strings.Replace(wbDeltaA, "resp_now", "resp_other", 1)},
		"wrong_terminal":            {wbCreated, strings.Replace(wbEmpty, "resp_now", "resp_other", 1)},
		"conflicting_id":            {`{"type":"response.created","response_id":"other","response":{"id":"id"}}`},
		"previous":                  {`{"type":"response.completed","response":{"id":"prev_id"}}`},
		"after_terminal":            {wbEmpty, wbAddedA},
		"repeated_index":            {wbAddedA, strings.Replace(wbAddedB, `"output_index":1`, `"output_index":0`, 1)},
		"repeated_id":               {wbAddedA, strings.Replace(wbAddedB, "two", "one", 1)},
		"repeated_call":             {wbAddedA, strings.Replace(wbAddedB, "cb", "ca", 1)},
		"negative_index":            {strings.Replace(wbAddedA, `"output_index":0`, `"output_index":-1`, 1)},
		"ambiguous_delta":           {wbAddedA, wbAddedB, `{"type":"response.function_call_arguments.delta","delta":"{}"}`},
		"crossed_delta":             {wbAddedA, wbAddedB, strings.Replace(wbDeltaA, "one", "two", 1)},
		"changed_kind":              {wbAddedA, `{"type":"response.output_text.delta","item_id":"one","delta":"other"}`},
		"changed_call":              {wbAddedA, strings.Replace(wbDoneA, "ca\"", "changed\"", 1)},
		"changed_name":              {wbAddedA, strings.Replace(wbDoneA, "read", "another", 1)},
		"conflicting_done":          {wbAddedA, wbDeltaA, strings.Replace(wbArgsA, "{}", `{\"private\":1}`, 1)},
		"conflicting_terminal_id":   {wbDoneA, strings.NewReplacer("one", "other", "ca\"", "another\"").Replace(wbEndA)},
		"duplicate_arg_keys":        {strings.Replace(wbEndA, "{}", `{\"x\":1,\"x\":2}`, 1)},
		"conflicting_item":          {wbAddedA, wbDeltaA, strings.Replace(wbDoneA, "{}", `{\"private\":1}`, 1)},
		"conflicting_terminal":      {wbDoneA, strings.Replace(wbEndA, "{}", `{\"private\":1}`, 1)},
		"conflicting_name_terminal": {wbDoneA, strings.Replace(wbEndA, "read", "another", 1)},
		"duplicate_terminal_item":   {wbDoneA, strings.Replace(wbEndAB, wbItemB, wbItemA, 1)},
		"duplicate_done":            {wbDoneA, wbDoneA},
		"duplicate_arg_done":        {wbArgsA, wbArgsA},
		"late_fragment":             {wbDoneA, wbDeltaA},
		"late_arg_delta":            {wbArgsA, wbDeltaA},
		"missing_done":              {wbAddedA, wbEmpty},
		"unconfirmed_delta":         {wbAddedA, wbDeltaA, wbEmpty},
		"unconfirmed_args":          {wbAddedA, wbArgsA, wbEmpty},
		"missing_tool":              {wbDoneA, wbDoneB, wbEndA},
		"missing_id":                {strings.Replace(wbEndA, `"call_id":"ca",`, "", 1)},
		"missing_name":              {strings.Replace(wbEndA, `"name":"read",`, "", 1)},
		"missing_args":              {strings.Replace(wbEndA, `,"arguments":"{}"`, "", 1)},
		"bad_args":                  {strings.Replace(wbEndA, "{}", "[]", 1)},
		"incomplete":                {wbDoneA, `{"type":"response.incomplete","response":{"status":"incomplete"}}`},
	} {
		t.Run(name, func(t *testing.T) {
			stream := WorkBuddyEvents{PreviousResponseID: "prev_id"}
			wbObserveOK(t, &stream, frames[:len(frames)-1]...)
			err := stream.Observe([]byte(frames[len(frames)-1]))
			if err == nil || strings.Contains(err.Error(), "private") {
				t.Fatal("rejection missing or discloses input")
			}
			if stream.Observe([]byte(wbEmpty)) == nil {
				t.Fatal("recovered after invalid frame")
			}
		})
	}
}

func BenchmarkWorkBuddyEvents(b *testing.B) {
	d := ojson.NewDocString(`{"type":"response.output_text.delta","output_index":0,"item_id":"msg"}`)
	if d.Set("delta", strings.Repeat("a", 256)) != nil {
		b.Fatal("fixture")
	}
	data := d.Bytes()
	b.ReportAllocs()
	for b.Loop() {
		var stream WorkBuddyEvents
		for i := 0; i < 500; i++ {
			if err := stream.Observe(data); err != nil {
				b.Fatal(err)
			}
		}
	}
}
