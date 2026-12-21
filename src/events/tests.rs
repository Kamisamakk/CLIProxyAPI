use super::{BATCH, Events, ID, INVALID, ORDER, TOOL, WRAPPER, parse};
use crate::protocol::{BATCH_LIMIT, MAX_ARGUMENT_BYTES, MAX_CALL_ID_BYTES};
use serde_json::{Value, json};
use std::collections::HashSet;

#[test]
fn strict_byte_parser_rejects_invalid_utf8_duplicate_keys_and_trailing_input() {
    for invalid in [
        &b"{\"a\":\"\xff\"}"[..],
        br#"{"a":{"id":1,"\u0069d":2}}"#,
        br#"{}[]"#,
    ] {
        assert!(super::parse_bytes(invalid).is_err());
    }
    let text = r#"{"a":["中文","\u4f60\u597d",null,12,{"y":1,"x":true}]}"#;
    assert_eq!(
        super::parse_bytes(text.as_bytes()).unwrap().to_string(),
        super::parse(text).unwrap().to_string()
    );
}

fn stream(batch: bool) -> Events {
    Events::new(
        "test-model",
        batch,
        HashSet::from(["lookup".to_owned()]),
        None,
    )
}

// Exercise the real downstream projection as well as upstream decoding.
#[derive(Debug)]
struct Projected {
    chunks: Vec<Value>,
    done: Option<super::Completed>,
}
fn consume(events: &mut Events, event: Value) -> Projected {
    let step = events
        .push(&event.to_string())
        .expect("valid response event");
    let presenter = crate::api::render::Presenter::new("test-model");
    let mut chunks: Vec<_> = step.chunks.iter().map(|v| presenter.delta(v)).collect();
    if let Some(end) = step.done.as_ref() {
        chunks.push(presenter.final_chunk(&end.assistant, end.usage.as_ref()));
    }
    Projected {
        chunks,
        done: step.done,
    }
}
fn end(output: Value) -> Value {
    json!({"type":"response.completed","response":{"id":"resp_a","status":"completed","service_tier":"default","output":output,
        "usage":{"input_tokens":90,"input_tokens_details":{"cached_tokens":20},"output_tokens":13,
                 "output_tokens_details":{"reasoning_tokens":7},"total_tokens":103}}})
}
fn normal(id: &str, args: &str) -> Value {
    json!({"type":"function_call","call_id":id,"id":format!("fc_{id}"),"name":"lookup","arguments":args,"status":"completed"})
}
fn batch(args: &str) -> Value {
    json!({"type":"function_call","call_id":"call_external","id":"fc_ext","name":WRAPPER,"arguments":args,"status":"completed"})
}

#[test]
fn timing_is_optional_numeric_and_scoped_to_this_response() {
    let mut e = stream(false);
    let metrics = json!({"type":"responsesapi.websocket_timing","timing_metrics":{
        "num_engine_calls":2,"server_timing_total_ms":101.5,"turn_id":"do-not-log",
        "not_a_known_field_ms":19,"pre_inference_ms":"secret","client_tool_pause_total_ms":-1}});
    assert!(consume(&mut e, metrics.clone()).chunks.is_empty());
    assert_eq!(e.timing_frames, 0);
    consume(
        &mut e,
        json!({"type":"response.created","response":{"id":"resp_a"}}),
    );
    let mut stale = metrics.clone();
    stale["response_id"] = json!("resp_old");
    consume(&mut e, stale);
    assert_eq!(e.timing_frames, 0);
    assert!(consume(&mut e, metrics).chunks.is_empty());
    assert_eq!(e.timing_frames, 1);
    assert_eq!(
        e.timing,
        json!({"num_engine_calls":2,"server_timing_total_ms":101.5})
    );
    let step = consume(&mut e, end(json!([normal("call_a", "{}")])));
    assert!(step.done.is_some());
    assert!(!format!("{:?}", step.chunks).contains("timing"));
}
#[test]
fn metadata_does_not_start_a_response_or_reassign_routing() {
    let mut e = stream(false);
    let state = |s: &str| json!({"type":"response.metadata","headers":{"X-Codex-Turn-State":[s]}});
    consume(&mut e, state("first"));
    consume(
        &mut e,
        json!({"type":"response.created","response":{"id":"resp_a"}}),
    );
    consume(&mut e, state("replacement"));
    assert_eq!(e.turn_state.as_deref(), Some("first"));
    let s = consume(&mut e, end(json!([normal("call_a", "{}")])));
    assert!(!format!("{s:?}").contains("first"));
    let mut reused = Events::new("m", false, HashSet::new(), Some("resp_a"));
    consume(&mut reused, state("too-early"));
    assert!(reused.turn_state.is_none());
    consume(
        &mut reused,
        json!({"type":"response.created","response":{"id":"resp_b"}}),
    );
    let mut old = state("stale");
    old["response_id"] = json!("resp_a");
    assert_eq!(reused.push(&old.to_string()).unwrap_err(), ID);
}
#[test]
fn text_and_reasoning_are_separate_and_not_duplicated() {
    let mut e = stream(false);
    consume(
        &mut e,
        json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_a","service_tier":"auto"}}),
    );
    consume(
        &mut e,
        json!({"type":"codex.rate_limits","sequence_number":0}),
    );
    let first = consume(
        &mut e,
        json!({"type":"response.reasoning_summary_text.delta","sequence_number":4,"output_index":0,"item_id":"rs","delta":"brief"}),
    );
    assert_eq!(
        first.chunks[0]["choices"][0]["delta"]["reasoning_content"],
        "brief"
    );
    let answer = consume(
        &mut e,
        json!({"type":"response.output_text.delta","output_index":1,"item_id":"msg","delta":"Yes"}),
    );
    assert_eq!(answer.chunks[0]["choices"][0]["delta"]["content"], "Yes");
    let item = json!({"type":"message","id":"msg","role":"assistant","content":[{"type":"output_text","text":"Yes!"}]});
    let suffix = consume(
        &mut e,
        json!({"type":"response.output_item.done","item":item,"output_index":1}),
    );
    assert_eq!(suffix.chunks[0]["choices"][0]["delta"]["content"], "!");
    let final_step = consume(&mut e, end(json!([{"type":"reasoning","id":"rs"},item])));
    assert_eq!(final_step.chunks.len(), 1);
    let finish = &final_step.chunks[0];
    assert_eq!(finish["choices"][0]["finish_reason"], "stop");
    assert_eq!(finish["service_tier"], "default");
    assert_eq!(finish["usage"]["prompt_tokens"], 90);
    assert_eq!(
        finish["usage"]["prompt_tokens_details"]["cached_tokens"],
        20
    );
    assert_eq!(
        finish["usage"]["completion_tokens_details"]["reasoning_tokens"],
        7
    );
    let c = final_step.done.unwrap();
    assert_eq!(c.response_id, "resp_a");
    assert_eq!(c.assistant, json!({"role":"assistant","content":"Yes!"}));
    assert_eq!(c.outer_id, None);
    assert!(e.push(r#"{"type":"response.created"}"#).is_err());
}

#[test]
fn done_only_parts_and_terminal_summary_use_the_visible_fields_once() {
    let mut e = stream(false);
    let summary = consume(
        &mut e,
        json!({"type":"response.reasoning_summary_text.done","summary_index":0,"output_index":0,"text":"notice"}),
    );
    let text = consume(
        &mut e,
        json!({"type":"response.output_text.done","content_index":0,"output_index":1,"text":"answer"}),
    );
    assert_eq!(
        summary.chunks[0]["choices"][0]["delta"]["reasoning_content"],
        "notice"
    );
    assert_eq!(text.chunks[0]["choices"][0]["delta"]["content"], "answer");
    let s = consume(
        &mut e,
        end(json!([
            {"type":"reasoning","encrypted_content":"opaque","summary":[{"type":"summary_text","text":"notice"},{"type":"summary_text","text":"extra"}]},
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}
        ])),
    );
    assert_eq!(s.chunks.len(), 2);
    assert_eq!(
        s.chunks[0]["choices"][0]["delta"]["reasoning_content"],
        "extra"
    );
    assert!(!json!(s.chunks).to_string().contains("opaque"));
    assert_eq!(s.done.unwrap().assistant["content"], "answer");
}

#[test]
fn commentary_is_not_visible_assistant_history() {
    let mut e = stream(true);
    let step = consume(
        &mut e,
        end(json!([
            {"id":"msg_0","type":"message","phase":"commentary","role":"assistant","content":[{"type":"output_text","text":"status"}]},
            {"id":"msg_1","type":"message","phase":"final_answer","role":"assistant","content":[{"type":"output_text","text":"answer"}]}
        ])),
    );
    assert_eq!(
        step.chunks[0]["choices"][0]["delta"]["reasoning_content"],
        "status"
    );
    assert_eq!(step.done.unwrap().assistant["content"], "answer");
}

#[test]
fn plain_duplicate_actions_with_distinct_ids_are_rejected_before_delivery() {
    let mut e = stream(false);
    let a = normal("a", r#"{"a":1,"b":{"x":"v","y":2}}"#);
    let b = normal("b", r#" { "b": {"y": 2, "x":"\u0076"}, "a":1 } "#);
    for (i, item) in [&a, &b].into_iter().enumerate() {
        let step = consume(
            &mut e,
            json!({"type":"response.output_item.done","output_index":i,"item":item}),
        );
        assert!(step.chunks.is_empty() && step.done.is_none());
    }
    assert_eq!(e.push(&end(json!([a, b])).to_string()).unwrap_err(), TOOL);
    assert!(e.push(&end(json!([])).to_string()).is_err());
}

#[test]
fn concurrent_tools_commit_once_in_response_order() {
    let mut e = stream(false);
    let a = normal("a", r#"{"x":1}"#);
    let b = normal("b", r#"{"x":2}"#);
    for (i, item) in [a.clone(), b.clone()].into_iter().enumerate() {
        let mut announced = item;
        announced["arguments"] = json!("");
        let s = consume(
            &mut e,
            json!({"type":"response.output_item.added","item":announced,"output_index":i}),
        );
        assert!(s.chunks.is_empty());
    }
    for (i, item) in [(1, &b), (0, &a)] {
        let s = consume(
            &mut e,
            json!({"type":"response.function_call_arguments.delta","item_id":item["id"],"delta":item["arguments"]}),
        );
        assert!(s.chunks.is_empty());
        let s = consume(
            &mut e,
            json!({"type":"response.output_item.done","output_index":i,"item":item}),
        );
        assert!(s.chunks.is_empty());
    }
    let s = consume(&mut e, end(json!([a, b])));
    assert_eq!(s.chunks.len(), 1);
    let choice = &s.chunks[0]["choices"][0];
    assert_eq!(choice["finish_reason"], "tool_calls");
    let calls = &choice["delta"]["tool_calls"];
    assert_eq!(calls[0]["id"], "a");
    assert_eq!(calls[1]["id"], "b");
    assert_eq!(calls[1]["index"], 1);
    let assistant = s.done.unwrap().assistant;
    assert_eq!(assistant["content"], Value::Null);
    assert_eq!(assistant["tool_calls"][0]["function"], calls[0]["function"]);
    assert!(assistant["tool_calls"][0].get("index").is_none());
}

#[test]
fn batch_expands_allowed_unique_calls_with_stable_ids() {
    let input =
        r#"{"calls":[{"name":"lookup","arguments":{"a":1}},{"name":"lookup","arguments":{}}]}"#;
    let terminal = end(json!([batch(input)]));
    let step = consume(&mut stream(true), terminal.clone());
    let done = step.done.unwrap();
    assert_eq!(done.outer_id.as_deref(), Some("call_external"));
    assert_eq!(step.chunks.len(), 1);
    assert!(!step.chunks[0].to_string().contains("call_external"));
    assert!(!step.chunks[0].to_string().contains(WRAPPER));
    let calls = &done.assistant["tool_calls"];
    assert_eq!(calls.as_array().unwrap().len(), 2);
    assert_ne!(calls[0]["id"], calls[1]["id"]);
    assert_eq!(calls[0]["function"]["arguments"], r#"{"a":1}"#);
    assert_eq!(calls[1]["function"]["arguments"], "{}");
    assert_eq!(
        done.assistant,
        consume(&mut stream(true), terminal).done.unwrap().assistant
    );
}

#[test]
fn nested_batch_keys_are_order_independent_but_arrays_are_ordered() {
    let mut e = stream(true);
    let wrapper = batch(
        r#"{"calls":[{"name":"lookup","arguments":{"x":{"a":1,"b":2},"y":[1,2]}},{"name":"lookup","arguments":{"y":[1,2],"x":{"b":2,"a":1}}}]}"#,
    );
    assert_eq!(
        e.push(&end(json!([wrapper])).to_string()).unwrap_err(),
        BATCH
    );
    let wrapper = batch(
        r#"{"calls":[{"name":"lookup","arguments":{"x":[1,2]}},{"name":"lookup","arguments":{"x":[2,1]}}]}"#,
    );
    let step = consume(&mut stream(true), end(json!([wrapper])));
    let done = step.done.unwrap();
    assert_eq!(
        done.assistant["tool_calls"][1]["function"]["arguments"],
        r#"{"x":[2,1]}"#
    );
}

#[test]
fn reject_calls_too_large_to_replay_before_delivery() {
    let mut e = stream(false);
    let long_id = "a".repeat(MAX_CALL_ID_BYTES + 1);
    assert_eq!(
        e.push(&end(json!([normal(&long_id, "{}")])).to_string())
            .unwrap_err(),
        TOOL
    );
    let mut e = stream(false);
    let large = "x".repeat(MAX_ARGUMENT_BYTES + 1);
    let frame =
        json!({"type":"response.function_call_arguments.delta","item_id":"fc_a","delta": large});
    assert_eq!(e.push(&frame.to_string()).unwrap_err(), TOOL);
    let mut e = stream(true);
    let args = json!({"calls":[{"name":"lookup","arguments":{"text": large}}]});
    let terminal = end(json!([batch(&args.to_string())]));
    assert_eq!(e.push(&terminal.to_string()).unwrap_err(), BATCH);
}

fn compact_item(input: &str) -> Value {
    json!({"type":"custom_tool_call","id":"ctc_a","name":"wb_calls","call_id":"outer",
        "namespace":"functions","input":input,"status":"completed"})
}

#[test]
fn compact_stream_is_atomic_and_uses_stable_projection_ids() {
    let mut e = stream(true).compact(true);
    let raw = r#"[["lookup",{"key":"A"}],["lookup",{"key":"B"}]]"#;
    let mut start = compact_item("");
    start["status"] = json!("in_progress");
    let mut chunks = Vec::new();
    for frame in [
        json!({"type":"response.output_item.added","output_index":0,"item":start}),
        json!({"type":"response.custom_tool_call_input.delta","output_index":0,"item_id":"ctc_a","delta":&raw[..20]}),
        json!({"type":"response.custom_tool_call_input.delta","call_id":"outer","delta":&raw[20..]}),
        json!({"type":"response.custom_tool_call_input.done","item_id":"ctc_a","input":raw}),
        json!({"type":"response.output_item.done","output_index":0,"item":compact_item(raw)}),
    ] {
        let step = consume(&mut e, frame);
        assert!(step.done.is_none());
        chunks.extend(step.chunks);
    }
    assert!(chunks.is_empty());
    let step = consume(&mut e, end(json!([compact_item(raw)])));
    assert_eq!(step.chunks.len(), 1);
    assert_eq!(step.chunks[0]["choices"][0]["finish_reason"], "tool_calls");
    let done = step.done.unwrap();
    assert_eq!(done.outer_id.as_deref(), Some("outer"));
    let calls = &done.assistant["tool_calls"];
    assert_eq!(calls[0]["function"]["arguments"], r#"{"key":"A"}"#);
    assert_eq!(calls[1]["function"]["arguments"], r#"{"key":"B"}"#);
    assert_ne!(calls[0]["id"], calls[1]["id"]);
    let mut legacy = batch(
        r#"{"calls":[{"name":"lookup","arguments":{"key":"A"}},{"name":"lookup","arguments":{"key":"B"}}]}"#,
    );
    legacy["call_id"] = json!("outer");
    let regular = consume(&mut stream(true), end(json!([legacy])))
        .done
        .unwrap();
    assert_eq!(done.assistant, regular.assistant);
    assert!(e.push(&end(json!([])).to_string()).is_err());
}

#[test]
fn compact_only_allows_a_single_custom_json_batch() {
    let raw = r#"[["lookup",{}]]"#;
    for namespace in [None, Some(Value::Null), Some(json!("functions"))] {
        let mut item = compact_item(raw);
        if let Some(ns) = namespace {
            item["namespace"] = ns;
        } else {
            item.as_object_mut().unwrap().remove("namespace");
        }
        let done = consume(&mut stream(false).compact(true), end(json!([item])))
            .done
            .unwrap();
        assert_eq!(
            done.assistant["tool_calls"][0]["function"]["name"],
            "lookup"
        );
    }
    let item = compact_item(raw);
    for enabled in [false, true] {
        let mut e = stream(enabled).compact(false);
        assert!(e.push(&end(json!([item])).to_string()).is_err());
        let mut e = stream(enabled).compact(true);
        assert!(
            e.push(&end(json!([normal("a", "{}")])).to_string())
                .is_err()
        );
    }
    for (field, v) in [
        ("namespace", json!("unknown")),
        ("name", json!("exec")),
        ("arguments", json!("{}")),
        ("namespace", json!("")),
    ] {
        let mut bad = item.clone();
        bad[field] = v;
        assert!(
            stream(true)
                .compact(true)
                .push(&end(json!([bad])).to_string())
                .is_err()
        );
    }
    let mut other = item.clone();
    other["call_id"] = json!("second");
    other["id"] = json!("ctc_b");
    assert!(
        stream(true)
            .compact(true)
            .push(&end(json!([item, other])).to_string())
            .is_err()
    );
}

#[test]
fn compact_rejects_executable_or_ambiguous_input_without_tool_release() {
    let too_many = Value::Array(vec![json!(["lookup", {}]); BATCH_LIMIT + 1]).to_string();
    for bad in [
        "tools.lookup({})",
        "return []",
        r#"[["lookup",{}]]; text("x")"#,
        r#"{"calls":[{"name":"lookup","arguments":{}}]}"#,
        r#"[["lookup"]]"#,
        r#"[["lookup",{},null]]"#,
        r#"[["lookup","{}"]]"#,
        r#"[["lookup",[]]]"#,
        r#"[["unknown",{}]]"#,
        r#"[["lookup",{"a":1,"\u0061":2}]]"#,
        r#"[["lookup",{"a":1,"b":2}],["lookup",{"b":2,"a":1}]]"#,
        "[]",
        &too_many,
    ] {
        let mut e = stream(true).compact(true);
        let s = consume(
            &mut e,
            json!({"type":"response.output_item.done","item":compact_item(bad)}),
        );
        assert!(s.chunks.is_empty());
        assert!(
            e.push(&end(json!([compact_item(bad)])).to_string())
                .is_err()
        );
        assert!(e.push(&end(json!([])).to_string()).is_err());
    }
}

#[test]
fn compact_deltas_must_match_the_confirmed_outer_call() {
    let raw = r#"[["lookup",{}]]"#;
    for bad in [
        json!({"type":"response.custom_tool_call_input.delta","output_index":0,"item_id":"ctc_b","delta":raw}),
        json!({"type":"response.custom_tool_call_input.done","output_index":0,"call_id":"other","input":raw}),
        json!({"type":"response.custom_tool_call_input.done","output_index":0,"input":"[]"}),
        json!({"type":"response.custom_tool_call_input.delta","output_index":0,"namespace":"other","delta":"x"}),
        json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":raw}),
        end(json!([compact_item("[]")])),
    ] {
        let mut e = stream(true).compact(true);
        consume(
            &mut e,
            json!({"type":"response.output_item.added","output_index":0,"item":compact_item("")}),
        );
        consume(
            &mut e,
            json!({"type":"response.custom_tool_call_input.delta","output_index":0,"delta":raw}),
        );
        assert!(e.push(&bad.to_string()).is_err());
    }
    let mut e = stream(true).compact(true);
    consume(
        &mut e,
        json!({"type":"response.output_item.done","output_index":0,"item":compact_item(raw)}),
    );
    assert!(
        e.push(r#"{"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"x"}"#)
            .is_err()
    );
}

#[test]
fn illegal_batch_is_rejected_atomically() {
    for forbidden in [
        r#"{"name":"forbidden","arguments":{}}"#,
        r#"{"name":"lookup","arguments":"not an object"}"#,
        r#"{"name":"lookup","arguments":{"a":1,"\u0061":2}}"#,
        r#"{"name":"lookup","arguments":{"x":1}}"#,
        r#"{"name":"lookup","arguments":{},"extra":true}"#,
    ] {
        let mut e = stream(true);
        let args =
            format!(r#"{{"calls":[{{"name":"lookup","arguments":{{"x":1}}}},{forbidden}]}}"#);
        let item = batch(&args);
        let step = consume(
            &mut e,
            json!({"type":"response.output_item.done","output_index":0,"item":item}),
        );
        assert!(step.chunks.is_empty());
        let err = e.push(&end(json!([item])).to_string()).unwrap_err();
        assert!(!err.contains("forbidden"));
        assert!(e.push(&end(json!([])).to_string()).is_err());
    }
}

#[test]
fn previous_response_is_replayable_only_before_output() {
    let missing = r#"{"type":"error","error":{"code":"previous_response_not_found"}}"#;
    assert_eq!(
        stream(false).push(missing).unwrap_err(),
        "previous_response_not_found"
    );
    let mut e = stream(false);
    consume(
        &mut e,
        json!({"type":"response.output_text.delta","delta":"some output"}),
    );
    assert_ne!(e.push(missing).unwrap_err(), "previous_response_not_found");
    let mut e = stream(true);
    consume(
        &mut e,
        json!({"type":"response.output_item.added","item":{"type":"function_call","call_id":"a","name":WRAPPER}}),
    );
    assert_ne!(e.push(missing).unwrap_err(), "previous_response_not_found");
}

#[test]
fn invalid_turns_cannot_commit() {
    for bad in [
        json!({"type":"response.output_text.delta","response_id":"resp_b","delta":"x"}),
        json!({"type":"response.in_progress","sequence_number":3}),
        json!({"type":"response.created"}),
        json!({"type":"response.incomplete","response":{"status":"incomplete"}}),
        end(json!([normal("a", "{}"), normal("a", "{}")])),
        end(json!([normal("a", "{")])),
        end(json!([normal("a", "[]")])),
        end(json!([{"type":"function_call","name":"lookup","call_id":"a"}])),
    ] {
        let mut e = stream(false);
        consume(
            &mut e,
            json!({"type":"response.created","sequence_number":3,"response":{"id":"resp_a"}}),
        );
        assert!(e.push(&bad.to_string()).is_err());
    }
    assert!(
        Events::new("test-model", false, HashSet::new(), Some("resp_old"))
            .push(r#"{"type":"response.created","response":{"id":"resp_old"}}"#)
            .is_err()
    );
    assert!(
        stream(false)
            .push(r#"{"type":"response.created","type":"response.created"}"#)
            .is_err()
    );
    let mut e = stream(false);
    consume(
        &mut e,
        json!({"type":"response.function_call_arguments.delta","item_id":"fc_a","delta":"{}"}),
    );
    assert!(
        e.push(&end(json!([normal("a", r#"{"changed":true}"#)])).to_string())
            .is_err()
    );
}

#[test]
fn reused_socket_rejects_unbound_late_text_before_delivery() {
    let mut e = Events::new("test-model", false, HashSet::new(), Some("last"));
    assert!(
        e.push(r#"{"type":"codex.rate_limits"}"#)
            .unwrap()
            .chunks
            .is_empty()
    );
    assert_eq!(
        e.push(r#"{"type":"response.output_text.delta","delta":"late"}"#)
            .unwrap_err(),
        ID
    );
}

#[test]
fn strict_parse_and_parsed_entrypoint_share_parent_and_sequence_guards() {
    let parent = "parent-response";
    let mut e = stream(false).expected_parent(Some(parent));
    let created = parse(r#"{"type":"response.created","response":{"id":"resp_a","previous_response_id":"parent-response"},"sequence_number":1}"#).unwrap();
    assert!(e.push_value(&created).unwrap().chunks.is_empty());
    let stale = r#"{"type":"response.output_text.delta","delta":"must not escape","response":{"previous_response\u005fid":"stale"}}"#;
    assert_eq!(e.push(stale).unwrap_err(), "wrong_parent");
    assert_eq!(
        e.push_value(&end(json!([normal("a", "{}")]))).unwrap_err(),
        ORDER
    );

    let mut e = stream(false).expected_parent(Some(parent));
    e.push_value(&created).unwrap();
    assert_eq!(e.push_value(&created).unwrap_err(), ORDER);

    let mut e = stream(false).expected_parent(Some(parent));
    e.push_value(&created).unwrap();
    let mut bad = end(json!([normal("a", "{}")]));
    bad["response"]["previous_response_id"] = json!("wrong");
    assert_eq!(e.push_value(&bad).unwrap_err(), "wrong_parent");
}

#[test]
fn parsing_errors_poison_the_turn_before_delivery() {
    let mut e = stream(false).expected_parent(Some("prior"));
    let duplicate = r#"{"type":"response.created","response":{"previous_response_id":"prior","previous_response\u005fid":"prior"}}"#;
    assert_eq!(e.push(duplicate).unwrap_err(), INVALID);
    assert_eq!(
        e.push_value(&end(json!([normal("a", "{}")]))).unwrap_err(),
        ORDER
    );

    for bad in [json!(17), json!("other")] {
        let mut e = stream(false).expected_parent(Some("prior"));
        let error = json!({"type":"response.failed","response":{"previous_response_id":bad,"error":{"code":"previous_response_not_found"}}});
        assert_eq!(e.push_value(&error).unwrap_err(), "wrong_parent");
    }
}

#[test]
fn absent_parent_echo_and_full_rebuild_do_not_bypass_identity_checks() {
    for parent in [None, Some("prior")] {
        let mut e = Events::new("m", false, HashSet::from(["lookup".into()]), Some("prior"))
            .expected_parent(parent);
        let created = json!({"type":"response.created","response":{"id":"resp_a"}});
        e.push_value(&created).unwrap();
        assert!(
            e.push_value(&end(json!([normal("a", "{}")])))
                .unwrap()
                .done
                .is_some()
        );

        let mut e = Events::new("m", false, HashSet::new(), Some("prior")).expected_parent(parent);
        assert_eq!(
            e.push_value(&json!({"type":"response.created","response":{"id":"prior"}}))
                .unwrap_err(),
            ID
        );
    }
}

#[test]
fn failure_labels_are_static_and_never_echo_provider_messages() {
    let mut frame = json!({"type":"response.failed","response":{"error":{"code":"unsupported_value","message":"private payload"}}});
    assert_eq!(super::failure_category(&frame), "parameter");
    frame["response"]["error"]["code"] = json!("attacker controlled label");
    assert_eq!(super::failure_category(&frame), "unclassified_upstream");
    assert_eq!(
        super::failure_category(&json!({"type":"response.completed"})),
        "invalid_terminal"
    );
}
