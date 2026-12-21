use super::*;

fn request() -> Value {
    json!({
        "model":"gpt-6.3-astra", "reasoning_effort":"max", "stream":true, "store":false,
        "max_tokens":128000, "stream_options":{"include_usage":true},
        "messages":[{"role":"system","content":"Rules"},{"role":"user","content":"Check"}]
    })
}
fn tool(name: &str) -> Value {
    json!({"type":"function","function":{"name":name,"description":"Look up a file","strict":false,
        "parameters":{"$schema":"http://json-schema.org/draft-07/schema#","type":"object",
          "properties":{"path":{"anyOf":[{"type":"string"},{"type":"array","items":{"type":"string"}}]}},
          "required":["path"],"additionalProperties":false}}})
}
fn tools_request() -> Value {
    let mut r = request();
    r["tools"] = json!([tool("lookup"), tool("read")]);
    r
}
fn call(id: &str, name: &str) -> Value {
    json!({"id":id,"type":"function","function":{"name":name,"arguments":r#"{"path":"a"}"#}})
}
fn assistant() -> Value {
    json!({"role":"assistant","content":null,"tool_calls":[call("call_a","lookup"),call("call_b","read")]})
}
fn add_results(r: &mut Value) {
    let messages = r["messages"].as_array_mut().unwrap();
    messages.push(assistant());
    messages.push(json!({"role":"tool","tool_call_id":"call_b","content":"B"}));
    messages.push(json!({"role":"tool","tool_call_id":"call_a","content":"A"}));
}
fn batch_session() -> (History, Value) {
    let mut h = History::default();
    let mut r = tools_request();
    let plan = h.prepare(&r, "cache").unwrap();
    h.commit(plan, "resp_first", &assistant(), Some("outer"));
    add_results(&mut r);
    (h, r)
}

#[test]
fn never_reissue_a_historical_call_or_expand_a_serial_turn() {
    let mut r = tools_request();
    let h = History::default();
    let p = h.prepare(&r, "demo").unwrap();
    assert_eq!(p.wire["service_tier"], "default");
    assert!(p.validate_delivery(&assistant(), Some("outer")));
    r["parallel_tool_calls"] = json!(false);
    let serial = h.prepare(&r, "demo").unwrap();
    assert!(!serial.validate_delivery(&assistant(), None));
    add_results(&mut r);
    r["parallel_tool_calls"] = json!(true);
    let p = h.prepare(&r, "demo").unwrap();
    assert!(!p.validate_delivery(&assistant(), Some("second")));
    assert!(!p.validate_delivery(&assistant(), Some("call_a")));
}

#[test]
fn delivery_and_continuation_enforce_the_same_tool_policy() {
    let text = json!({"role":"assistant","content":"No tool"});
    for choice in [
        json!("required"),
        json!({"type":"function","function":{"name":"lookup"}}),
    ] {
        let mut h = History::default();
        let mut r = tools_request();
        r["tool_choice"] = choice;
        let plan = h.prepare(&r, "cache").unwrap();
        assert!(!plan.validate_delivery(&text, None));
        let valid = json!({"role":"assistant","tool_calls":[call("a","lookup")]});
        assert!(plan.validate_delivery(&valid, None));
        h.commit(plan, "resp_a", &text, None);
        assert!(h.previous.is_none());
    }
    let mut h = History::default();
    let mut r = tools_request();
    r["parallel_tool_calls"] = json!(false);
    let plan = h.prepare(&r, "cache").unwrap();
    h.commit(plan, "resp_b", &assistant(), None);
    assert!(h.previous.is_none());
}

#[test]
fn historical_duplicate_argument_keys_are_not_silently_collapsed() {
    let mut r = tools_request();
    add_results(&mut r);
    r["messages"][2]["tool_calls"][0]["function"]["arguments"] =
        json!(r#"{"path":"a","\u0070ath":"b"}"#);
    assert!(History::default().prepare(&r, "cache").is_err());
}

#[test]
fn text_image_and_options() {
    let mut h = History::default();
    let mut r = request();
    r["messages"][1]["content"] = json!([{"type":"text","text":"Look"},
        {"type":"image_url","image_url":{"url":"data:image/png;base64,AQID","detail":"high"}}]);
    let p = h.prepare(&r, "cache").unwrap();
    assert!(!p.batch);
    assert_eq!(p.mode, "full");
    assert_eq!(p.wire["type"], "response.create");
    assert_eq!(p.wire["reasoning"]["effort"], "max");
    assert_eq!(p.wire["instructions"], "");
    assert_eq!(p.wire["input"][0]["role"], "developer");
    assert_eq!(p.wire["input"][0]["content"][0]["text"], "Rules");
    assert!(p.wire.get("parallel_tool_calls").is_none());
    assert_eq!(p.wire["input"][1]["content"][1]["type"], "input_image");
    assert_eq!(p.wire["input"][1]["content"][1]["detail"], "high");
    assert_eq!(p.wire["max_output_tokens"], 128000);
    let a = json!({"role":"assistant","content":"Done"});
    h.commit(p, "resp_1", &a, None);
    let m = r["messages"].as_array_mut().unwrap();
    m.push(json!({"role":"assistant","content":[{"type":"text","text":"Done"}],"reasoning":"not replayed"}));
    m.push(json!({"role":"user","content":"more"}));
    let next = h.prepare(&r, "cache").unwrap();
    assert_eq!(next.mode, "delta");
    assert_eq!(next.wire["previous_response_id"], "resp_1");
    assert_eq!(next.wire["input"].as_array().unwrap().len(), 1);
    assert_eq!(next.wire["input"][0]["content"][0]["text"], "more");
    assert_eq!(h.prepare(&r, "other").unwrap().mode, "full");
    r["messages"][2]["content"] = json!("changed");
    assert_eq!(h.prepare(&r, "cache").unwrap().mode, "full");
}

#[test]
fn batch_frame_preserves_schemas_and_policy() {
    let mut r = tools_request();
    let h = History::default();
    let p = h.prepare(&r, "cache").unwrap();
    assert!(p.batch);
    assert_eq!(p.allowed.len(), 2);
    assert!(p.wire.get("tools").is_none());
    assert!(p.wire.get("instructions").is_none());
    assert_eq!(p.wire["parallel_tool_calls"], false);
    assert_eq!(
        p.wire["reasoning"],
        json!({"effort":"max","summary":"auto","context":"all_turns"})
    );
    assert_eq!(p.wire["text"]["verbosity"], "low");
    assert_eq!(p.wire["input"][0]["type"], "additional_tools");
    assert_eq!(p.wire["input"][1]["role"], "developer");
    let f = &p.wire["input"][0]["tools"][0];
    assert_eq!(f["name"], BATCH);
    let c = &f["parameters"]["properties"]["calls"];
    assert_eq!(c["maxItems"], 16);
    for i in 0..2 {
        let props = &c["items"]["anyOf"][i]["properties"];
        assert_eq!(props["arguments"], r["tools"][i]["function"]["parameters"]);
        assert_eq!(props["name"]["enum"][0], r["tools"][i]["function"]["name"]);
    }
    r["tools"] = json!([tool("lookup")]);
    let p = h.prepare(&r, "cache").unwrap();
    let item = &p.wire["input"][0]["tools"][0]["parameters"]["properties"]["calls"]["items"];
    assert_eq!(item["type"], "object");
    assert!(item.get("anyOf").is_none());
}

#[test]
fn match_batch_and_continue_again() {
    let (mut h, mut r) = batch_session();
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.mode, "tool_delta");
    assert_eq!(p.wire["previous_response_id"], "resp_first");
    assert_eq!(
        p.wire["input"],
        json!([{"type":"function_call_output","call_id":"outer","output":r#"["A","B"]"#}])
    );
    let a = json!({"role":"assistant","content":"OK"});
    h.commit(p, "resp_second", &a, None);
    let m = r["messages"].as_array_mut().unwrap();
    m.push(a);
    m.push(json!({"role":"user","content":"next"}));
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.mode, "delta");
    assert_eq!(p.wire["previous_response_id"], "resp_second");
    assert_eq!(p.wire["input"].as_array().unwrap().len(), 1);
    r["messages"][3]["content"] = json!("changed");
    assert_eq!(h.prepare(&r, "cache").unwrap().mode, "full");
}

#[test]
fn plain_continuation_preserves_policy_and_does_not_add_tools() {
    let mut h = History::default();
    let mut r = request();
    let a = json!({"role":"assistant","content":"seen"});
    let p = h.prepare(&r, "session").unwrap();
    assert!(p.wire.get("instructions").is_none());
    assert_eq!(p.wire["input"][0]["role"], "developer");
    assert_eq!(p.wire["input"][0]["content"][0]["text"], "Rules");
    assert!(!p.batch && p.allowed.is_empty());
    let first_id = p.wire["client_metadata"]["turn_id"].clone();
    assert!(first_id.is_string());
    h.commit(p, "resp_text", &a, None);
    r["messages"]
        .as_array_mut()
        .unwrap()
        .extend([a, json!({"role":"user","content":"continue"})]);
    let next = h.prepare(&r, "session").unwrap();
    assert_eq!(next.mode, "delta");
    assert_eq!(next.wire["previous_response_id"], "resp_text");
    assert!(next.wire.get("instructions").is_none());
    assert_eq!(next.wire["input"].as_array().unwrap().len(), 1);
    assert_eq!(
        next.wire["reasoning"],
        json!({"effort":"max","summary":"auto","context":"all_turns"})
    );
    assert_eq!(next.wire["text"]["verbosity"], "low");
    assert_eq!(next.wire["prompt_cache_key"], "session");
    assert_eq!(next.wire["service_tier"], "default");
    assert_eq!(next.wire["parallel_tool_calls"], false);
    assert_eq!(next.wire["tool_choice"], "auto");
    assert_ne!(next.wire["client_metadata"]["turn_id"], first_id);
    assert_eq!(next.wire["client_metadata"]["thread_id"], "session");
    assert!(next.wire.get("tools").is_none());
    r["messages"][0]["content"] = json!("Updated rules");
    let edited = h.prepare(&r, "session").unwrap();
    assert_eq!(edited.mode, "full");
    assert_eq!(
        edited.wire["input"][0]["content"][0]["text"],
        "Updated rules"
    );
    r["model"] = json!("gpt-6.2-astra");
    let other = h.prepare(&r, "session").unwrap();
    assert!(other.wire.get("text").is_none());
    assert!(other.wire.get("client_metadata").is_none());
}
#[test]
fn batch_default_preserves_correlation_on_string_results() {
    let (h, r) = batch_session();
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.mode, "tool_delta");
    assert_eq!(p.wire["client_metadata"]["thread_id"], "cache");
    assert!(p.wire["client_metadata"]["turn_id"].is_string());
    assert_eq!(
        p.wire["client_metadata"]["turn_id"],
        p.wire["client_metadata"]["root_turn_id"]
    );
    assert_eq!(p.wire["input"][0]["call_id"], "outer");
    assert!(p.wire["input"][0]["output"].is_string());
}

#[test]
fn typed_turn_stays_bound_through_results_then_rotates() {
    let mut r = tools_request();
    let mut h = History::default();
    let make = |h: &History, r: &Value| h.prepare_for(r, "isolated", ToolWire::Typed).unwrap();
    let first = make(&h, &r);
    let meta = first.wire["client_metadata"].clone();
    assert_eq!(meta["thread_id"], "isolated");
    assert_eq!(meta["root_turn_id"], meta["turn_id"]);
    assert_ne!(
        meta["turn_id"],
        make(&h, &r).wire["client_metadata"]["turn_id"]
    );
    h.commit(first, "resp_first", &assistant(), Some("outer"));
    add_results(&mut r);
    let next = make(&h, &r);
    assert_eq!(next.wire["client_metadata"], meta);
    assert_eq!(
        next.wire["input"],
        json!([{"type":"function_call_output","call_id":"outer",
        "output":[{"type":"input_text","text":r#"["A","B"]"#}]}])
    );
    let a = json!({"role":"assistant","content":"ok"});
    h.commit(next, "resp_next", &a, None);
    r["messages"]
        .as_array_mut()
        .unwrap()
        .extend([a, json!({"role":"user","content":"next"})]);
    let p = make(&h, &r);
    assert_eq!(p.mode, "delta");
    assert_ne!(meta["turn_id"], p.wire["client_metadata"]["turn_id"]);
    assert_eq!(p.wire["previous_response_id"], "resp_next");
}
#[test]
fn compact_continuation_is_bound_to_verified_history() {
    let mut h = History::default();
    let mut r = tools_request();
    let plan = h.prepare_for(&r, "cache", ToolWire::Compact).unwrap();
    assert!(plan.batch && plan.compact);
    let spec = &plan.wire["input"][0]["tools"][0]["tools"][0];
    assert_eq!(spec["format"]["syntax"], "lark");
    assert_eq!(spec["name"], "wb_calls");
    assert!(spec["description"].as_str().unwrap().contains("lookup"));
    h.commit(plan, "resp_one", &assistant(), Some("outer"));
    add_results(&mut r);
    r["messages"][3]["content"] = json!([{"type":"text","text":"B"}]);
    r["messages"][4]["content"] = json!("A\n\"19\"");
    r["stream"] = json!(false);
    r["stream_options"] = json!({"include_usage":false});
    let plan = h.prepare_for(&r, "cache", ToolWire::Compact).unwrap();
    assert_eq!(plan.mode, "tool_delta");
    assert_eq!(plan.wire["previous_response_id"], "resp_one");
    assert_eq!(plan.wire["input"].as_array().unwrap().len(), 1);
    let item = &plan.wire["input"][0];
    assert_eq!(item["type"], "custom_tool_call_output");
    assert_eq!(item["call_id"], "outer");
    assert!(
        item["output"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Tool results received\nWall time ")
    );
    let values: Value = serde_json::from_str(item["output"][1]["text"].as_str().unwrap()).unwrap();
    assert_eq!(values, json!(["A\n\"19\"", "B"]));
    assert_eq!(
        plan.wire["reasoning"],
        json!({"effort":"max","summary":"auto","context":"all_turns"})
    );
    assert_eq!(plan.wire["include"], json!(["reasoning.encrypted_content"]));
    assert_eq!(plan.wire["service_tier"], "default");
    let text = json!({"role":"assistant","content":"ok"});
    h.commit(plan, "resp_two", &text, None);
    r["messages"][2]["reasoning_content"] = json!("summary not for replay");
    let messages = r["messages"].as_array_mut().unwrap();
    messages.swap(3, 4);
    messages.push(text);
    messages.push(json!({"role":"user","content":"next"}));
    let p = h.prepare_for(&r, "cache", ToolWire::Compact).unwrap();
    assert_eq!(p.mode, "delta");
    assert_eq!(p.wire["previous_response_id"], "resp_two");
    assert!(!p.wire.to_string().contains("summary not for replay"));
    r["messages"][3]["content"] = json!("changed");
    let full = h.prepare_for(&r, "cache", ToolWire::Compact).unwrap();
    assert_eq!(full.mode, "full");
    assert!(!full.compact && !full.batch);
    assert!(full.wire.get("previous_response_id").is_none());
    assert!(full.wire["tools"].is_array());
}
#[test]
fn lost_parent_falls_back_to_consistent_real_calls() {
    let (_, r) = batch_session();
    let plan = History::default()
        .prepare_for(&r, "cache", ToolWire::Compact)
        .unwrap();
    assert!(!plan.batch && !plan.compact);
    assert!(plan.wire.get("previous_response_id").is_none());
    let input = plan.wire["input"].as_array().unwrap();
    let ids: Vec<_> = input
        .iter()
        .filter(|v| v["type"] == "function_call_output")
        .map(|v| v["call_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["call_a", "call_b"]);
    assert_eq!(plan.wire["tools"][0]["name"], "lookup");
}

#[test]
fn object_spelling_is_not_a_branch_but_data_edits_are() {
    let mut h = History::default();
    let mut r = tools_request();
    let p = h.prepare_for(&r, "cache", ToolWire::Compact).unwrap();
    let mut a = assistant();
    let original = r#"{"x":{"z":0.5,"a":true},"path":"a b","ids":[1,2]}"#;
    a["tool_calls"][0]["function"]["arguments"] = json!(original);
    h.commit(p, "r1", &a, Some("outer"));
    add_results(&mut r);
    let spelling = r#"{ "ids": [1, 2], "path": "a b", "x": {"a":true,"z": 0.5} }"#;
    r["messages"][2]["tool_calls"][0]["function"]["arguments"] = json!(spelling);
    let schema = &mut r["tools"][0]["function"]["parameters"];
    let ty = schema.as_object_mut().unwrap().remove("type").unwrap();
    schema["type"] = ty;
    let saved = r.clone();
    let p = h.prepare_for(&r, "cache", ToolWire::Compact).unwrap();
    assert_eq!(r, saved);
    assert_eq!(p.mode, "tool_delta");
    assert_eq!(p.wire["previous_response_id"], "r1");
    for changed in [
        spelling.replace("a b", "ab"),
        spelling.replace("1, 2", "2, 1"),
        spelling.replace("true", "false"),
        spelling.replace("0.5", "0.6"),
    ] {
        let mut edit = r.clone();
        edit["messages"][2]["tool_calls"][0]["function"]["arguments"] = json!(changed);
        let full = h.prepare_for(&edit, "cache", ToolWire::Compact).unwrap();
        assert_eq!(full.mode, "full");
        assert!(full.wire.get("previous_response_id").is_none());
        let input = full.wire["input"].as_array().unwrap();
        let actual = input.iter().find(|it| it["call_id"] == "call_a").unwrap();
        assert_eq!(actual["arguments"], changed);
    }
    let mut reordered = r.clone();
    reordered["tools"].as_array_mut().unwrap().swap(0, 1);
    assert_eq!(
        h.prepare_for(&reordered, "cache", ToolWire::Compact)
            .unwrap()
            .mode,
        "full"
    );
    let text = json!({"role":"assistant","content":"Done"});
    h.commit(p, "r2", &text, None);
    r["messages"][2]["tool_calls"][0]["function"]["arguments"] = json!(original);
    let m = r["messages"].as_array_mut().unwrap();
    m.push(text);
    m.push(json!({"role":"user","content":"continue"}));
    assert_eq!(
        h.prepare_for(&r, "cache", ToolWire::Compact).unwrap().mode,
        "delta"
    );
    r["messages"][3]["content"] = json!(" B ");
    assert_eq!(
        h.prepare_for(&r, "cache", ToolWire::Compact).unwrap().mode,
        "full"
    );
}

#[test]
fn receipt_normalization_keeps_arguments_as_strings_and_rejects_ambiguity() {
    let mut a = assistant();
    assert!(canonical_calls(&a).is_none());
    a["tool_calls"][0]["function"]["arguments"] =
        json!(r#"{ "z": [ { "b": 2, "a": 1 } ], "a": "a b" }"#);
    let normalized = canonical_calls(&a).unwrap();
    assert_eq!(
        normalized["tool_calls"][0]["function"]["arguments"],
        r#"{"a":"a b","z":[{"a":1,"b":2}]}"#
    );
    assert!(canonical_calls(&normalized).is_none());
    for invalid in [
        r#"{"a":1,"\u0061":2}"#,
        r#"{"z":0.1000000000000000000001,"a":1}"#,
        "{",
        "[]",
    ] {
        a["tool_calls"][0]["function"]["arguments"] = json!(invalid);
        assert!(canonical_calls(&a).is_none());
    }
}

#[test]
fn stale_completion_cannot_replace_a_new_anchor() {
    let mut h = History::default();
    let mut r = tools_request();
    let first = h.prepare(&r, "cache").unwrap();
    let stale = h.prepare(&r, "cache").unwrap();
    h.commit(first, "first", &assistant(), Some("outer"));
    h.commit(stale, "late", &assistant(), Some("other"));
    add_results(&mut r);
    let next = h.prepare(&r, "cache").unwrap();
    assert_eq!(next.mode, "tool_delta");
    assert_eq!(next.wire["previous_response_id"], "first");
    assert_eq!(next.wire["input"][0]["call_id"], "outer");
    h.commit(
        next,
        "first",
        &json!({"role":"assistant","content":"ignored"}),
        None,
    );
    assert!(h.previous.is_none());
}

#[test]
fn large_borrowed_result_keeps_opaque_text_and_correlation() {
    let (h, mut r) = batch_session();
    let opaque = format!("  {{\"b\": 2, \"a\": \"{}\"}}\n", "x".repeat(1 << 20));
    r["messages"][3]["content"] = json!([{"type":"text","text":opaque}]);
    let next = h.prepare(&r, "cache").unwrap();
    assert_eq!(next.mode, "tool_delta");
    let values: Vec<String> =
        serde_json::from_str(next.wire["input"][0]["output"].as_str().unwrap()).unwrap();
    assert_eq!(values[0], "A");
    assert!(values[1] == opaque);
    r["messages"][3]["content"][0]["extra"] = json!(true);
    assert!(h.prepare(&r, "cache").is_err());
}

#[test]
fn edited_history_never_chains() {
    let (h, r) = batch_session();
    for (path, value) in [
        ("/messages/0/content", json!("changed")),
        ("/messages/1/content", json!("different")),
        ("/messages/2/tool_calls/0/function/name", json!("read")),
        (
            "/messages/2/tool_calls/0/function/arguments",
            json!(r#"{"path":"b"}"#),
        ),
        ("/reasoning_effort", json!("high")),
        ("/max_tokens", json!(2048)),
        ("/tools/0/function/description", json!("changed")),
    ] {
        let mut edit = r.clone();
        *edit.pointer_mut(path).unwrap() = value;
        let p = h.prepare(&edit, "cache").unwrap();
        assert_eq!(p.mode, "full");
        assert!(p.wire.get("previous_response_id").is_none());
    }
    for value in ["unknown", "call_b"] {
        let mut bad = r.clone();
        bad["messages"][4]["tool_call_id"] = json!(value);
        assert!(h.prepare(&bad, "cache").is_err());
    }
    let mut bad = r.clone();
    bad["messages"].as_array_mut().unwrap().pop();
    assert!(h.prepare(&bad, "cache").is_err());
}

#[test]
fn plain_tools_and_forced_choice() {
    let mut h = History::default();
    let mut r = tools_request();
    r["tools"][0]["function"]["strict"] = json!(true);
    let p = h.prepare(&r, "cache").unwrap();
    assert!(!p.batch);
    assert_eq!(p.wire["tools"][0]["strict"], true);
    h.commit(p, "resp_1", &assistant(), None);
    add_results(&mut r);
    let next = h.prepare(&r, "cache").unwrap();
    assert_eq!(next.mode, "tool_delta");
    assert_eq!(next.wire["input"][0]["call_id"], "call_a");
    assert_eq!(next.wire["input"][1]["call_id"], "call_b");
    r["tool_choice"] = json!({"type":"function","function":{"name":"lookup"}});
    let p = h.prepare(&r, "cache").unwrap();
    assert!(!p.batch);
    assert_eq!(p.allowed, HashSet::from(["lookup".to_owned()]));
    assert_eq!(
        p.wire["tool_choice"],
        json!({"type":"function","name":"lookup"})
    );
    r["tool_choice"] = json!("none");
    assert!(h.prepare(&r, "cache").unwrap().allowed.is_empty());
    let mut r = tools_request();
    r["parallel_tool_calls"] = json!(false);
    assert!(!h.prepare(&r, "cache").unwrap().batch);
    r["parallel_tool_calls"] = json!(true);
    r["tools"][0]["function"]["parameters"]["properties"]["x"] = json!({"$ref":"#/x"});
    assert!(!h.prepare(&r, "cache").unwrap().batch);
}

#[test]
fn reject_unsafe_and_unsupported_without_echoing() {
    let h = History::default();
    for (name, value) in [
        ("service_tier", json!("priority")),
        ("service_tier", json!("flex")),
        (
            "tool_choice",
            json!({"type":"function","function":{"name":"secret-marker"}}),
        ),
        ("tools", json!([tool("read"), tool("read")])),
        ("tools", json!([tool(BATCH)])),
        ("tools", json!([{"type":"web_search"}])),
        (
            "messages",
            json!([{"role":"tool","tool_call_id":"unknown","content":"secret-marker"}]),
        ),
        (
            "messages",
            json!([{"role":"user","content":[{"type":"audio"}]}]),
        ),
        ("reasoning_effort", json!("secret-marker")),
    ] {
        let mut r = tools_request();
        r[name] = value;
        let Err(err) = h.prepare(&r, "cache") else {
            panic!("accepted unsupported variant")
        };
        assert!(!err.contains("secret-marker"));
    }
}

#[test]
fn multimodal_results_use_unpacked_full_history() {
    let (h, mut r) = batch_session();
    r["messages"][3]["content"] =
        json!([{"type":"image_url","image_url":{"url":"data:image/png;base64,YWJj"}}]);
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.mode, "full");
    assert!(!p.batch);
    assert!(p.wire.get("previous_response_id").is_none());
    assert_eq!(p.wire["input"][4]["output"][0]["type"], "input_image");
}

#[test]
fn plain_text_and_small_tool_system_placement() {
    let h = History::default();
    let mut r = request();
    r["parallel_tool_calls"] = json!(true);
    r["tools"] = json!([]);
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.wire["input"][0]["role"], "developer");
    assert_eq!(p.wire["input"][1]["role"], "user");
    assert_eq!(p.wire["parallel_tool_calls"], false);
    assert!(p.wire.get("tools").is_none());
    assert_eq!(p.wire["max_output_tokens"], 128000);
    r["tools"] = json!([tool("lookup")]);
    r["parallel_tool_calls"] = json!(false);
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.wire["instructions"], "Rules");
    assert_eq!(p.wire["input"][0]["role"], "user");
    assert_eq!(p.wire["parallel_tool_calls"], false);
    r["tools"][0]["function"]["description"] = json!("x".repeat(8192));
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.wire["input"][0]["role"], "developer");
}

#[test]
fn lite_text_blocks_keep_policy_but_images_start_a_full_request() {
    let mut h = History::default();
    let mut r = request();
    let p = h.prepare(&r, "cache").unwrap();
    let a = json!({"role":"assistant","content":"OK"});
    h.commit(p, "resp_text", &a, None);
    r["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":[{"type":"text","text":"OK"}]}),
        json!({"role":"user","content":[{"type":"input_text","text":"next"}]}),
    ]);
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.mode, "delta");
    assert_eq!(p.wire["reasoning"]["context"], "all_turns");
    assert_eq!(p.wire["previous_response_id"], "resp_text");
    r["messages"][3]["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"image_url","image_url":{"url":"data:image/png;base64,AQID"}}));
    let p = h.prepare(&r, "cache").unwrap();
    assert_eq!(p.mode, "full");
    assert!(p.wire.get("previous_response_id").is_none());
    assert_eq!(p.wire["input"][3]["content"][1]["type"], "input_image");
    assert!(p.wire["reasoning"].get("context").is_none());
}

#[test]
fn explicit_auto_and_empty_tools_preserve_a_verified_text_parent() {
    for reverse in [false, true] {
        let mut plain = request();
        let mut explicit = plain.clone();
        explicit["tools"] = json!([]);
        explicit["tool_choice"] = json!("auto");
        explicit["service_tier"] = json!("default");
        explicit["n"] = json!(1);
        let mut history = History::default();
        if reverse {
            std::mem::swap(&mut plain, &mut explicit);
        }
        let start = history.prepare(&plain, "demo").unwrap();
        assert_eq!(start.wire["reasoning"]["context"], "all_turns");
        assert_eq!(start.wire["tool_choice"], "auto");
        assert!(start.wire.get("tools").is_none());
        let a = json!({"role":"assistant","content":"first"});
        history.commit(start, "resp_1", &a, None);
        explicit["messages"]
            .as_array_mut()
            .unwrap()
            .extend([a, json!({"role":"user","content":"next"})]);
        let delta = history.prepare(&explicit, "demo").unwrap();
        assert_eq!(delta.mode, "delta");
        assert_eq!(delta.wire["previous_response_id"], "resp_1");
        assert_eq!(delta.wire["input"].as_array().unwrap().len(), 1);
        assert_eq!(delta.wire["reasoning"]["effort"], "max");
        assert_eq!(delta.wire["tool_choice"], "auto");
        assert!(delta.allowed.is_empty());
        explicit["tool_choice"] = json!("none");
        let blocked = history.prepare(&explicit, "demo").unwrap();
        assert_eq!(blocked.mode, "full");
        assert_eq!(blocked.wire["tool_choice"], "none");
        assert!(blocked.wire.get("previous_response_id").is_none());
    }
}

#[test]
fn token_limit_aliases_share_only_identical_effective_settings() {
    let mut r = request();
    let mut h = History::default();
    let p = h.prepare(&r, "demo").unwrap();
    let a = json!({"role":"assistant","content":"ok"});
    h.commit(p, "resp_a", &a, None);
    r["messages"]
        .as_array_mut()
        .unwrap()
        .extend([a, json!({"role":"user","content":"next"})]);
    r.as_object_mut().unwrap().remove("max_tokens");
    r["max_output_tokens"] = json!(128000);
    assert_eq!(h.prepare(&r, "demo").unwrap().mode, "delta");
    for (key, v) in [
        ("max_output_tokens", json!(129)),
        ("reasoning_effort", json!("high")),
        ("tools", json!([tool("lookup")])),
        ("model", json!("gpt-6.2-astra")),
    ] {
        let mut changed = r.clone();
        changed[key] = v;
        assert_eq!(h.prepare(&changed, "demo").unwrap().mode, "full");
    }
    r["max_tokens"] = json!(123);
    assert!(h.prepare(&r, "demo").is_err());
}

#[test]
fn workbuddy_display_fields_do_not_change_receipts_or_parent_proofs() {
    let mut original = request();
    original["messages"][1]["content"] = json!([{"type":"text","text":"Check"}]);
    let mut decorated = original.clone();
    decorated["messages"][0]["agent"] = json!("test");
    decorated["messages"][1]["queuePosition"] = json!(3);
    decorated["messages"][1]["content"][0]["annotations"] = json!([{"type":"source"}]);
    let mut h = History::default();
    strip_message_metadata(decorated["messages"].as_array_mut().unwrap());
    assert_eq!(decorated, original);
    let p = h.prepare(&decorated, "lane").unwrap();
    assert_eq!(p.wire["reasoning"]["context"], "all_turns");
    let a = json!({"role":"assistant","content":"ok"});
    h.commit(p, "resp_a", &a, None);
    let mut retry = original.clone();
    retry["messages"][1]["traceId"] = json!("different");
    retry["messages"][1]["content"][0]["annotations"] = json!([]);
    strip_message_metadata(retry["messages"].as_array_mut().unwrap());
    assert_eq!(
        Summary::new(&original["messages"], None, true).receipts,
        Summary::new(&retry["messages"], None, true).receipts
    );
    retry["messages"].as_array_mut().unwrap().extend([
        a,
        json!({"role":"user","content":"again","usage":{"output_tokens":42}}),
    ]);
    strip_message_metadata(retry["messages"].as_array_mut().unwrap());
    assert_eq!(h.prepare(&retry, "lane").unwrap().mode, "delta");
    retry["messages"][1]["content"][0]["text"] = json!("changed");
    assert_eq!(h.prepare(&retry, "lane").unwrap().mode, "full");
}

#[test]
fn stripping_stops_at_message_fields_and_text_annotations() {
    let mut items = json!([
        {"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"lookup","arguments":"{\"traceId\":1,\"annotations\":[]}"}}]},
        {"role":"tool","tool_call_id":"a","content":"{\"usage\":5,\"agent\":1}"},
        {"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.org/img","annotations":5}}]},
        {"role":"user","name":"x","audio":{"data":"test"},"content":"hello"},
        {"role":"assistant","content":"answer","refusal":"reason","function_call":{}}
    ]);
    let before = items.clone();
    strip_message_metadata(items.as_array_mut().unwrap());
    assert_eq!(items, before);
    for message in &items.as_array().unwrap()[2..4] {
        assert!(message_item(message).is_err());
    }
    assert!(assistant_items(&items[4], false).is_err());
}

#[test]
fn interrupted_reasoning_does_not_poison_the_next_user_turn() {
    for content in [Value::Null, json!(""), json!([])] {
        let mut r = request();
        let messages = r["messages"].as_array_mut().unwrap();
        messages.extend([
            json!({"role":"assistant","content":content,"reasoning_content":"partial","isPartialAborted":true}),
            json!({"role":"user","content":"continue"}),
        ]);
        strip_message_metadata(messages);
        prune_cancelled_turns(messages);
        let plan = History::default().prepare(&r, "lane").unwrap();
        assert_eq!(plan.wire["input"].as_array().unwrap().len(), 3);
        assert_eq!(plan.wire["input"][2]["content"][0]["text"], "continue");
        assert!(!plan.wire.to_string().contains("partial"));
    }
}
#[test]
fn interruption_cleanup_preserves_semantic_fields_and_missing_tool_results() {
    let mut calls = tools_request();
    let messages = calls["messages"].as_array_mut().unwrap();
    messages.extend([
        assistant(),
        json!({"role":"assistant","content":null,"reasoning":"partial"}),
        json!({"role":"user","content":"next"}),
    ]);
    prune_cancelled_turns(messages);
    assert_eq!(messages[2], assistant());
    assert_eq!(
        History::default().prepare(&calls, "lane").err(),
        Some("incomplete tool batch")
    );
    for item in [
        json!({"role":"assistant","content":null,"refusal":"reason"}),
        json!({"role":"assistant","content":null,"audio":{}}),
        json!({"role":"assistant","content":"visible"}),
        json!({"role":"assistant","tool_calls":[{}]}),
        json!({"role":"tool","content":null,"tool_call_id":"a"}),
    ] {
        let mut history = vec![item.clone(), json!({"role":"user","content":"next"})];
        prune_cancelled_turns(&mut history);
        assert_eq!(history[0], item);
    }
    let mut tail = vec![
        json!({"role":"user","content":"q"}),
        json!({"role":"assistant","content":null}),
    ];
    prune_cancelled_turns(&mut tail);
    assert_eq!(tail.len(), 2);
}
