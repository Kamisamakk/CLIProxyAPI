//! Validate and normalize WorkBuddy requests in place for Chat Completions.
//! No Codex prompt envelopes, credentials or session identifiers cross here.
use crate::{
    catalog::ChatRoute,
    core::ToolPolicy,
    protocol::{MAX_ARGUMENT_BYTES, MAX_CALL_ID_BYTES, MAX_CALLS},
};
use serde_json::Value;
use std::{collections::HashSet, net::IpAddr};

type Checked<T> = Result<T, &'static str>;
const INVALID: &str = "invalid_chat_request";
const TOOL: &str = "invalid_tool_call";
const OPTION: &str = "unsupported_chat_parameter";
const CAPABILITY: &str = "unsupported_model_capability";

pub(crate) fn prepare(mut req: Value, target: &ChatRoute) -> Checked<(Value, ToolPolicy)> {
    options(&mut req, target)?;
    let mut policy = declarations(&mut req, target)?;
    let history = req["messages"]
        .as_array_mut()
        .filter(|m| !m.is_empty())
        .ok_or(INVALID)?;
    messages(history, target, &mut policy.historical_ids)?;
    req["model"] = Value::String(target.model.clone());
    Ok((req, policy))
}

fn fields(value: &Value, allowed: &[&str]) -> Checked<()> {
    let map = value.as_object().ok_or(INVALID)?;
    if map.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(OPTION);
    }
    Ok(())
}

fn options(req: &mut Value, target: &ChatRoute) -> Checked<()> {
    let map = req.as_object_mut().ok_or(INVALID)?;
    // Only remove known private transport metadata. Unknown semantic controls
    // are errors rather than silently changing the caller's request.
    for key in [
        "user",
        "metadata",
        "client_metadata",
        "prompt_cache_key",
        "safety_identifier",
        "session_id",
        "conversation_id",
        "thread_id",
        "request_id",
        "traceparent",
        "headers",
        "extra_headers",
        "api_key",
        "authorization",
        "base_url",
    ] {
        map.remove(key);
    }
    if map.remove("service_tier").is_some_and(|v| v != "default") {
        return Err("default_tier_only");
    }
    if map
        .get("model")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
        || map.get("n").is_some_and(|v| v.as_u64() != Some(1))
        || map.get("store").is_some_and(|v| v != false)
    {
        return Err(INVALID);
    }
    map.insert("store".into(), Value::Bool(false));
    for (key, max) in [("temperature", 2.0), ("top_p", 1.0)] {
        if map
            .get(key)
            .is_some_and(|v| !v.as_f64().is_some_and(|n| (0.0..=max).contains(&n)))
        {
            return Err(INVALID);
        }
    }
    for key in ["max_tokens", "max_completion_tokens"] {
        if map
            .get(key)
            .is_some_and(|v| v.as_u64().is_none_or(|n| n == 0))
        {
            return Err(INVALID);
        }
    }
    if let (Some(a), Some(b)) = (map.get("max_tokens"), map.get("max_completion_tokens")) {
        if a != b {
            return Err(INVALID);
        }
        map.remove("max_tokens");
    }
    for key in ["frequency_penalty", "presence_penalty"] {
        if map
            .get(key)
            .is_some_and(|v| v.as_f64().is_none_or(|n| !(-2.0..=2.0).contains(&n)))
        {
            return Err(INVALID);
        }
    }
    if map.get("seed").is_some_and(|v| !v.is_i64()) {
        return Err(INVALID);
    }
    if let Some(format) = map.get("response_format") {
        match format["type"].as_str() {
            Some("text" | "json_object") => fields(format, &["type"])?,
            Some("json_schema") => {
                fields(format, &["type", "json_schema"])?;
                let spec = &format["json_schema"];
                fields(spec, &["name", "description", "schema", "strict"])?;
                if name(&spec["name"]).is_err()
                    || !spec["schema"].is_object()
                    || spec.get("strict").is_some_and(|v| !v.is_boolean())
                    || spec.get("description").is_some_and(|v| !v.is_string())
                {
                    return Err(INVALID);
                }
            }
            _ => return Err(OPTION),
        }
    }
    if let Some(stop) = map.get("stop") {
        let valid = |s: &Value| s.as_str().is_some_and(|s| !s.is_empty());
        if !valid(stop)
            && !stop
                .as_array()
                .is_some_and(|a| (1..=4).contains(&a.len()) && a.iter().all(valid))
        {
            return Err(INVALID);
        }
    }
    if let Some(effort) = map.get("reasoning_effort") {
        if !target.reasoning {
            return Err(CAPABILITY);
        }
        if !matches!(
            effort.as_str(),
            Some("none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra")
        ) {
            return Err(INVALID);
        }
    }
    let stream = map
        .get("stream")
        .map_or(Some(false), Value::as_bool)
        .ok_or(INVALID)?;
    if let Some(opts) = map.get("stream_options") {
        fields(opts, &["include_usage"])?;
        if opts.get("include_usage").is_some_and(|v| !v.is_boolean()) {
            return Err(INVALID);
        }
    }
    if !target.stream && stream {
        map.insert("stream".into(), Value::Bool(false));
    }
    if !target.stream || !stream {
        map.remove("stream_options");
    }
    fields(
        req,
        &[
            "model",
            "messages",
            "stream",
            "stream_options",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
            "store",
            "n",
            "max_tokens",
            "max_completion_tokens",
            "temperature",
            "seed",
            "presence_penalty",
            "frequency_penalty",
            "response_format",
            "top_p",
            "stop",
            "reasoning_effort",
        ],
    )
}

fn name(v: &Value) -> Checked<&str> {
    v.as_str()
        .filter(|s| {
            (1..=64).contains(&s.len())
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
        .ok_or(TOOL)
}

fn declarations(req: &mut Value, target: &ChatRoute) -> Checked<ToolPolicy> {
    let mut allowed = HashSet::new();
    if let Some(list) = req.get("tools") {
        let tools = list.as_array().filter(|v| v.len() <= 128).ok_or(TOOL)?;
        if !tools.is_empty() && !target.tools {
            return Err(CAPABILITY);
        }
        for spec in tools {
            let f = &spec["function"];
            if spec["type"] != "function" || !f.is_object() {
                return Err(TOOL);
            }
            fields(spec, &["type", "function"])?;
            fields(f, &["name", "description", "parameters", "strict"])?;
            if !allowed.insert(name(&f["name"])?.to_owned())
                || f.get("strict").is_some_and(|s| !s.is_boolean())
                || f.get("description").is_some_and(|s| !s.is_string())
            {
                return Err(TOOL);
            }
            if let Some(s) = f.get("parameters")
                && (s["type"] != "object"
                    || s.get("properties").is_some_and(|p| {
                        !p.as_object().is_some_and(|fields| {
                            fields.values().all(|v| v.is_object() || v.is_boolean())
                        })
                    })
                    || s.get("required").is_some_and(|r| {
                        !r.as_array().is_some_and(|a| a.iter().all(Value::is_string))
                    })
                    || s.get("additionalProperties")
                        .is_some_and(|a| !(a.is_boolean() || a.is_object())))
            {
                return Err(TOOL);
            }
        }
    }
    let has_tools = !allowed.is_empty();
    let required = match req.get("tool_choice") {
        None => false,
        Some(choice) if choice == "none" => {
            allowed.clear();
            false
        }
        Some(choice) if choice == "auto" => false,
        Some(choice) if choice == "required" && has_tools => true,
        Some(choice) if choice["type"] == "function" && has_tools => {
            fields(choice, &["type", "function"])?;
            fields(&choice["function"], &["name"])?;
            let forced = name(&choice["function"]["name"])?;
            if !allowed.contains(forced) {
                return Err(TOOL);
            }
            allowed.retain(|n| n == forced);
            true
        }
        _ => return Err(TOOL),
    };
    let requested = req
        .get("parallel_tool_calls")
        .map_or(Some(target.parallel), Value::as_bool)
        .ok_or(TOOL)?;
    if requested && has_tools && !target.parallel {
        return Err(CAPABILITY);
    }
    let map = req.as_object_mut().ok_or(INVALID)?;
    if !has_tools {
        map.remove("tools");
        map.remove("tool_choice");
    }
    if !has_tools || !target.parallel {
        map.remove("parallel_tool_calls");
    }
    Ok(ToolPolicy {
        parallel: requested && !allowed.is_empty(),
        required,
        allowed,
        historical_ids: HashSet::new(),
    })
}

fn messages(mut rest: &mut [Value], target: &ChatRoute, seen: &mut HashSet<String>) -> Checked<()> {
    while let Some((message, tail)) = rest.split_first_mut() {
        let assistant = message["role"] == "assistant";
        let user = message["role"] == "user";
        if assistant {
            let map = message.as_object_mut().ok_or(INVALID)?;
            for private in [
                "reasoning",
                "reasoning_content",
                "reasoning_details",
                "encrypted_content",
            ] {
                map.remove(private);
            }
            if map
                .get("tool_calls")
                .is_some_and(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty))
            {
                map.remove("tool_calls");
            }
            fields(message, &["role", "name", "content", "tool_calls"])?;
        } else if user || matches!(message["role"].as_str(), Some("system" | "developer")) {
            fields(message, &["role", "name", "content"])?;
        } else {
            return Err(if message["role"] == "tool" {
                TOOL
            } else {
                INVALID
            });
        }
        if let Some(v) = message.get("name") {
            name(v).map_err(|_| INVALID)?;
        }
        let with_calls = message.get("tool_calls").is_some();
        if !(with_calls && message["content"].is_null()) {
            content(&mut message["content"], user, target)?;
        }
        if !with_calls {
            rest = tail;
            continue;
        }
        if !target.tools {
            return Err(CAPABILITY);
        }
        let calls = message["tool_calls"]
            .as_array_mut()
            .filter(|c| c.len() <= MAX_CALLS)
            .ok_or(TOOL)?;
        let (results, next) = tail.split_at_mut_checked(calls.len()).ok_or(TOOL)?;
        // Older functions need not still be available. Only new deliveries
        // are constrained by the current inventory and forced choice.
        for (i, call) in calls.iter_mut().enumerate() {
            fields(call, &["type", "id", "function", "index"])?;
            if call["type"] != "function"
                || !call["function"].is_object()
                || call
                    .get("index")
                    .is_some_and(|v| v.as_u64() != Some(i as u64))
            {
                return Err(TOOL);
            }
            call.as_object_mut().ok_or(TOOL)?.remove("index");
            let id = call["id"]
                .as_str()
                .filter(|s| {
                    (1..=MAX_CALL_ID_BYTES).contains(&s.len())
                        && s.bytes().all(|b| b.is_ascii_graphic())
                })
                .ok_or(TOOL)?;
            if !seen.insert(id.to_owned()) {
                return Err(TOOL);
            }
            let fun = &call["function"];
            fields(fun, &["name", "arguments"])?;
            name(&fun["name"])?;
            let raw = fun["arguments"]
                .as_str()
                .filter(|s| s.len() <= MAX_ARGUMENT_BYTES)
                .ok_or(TOOL)?;
            if !crate::events::parse(raw).is_ok_and(|arg| arg.is_object()) {
                return Err(TOOL);
            }
            // Permute whole messages in place. Never match by completion order.
            let offset = results[i..]
                .iter()
                .position(|m| m["role"] == "tool" && m["tool_call_id"] == id)
                .ok_or(TOOL)?;
            results.swap(i, i + offset);
            fields(&results[i], &["role", "content", "tool_call_id"])?;
            content(&mut results[i]["content"], true, target)?;
        }
        rest = next;
    }
    Ok(())
}

fn content(data: &mut Value, allow_image: bool, target: &ChatRoute) -> Checked<()> {
    if data.is_string() {
        return Ok(());
    }
    let parts = data
        .as_array_mut()
        .filter(|v| !v.is_empty())
        .ok_or(INVALID)?;
    for part in parts {
        match part["type"].as_str() {
            Some("text" | "input_text" | "output_text") => {
                fields(part, &["type", "text"])?;
                if !part["text"].is_string() {
                    return Err(INVALID);
                }
                if part["type"] != "text" {
                    part["type"] = "text".into();
                }
            }
            Some("image_url") if allow_image => {
                if !target.images {
                    return Err(CAPABILITY);
                }
                fields(part, &["type", "image_url"])?;
                let image = &part["image_url"];
                fields(image, &["url", "detail"])?;
                if !image["url"].as_str().is_some_and(image_url)
                    || image.get("detail").is_some_and(|v| {
                        !matches!(v.as_str(), Some("auto" | "low" | "high" | "original"))
                    })
                {
                    return Err(INVALID);
                }
            }
            _ => return Err(INVALID),
        }
    }
    Ok(())
}

// Never read files, resolve names or fetch URLs. Reject local references
// even in alternate IP notations normalized by the URL parser.
fn image_url(raw: &str) -> bool {
    if let Some(data) = raw.strip_prefix("data:image/") {
        let Some((mime, encoded)) = data.split_once(";base64,") else {
            return false;
        };
        let payload = encoded.trim_end_matches('=');
        return matches!(mime, "png" | "jpeg" | "gif" | "webp")
            && !payload.is_empty()
            && payload.len() % 4 != 1
            && encoded.len() - payload.len() <= 2
            && (payload.len() == encoded.len() || encoded.len().is_multiple_of(4))
            && payload
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'));
    }
    if !(raw.starts_with("https://") || raw.starts_with("http://"))
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
    {
        return false;
    }
    let Ok(url) = reqwest::Url::parse(raw) else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = host.trim_end_matches('.');
    match host.trim_matches(['[', ']']).parse::<IpAddr>() {
        Ok(ip) => match ip.to_canonical() {
            IpAddr::V4(a) => {
                let [first, second, ..] = a.octets();
                first != 0
                    && first < 224
                    && !a.is_private()
                    && !a.is_loopback()
                    && !a.is_link_local()
                    && !a.is_documentation()
                    && !(first == 100 && (64..128).contains(&second))
                    && !(first == 198 && matches!(second, 18 | 19))
            }
            IpAddr::V6(a) => {
                let [first, second, ..] = a.segments();
                (first & 0xe000) == 0x2000
                    && first != 0x2002
                    && !(first == 0x2001 && second == 0xdb8)
                    && !(first == 0x3fff && second < 0x1000)
            }
        },
        Err(_) => {
            host.contains('.')
                && !["localhost", "local", "internal", "localdomain", "home.arpa"]
                    .iter()
                    .any(|s| host == *s || host.strip_suffix(s).is_some_and(|p| p.ends_with('.')))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn route() -> ChatRoute {
        ChatRoute::fixture("upstream-demo")
    }

    fn text() -> Value {
        json!({"model":"vendor/alias","messages":[{"role":"user","content":"test"}]})
    }

    fn batch() -> Value {
        let call = |i: usize, id: &str| {
            json!({"type":"function","id":id,"index":i,
            "function":{"name":"lookup","arguments":format!(r#"{{ "key": {i} }}"#)}})
        };
        json!({"model":"vendor/alias","messages":[
            {"role":"system","content":"test system"},
            {"role":"user","content":"question"},
            {"role":"assistant","content":null,"reasoning_content":"private-marker",
             "tool_calls":[call(0,"a"),call(1,"b")]},
            {"role":"tool","tool_call_id":"b","content":"B"},
            {"role":"tool","tool_call_id":"a","content":[{"type":"input_text","text":"A"}]}
        ],"tools":[{"type":"function","function":{"name":"lookup","strict":true,
            "parameters":{"type":"object","properties":{"key":{"type":"integer"}},"required":["key"]}}}]})
    }

    #[test]
    fn structured_result_and_sampling_parameters() {
        let route = crate::catalog::ChatRoute::fixture("demo");
        let mut req = json!({"model":"x","messages":[{"role":"user","content":"test"}],"response_format":{"type":"json_schema","json_schema":{"name":"answer","strict":true,"schema":{"type":"object"}}},"presence_penalty":0.8,"frequency_penalty":-1,"seed":73});
        let (out, _) = prepare(req.clone(), &route).unwrap();
        assert_eq!(out["response_format"], req["response_format"]);
        assert_eq!(out["seed"], 73);
        req["response_format"]["json_schema"]["schema"] = json!("not an object");
        assert!(prepare(req, &route).is_err());
    }
    #[test]
    fn plain_chat_keeps_user_text_but_drops_private_transport_fields() {
        let mut r = text();
        r["metadata"] = json!({"account":"private-marker"});
        r["extra_headers"] = json!({"Authorization":"private-marker"});
        r["prompt_cache_key"] = json!("private-marker");
        r["service_tier"] = json!("default");
        let (wire, policy) = prepare(r, &route()).unwrap();
        assert_eq!(
            wire,
            json!({"model":"upstream-demo","messages":[{"role":"user","content":"test"}],"store":false})
        );
        assert!(policy.allowed.is_empty() && !policy.required && !policy.parallel);
    }

    #[test]
    fn explicit_options_preserved_and_json_projection_drops_stream_only_fields() {
        let mut r = text();
        r["stream"] = json!(true);
        r["stream_options"] = json!({"include_usage":true});
        r["max_completion_tokens"] = json!(123);
        r["temperature"] = json!(0.0);
        r["top_p"] = json!(1);
        r["stop"] = json!(["END", "STOP"]);
        r["reasoning_effort"] = json!("max");
        let mut target = route();
        let (out, _) = prepare(r.clone(), &target).unwrap();
        for k in [
            "stream",
            "stream_options",
            "max_completion_tokens",
            "temperature",
            "top_p",
            "stop",
            "reasoning_effort",
        ] {
            assert_eq!(out[k], r[k]);
        }
        target.stream = false;
        let (out, _) = prepare(r.clone(), &target).unwrap();
        assert_eq!(out["stream"], false);
        assert!(out.get("stream_options").is_none());
        target.reasoning = false;
        assert_eq!(prepare(r, &target).unwrap_err(), CAPABILITY);
    }

    #[test]
    fn tool_order_preserves_arguments_values_and_history_identity() {
        let r = batch();
        let (out, p) = prepare(r.clone(), &route()).unwrap();
        assert_eq!(p.historical_ids, HashSet::from(["a".into(), "b".into()]));
        assert!(p.allowed.contains("lookup") && p.parallel && !p.required);
        assert_eq!(out["tools"], r["tools"]);
        assert_eq!(
            out["messages"][2]["tool_calls"][0]["function"],
            r["messages"][2]["tool_calls"][0]["function"]
        );
        assert!(out["messages"][2]["tool_calls"][0].get("index").is_none());
        assert_eq!(
            out["messages"][3],
            json!({"role":"tool","tool_call_id":"a","content":[{"type":"text","text":"A"}]})
        );
        assert_eq!(out["messages"][4], r["messages"][3]);
        assert!(!out.to_string().contains("private-marker"));
    }

    #[test]
    fn tool_controls_are_checked_before_dispatch() {
        let mut r = batch();
        let mut target = route();
        r["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"function","function":{"name":"other"}}));
        r["tool_choice"] = json!({"type":"function","function":{"name":"other"}});
        let (out, p) = prepare(r.clone(), &target).unwrap();
        assert_eq!(out["tool_choice"], r["tool_choice"]);
        assert!(p.required && p.allowed == HashSet::from(["other".into()]));
        r["tool_choice"] = json!("none");
        assert!(prepare(r.clone(), &target).unwrap().1.allowed.is_empty());
        r["tool_choice"] = json!("required");
        r["parallel_tool_calls"] = json!(true);
        target.parallel = false;
        assert_eq!(prepare(r.clone(), &target).unwrap_err(), CAPABILITY);
        r["parallel_tool_calls"] = json!(false);
        let (_, p) = prepare(r.clone(), &target).unwrap();
        assert!(p.required && !p.parallel);
        target.tools = false;
        assert_eq!(prepare(r, &target).unwrap_err(), CAPABILITY);
    }

    #[test]
    fn reject_bad_controls_without_echoing_client_data() {
        let t = route();
        for (field, value, expected) in [
            ("unexpected", json!("private-marker"), OPTION),
            ("service_tier", json!("priority"), "default_tier_only"),
            ("stream_options", json!({"include_usage":"yes"}), INVALID),
            ("stream_options", json!({"unknown":1}), OPTION),
            ("store", json!(true), INVALID),
            ("stream", json!(1), INVALID),
            ("reasoning_effort", json!("unsupported"), INVALID),
            ("n", json!(2), INVALID),
            ("max_tokens", json!(0), INVALID),
            ("temperature", json!(2.1), INVALID),
            ("top_p", json!(-0.1), INVALID),
            ("stop", json!(["ok", 42]), INVALID),
            ("messages", json!([]), INVALID),
            (
                "messages",
                json!([{"role":"user","content":"test","unknown":true}]),
                OPTION,
            ),
        ] {
            let mut r = text();
            r[field] = value;
            assert_eq!(prepare(r, &t).unwrap_err(), expected, "{field}");
        }
        let mut r = text();
        r["max_tokens"] = json!(128);
        assert_eq!(prepare(r.clone(), &t).unwrap().0["max_tokens"], 128);
        r["max_completion_tokens"] = json!(129);
        assert_eq!(prepare(r, &t).unwrap_err(), INVALID);
    }

    #[test]
    fn reject_incomplete_duplicate_and_ambiguous_tool_history() {
        let t = route();
        for (path, bad) in [
            ("/messages/2/tool_calls/0/id", json!("bad id")),
            (
                "/messages/2/tool_calls/0/id",
                json!("a".repeat(MAX_CALL_ID_BYTES + 1)),
            ),
            ("/messages/2/tool_calls/1/id", json!("a")),
            ("/messages/2/tool_calls/1/index", json!(0)),
            ("/messages/2/tool_calls/1/function/arguments", json!("[]")),
            (
                "/messages/2/tool_calls/1/function/arguments",
                json!(r#"{"k":1,"k":2}"#),
            ),
            ("/messages/3/tool_call_id", json!("a")),
            ("/messages/4/tool_call_id", json!("unknown")),
            ("/messages/4/role", json!("user")),
            ("/tools/0/function/name", json!("not allowed")),
            ("/tools/0/function/parameters/type", json!("array")),
            ("/tools/0/function/parameters/properties", json!([])),
        ] {
            let mut r = batch();
            *r.pointer_mut(path).unwrap() = bad;
            assert_eq!(prepare(r, &t).unwrap_err(), TOOL, "{path}");
        }
        let mut r = batch();
        let again = r["messages"].as_array().unwrap()[2..].to_vec();
        r["messages"].as_array_mut().unwrap().extend(again);
        assert_eq!(prepare(r, &t).unwrap_err(), TOOL);
        let mut r = batch();
        r["messages"].as_array_mut().unwrap().pop();
        assert_eq!(prepare(r, &t).unwrap_err(), TOOL);
    }

    #[test]
    fn duplicate_declarations_forced_names_and_unknown_capabilities_are_rejected() {
        let target = route();
        let mut r = batch();
        let duplicate = r["tools"][0].clone();
        r["tools"].as_array_mut().unwrap().push(duplicate);
        assert_eq!(prepare(r, &target).unwrap_err(), TOOL);
        let mut r = batch();
        r["tool_choice"] = json!({"type":"function","function":{"name":"undeclared"}});
        assert_eq!(prepare(r, &target).unwrap_err(), TOOL);
        let mut r = batch();
        r["tools"][0]["function"]["parameters"]["properties"]["key"] = json!("integer");
        assert_eq!(prepare(r, &target).unwrap_err(), TOOL);
        let mut r = batch();
        r["messages"][2]["tool_calls"][0]["function"]["arguments"] =
            json!(" ".repeat(MAX_ARGUMENT_BYTES) + "{}");
        assert_eq!(prepare(r, &target).unwrap_err(), TOOL);
    }

    #[test]
    fn image_capability_and_local_references() {
        let mut target = route();
        let mut r = text();
        for url in [
            "file:///tmp/data",
            "C:/private",
            "http://localhost./i",
            "https://router.local/i",
            "https://10.0.0.1/i",
            "http://127.1/i",
            "http://0x7f000001/i",
            "https://[::1]/i",
            "https://[::ffff:127.0.0.1]/i",
            "http://169.254.169.254/i",
            "https://user:pass@example.org/i",
            "data:image/svg+xml;base64,YWJj",
            "data:image/png;base64,!!",
        ] {
            r["messages"][0]["content"] = json!([{"type":"image_url","image_url":{"url":url}}]);
            assert_eq!(prepare(r.clone(), &target).unwrap_err(), INVALID);
        }
        for url in ["https://cdn.example.org/i", "data:image/png;base64,YWJj"] {
            r["messages"][0]["content"] =
                json!([{"type":"image_url","image_url":{"url":url,"detail":"low"}}]);
            assert_eq!(
                prepare(r.clone(), &target).unwrap().0["messages"],
                r["messages"]
            );
        }
        target.images = false;
        assert_eq!(prepare(r, &target).unwrap_err(), CAPABILITY);
    }
}
