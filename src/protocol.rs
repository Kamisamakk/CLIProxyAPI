//! WorkBuddy Chat to Codex Responses framing. A History belongs to exactly one
//! live connection, caller and account. The owner resets it on any socket loss.
use crate::state::feed;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

type Fingerprint = [u8; 32];
type Result<T> = std::result::Result<T, String>;
const BATCH: &str = "workbuddy_batch";
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ToolWire {
    Batch,
    Typed,
    Compact,
}
pub(crate) const BATCH_LIMIT: usize = 16;
pub(crate) const MAX_CALLS: usize = 64;
pub(crate) const MAX_ARGUMENT_BYTES: usize = 1 << 20;
pub(crate) const MAX_CALL_ID_BYTES: usize = 64;
const BATCH_DESCRIPTION: &str = "Call the given client tools. Group independent calls in one batch; order is preserved. Use one call when a later operation needs its result.";

#[derive(Default)]
pub struct History {
    previous: Option<Anchor>,
}

struct Anchor {
    delivered_at: std::time::Instant,
    response_id: String,
    outer_id: Option<String>,
    request: Proof,
    assistant: Fingerprint,
    calls: Vec<Fingerprint>,
}

struct Proof {
    turn: uuid::Uuid,
    options: Fingerprint,
    prefix: Fingerprint,
    count: usize,
    batch: bool,
}

pub struct Plan {
    pub wire: Value,
    pub mode: &'static str,
    pub batch: bool,
    pub compact: bool,
    pub allowed: HashSet<String>,
    serial: bool,
    required: bool,
    // A late completion must not overwrite a newer, already committed anchor.
    based_on: Option<Fingerprint>,
    proof: Proof,
    historical_ids: HashSet<Fingerprint>,
}

impl Plan {
    /// Check delivery, not just whether the next turn can reuse the socket.
    /// A conflict must be rejected even on stateless or HTTP-only turns.
    pub fn validate_delivery(&self, assistant: &Value, outer: Option<&str>) -> bool {
        let calls = match &assistant["tool_calls"] {
            Value::Null => &[][..],
            Value::Array(calls) => calls.as_slice(),
            _ => return false,
        };
        if assistant["role"] != "assistant"
            || calls.len() > MAX_CALLS
            || (self.required && calls.is_empty())
            || (self.batch && calls.len() > BATCH_LIMIT)
            || (self.serial && calls.len() > 1)
            || outer.is_some() != (self.batch && !calls.is_empty())
            || outer.is_some_and(|id| !identifier(id) || self.historical_ids.contains(&key(id)))
        {
            return false;
        }
        let mut unique = HashSet::new();
        calls.iter().all(|c| {
            let Some(id) = c["id"].as_str() else {
                return false;
            };
            c["type"] == "function"
                && identifier(id)
                && id.len() <= MAX_CALL_ID_BYTES
                && Some(id) != outer
                && unique.insert(id)
                && !self.historical_ids.contains(&key(id))
                && c["function"]["arguments"]
                    .as_str()
                    .is_some_and(|v| !v.is_empty() && v.len() <= MAX_ARGUMENT_BYTES)
                && c["function"]["name"]
                    .as_str()
                    .is_some_and(|n| self.allowed.contains(n))
        })
    }
}

fn fingerprint(value: &Value) -> Fingerprint {
    let mut h = Sha256::new();
    feed(&mut h, value, false);
    h.finalize().into()
}
fn key(id: &str) -> Fingerprint {
    Sha256::digest(id.as_bytes()).into()
}
fn identifier(value: &str) -> bool {
    (1..=256).contains(&value.len()) && value.bytes().all(|c| c.is_ascii_graphic())
}
fn function_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}
fn only(v: &Value, allowed: &[&str]) -> bool {
    v.as_object()
        .is_some_and(|obj| obj.keys().all(|k| allowed.contains(&k.as_str())))
}
fn string<'a>(v: &'a Value, field: &str) -> Result<&'a str> {
    v.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| "missing or invalid string field".into())
}

// Only hash a normalized spelling when parsing it is lossless. serde_json
// rounds very large numbers and some decimal values to f64. Preserve the raw
// spelling for these cases rather than treating distinct inputs as equal.
fn canonical_arguments(raw: &str, mut parsed: Value) -> Option<String> {
    fn has_float(v: &Value) -> bool {
        match v {
            Value::Number(n) => n.is_f64(),
            Value::Object(m) => m.values().any(has_float),
            Value::Array(a) => a.iter().any(has_float),
            _ => false,
        }
    }
    if !parsed.is_object() {
        return None;
    }
    // preserve_order lets us verify the numeric spelling before sorting.
    // This guard only compares the input with its own encoding; the actual
    // fingerprint below still includes every space inside string values.
    if has_float(&parsed) {
        let original = serde_json::to_string(&parsed).ok()?;
        if !raw
            .bytes()
            .filter(|b| !b.is_ascii_whitespace())
            .eq(original.bytes().filter(|b| !b.is_ascii_whitespace()))
        {
            return None;
        }
    }
    parsed.sort_all_objects();
    let normalized = serde_json::to_string(&parsed).ok()?;
    (normalized != raw).then_some(normalized)
}

/// A receipt and a continuation must recognize the same Chat function call.
/// Work on one assistant message only, and only copy it on the first edit.
/// Never normalize user text, opaque result strings, or the outgoing request.
pub(crate) fn canonical_calls(message: &Value) -> Option<Value> {
    if message["role"] != "assistant" {
        return None;
    }
    let calls = message["tool_calls"].as_array()?;
    if calls.len() > MAX_CALLS {
        return None;
    }
    let mut copy = None;
    for (i, call) in calls.iter().enumerate() {
        if call["type"] != "function" {
            return None;
        }
        let raw = call["function"]["arguments"].as_str()?;
        if raw.len() > MAX_ARGUMENT_BYTES {
            return None;
        }
        if raw == "{}" {
            continue;
        }
        let parsed = crate::events::parse(raw).ok()?;
        if let Some(value) = canonical_arguments(raw, parsed) {
            let updated = copy.get_or_insert_with(|| message.clone());
            updated["tool_calls"][i]["function"]["arguments"] = Value::String(value);
        }
    }
    copy
}

impl History {
    #[cfg(test)]
    pub fn prepare(&self, request: &Value, cache_key: &str) -> Result<Plan> {
        self.prepare_for(request, cache_key, ToolWire::Batch)
    }
    pub fn prepare_for(
        &self,
        request: &Value,
        cache_key: &str,
        protocol: ToolWire,
    ) -> Result<Plan> {
        let messages = request["messages"]
            .as_array()
            .filter(|m| !m.is_empty())
            .ok_or("missing Chat messages")?;
        let mut wire = request_options(request, cache_key)?;
        let tools = Tools::parse(request)?;
        let (prefix, previous_prefix) = crate::state::continuation_keys(
            messages,
            self.previous.as_ref().map(|p| p.request.count),
        );
        let mut historical_ids = HashSet::new();
        for msg in messages {
            if let Some(calls) = msg["tool_calls"].as_array() {
                for call in calls {
                    if !historical_ids.insert(key(string(call, "id")?)) {
                        return Err("duplicate historical tool call ID".into());
                    }
                }
            }
        }
        let mut options = Sha256::new();
        let mut fields: Vec<_> = request
            .as_object()
            .ok_or("invalid Chat request")?
            .iter()
            .collect();
        fields.sort_unstable_by_key(|(name, _)| *name);
        for (name, value) in fields {
            // These are downstream-only presentation switches. They must
            // never discard a verified model-side reasoning continuation.
            if !matches!(name.as_str(), "messages" | "stream" | "stream_options") {
                feed(&mut options, &Value::String(name.clone()), false);
                feed(&mut options, value, false);
            }
        }
        feed(&mut options, &wire["prompt_cache_key"], false);
        feed(&mut options, &json!(protocol as u8), false);
        let mut proof = Proof {
            turn: uuid::Uuid::new_v4(),
            options: options.finalize().into(),
            prefix,
            count: messages.len(),
            batch: tools.batch,
        };

        let mut mode = "full";
        let mut input = Vec::new();
        if let Some(prev) = &self.previous
            && previous_prefix == Some(prev.request.prefix)
            && prev.request.options == proof.options
            && messages.len() > prev.request.count + 1
        {
            let rest = &messages[prev.request.count..];
            if rest[0]["role"] == "assistant"
                && fingerprint(&assistant_items(&rest[0], true)?) == prev.assistant
            {
                let tail = &rest[1..];
                if prev.calls.is_empty() && tail.len() == 1 && tail[0]["role"] == "user" {
                    input.push(message_item(&tail[0])?);
                    mode = "delta";
                } else if !prev.calls.is_empty() && tail.iter().all(|v| v["role"] == "tool") {
                    let results = ordered_results(tail, &prev.calls)?;
                    if let Some(outer) = &prev.outer_id {
                        if let Some(values) = results
                            .iter()
                            .copied()
                            .map(batch_text)
                            .collect::<Option<Vec<_>>>()
                        {
                            let encoded = serde_json::to_string(&values)
                                .map_err(|_| "invalid batch output")?;
                            let compact = protocol == ToolWire::Compact
                                && !tools.allowed.contains("wb_calls");
                            let kind = if compact {
                                "custom_tool_call_output"
                            } else {
                                "function_call_output"
                            };
                            let mut result = json!({"type":kind,"call_id":outer});
                            result["output"] = if protocol == ToolWire::Batch {
                                Value::String(encoded)
                            } else {
                                let mut parts = Vec::with_capacity(2);
                                if compact {
                                    // Measure from Chat delivery to the correlated result.
                                    // Do not claim a shell ran or the actions succeeded.
                                    let elapsed = prev.delivered_at.elapsed().as_secs_f64();
                                    let header = format!(
                                        "Tool results received\nWall time {elapsed:.1} seconds\nOutput:\n"
                                    );
                                    parts.push(json!({"type":"input_text","text":header}));
                                }
                                let mut part = json!({"type":"input_text"});
                                part["text"] = Value::String(encoded);
                                parts.push(part);
                                Value::Array(parts)
                            };
                            input.push(result);
                            mode = "tool_delta";
                        } else {
                            // A multimodal result cannot be losslessly packed as a string.
                            proof.batch = false;
                        }
                    } else {
                        input = results
                            .into_iter()
                            .map(result_item)
                            .collect::<Result<_>>()?;
                        mode = "tool_delta";
                    }
                }
            }
            if mode != "full" {
                proof.batch = prev.request.batch;
                if mode == "tool_delta" {
                    proof.turn = prev.request.turn;
                }
                wire["previous_response_id"] = json!(prev.response_id);
            }
        }
        // A full rebuild may contain individual Chat calls, but not the
        // original wrapper or its parent. Declare the individual functions
        // to match the recovered history instead of fabricating wrapper IDs.
        if mode == "full" && !historical_ids.is_empty() {
            proof.batch = false;
        }
        let compact =
            proof.batch && protocol == ToolWire::Compact && !tools.allowed.contains("wb_calls");
        // An inherited batch already has its schema. Do not deep-copy it for
        // every tool result; the exact declaration is still in the options hash.
        let flat = if proof.batch && mode != "full" {
            Vec::new()
        } else {
            Tools::flatten(request)
        };
        // Only move a short system message into the instructions field on
        // the ordinary function route. Lite carries it as a developer item.
        let hoist = !proof.batch
            && request["model"] == "gpt-6.3-astra"
            && !flat.is_empty()
            && tools.choice.as_ref().is_none_or(|choice| choice == "auto")
            && short_system(messages)
            && serde_json::to_writer(&mut [0u8; 8191][..], &flat).is_ok();
        if mode == "full" {
            input = full_input(if hoist { &messages[1..] } else { messages })?;
        }
        let lite_text = request["model"] == "gpt-6.3-astra"
            && request
                .get("tools")
                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
            && request.get("tool_choice").is_none()
            && historical_ids.is_empty()
            && messages.iter().all(|m| m["content"].is_string());
        if proof.batch || lite_text {
            if proof.batch && mode == "full" {
                input.insert(
                    0,
                    if compact {
                        compact_declaration(flat)?
                    } else {
                        batch_declaration(flat, protocol == ToolWire::Typed)
                    },
                );
            }
            wire["parallel_tool_calls"] = json!(false);
            wire["tool_choice"] = json!("auto");
            wire["reasoning"]["context"] = json!("all_turns");
            wire["text"] = json!({"verbosity":"low"});
            wire["client_metadata"] =
                json!({"ws_request_header_x_openai_internal_codex_responses_lite":"true"});
            if protocol != ToolWire::Compact {
                // Bind the upstream request to this bridge's own scoped
                // lane and logical turn, never to an incoming trace/header ID.
                let turn = proof.turn.to_string();
                let meta = &mut wire["client_metadata"];
                meta["session_id"] = json!(cache_key);
                meta["thread_id"] = json!(cache_key);
                meta["turn_id"] = json!(turn);
                meta["root_turn_id"] = json!(turn);
            }
        } else {
            wire["instructions"] = if hoist {
                messages[0]["content"].clone()
            } else {
                json!("")
            };
            if !flat.is_empty() {
                wire["tools"] = Value::Array(flat);
            }
            if let Some(choice) = tools.choice {
                wire["tool_choice"] = choice;
            }
        }
        wire["input"] = Value::Array(input);
        Ok(Plan {
            wire,
            mode,
            batch: proof.batch,
            compact,
            serial: request["parallel_tool_calls"] == false,
            required: request["tool_choice"] == "required" || request["tool_choice"].is_object(),
            based_on: self.previous.as_ref().map(|p| key(&p.response_id)),
            allowed: tools.allowed,
            proof,
            historical_ids,
        })
    }

    // Only the visible Chat projection is eligible for a follow-up. Server
    // commentary and private reasoning are not replayed as assistant text.
    pub fn commit(
        &mut self,
        plan: Plan,
        response_id: &str,
        assistant: &Value,
        outer_id: Option<&str>,
    ) {
        if plan.based_on != self.previous.as_ref().map(|p| key(&p.response_id)) {
            return;
        }
        let previous = self.previous.take();
        if !identifier(response_id)
            || previous.is_some_and(|a| a.response_id == response_id)
            || !plan.validate_delivery(assistant, outer_id)
        {
            return;
        }
        let Ok(items) = assistant_items(assistant, true) else {
            return;
        };
        let projection = fingerprint(&items);
        let mut calls = Vec::new();
        for item in items.as_array().into_iter().flatten() {
            if item["type"] == "function_call" {
                let Some(id) = item["call_id"].as_str() else {
                    return;
                };
                calls.push(key(id));
            }
        }
        self.previous = Some(Anchor {
            delivered_at: std::time::Instant::now(),
            response_id: response_id.to_owned(),
            outer_id: outer_id.map(str::to_owned),
            request: plan.proof,
            assistant: projection,
            calls,
        });
    }
}

fn request_options(request: &Value, cache_key: &str) -> Result<Value> {
    if !only(
        request,
        &[
            "model",
            "messages",
            "tools",
            "tool_choice",
            "stream",
            "stream_options",
            "parallel_tool_calls",
            "store",
            "max_tokens",
            "max_completion_tokens",
            "max_output_tokens",
            "reasoning_effort",
            "service_tier",
            "prompt_cache_key",
            "n",
        ],
    ) {
        return Err("unsupported WorkBuddy Chat option".into());
    }
    let model = string(request, "model")?;
    if !model.starts_with("gpt-") || !identifier(model) {
        return Err("unsupported GPT model".into());
    }
    if request.get("n").is_some_and(|v| v != 1) || request.get("store").is_some_and(|v| v != false)
    {
        return Err("multiple choices and stored responses are unsupported".into());
    }
    if request.get("stream").is_some_and(|v| !v.is_boolean())
        || request.get("stream_options").is_some_and(|v| {
            !only(v, &["include_usage"]) || v.get("include_usage").is_some_and(|a| !a.is_boolean())
        })
    {
        return Err("unsupported stream options".into());
    }
    if request.get("service_tier").is_some_and(|v| v != "default") {
        return Err("only default service tier is supported".into());
    }
    let effort = match request.get("reasoning_effort") {
        None => "medium",
        Some(v) => v.as_str().ok_or("invalid reasoning effort")?,
    };
    if !matches!(
        effort,
        "none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra" | "persistent"
    ) {
        return Err("unsupported reasoning effort".into());
    }
    let key = match request.get("prompt_cache_key") {
        Some(v) => v.as_str().ok_or("invalid prompt cache key")?,
        None => cache_key,
    };
    if key.trim().is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
        return Err("invalid prompt cache key".into());
    }
    let parallel = request
        .get("parallel_tool_calls")
        .map_or(Some(true), Value::as_bool)
        .ok_or("invalid parallel tool policy")?;
    let mut out = json!({"type":"response.create","model":model,"stream":true,"store":false,"service_tier":"default",
        "reasoning":{"effort":effort,"summary":"auto"},"include":["reasoning.encrypted_content"],
        "prompt_cache_key":key});
    if request["tools"]
        .as_array()
        .is_some_and(|tools| !tools.is_empty())
    {
        out["parallel_tool_calls"] = json!(parallel);
    }
    for k in ["max_completion_tokens", "max_tokens", "max_output_tokens"] {
        if let Some(value) = request.get(k) {
            let tokens = value
                .as_u64()
                .filter(|n| *n > 0)
                .ok_or("invalid completion token limit")?;
            if out
                .get("max_output_tokens")
                .is_some_and(|old| old != tokens)
            {
                return Err("conflicting token limits".into());
            }
            out["max_output_tokens"] = json!(tokens);
        }
    }
    Ok(out)
}

fn short_system(messages: &[Value]) -> bool {
    messages.len() > 1
        && messages[0]["role"] == "system"
        && messages[0]["content"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty() && s.len() <= 4096)
        && only(&messages[0], &["role", "content"])
        && !messages[1..]
            .iter()
            .any(|m| matches!(m["role"].as_str(), Some("system" | "developer")))
}

fn content_parts(value: &Value, role: &str) -> Result<Vec<Value>> {
    let kind = if role == "assistant" {
        "output_text"
    } else {
        "input_text"
    };
    if let Some(text) = value.as_str() {
        return Ok(vec![json!({"type":kind,"text":text})]);
    }
    let mut parts = Vec::new();
    for part in value.as_array().ok_or("invalid message content")? {
        match string(part, "type")? {
            "text" | "input_text" | "output_text" if only(part, &["type", "text"]) => {
                parts.push(json!({"type":kind,"text":string(part,"text")?}));
            }
            "image_url"
                if matches!(role, "user" | "tool") && only(part, &["type", "image_url"]) =>
            {
                let image = &part["image_url"];
                if !only(image, &["url", "detail"]) {
                    return Err("unsupported image parameters".into());
                }
                let url = string(image, "url")?;
                if !url.starts_with("data:image/")
                    && !url.starts_with("https://")
                    && !url.starts_with("http://")
                {
                    return Err("unsupported image URL".into());
                }
                let mut item = json!({"type":"input_image","image_url":url});
                if let Some(detail) = image.get("detail") {
                    if !matches!(detail.as_str(), Some("high" | "low" | "auto" | "original")) {
                        return Err("invalid image detail".into());
                    }
                    item["detail"] = detail.clone();
                }
                parts.push(item);
            }
            _ => return Err("unsupported content part".into()),
        }
    }
    if parts.is_empty() {
        return Err("empty content list".into());
    }
    Ok(parts)
}

fn message_item(m: &Value) -> Result<Value> {
    if !only(m, &["role", "content"]) {
        return Err("unsupported message field".into());
    }
    let role = match string(m, "role")? {
        "system" | "developer" => "developer",
        "user" => "user",
        _ => return Err("unsupported role".into()),
    };
    Ok(json!({"type":"message","role":role,"content":content_parts(&m["content"],role)?}))
}

fn assistant_items(m: &Value, for_digest: bool) -> Result<Value> {
    if !only(
        m,
        &[
            "role",
            "content",
            "tool_calls",
            "reasoning",
            "reasoning_content",
        ],
    ) || m["role"] != "assistant"
    {
        return Err("unsupported assistant message".into());
    }
    let mut result = Vec::new();
    if !m["content"].is_null()
        && m["content"] != ""
        && !m["content"].as_array().is_some_and(Vec::is_empty)
    {
        result.push(json!({"type":"message","role":"assistant","content":content_parts(&m["content"],"assistant")?}));
    }
    if !m["tool_calls"].is_null() {
        let calls = m["tool_calls"]
            .as_array()
            .filter(|v| v.len() <= MAX_CALLS)
            .ok_or("invalid tool calls")?;
        for (index, c) in calls.iter().enumerate() {
            if !only(c, &["id", "type", "function", "index"])
                || c["type"] != "function"
                || c.get("index")
                    .is_some_and(|i| i.as_u64() != Some(index as u64))
                || !only(&c["function"], &["name", "arguments"])
            {
                return Err("unsupported historical tool call".into());
            }
            let id = string(c, "id")?;
            let name = string(&c["function"], "name")?;
            let args = string(&c["function"], "arguments")?;
            if !identifier(id)
                || id.len() > MAX_CALL_ID_BYTES
                || !function_name(name)
                || args.len() > MAX_ARGUMENT_BYTES
            {
                return Err("invalid historical function call".into());
            }
            let parsed =
                crate::events::parse(args).map_err(|_| "invalid historical function call")?;
            if !parsed.is_object() {
                return Err("invalid historical function call".into());
            }
            let normalized = if for_digest {
                canonical_arguments(args, parsed)
            } else {
                None
            };
            let mut item = json!({"type":"function_call","name":name,"call_id":id});
            item["arguments"] = Value::String(normalized.unwrap_or_else(|| args.to_owned()));
            result.push(item);
        }
    }
    if result.is_empty() {
        return Err("empty assistant message".into());
    }
    Ok(Value::Array(result))
}

fn result_item(m: &Value) -> Result<Value> {
    let id = string(m, "tool_call_id")?;
    let mut result = json!({"type":"function_call_output","call_id":id});
    result["output"] = if m["content"].is_string() {
        m["content"].clone()
    } else {
        Value::Array(content_parts(&m["content"], "tool")?)
    };
    Ok(result)
}

// A single typed text part is equivalent to a Chat string. Never flatten
// images, discard additional parts or coerce a JSON-looking result.
fn batch_text(result: &Value) -> Option<&str> {
    let output = &result["content"];
    if let Some(text) = output.as_str() {
        return Some(text);
    }
    let [part] = output.as_array()?.as_slice() else {
        return None;
    };
    if !only(part, &["type", "text"])
        || !matches!(
            part["type"].as_str(),
            Some("text" | "input_text" | "output_text")
        )
    {
        return None;
    }
    part["text"].as_str()
}

// Sort borrowed Chat results before encoding so a large textual tool result
// does not pass through an intermediate owned Responses object.
fn ordered_results<'a>(tail: &'a [Value], calls: &[Fingerprint]) -> Result<Vec<&'a Value>> {
    if tail.len() != calls.len() {
        return Err("incomplete tool results".into());
    }
    let mut by_id = HashMap::with_capacity(tail.len());
    for m in tail {
        if m["role"] != "tool" || !only(m, &["role", "content", "tool_call_id"]) {
            return Err("invalid tool result".into());
        }
        if by_id.insert(key(string(m, "tool_call_id")?), m).is_some() {
            return Err("duplicate tool result".into());
        }
    }
    calls
        .iter()
        .map(|id| {
            by_id
                .remove(id)
                .ok_or_else(|| "unknown tool result ID".into())
        })
        .collect()
}

fn full_input(messages: &[Value]) -> Result<Vec<Value>> {
    let mut pending = Vec::new();
    let mut received = 0;
    let mut input = Vec::with_capacity(messages.len());
    for (i, m) in messages.iter().enumerate() {
        let role = string(m, "role")?;
        if role != "tool" && !pending.is_empty() {
            return Err("incomplete tool batch".into());
        }
        match role {
            "assistant" => {
                let Value::Array(items) = assistant_items(m, false)? else {
                    return Err("invalid assistant history".into());
                };
                for item in items {
                    if item["type"] == "function_call" {
                        pending.push(key(string(&item, "call_id")?));
                    }
                    input.push(item);
                }
            }
            "tool" => {
                if pending.is_empty() {
                    return Err("unexpected or duplicate tool result".into());
                }
                received += 1;
                if received == pending.len() {
                    for result in ordered_results(&messages[i + 1 - received..=i], &pending)? {
                        input.push(result_item(result)?);
                    }
                    pending.clear();
                    received = 0;
                }
            }
            _ => input.push(message_item(m)?),
        }
    }
    if !pending.is_empty() {
        return Err("missing tool result".into());
    }
    Ok(input)
}

struct Tools {
    allowed: HashSet<String>,
    choice: Option<Value>,
    batch: bool,
}

impl Tools {
    // Called only after parse has verified every original declaration.
    fn flatten(req: &Value) -> Vec<Value> {
        req["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|tool| {
                let mut f = tool["function"].clone();
                f["type"] = json!("function");
                if f.get("strict").is_none() {
                    f["strict"] = Value::Bool(false);
                }
                f
            })
            .collect()
    }

    fn parse(req: &Value) -> Result<Self> {
        let mut allowed = HashSet::new();
        let mut batch = req["model"] == "gpt-6.3-astra"
            && req["parallel_tool_calls"] != false
            && (req.get("tool_choice").is_none() || req["tool_choice"] == "auto");
        if let Some(values) = req.get("tools") {
            let list = values
                .as_array()
                .filter(|v| v.len() <= 128)
                .ok_or("invalid function tool list")?;
            let mut budget = 4096;
            for tool in list {
                let f = &tool["function"];
                if tool["type"] != "function"
                    || !only(tool, &["type", "function"])
                    || !only(f, &["name", "description", "parameters", "strict"])
                {
                    return Err("unsupported tool declaration".into());
                }
                let name = string(f, "name")?;
                if !function_name(name) || !allowed.insert(name.to_owned()) || name == BATCH {
                    return Err("invalid, duplicate or reserved tool name".into());
                }
                let schema = &f["parameters"];
                let strict = f
                    .get("strict")
                    .map_or(Some(false), Value::as_bool)
                    .ok_or("invalid strict setting")?;
                if schema["type"] != "object"
                    || f.get("description").is_some_and(|d| !d.is_string())
                {
                    return Err("invalid function schema".into());
                }
                batch = batch && !strict && embeddable(schema, 0, &mut budget);
            }
        }
        batch &= !allowed.is_empty();
        let choice = match req.get("tool_choice") {
            None => None,
            Some(c) if c == "none" => {
                allowed.clear();
                Some(c.clone())
            }
            Some(c) if c == "auto" || (c == "required" && !allowed.is_empty()) => Some(c.clone()),
            Some(c)
                if c["type"] == "function"
                    && only(c, &["type", "function"])
                    && only(&c["function"], &["name"]) =>
            {
                let name = string(&c["function"], "name")?;
                if !allowed.contains(name) {
                    return Err("unknown forced tool".into());
                }
                allowed.retain(|n| n == name);
                Some(json!({"type":"function","name":name}))
            }
            _ => return Err("unsupported tool choice".into()),
        };
        Ok(Self {
            allowed,
            choice,
            batch,
        })
    }
}

// References and unrecognized applicators must retain their original schema root.
fn embeddable(schema: &Value, depth: usize, budget: &mut usize) -> bool {
    if depth > 12 || *budget == 0 {
        return false;
    }
    *budget -= 1;
    let Some(fields) = schema.as_object() else {
        return false;
    };
    fields.iter().all(|(name, v)| match name.as_str() {
        "$schema" => {
            depth == 0
                && matches!(
                    v.as_str().map(|x| x.trim_end_matches('#')),
                    Some(
                        "http://json-schema.org/draft-07/schema"
                            | "https://json-schema.org/draft-07/schema"
                            | "https://json-schema.org/draft/2019-09/schema"
                            | "https://json-schema.org/draft/2020-12/schema"
                    )
                )
        }
        "properties" => v
            .as_object()
            .is_some_and(|p| p.values().all(|s| embeddable(s, depth + 1, budget))),
        "additionalProperties" => v.is_boolean() || embeddable(v, depth + 1, budget),
        "items" => embeddable(v, depth + 1, budget),
        "anyOf" => v
            .as_array()
            .is_some_and(|a| !a.is_empty() && a.iter().all(|s| embeddable(s, depth + 1, budget))),
        "required" => v.as_array().is_some_and(|a| a.iter().all(Value::is_string)),
        "enum" => v
            .as_array()
            .is_some_and(|a| !a.is_empty() && a.iter().all(|e| !e.is_object() && !e.is_array())),
        "type" => matches!(
            v.as_str(),
            Some("string" | "object" | "boolean" | "integer" | "number" | "array" | "null")
        ),
        "description" | "format" | "title" | "pattern" => v.is_string(),
        "default" | "const" => !v.is_object() && !v.is_array(),
        "minLength" | "maxLength" | "minItems" | "maxItems" | "minProperties" | "maxProperties" => {
            v.is_u64()
        }
        "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" | "multipleOf" => {
            v.is_number()
        }
        "uniqueItems" => v.is_boolean(),
        _ => false,
    })
}

// A declarative JSON-only custom tool. No evaluation, interpolation of
// untrusted schemas into the grammar, or execution of model-written code.
const PAIRS_GRAMMAR: &str = r#"start: "[" call ("," call)* "]"
call: "[" STRING "," object "]"
object: "{" (pair ("," pair)*)? "}"
pair: STRING ":" value
array: "[" (value ("," value)*)? "]"
?value: STRING | NUMBER | object | array | "true" | "false" | "null"
STRING: /"([^"\\\x00-\x1f]|\\.)*"/
NUMBER: /-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/
%ignore /[ \t\r\n]+/"#;
fn compact_declaration(tools: Vec<Value>) -> Result<Value> {
    let catalog = serde_json::to_string(&tools).map_err(|_| "invalid tool declaration")?;
    let desc = format!(
        "Request 1 to {BATCH_LIMIT} independent client tool calls in one JSON array of [name, arguments] pairs. Use one pair for dependent steps. Each arguments object must match its listed schema. Results arrive as a JSON array in call order. Client tools: {catalog}"
    );
    Ok(
        json!({"type":"additional_tools","role":"developer","tools":[
            {"type":"namespace","name":"functions","description":"WorkBuddy client tools.","tools":[
                {"type":"custom","name":"wb_calls","description":desc,
                 "format":{"type":"grammar","syntax":"lark","definition":PAIRS_GRAMMAR}}
            ]}
        ]}),
    )
}
fn batch_declaration(tools: Vec<Value>, typed: bool) -> Value {
    let mut variants = Vec::with_capacity(tools.len());
    for mut tool in tools {
        let mut item = json!({"type":"object","properties":{"name":{"type":"string","enum":[tool["name"]]}},
            "required":["name","arguments"],"additionalProperties":false});
        item["description"] = tool
            .get_mut("description")
            .map(Value::take)
            .unwrap_or_else(|| json!(""));
        item["properties"]["arguments"] = tool["parameters"].take();
        variants.push(item);
    }
    let description = if typed {
        "Group independent client tool calls in one batch. Wait for results before dependent calls. The output is a JSON array with one result per call in the same order."
    } else {
        BATCH_DESCRIPTION
    };
    let mut declaration = json!({"type":"additional_tools","role":"developer","tools":[{"type":"function","name":BATCH,
        "description":description,"parameters":{"type":"object","properties":{"calls":{"type":"array","minItems":1,"maxItems":BATCH_LIMIT}},
        "required":["calls"],"additionalProperties":false}}]});
    declaration["tools"][0]["parameters"]["properties"]["calls"]["items"] = if variants.len() == 1 {
        variants.remove(0)
    } else {
        Value::Object(serde_json::Map::from_iter([(
            "anyOf".to_owned(),
            Value::Array(variants),
        )]))
    };
    declaration
}

#[cfg(test)]
mod tests {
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
        let values: Value =
            serde_json::from_str(item["output"][1]["text"].as_str().unwrap()).unwrap();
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
}
