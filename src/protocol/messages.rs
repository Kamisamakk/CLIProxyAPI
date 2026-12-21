//! Chat message projection, history normalization, and tool-result correlation.
use super::{
    Fingerprint, MAX_ARGUMENT_BYTES, MAX_CALL_ID_BYTES, MAX_CALLS, Result, function_name,
    identifier, key, only, string,
};
use serde_json::{Value, json};
use std::collections::HashMap;

// WorkBuddy attaches per-message tracing, queue, usage and display metadata
// (for example agent, messageId, usage, isMeta, queuePosition) that is never
// sent to the model. Unknown message fields are ignored unless they are Chat
// Completions semantic fields that this bridge cannot safely drop.
const SEMANTIC_MESSAGE_FIELDS: &[&str] = &[
    "audio",
    "content",
    "function_call",
    "name",
    "reasoning",
    "reasoning_content",
    "refusal",
    "role",
    "tool_call_id",
    "tool_calls",
];

/// Remove only fields the Codex projection ignores. Never walk user JSON,
/// function arguments, tool declarations, images or tool result payloads.
pub(crate) fn strip_message_metadata(messages: &mut [Value]) {
    for message in messages {
        let Some(fields) = message.as_object_mut() else {
            continue;
        };
        fields.retain(|k, _| SEMANTIC_MESSAGE_FIELDS.contains(&k.as_str()));
        if let Some(parts) = fields.get_mut("content").and_then(Value::as_array_mut) {
            for part in parts {
                if matches!(
                    part["type"].as_str(),
                    Some("text" | "input_text" | "output_text")
                ) && let Some(obj) = part.as_object_mut()
                {
                    obj.shift_remove("annotations");
                }
            }
        }
    }
}

/// A cancelled reasoning stream can leave an assistant placeholder before
/// the next user message. No visible item exists to project or replay. A
/// tool call, refusal or any other semantic field must still be validated.
pub(crate) fn prune_cancelled_turns(messages: &mut Vec<Value>) {
    let placeholder = |m: &Value| {
        m["role"] == "assistant"
            && only(
                m,
                &[
                    "role",
                    "content",
                    "reasoning",
                    "reasoning_content",
                    "tool_calls",
                ],
            )
            && (m["content"].is_null()
                || m["content"] == ""
                || m["content"].as_array().is_some_and(Vec::is_empty))
            && (m["tool_calls"].is_null() || m["tool_calls"].as_array().is_some_and(Vec::is_empty))
    };
    // Never elide an unfinished tail or alter the order of tool results.
    let Some(next_user) = messages.iter().rposition(|m| m["role"] == "user") else {
        return;
    };
    let mut index = 0;
    messages.retain(|m| {
        let keep = index >= next_user || !placeholder(m);
        index += 1;
        keep
    });
}

fn only_message(m: &Value, allowed: &[&str]) -> bool {
    m.as_object().is_some_and(|obj| {
        obj.keys().all(|k| {
            allowed.contains(&k.as_str()) || !SEMANTIC_MESSAGE_FIELDS.contains(&k.as_str())
        })
    })
}

// Text content parts may carry display-only annotations (for example citations
// WorkBuddy renders in the transcript). They are never sent to the model.
fn text_part(part: &Value) -> bool {
    part.as_object().is_some_and(|obj| {
        obj.keys()
            .all(|k| matches!(k.as_str(), "type" | "text" | "annotations"))
    })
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
            let updated = copy.get_or_insert_with(|| {
                // These fields are already excluded from the assistant
                // history proof and never participate in argument checks.
                Value::Object(
                    message
                        .as_object()
                        .unwrap()
                        .iter()
                        .filter(|(name, _)| {
                            !matches!(name.as_str(), "reasoning" | "reasoning_content")
                        })
                        .map(|(name, v)| (name.clone(), v.clone()))
                        .collect(),
                )
            });
            updated["tool_calls"][i]["function"]["arguments"] = Value::String(value);
        }
    }
    copy
}

pub(super) fn short_system(messages: &[Value]) -> bool {
    messages.len() > 1
        && messages[0]["role"] == "system"
        && messages[0]["content"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty() && s.len() <= 4096)
        && only_message(&messages[0], &["role", "content"])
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
    let content = value.as_array().ok_or("invalid message content")?;
    let mut parts = Vec::with_capacity(content.len());
    for part in content {
        match string(part, "type")? {
            "text" | "input_text" | "output_text" if text_part(part) => {
                parts.push(json!({"type":kind,"text":string(part,"text")?}));
            }
            "image_url"
                if matches!(role, "user" | "tool") && only(part, &["type", "image_url"]) =>
            {
                let image = &part["image_url"];
                if !only(image, &["url", "detail"]) {
                    return Err("unsupported image parameters");
                }
                let url = string(image, "url")?;
                if !url.starts_with("data:image/")
                    && !url.starts_with("https://")
                    && !url.starts_with("http://")
                {
                    return Err("unsupported image URL");
                }
                let mut item = json!({"type":"input_image","image_url":url});
                if let Some(detail) = image.get("detail") {
                    if !matches!(detail.as_str(), Some("high" | "low" | "auto" | "original")) {
                        return Err("invalid image detail");
                    }
                    item["detail"] = detail.clone();
                }
                parts.push(item);
            }
            _ => return Err("unsupported content part"),
        }
    }
    if parts.is_empty() {
        return Err("empty content list");
    }
    Ok(parts)
}

fn projected_message(role: &str, content: &Value) -> Result<Value> {
    // Move the completed parts into the envelope. Feeding the whole Vec to
    // json! would re-serialize its text and potentially large base64 images.
    let mut item = json!({"type":"message","role":role});
    item["content"] = Value::Array(content_parts(content, role)?);
    Ok(item)
}

pub(super) fn message_item(m: &Value) -> Result<Value> {
    if !only_message(m, &["role", "content"]) {
        return Err("unsupported message field");
    }
    let role = match string(m, "role")? {
        "system" | "developer" => "developer",
        "user" => "user",
        _ => return Err("unsupported role"),
    };
    projected_message(role, &m["content"])
}

pub(super) fn assistant_items(m: &Value, for_digest: bool) -> Result<Value> {
    if !only_message(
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
        return Err("unsupported assistant message");
    }
    let mut result = Vec::new();
    if !m["content"].is_null()
        && m["content"] != ""
        && !m["content"].as_array().is_some_and(Vec::is_empty)
    {
        result.push(projected_message("assistant", &m["content"])?);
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
                return Err("unsupported historical tool call");
            }
            let id = string(c, "id")?;
            let name = string(&c["function"], "name")?;
            let args = string(&c["function"], "arguments")?;
            if !identifier(id)
                || id.len() > MAX_CALL_ID_BYTES
                || !function_name(name)
                || args.len() > MAX_ARGUMENT_BYTES
            {
                return Err("invalid historical function call");
            }
            let parsed =
                crate::events::parse(args).map_err(|_| "invalid historical function call")?;
            if !parsed.is_object() {
                return Err("invalid historical function call");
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
        return Err("empty assistant message");
    }
    Ok(Value::Array(result))
}

pub(super) fn result_item(m: &Value) -> Result<Value> {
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
pub(super) fn batch_text(result: &Value) -> Option<&str> {
    let output = &result["content"];
    if let Some(text) = output.as_str() {
        return Some(text);
    }
    let [part] = output.as_array()?.as_slice() else {
        return None;
    };
    if !text_part(part)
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
pub(super) fn ordered_results<'a>(
    tail: &'a [Value],
    calls: &[Fingerprint],
) -> Result<Vec<&'a Value>> {
    if tail.len() != calls.len() {
        return Err("incomplete tool results");
    }
    let mut by_id = HashMap::with_capacity(tail.len());
    for m in tail {
        if m["role"] != "tool" || !only_message(m, &["role", "content", "tool_call_id"]) {
            return Err("invalid tool result");
        }
        if by_id.insert(key(string(m, "tool_call_id")?), m).is_some() {
            return Err("duplicate tool result");
        }
    }
    calls
        .iter()
        .map(|id| by_id.remove(id).ok_or("unknown tool result ID"))
        .collect()
}

pub(super) fn full_input(messages: &[Value]) -> Result<Vec<Value>> {
    let mut pending = Vec::new();
    let mut received = 0;
    let mut input = Vec::with_capacity(messages.len());
    for (i, m) in messages.iter().enumerate() {
        let role = string(m, "role")?;
        if role != "tool" && !pending.is_empty() {
            return Err("incomplete tool batch");
        }
        match role {
            "assistant" => {
                let Value::Array(items) = assistant_items(m, false)? else {
                    return Err("invalid assistant history");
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
                    return Err("unexpected or duplicate tool result");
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
        return Err("missing tool result");
    }
    Ok(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignores_workbuddy_message_metadata() {
        let user = json!({"role":"user","content":[{"type":"text","text":"hi"}],"agent":"a","conversationRequestId":"c","startsNewUserRequest":true,"clientMeta":{},"isMeta":true});
        assert_eq!(message_item(&user).unwrap()["role"], "user");
        let assistant = json!({"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"Read","arguments":"{}"}}],"reasoning":"thinking","agent":"a","usage":{},"codebuddy.ai/toolMode":"x","argumentsDisplayText":"{}","queuePosition":1,"queueTotal":1});
        let items = assistant_items(&assistant, true).unwrap();
        assert_eq!(items[0]["type"], "function_call");
        let tool = json!({"role":"tool","tool_call_id":"call_1","content":"ok","agent":"a","messageId":"m","model":"gpt-6.3-astra","traceId":"t","stepSeq":3});
        let input = full_input(&[assistant, tool]).unwrap();
        assert_eq!(input.len(), 2);
        assert_eq!(input[1]["type"], "function_call_output");
        // Unknown semantic fields are still rejected instead of being dropped.
        for bad in [
            json!({"role":"user","content":"hi","name":"x"}),
            json!({"role":"user","content":"hi","tool_calls":[]}),
            json!({"role":"assistant","content":"hi","name":"x"}),
            json!({"role":"tool","tool_call_id":"call_1","content":"ok","tool_calls":[]}),
        ] {
            let rejected = match bad["role"].as_str() {
                Some("user") | Some("system") | Some("developer") => message_item(&bad).is_err(),
                Some("assistant") => assistant_items(&bad, false).is_err(),
                _ => ordered_results(std::slice::from_ref(&bad), &[[0u8; 32]]).is_err(),
            };
            assert!(rejected, "semantic field must be rejected: {bad}");
        }
    }

    #[test]
    fn ignores_display_annotations_on_text_parts() {
        let assistant = json!({"role":"assistant","content":[{"type":"text","text":"see [1]","annotations":[{"type":"url_citation","url":"https://example.com"}]}],"agent":"a","traceId":"t"});
        let items = assistant_items(&assistant, false).unwrap();
        assert_eq!(
            items[0]["content"],
            json!([{"type":"output_text","text":"see [1]"}])
        );
        let user = json!({"role":"user","content":[{"type":"text","text":"hi","annotations":[]}],"startsNewUserRequest":true});
        assert_eq!(message_item(&user).unwrap()["role"], "user");
        let bad =
            json!({"role":"user","content":[{"type":"text","text":"hi","image_url":{"url":"x"}}]});
        assert!(message_item(&bad).is_err());
    }

    #[test]
    fn projection_preserves_large_image_text_and_wire_order() {
        let image = format!("data:image/png;base64,{}", "A".repeat(1 << 20));
        let msg = json!({"role":"user","content":[
            {"type":"text","text":"line 1\nline 2"},
            {"type":"image_url","image_url":{"url":image,"detail":"high"}}
        ]});
        let next = message_item(&msg).unwrap();
        let expected = json!({"type":"message","role":"user","content":[
            {"type":"input_text","text":"line 1\nline 2"},
            {"type":"input_image","image_url":image,"detail":"high"}
        ]});
        assert!(serde_json::to_vec(&next).unwrap() == serde_json::to_vec(&expected).unwrap());
        let assistant = json!({"role":"assistant","content":"Done"});
        let items = assistant_items(&assistant, false).unwrap();
        assert_eq!(
            items[0]["content"],
            json!([{"type":"output_text","text":"Done"}])
        );
        assert_eq!(items, assistant_items(&assistant, true).unwrap());
    }
}
