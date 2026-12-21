//! Validate caller options and build the model-facing Responses request envelope.
use super::{Result, identifier, only, string};
use serde_json::{Value, json};

pub(super) fn request_options(request: &Value, cache_key: &str) -> Result<Value> {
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
    // WorkBuddy sends "none" for some tool-less title and summary requests.
    // The wire format does not identify the originating UI operation, so this
    // compatibility rule covers all tool-less requests with explicit "none".
    let effort = if effort == "none" && request["tools"].as_array().is_none_or(Vec::is_empty) {
        "low"
    } else {
        effort
    };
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

/// Hash the validated, effective generation options *before* inserting the
/// input, parent or per-turn IDs. This is an in-memory continuation proof,
/// never an alternate idempotency key. All request fields must already have
/// passed request_options and Tools::parse.
pub(super) fn continuation_key(
    request: &Value,
    envelope: &Value,
    protocol: super::ToolWire,
    lite_text: bool,
    batch_capable: bool,
) -> super::Fingerprint {
    use crate::history::feed;
    use sha2::{Digest, Sha256};

    let mut hash = Sha256::new();
    // The envelope includes resolved effort, model, tier, token limit, cache
    // key and parallel policy. Downstream stream options cannot change it.
    feed(&mut hash, envelope, false);
    // Retain the complete inventory including schema and the original order.
    // Empty tools and an omitted inventory have identical wire semantics.
    let inventory = request
        .get("tools")
        .filter(|t| t.as_array().is_some_and(|v| !v.is_empty()));
    feed(&mut hash, inventory.unwrap_or(&Value::Null), false);
    // Lite text always emits auto. Keep explicit choices distinct everywhere
    // else: a recovered tool history may require the ordinary function route.
    if !lite_text {
        feed(&mut hash, &request["tool_choice"], false);
    }
    hash.update([protocol as u8, u8::from(lite_text), u8::from(batch_capable)]);
    hash.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn base(effort: &str) -> Value {
        json!({"model":"gpt-6.3-astra","messages":[{"role":"user","content":"hi"}],"reasoning_effort":effort})
    }
    #[test]
    fn clamps_none_only_for_tool_less_auxiliary_requests() {
        assert_eq!(
            request_options(&base("none"), "k").unwrap()["reasoning"]["effort"],
            "low"
        );
        let mut with_tools = base("none");
        with_tools["tools"] =
            json!([{"type":"function","function":{"name":"Read","parameters":{"type":"object"}}}]);
        assert_eq!(
            request_options(&with_tools, "k").unwrap()["reasoning"]["effort"],
            "none"
        );
        for effort in ["low", "medium", "high", "xhigh", "max"] {
            assert_eq!(
                request_options(&base(effort), "k").unwrap()["reasoning"]["effort"],
                effort
            );
        }
    }
}
