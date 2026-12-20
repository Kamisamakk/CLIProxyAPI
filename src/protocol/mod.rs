//! WorkBuddy Chat to Codex Responses framing. A History belongs to exactly one
//! live connection, caller and account. The owner resets it on any socket loss.
mod messages;
mod options;
#[cfg(test)]
mod tests;
mod tools;

use crate::history::{Summary, feed};
pub(crate) use messages::canonical_calls;
use messages::{
    assistant_items, batch_text, full_input, message_item, ordered_results, result_item,
    short_system,
};
use options::request_options;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use tools::{Tools, batch_declaration, compact_declaration};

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

impl History {
    #[cfg(test)]
    pub fn prepare(&self, request: &Value, cache_key: &str) -> Result<Plan> {
        self.prepare_for(request, cache_key, ToolWire::Batch)
    }
    pub fn boundary(&self) -> Option<usize> {
        self.previous.as_ref().map(|p| p.request.count)
    }
    #[cfg(test)]
    pub fn prepare_for(
        &self,
        request: &Value,
        cache_key: &str,
        protocol: ToolWire,
    ) -> Result<Plan> {
        let summary = Summary::new(&request["messages"], self.boundary(), false);
        self.plan(request, cache_key, protocol, &summary)
    }
    pub fn plan(
        &self,
        request: &Value,
        cache_key: &str,
        protocol: ToolWire,
        summary: &Summary,
    ) -> Result<Plan> {
        let messages = request["messages"]
            .as_array()
            .filter(|m| !m.is_empty())
            .ok_or("missing Chat messages")?;
        let mut wire = request_options(request, cache_key)?;
        let tools = Tools::parse(request)?;
        let (prefix, previous_prefix) = summary.keys(self.boundary());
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
        let lite_text = request["model"] == "gpt-6.3-astra"
            && request
                .get("tools")
                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
            && request.get("tool_choice").is_none()
            && historical_ids.is_empty()
            && messages.iter().all(|m| {
                let c = &m["content"];
                c.is_string()
                    || c.as_array().is_some_and(|parts| {
                        !parts.is_empty()
                            && parts.iter().all(|p| {
                                matches!(
                                    p["type"].as_str(),
                                    Some("text" | "input_text" | "output_text")
                                ) && p["text"].is_string()
                                    && only(p, &["type", "text"])
                            })
                    })
            });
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
        // A new image can change the wire policy even when the client's
        // explicit options are unchanged. Never mix the two parent modes.
        options.update([u8::from(lite_text)]);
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
