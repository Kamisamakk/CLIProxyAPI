//! Per-create Responses stream decoder. No tool is exposed until the entire
//! response, including its terminal tool list, has passed validation.

mod delivery;
mod items;
mod json;
mod metadata;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;
use uuid::Uuid;

use self::items::Item;
pub(crate) use self::json::parse;

type Checked<T> = Result<T, &'static str>;
const INVALID: &str = "invalid_response_frame";
const ORDER: &str = "invalid_response_order";
const ID: &str = "conflicting_response_identity";
const TOOL: &str = "invalid_tool_call";
const BATCH: &str = "invalid_tool_batch";
const WRAPPER: &str = "workbuddy_batch";
const COMPACT: &str = "wb_calls";

#[derive(Debug, Default)]
pub struct Step {
    pub chunks: Vec<Value>,
    pub done: Option<Completed>,
}

#[derive(Debug)]
pub struct Completed {
    pub response_id: String,
    pub assistant: Value,
    pub outer_id: Option<String>,
}

pub struct Events {
    pub timing: Value,
    pub created_seen: bool,
    pub timing_frames: usize,
    pub turn_state: Option<String>,
    pub sent_state: bool,
    model: String,
    batch: bool,
    compact: bool,
    allowed: HashSet<String>,
    // The latest socket owner and the parent requested on this turn can
    // differ. A full rebuild on a reused connection has no requested parent.
    previous: Option<String>,
    expected_parent: Option<String>,
    response_id: String,
    chat_id: String,
    created: u64,
    seq: Option<u64>,
    started: bool,
    generated: bool,
    ended: bool,
    items: Vec<Item>,
    text: String,
    tier: String,
}

fn string<'a>(v: &'a Value, k: &str) -> Checked<&'a str> {
    match &v[k] {
        Value::Null => Ok(""),
        Value::String(s) => Ok(s),
        _ => Err(INVALID),
    }
}
fn number(v: &Value, k: &str) -> Checked<Option<u64>> {
    if v[k].is_null() {
        return Ok(None);
    }
    v[k].as_u64().map(Some).ok_or(INVALID)
}
fn pair<'a>(left: &'a str, right: &'a str) -> Checked<&'a str> {
    if left.is_empty() {
        return Ok(right);
    }
    if !right.is_empty() && left != right {
        return Err(ID);
    }
    Ok(left)
}
fn bind(value: &mut String, new: &str) -> Checked<()> {
    if new.is_empty() {
        return Ok(());
    }
    if new.len() > 256 || !new.bytes().all(|c| c.is_ascii_graphic()) {
        return Err(ID);
    }
    if value.is_empty() {
        value.push_str(new)
    } else if value != new {
        return Err(ID);
    }
    Ok(())
}

impl Events {
    /// Enable the JSON tuple grammar for this create only. Never evaluate a
    /// tool's input as source code or dispatch any tool from this decoder.
    pub fn compact(mut self, enabled: bool) -> Self {
        self.compact = enabled;
        self
    }

    /// Set this from the finalized outbound create, never from the client.
    /// Some upstreams omit the parent in valid incremental responses.
    pub fn expected_parent(mut self, parent: Option<&str>) -> Self {
        self.expected_parent = parent.map(str::to_owned);
        self
    }

    pub fn new(model: &str, batch: bool, allowed: HashSet<String>, previous: Option<&str>) -> Self {
        Self {
            timing: Value::Null,
            created_seen: false,
            timing_frames: 0,
            turn_state: None,
            sent_state: false,
            model: model.into(),
            batch,
            compact: false,
            allowed,
            previous: previous.map(str::to_owned),
            expected_parent: None,
            response_id: String::new(),
            chat_id: format!("chatcmpl-{}", Uuid::new_v4().simple()),
            created: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            seq: None,
            started: false,
            generated: false,
            ended: false,
            items: Vec::new(),
            text: String::new(),
            tier: "auto".into(),
        }
    }

    /// The raw-frame entry point keeps duplicate-key rejection and poisoning
    /// on malformed input. All state transitions happen in push_value.
    pub fn push(&mut self, frame: &str) -> Checked<Step> {
        if self.ended {
            return Err(ORDER);
        }
        let value = parse(frame).inspect_err(|_| self.ended = true)?;
        self.push_value(&value)
    }

    /// Accept an event previously decoded with events::parse. A decoder that
    /// silently overwrites duplicate JSON fields is not safe at this boundary.
    pub fn push_value(&mut self, event: &Value) -> Checked<Step> {
        if self.ended {
            return Err(ORDER);
        }
        self.consume(event).inspect_err(|_| self.ended = true)
    }

    fn consume(&mut self, event: &Value) -> Checked<Step> {
        if let Some(expected) = self.expected_parent.as_deref() {
            for supplied in [
                &event["response"]["previous_response_id"],
                &event["previous_response_id"],
            ] {
                if !supplied.is_null()
                    && !supplied
                        .as_str()
                        .is_some_and(|s| s.is_empty() || s == expected)
                {
                    return Err("wrong_parent");
                }
            }
        }
        let kind = event["type"].as_str().ok_or(INVALID)?;
        let mut step = Step::default();
        if kind == "responsesapi.websocket_timing" {
            self.observe_timing(event);
            return Ok(step);
        }
        if kind == "response.metadata" {
            self.observe_metadata(event)?;
            return Ok(step);
        }
        if kind == "response.created" {
            self.created_seen = true;
        }
        if kind != "error" && !kind.starts_with("response.") {
            return Ok(step);
        }
        if kind == "response.created" && self.started {
            return Err(ORDER);
        }
        if !self.started
            && self.previous.is_some()
            && !matches!(
                kind,
                "error" | "response.failed" | "response.cancelled" | "response.canceled"
            )
            && (kind != "response.created"
                || event["response"]["id"].as_str().is_none_or(str::is_empty))
        {
            return Err(ID);
        }
        self.started = true;
        if let Some(n) = number(event, "sequence_number")? {
            if self.seq.is_some_and(|last| n <= last) {
                return Err(ORDER);
            }
            self.seq = Some(n);
        }
        let resp = &event["response"];
        let rid = pair(string(event, "response_id")?, string(resp, "id")?)?;
        if !rid.is_empty() && self.previous.as_deref() == Some(rid) {
            return Err(ID);
        }
        bind(&mut self.response_id, rid)?;
        if let Some(t) = resp["service_tier"].as_str() {
            if !matches!(t, "default" | "auto") {
                return Err("unexpected_service_tier");
            }
            self.tier = t.to_owned();
        }
        match kind {
            "error" | "response.failed" | "response.cancelled" | "response.canceled" => {
                if !self.generated
                    && [
                        &event["code"],
                        &event["error"]["code"],
                        &resp["error"]["code"],
                    ]
                    .iter()
                    .any(|v| v.as_str() == Some("previous_response_not_found"))
                {
                    return Err("previous_response_not_found");
                }
                return Err("upstream_response_failed");
            }
            "response.incomplete" => return Err("incomplete_response"),
            "response.completed" | "response.done" => {
                if !event["error"].is_null() {
                    return Err("upstream_response_failed");
                }
                self.ended = true;
                self.finish(resp, &mut step)?;
            }
            _ => self.observe_item(kind, event, &mut step)?,
        }
        Ok(step)
    }
}
