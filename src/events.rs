//! Per-create Responses stream decoder. No tool is exposed until the entire
//! response, including its terminal tool list, has passed validation.
use std::collections::HashSet;
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::protocol::{BATCH_LIMIT, MAX_ARGUMENT_BYTES, MAX_CALL_ID_BYTES, MAX_CALLS};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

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

#[derive(Default)]
struct Item {
    index: Option<u64>,
    id: String,
    call: String,
    kind: String,
    name: String,
    added: bool,
    done: bool,
    terminal: bool,
    commentary: bool,
    text: String,
    emitted_parts: HashSet<u64>,
    arguments: String,
    confirmed: bool,
    args_done: bool,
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
    previous: Option<String>,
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

    fn call_kind(&self) -> &'static str {
        if self.compact {
            "custom_tool_call"
        } else {
            "function_call"
        }
    }

    fn argument_limit(&self) -> usize {
        if self.batch || self.compact {
            // Allow framing overhead; each projected call must also fit by itself.
            (BATCH_LIMIT + 1) * MAX_ARGUMENT_BYTES
        } else {
            MAX_ARGUMENT_BYTES
        }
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

    pub fn push(&mut self, frame: &str) -> Checked<Step> {
        if self.ended {
            return Err(ORDER);
        }
        let step = self.consume(frame);
        if step.is_err() {
            self.ended = true
        }
        step
    }

    fn consume(&mut self, raw: &str) -> Checked<Step> {
        let event = parse(raw)?;
        let kind = event["type"].as_str().ok_or(INVALID)?;
        let mut step = Step::default();
        if kind == "responsesapi.websocket_timing" {
            if self.created_seen
                && event["response_id"]
                    .as_str()
                    .is_none_or(|rid| rid == self.response_id)
                && let Some(metrics) = event["timing_metrics"].as_object()
            {
                let mut observed = Map::new();
                for (k, v) in metrics {
                    if v.as_f64().is_some_and(|n| (0.0..9e15).contains(&n))
                        && matches!(
                            k.as_str(),
                            "num_engine_calls"
                                | "num_sampled_tokens_total"
                                | "engine_total_prompt_tokens_total"
                                | "client_tool_pause_total_ms"
                                | "server_timing_total_ms"
                                | "pre_inference_ms"
                                | "engine_service_total_ms"
                                | "engine_iapi_ttft_total_ms"
                                | "engine_service_ttft_total_ms"
                                | "engine_iapi_tbt_across_engine_calls_ms"
                                | "engine_service_tbt_across_engine_calls_ms"
                                | "responses_duration_excl_engine_and_client_tool_time_ms"
                                | "websocket_output_text_delta_count"
                                | "websocket_output_text_delta_tbt_ms"
                                | "xapi_validation_time_s"
                                | "total_turn_time_s"
                        )
                    {
                        observed.insert(k.clone(), v.clone());
                    }
                }
                if !observed.is_empty() {
                    self.timing_frames += 1;
                    self.timing = Value::Object(observed);
                }
            }
            return Ok(step);
        }
        if kind == "response.metadata" {
            // Metadata can precede response.created. It cannot start a response,
            // release an item, or overwrite an already established route.
            let rid = pair(
                string(&event, "response_id")?,
                string(&event["response"], "id")?,
            )?;
            if !rid.is_empty() && self.previous.as_deref() == Some(rid) {
                return Err(ID);
            }
            if !rid.is_empty() {
                bind(&mut self.response_id, rid)?;
            }
            if self.turn_state.is_none()
                && (self.created_seen || self.previous.is_none() || !rid.is_empty())
                && let Some(headers) = event["headers"].as_object()
            {
                let mut candidates = headers
                    .iter()
                    .filter(|(k, _)| k.eq_ignore_ascii_case(crate::transport::TURN_STATE));
                if let Some((_, v)) = candidates.next()
                    && candidates.next().is_none()
                {
                    let value = v
                        .as_str()
                        .or_else(|| v.as_array().filter(|a| a.len() == 1)?.first()?.as_str());
                    self.turn_state = value.and_then(crate::transport::checked_state);
                }
            }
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
        if let Some(n) = number(&event, "sequence_number")? {
            if self.seq.is_some_and(|last| n <= last) {
                return Err(ORDER);
            }
            self.seq = Some(n);
        }
        let resp = &event["response"];
        let rid = pair(string(&event, "response_id")?, string(resp, "id")?)?;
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
            "response.output_item.added" | "response.output_item.done" => {
                self.generated = true;
                let item = &event["item"];
                let t = item["type"].as_str().ok_or(INVALID)?;
                let i = self.slot(&event, item, t, None)?;
                self.set_item(
                    i,
                    item,
                    kind == "response.output_item.added",
                    false,
                    &mut step,
                )?;
            }
            "response.function_call_arguments.delta"
            | "response.function_call_arguments.done"
            | "response.custom_tool_call_input.delta"
            | "response.custom_tool_call_input.done" => {
                self.generated = true;
                let custom = kind.starts_with("response.custom_tool_call_input.");
                if custom != self.compact {
                    return Err(TOOL);
                }
                let i = self.slot(&event, &Value::Null, self.call_kind(), None)?;
                let limit = self.argument_limit();
                let item = &mut self.items[i];
                if item.done || item.args_done {
                    return Err(ORDER);
                }
                bind(&mut item.name, string(&event, "name")?)?;
                if kind.ends_with(".delta") {
                    if item.confirmed {
                        return Err(ORDER);
                    }
                    let delta = event["delta"].as_str().ok_or(TOOL)?;
                    if item.arguments.len().saturating_add(delta.len()) > limit {
                        return Err(TOOL);
                    }
                    item.arguments.push_str(delta);
                } else {
                    item.args_done = true;
                    item.confirm(
                        string(&event, if custom { "input" } else { "arguments" })?,
                        limit,
                    )?;
                }
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.output_text.done"
            | "response.refusal.done" => {
                self.generated = true;
                let i = self.slot(&event, &Value::Null, "message", None)?;
                let index = number(&event, "content_index")?.unwrap_or_default();
                let field = match kind {
                    "response.output_text.done" => "text",
                    "response.refusal.done" => "refusal",
                    _ => "delta",
                };
                let delta = string(&event, field)?;
                if !delta.is_empty() {
                    let first = self.items[i].emitted_parts.insert(index);
                    if first || field == "delta" {
                        self.items[i].text.push_str(delta);
                        self.emit(&mut step, delta, self.items[i].commentary);
                    }
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_summary_text.done" => {
                self.generated = true;
                let i = self.slot(&event, &Value::Null, "reasoning", None)?;
                let index = number(&event, "summary_index")?.unwrap_or_default();
                let streaming = kind.ends_with(".delta");
                let text = string(&event, if streaming { "delta" } else { "text" })?;
                if !text.is_empty() && (self.items[i].emitted_parts.insert(index) || streaming) {
                    self.emit(&mut step, text, true);
                }
            }
            _ => {
                if kind.ends_with(".delta") {
                    self.generated = true
                }
            }
        }
        Ok(step)
    }

    // Resolve independent aliases, never attributing an ambiguous delta to
    // whichever function happened to be announced last.
    fn slot(
        &mut self,
        event: &Value,
        item: &Value,
        kind: &str,
        ordinal: Option<usize>,
    ) -> Checked<usize> {
        if !matches!(kind, "message" | "reasoning") && kind != self.call_kind() {
            return Err(TOOL);
        }
        if kind == "custom_tool_call" {
            for source in [event, item] {
                if (!source["namespace"].is_null() && source["namespace"] != "functions")
                    || (source.get("name").is_some() && source["name"] != COMPACT)
                    || source.get("arguments").is_some()
                {
                    return Err(TOOL);
                }
            }
        }
        let index = number(event, "output_index")?;
        let id = pair(string(event, "item_id")?, string(item, "id")?)?;
        let call = pair(string(event, "call_id")?, string(item, "call_id")?)?;
        let mut found = None;
        for (n, s) in self.items.iter().enumerate() {
            if ((index.is_some() && s.index == index)
                || (!id.is_empty() && s.id == id)
                || (!call.is_empty() && s.call == call))
                && found.replace(n).is_some()
            {
                return Err(ID);
            }
        }
        if found.is_none()
            && let Some(n) = ordinal
        {
            found = self.items.iter().position(|s| s.index == Some(n as u64));
        }
        if found.is_none() && event["type"] != "response.output_item.added" {
            for (n, s) in self.items.iter().enumerate() {
                if s.terminal
                    || (s.done && ordinal.is_none())
                    || kind != s.kind
                    || (s.index.is_some() && index.is_some() && s.index != index)
                    || (!id.is_empty() && !s.id.is_empty() && id != s.id)
                    || (!call.is_empty() && !s.call.is_empty() && call != s.call)
                {
                    continue;
                }
                if found.replace(n).is_some() {
                    return Err(ID);
                }
            }
        }
        let i = match found {
            Some(n) => n,
            None => {
                if kind == "custom_tool_call" && self.items.iter().any(|s| s.kind == kind) {
                    return Err(BATCH);
                }
                if self.items.len() >= 512 {
                    return Err(INVALID);
                }
                self.items.push(Item::default());
                self.items.len() - 1
            }
        };
        let s = &mut self.items[i];
        if s.terminal || (s.done && ordinal.is_none()) {
            return Err(ORDER);
        }
        if let Some(index) = index {
            if s.index.is_some_and(|v| v != index) {
                return Err(ID);
            }
            s.index = Some(index);
        }
        bind(&mut s.id, id)?;
        bind(&mut s.call, call)?;
        bind(&mut s.kind, kind)?;
        Ok(i)
    }

    fn set_item(
        &mut self,
        i: usize,
        item: &Value,
        added: bool,
        terminal: bool,
        step: &mut Step,
    ) -> Checked<()> {
        let limit = self.argument_limit();
        let s = &mut self.items[i];
        if added {
            if s.added || s.done || s.args_done || !s.arguments.is_empty() {
                return Err(ORDER);
            }
            s.added = true
        } else {
            if !matches!(string(item, "status")?, "" | "completed") {
                return Err(INVALID);
            }
            if terminal {
                s.terminal = true
            } else {
                s.done = true
            }
        }
        match s.kind.as_str() {
            "function_call" | "custom_tool_call" => {
                let custom = s.kind == "custom_tool_call";
                if !custom && item.get("namespace").is_some_and(|v| !v.is_null()) {
                    return Err(TOOL);
                }
                bind(&mut s.name, string(item, "name")?)?;
                s.confirm(
                    string(item, if custom { "input" } else { "arguments" })?,
                    limit,
                )?;
            }
            "message" => {
                if !matches!(string(item, "role")?, "" | "assistant") {
                    return Err(INVALID);
                }
                if item["phase"] == "commentary" {
                    s.commentary = true
                }
                if !added {
                    let mut complete = String::new();
                    if let Some(parts) = item["content"].as_array() {
                        for p in parts {
                            match p["type"].as_str() {
                                Some("output_text") => complete.push_str(string(p, "text")?),
                                Some("refusal") => complete.push_str(string(p, "refusal")?),
                                _ => return Err(INVALID),
                            }
                        }
                    }
                    if !complete.is_empty() {
                        let suffix = complete
                            .strip_prefix(&s.text)
                            .ok_or("conflicting_output_text")?;
                        let commentary = s.commentary;
                        s.text.push_str(suffix);
                        self.emit(step, suffix, commentary);
                    }
                }
            }
            "reasoning" if !added => {
                // Never expose encrypted or raw reasoning. A terminal summary
                // can supply parts omitted from the streamed summary events.
                if let Some(parts) = item["summary"].as_array() {
                    for (n, p) in parts.iter().enumerate() {
                        if p["type"] == "summary_text"
                            && self.items[i].emitted_parts.insert(n as u64)
                        {
                            self.emit(step, string(p, "text")?, true);
                        }
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }

    fn emit(&mut self, step: &mut Step, text: &str, reasoning: bool) {
        if text.is_empty() {
            return;
        }
        let delta = if reasoning {
            json!({"role":"assistant","reasoning_content":text})
        } else {
            self.text.push_str(text);
            json!({"role":"assistant","content":text})
        };
        step.chunks.push(self.chunk(delta, None));
    }

    fn chunk(&self, delta: Value, finish: Option<&str>) -> Value {
        json!({"id":self.chat_id,"object":"chat.completion.chunk","model":self.model,"created":self.created,
            "service_tier":self.tier,"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    }

    fn finish(&mut self, resp: &Value, step: &mut Step) -> Checked<()> {
        if self.response_id.is_empty()
            || !matches!(string(resp, "status")?, "" | "completed")
            || !resp["error"].is_null()
            || !resp["incomplete_details"].is_null()
        {
            return Err(INVALID);
        }
        if !resp["output"].is_null() && !resp["output"].is_array() {
            return Err(INVALID);
        }
        let output = resp["output"].as_array().map(Vec::as_slice).unwrap_or(&[]);
        let mut order = Vec::new();
        for (ordinal, item) in output.iter().enumerate() {
            let kind = item["type"].as_str().ok_or(INVALID)?;
            let i = self.slot(&Value::Null, item, kind, Some(ordinal))?;
            self.set_item(i, item, false, true, step)?;
            if kind == self.call_kind() {
                order.push(i)
            }
        }
        for (i, item) in self.items.iter().enumerate() {
            if item.kind != self.call_kind() {
                continue;
            }
            if !item.confirmed
                || item.call.is_empty()
                || item.name.is_empty()
                || (!item.done && !item.terminal)
                || (!output.is_empty() && !item.terminal)
            {
                return Err(TOOL);
            }
            if output.is_empty() {
                order.push(i)
            }
        }
        if output.is_empty() {
            order.sort_by_key(|&i| self.items[i].index.unwrap_or(u64::MAX))
        }
        let (calls, outer) = self.calls(&order)?;
        if calls.is_empty() && self.text.is_empty() {
            return Err("empty_response");
        }
        let content = if self.text.is_empty() {
            Value::Null
        } else {
            Value::String(std::mem::take(&mut self.text))
        };
        let mut assistant = json!({"role":"assistant","content":content});
        let (delta, reason) = if calls.is_empty() {
            (json!({}), "stop")
        } else {
            assistant["tool_calls"] = Value::Array(calls.clone());
            let indexed: Vec<_> = calls
                .into_iter()
                .enumerate()
                .map(|(i, mut c)| {
                    c["index"] = json!(i);
                    c
                })
                .collect();
            (
                json!({"role":"assistant","tool_calls":indexed}),
                "tool_calls",
            )
        };
        let mut end = self.chunk(delta, Some(reason));
        if let Some(u) = resp.get("usage").filter(|v| v.is_object()) {
            let input = u["input_tokens"].as_u64().unwrap_or(0);
            let output = u["output_tokens"].as_u64().unwrap_or(0);
            end["usage"] = json!({"prompt_tokens":input,"completion_tokens":output,
                "total_tokens":u["total_tokens"].as_u64().unwrap_or(input.saturating_add(output)),
                "prompt_tokens_details":{"cached_tokens":u["input_tokens_details"]["cached_tokens"].as_u64().unwrap_or(0)},
                "completion_tokens_details":{"reasoning_tokens":u["output_tokens_details"]["reasoning_tokens"].as_u64().unwrap_or(0)}});
        }
        step.chunks.push(end);
        step.done = Some(Completed {
            response_id: self.response_id.clone(),
            assistant,
            outer_id: outer,
        });
        Ok(())
    }

    fn calls(&self, order: &[usize]) -> Checked<(Vec<Value>, Option<String>)> {
        let mut calls = Vec::new();
        if order.is_empty() {
            return Ok((calls, None));
        }
        if !self.batch && !self.compact {
            if order.len() > MAX_CALLS {
                return Err(TOOL);
            }
            let mut seen = HashSet::new();
            for &i in order {
                let item = &self.items[i];
                if !self.allowed.contains(&item.name)
                    || item.name == WRAPPER
                    || item.call.len() > MAX_CALL_ID_BYTES
                {
                    return Err(TOOL);
                }
                let args = parse(&item.arguments)?;
                if !args.is_object() || (order.len() > 1 && !seen.insert((&item.name, args))) {
                    return Err(TOOL);
                }
                calls.push(chat_call(&item.call, &item.name, &item.arguments));
            }
            return Ok((calls, None));
        }
        if order.len() != 1 {
            return Err(BATCH);
        }
        let outer = &self.items[order[0]];
        let expected = if self.compact { COMPACT } else { WRAPPER };
        if outer.name != expected {
            return Err(BATCH);
        }
        let body = parse(&outer.arguments)?;
        let list = if self.compact {
            body.as_array().ok_or(BATCH)?
        } else {
            if body.as_object().map(Map::len) != Some(1) {
                return Err(BATCH);
            }
            body["calls"].as_array().ok_or(BATCH)?
        };
        if !(1..=BATCH_LIMIT).contains(&list.len()) {
            return Err(BATCH);
        }
        // Value equality ignores object key order but preserves array order.
        // At most 16 borrowed pairs avoid cloning, sorting and serializing
        // every argument object a second time for duplicate detection.
        let mut seen = Vec::with_capacity(list.len());
        for (i, entry) in list.iter().enumerate() {
            let (name, args) = if self.compact {
                let [name, args] = entry.as_array().ok_or(BATCH)?.as_slice() else {
                    return Err(BATCH);
                };
                (name.as_str().ok_or(BATCH)?, args)
            } else {
                if entry.as_object().map(Map::len) != Some(2) {
                    return Err(BATCH);
                }
                (entry["name"].as_str().ok_or(BATCH)?, &entry["arguments"])
            };
            if name == WRAPPER
                || (self.compact && name == COMPACT)
                || !self.allowed.contains(name)
                || !args.is_object()
            {
                return Err(BATCH);
            }
            if seen.contains(&(name, args)) {
                return Err(BATCH);
            }
            seen.push((name, args));
            let arguments = args.to_string();
            if arguments.len() > MAX_ARGUMENT_BYTES {
                return Err(BATCH);
            }
            let id = Sha256::digest(format!("workbuddy-batch\0{}\0{}", outer.call, i));
            let id = format!("call_wb_{:x}", id);
            calls.push(chat_call(&id[..40], name, &arguments));
        }
        Ok((calls, Some(outer.call.clone())))
    }
}

impl Item {
    fn confirm(&mut self, value: &str, limit: usize) -> Checked<()> {
        if value.len() > limit {
            return Err(TOOL);
        }
        if value.is_empty() {
            return Ok(());
        }
        if !self.arguments.is_empty() && self.arguments != value {
            return Err(TOOL);
        }
        if self.arguments.is_empty() {
            self.arguments = value.to_owned()
        }
        self.confirmed = true;
        Ok(())
    }
}

fn chat_call(id: &str, name: &str, args: &str) -> Value {
    json!({"type":"function","id":id,"function":{"name":name,"arguments":args}})
}

// serde_json::Value normally keeps the last duplicate key. Reject ambiguity
// before looking at IDs, selecting a tool, or extracting any argument.
pub(crate) fn parse(raw: &str) -> Checked<Value> {
    serde_json::from_str::<Unique>(raw)
        .map(|v| v.0)
        .map_err(|_| INVALID)
}
struct Unique(Value);
struct UniqueVisitor;
impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(UniqueVisitor)
    }
}
impl<'de> Visitor<'de> for UniqueVisitor {
    type Value = Unique;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unambiguous JSON")
    }
    fn visit_unit<E: de::Error>(self) -> Result<Unique, E> {
        Ok(Unique(Value::Null))
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_string<E: de::Error>(self, v: String) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Unique, A::Error> {
        let mut out = Vec::new();
        while let Some(Unique(v)) = seq.next_element()? {
            out.push(v)
        }
        Ok(Unique(Value::Array(out)))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Unique, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if out.contains_key(&key) {
                return Err(de::Error::custom("duplicate key"));
            }
            let Unique(v) = map.next_value()?;
            out.insert(key, v);
        }
        Ok(Unique(Value::Object(out)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(batch: bool) -> Events {
        Events::new(
            "test-model",
            batch,
            HashSet::from(["lookup".to_owned()]),
            None,
        )
    }

    fn consume(events: &mut Events, event: Value) -> Step {
        events
            .push(&event.to_string())
            .expect("valid response event")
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
        let state =
            |s: &str| json!({"type":"response.metadata","headers":{"X-Codex-Turn-State":[s]}});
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
        let frame = json!({"type":"response.function_call_arguments.delta","item_id":"fc_a","delta": large});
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
            e.push(
                r#"{"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"x"}"#
            )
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
}
