//! A single Chat Completions response. Text can stream immediately; no tool
//! leaves the decoder until both the finish reason and transport end agree.
use crate::core::{Batch, Delta, Terminal};
use crate::events::parse;
use crate::protocol::{MAX_ARGUMENT_BYTES, MAX_CALL_ID_BYTES, MAX_CALLS};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

type Checked<T> = Result<T, &'static str>;
const FRAME: &str = "invalid_response_frame";
const ORDER: &str = "invalid_response_order";
const ID: &str = "conflicting_response_identity";
const TOOL: &str = "invalid_tool_call";
const INCOMPLETE: &str = "incomplete_response";
const LIMIT: usize = 16 << 20;

struct Function {
    id: String,
    name: String,
    arguments: String,
}

pub(crate) struct Decoder {
    model: String,
    aliases: Vec<String>,
    returned: Option<String>,
    id: Option<String>,
    sequence: Option<u64>,
    text: String,
    calls: BTreeMap<usize, Function>,
    usage: Option<Value>,
    bytes: usize,
    finished: bool,
    closed: bool,
}

impl Decoder {
    pub(crate) fn new(upstream_model: &str) -> Self {
        Self {
            model: upstream_model.to_owned(),
            aliases: Vec::new(),
            returned: None,
            id: None,
            sequence: None,
            text: String::new(),
            calls: BTreeMap::new(),
            usage: None,
            bytes: 0,
            finished: false,
            closed: false,
        }
    }

    pub fn with_aliases(mut self, models: &[String]) -> Self {
        self.aliases = models.to_vec();
        self
    }
    pub(crate) fn push(&mut self, raw: &str) -> Checked<Batch> {
        self.consume(raw, true)
    }

    pub(crate) fn complete(&mut self, raw: &str) -> Checked<Batch> {
        self.consume(raw, false)
    }

    fn consume(&mut self, raw: &str, stream: bool) -> Checked<Batch> {
        if self.closed {
            return Err(ORDER);
        }
        let result = self.decode(raw, stream);
        if result.is_err() {
            self.closed = true;
            self.calls.clear();
            self.text = String::new();
            self.usage = None;
        }
        result
    }

    fn decode(&mut self, raw: &str, stream: bool) -> Checked<Batch> {
        if !stream && self.id.is_some() {
            return Err(ORDER);
        }
        let mut batch = Batch::default();
        if stream && raw.trim() == "[DONE]" {
            batch.terminal = Some(self.finish()?);
            return Ok(batch);
        }
        if raw.len() > LIMIT {
            return Err(FRAME);
        }
        let mut frame = parse(raw)?;
        if !frame.is_object() || !frame["error"].is_null() {
            return Err(FRAME);
        }
        let kind = if stream {
            "chat.completion.chunk"
        } else {
            "chat.completion"
        };
        if frame.get("object").is_some_and(|v| v != kind) {
            return Err(ID);
        }
        if let Some(value) = frame.get("model") {
            let model = value.as_str().ok_or(ID)?;
            if (model != self.model && !self.aliases.iter().any(|allowed| allowed == model))
                || self.returned.as_deref().is_some_and(|prior| prior != model)
            {
                return Err(ID);
            }
            if self.returned.is_none() {
                self.returned = Some(model.to_owned());
            }
        }
        if !frame["service_tier"].is_null() && frame["service_tier"] != "default" {
            return Err("unexpected_service_tier");
        }
        let id = frame["id"]
            .as_str()
            .filter(|v| valid_id(v, 256))
            .ok_or(ID)?;
        match self.id.as_deref() {
            Some(old) if old != id => return Err(ID),
            None => self.id = Some(id.to_owned()),
            _ => {}
        }
        if let Some(v) = frame.get("sequence_number") {
            let seq = v.as_u64().ok_or(ORDER)?;
            if self.sequence.is_some_and(|prior| seq <= prior) {
                return Err(ORDER);
            }
            self.sequence = Some(seq);
        }
        let n = frame["choices"].as_array().ok_or(FRAME)?.len();
        let has_usage = !frame["usage"].is_null();
        if has_usage {
            if self.usage.is_some() || !frame["usage"].is_object() {
                return Err(FRAME);
            }
            for name in ["prompt_tokens", "completion_tokens", "total_tokens"] {
                if frame["usage"].get(name).is_some_and(|v| !v.is_u64()) {
                    return Err(FRAME);
                }
            }
            // Treat provider usage as untrusted. Never forward arbitrary nested
            // metadata or log strings in numeric fields.
            let usage = frame["usage"].take();
            let mut keep = json!({});
            for name in ["prompt_tokens", "completion_tokens", "total_tokens"] {
                if let Some(n) = usage[name].as_u64() {
                    keep[name] = json!(n);
                }
            }
            for (container, field) in [
                ("prompt_tokens_details", "cached_tokens"),
                ("completion_tokens_details", "reasoning_tokens"),
            ] {
                if let Some(n) = usage[container][field].as_u64() {
                    keep[container] = json!({(field):n});
                }
            }
            self.usage = Some(keep);
        }
        if self.finished {
            // include_usage sends one extra, empty choices array before DONE.
            return if n == 0 && has_usage {
                Ok(batch)
            } else {
                Err(ORDER)
            };
        }
        if n != 1 {
            return Err(FRAME);
        }
        let choice = &frame["choices"][0];
        if !choice.is_object()
            || choice.get("index").is_some_and(|v| v.as_u64() != Some(0))
            || !choice["error"].is_null()
            || choice
                .get(if stream { "message" } else { "delta" })
                .is_some()
        {
            return Err(FRAME);
        }
        let reason = &choice["finish_reason"];
        if !choice["native_finish_reason"].is_null() && choice["native_finish_reason"] != *reason {
            return Err(ORDER);
        }
        let message = &choice[if stream { "delta" } else { "message" }];
        if message.is_object() {
            self.message(message, stream, &mut batch)?;
        } else if !stream || !message.is_null() || reason.is_null() {
            return Err(FRAME);
        }
        if !reason.is_null() {
            match reason.as_str() {
                Some("stop") if self.calls.is_empty() => {}
                Some("tool_calls") if !self.calls.is_empty() => {}
                _ => return Err(INCOMPLETE),
            }
            self.finished = true;
        } else if !stream || has_usage {
            return Err(INCOMPLETE);
        }
        if !stream {
            batch.terminal = Some(self.finish()?);
        }
        Ok(batch)
    }

    fn message(&mut self, m: &Value, stream: bool, batch: &mut Batch) -> Checked<()> {
        if (!stream || !m["role"].is_null()) && m["role"] != "assistant" {
            return Err(FRAME);
        }
        if !m["function_call"].is_null() || !m["audio"].is_null() {
            return Err(FRAME);
        }
        if !m["reasoning"].is_null() && !m["reasoning_content"].is_null() {
            return Err(FRAME);
        }
        for field in ["reasoning_content", "reasoning", "content", "refusal"] {
            if m[field].is_null() {
                continue;
            }
            let piece = m[field].as_str().ok_or(FRAME)?;
            if piece.is_empty() {
                continue;
            }
            self.account(piece.len())?;
            if field == "content" || field == "refusal" {
                self.text.push_str(piece);
                batch.deltas.push(Delta::Text(piece.to_owned()));
            } else {
                batch.deltas.push(Delta::Reasoning(piece.to_owned()));
            }
        }
        if !m["tool_calls"].is_null() {
            let calls = m["tool_calls"].as_array().ok_or(TOOL)?;
            if calls.len() > MAX_CALLS {
                return Err(TOOL);
            }
            let mut seen = HashSet::new();
            for (position, call) in calls.iter().enumerate() {
                let index = match call.get("index") {
                    None if !stream => position,
                    Some(n) => usize::try_from(n.as_u64().ok_or(TOOL)?).map_err(|_| TOOL)?,
                    None => return Err(TOOL),
                };
                if index >= MAX_CALLS || !seen.insert(index) {
                    return Err(TOOL);
                }
                self.fragment(index, call)?;
            }
        }
        Ok(())
    }

    fn account(&mut self, n: usize) -> Checked<()> {
        self.bytes = self
            .bytes
            .checked_add(n)
            .filter(|v| *v <= LIMIT)
            .ok_or(FRAME)?;
        Ok(())
    }

    fn fragment(&mut self, index: usize, call: &Value) -> Checked<()> {
        let f = &call["function"];
        if !only(call, &["index", "id", "type", "function"])
            || !only(f, &["name", "arguments"])
            || (!call["type"].is_null() && call["type"] != "function")
        {
            return Err(TOOL);
        }
        let args = match f.get("arguments") {
            Some(v) => v.as_str().ok_or(TOOL)?,
            None => "",
        };
        self.account(args.len())?;
        if args.len() > MAX_ARGUMENT_BYTES {
            return Err(TOOL);
        }
        if let Some(prior) = self.calls.get_mut(&index) {
            // One announcement per index; later pieces may repeat the ID
            // but must never rename the function or introduce another ID.
            // Some SDKs serialize absent fields as explicit nulls.
            if (!call["id"].is_null() && call["id"] != prior.id.as_str())
                || !f["name"].is_null()
                || args.is_empty()
                || prior.arguments.len() + args.len() > MAX_ARGUMENT_BYTES
            {
                return Err(TOOL);
            }
            prior.arguments.push_str(args);
            return Ok(());
        }
        let id = call["id"]
            .as_str()
            .filter(|v| valid_id(v, MAX_CALL_ID_BYTES))
            .ok_or(TOOL)?;
        let name = f["name"].as_str().filter(|v| valid_name(v)).ok_or(TOOL)?;
        if call["type"] != "function" || self.calls.values().any(|p| p.id == id) {
            return Err(TOOL);
        }
        self.calls.insert(
            index,
            Function {
                id: id.to_owned(),
                name: name.to_owned(),
                arguments: args.to_owned(),
            },
        );
        Ok(())
    }

    fn finish(&mut self) -> Checked<Terminal> {
        if !self.finished {
            return Err(INCOMPLETE);
        }
        if self.calls.is_empty() && self.text.is_empty() {
            return Err("empty_response");
        }
        let mut assistant = json!({"role":"assistant","content":null});
        if !self.text.is_empty() {
            assistant["content"] = Value::String(std::mem::take(&mut self.text));
        }
        if !self.calls.is_empty() {
            let mut calls = Vec::with_capacity(self.calls.len());
            let mut seen = HashSet::new();
            for (pos, (index, f)) in std::mem::take(&mut self.calls).into_iter().enumerate() {
                let parsed = parse(&f.arguments)?;
                if pos != index || !parsed.is_object() || !seen.insert((f.name.clone(), parsed)) {
                    return Err(TOOL);
                }
                let mut item = json!({"type":"function","id":f.id,"function":{"name":f.name}});
                item["function"]["arguments"] = Value::String(f.arguments);
                calls.push(item);
            }
            assistant["tool_calls"] = Value::Array(calls);
        }
        self.closed = true;
        Ok(Terminal {
            id: self.id.take().ok_or(ID)?,
            assistant,
            usage: self.usage.take(),
        })
    }
}

fn valid_id(id: &str, limit: usize) -> bool {
    !id.is_empty() && id.len() <= limit && id.bytes().all(|b| b.is_ascii_graphic())
}
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn only(value: &Value, fields: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|m| m.keys().all(|k| fields.contains(&k.as_str())))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(delta: Value, reason: Value) -> Value {
        json!({"id":"chat-1","object":"chat.completion.chunk","model":"test-model","service_tier":"default",
            "choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
    }
    fn call(index: usize, id: &str, args: &str) -> Value {
        json!({"index":index,"type":"function","id":id,"function":{"name":"lookup","arguments":args}})
    }
    fn tools(calls: Value) -> Value {
        chunk(json!({"role":"assistant","tool_calls":calls}), Value::Null)
    }
    fn end() -> Value {
        chunk(json!({}), json!("tool_calls"))
    }
    fn whole(message: Value, reason: &str) -> Value {
        json!({"id":"chat-1","object":"chat.completion","model":"test-model",
            "choices":[{"index":0,"message":message,"finish_reason":reason}],
            "usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}})
    }
    fn pending(d: &mut Decoder, frame: Value) {
        let b = d.push(&frame.to_string()).unwrap();
        assert!(b.deltas.is_empty() && b.terminal.is_none());
    }
    fn poisoned(d: &mut Decoder) {
        assert!(d.push("[DONE]").is_err());
        assert!(
            d.complete(&whole(json!({"role":"assistant","content":"no"}), "stop").to_string())
                .is_err()
        );
    }

    #[test]
    fn accept_explicit_snapshot_and_filter_usage() {
        let mut decoder = Decoder::new("model").with_aliases(&["snapshot".to_string()]);
        let frame = json!({"id":"one","model":"snapshot","choices":[{"index":0,"message":{"role":"assistant","content":"value"},"finish_reason":"stop"}],
            "usage":{"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":7,"other":"hidden"},"secret":"hidden"}});
        let end = decoder
            .complete(&frame.to_string())
            .unwrap()
            .terminal
            .unwrap();
        assert_eq!(
            end.usage.unwrap(),
            json!({"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":7}})
        );
        assert!(Decoder::new("model").complete(&frame.to_string()).is_err());
    }
    #[test]
    fn reorder_parallel_fragments_and_wait_for_usage_and_done() {
        let mut d = Decoder::new("test-model");
        pending(
            &mut d,
            tools(json!([call(1, "b", "{\"q\":"), call(0, "a", "")])),
        );
        pending(
            &mut d,
            tools(json!([{"index":0,"function":{"arguments":"{\"q\":"}}])),
        );
        pending(
            &mut d,
            tools(json!([
                {"index":1,"id":"b","function":{"arguments":"\"second\"}"}},
                {"index":0,"function":{"arguments":"\"first\"}"}}
            ])),
        );
        pending(&mut d, end());
        pending(
            &mut d,
            json!({"id":"chat-1","choices":[],"usage":{"total_tokens":12}}),
        );
        let batch = d.push("[DONE]").unwrap();
        assert!(batch.deltas.is_empty());
        let t = batch.terminal.unwrap();
        assert_eq!(t.id, "chat-1");
        assert_eq!(t.usage, Some(json!({"total_tokens":12})));
        let out = t.assistant;
        assert_eq!(out["role"], "assistant");
        assert!(out["content"].is_null());
        let calls = out["tool_calls"].as_array().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["id"], "a");
        assert_eq!(calls[1]["id"], "b");
        assert_eq!(calls[0]["function"]["arguments"], r#"{"q":"first"}"#);
        assert_eq!(calls[1]["function"]["arguments"], r#"{"q":"second"}"#);
        assert!(calls.iter().all(|v| v.get("index").is_none()));
        poisoned(&mut d);
    }

    #[test]
    fn null_metadata_is_only_valid_for_an_already_bound_index() {
        let tail = tools(json!([{"index":0,"id":null,"type":null,
            "function":{"name":null,"arguments":"{}"}}]));
        let mut d = Decoder::new("test-model");
        assert!(d.push(&tail.to_string()).is_err());
        poisoned(&mut d);
        let mut d = Decoder::new("test-model");
        pending(&mut d, tools(json!([call(0, "a", "")])));
        pending(&mut d, tail);
        pending(&mut d, end());
        let t = d.push("[DONE]").unwrap().terminal.unwrap();
        assert_eq!(t.assistant["tool_calls"][0]["id"], "a");
        assert_eq!(t.assistant["tool_calls"][0]["function"]["arguments"], "{}");
    }

    #[test]
    fn text_and_reasoning_stream_without_exposing_tools() {
        let mut d = Decoder::new("test-model");
        let b = d
            .push(
                &chunk(
                    json!({"role":"assistant","reasoning_content":"note"}),
                    Value::Null,
                )
                .to_string(),
            )
            .unwrap();
        assert!(matches!(b.deltas.as_slice(),[Delta::Reasoning(s)] if s=="note"));
        assert!(b.terminal.is_none());
        let b = d
            .push(
                &chunk(
                    json!({"content":"answer","tool_calls":[call(0,"a","{}")]}),
                    json!("tool_calls"),
                )
                .to_string(),
            )
            .unwrap();
        assert!(matches!(b.deltas.as_slice(),[Delta::Text(s)] if s=="answer"));
        assert!(b.terminal.is_none());
        let t = d.push("[DONE]").unwrap().terminal.unwrap();
        assert_eq!(t.assistant["content"], "answer");
        assert!(t.assistant.get("reasoning_content").is_none());
        assert!(t.usage.is_none());
    }

    #[test]
    fn complete_text_and_unindexed_tools() {
        let mut d = Decoder::new("test-model");
        let one = whole(
            json!({"role":"assistant","reasoning":"note","content":"answer"}),
            "stop",
        );
        let b = d.complete(&one.to_string()).unwrap();
        assert!(
            matches!(b.deltas.as_slice(),[Delta::Reasoning(r),Delta::Text(t)] if r=="note" && t=="answer")
        );
        assert_eq!(b.terminal.unwrap().assistant["content"], "answer");
        poisoned(&mut d);
        let plain = json!({"role":"assistant","content":null,"tool_calls":[
           {"id":"a","type":"function","function":{"name":"lookup","arguments":"{}"}}
        ]});
        let b = Decoder::new("test-model")
            .complete(&whole(plain.clone(), "tool_calls").to_string())
            .unwrap();
        assert_eq!(b.terminal.unwrap().assistant, plain);
    }

    #[test]
    fn wrong_identity_and_out_of_order_frames_poison_the_stream() {
        for change in [
            json!({"id":"other"}),
            json!({"model":"other"}),
            json!({"service_tier":"priority"}),
            json!({"service_tier":"auto"}),
            json!({"sequence_number":2}),
            json!({"sequence_number":1}),
            json!({"object":"chat.completion"}),
            json!({"choices":[]}),
            json!({"error":{"message":"private"}}),
        ] {
            let mut d = Decoder::new("test-model");
            let mut first = tools(json!([call(0, "a", "{}")]));
            first["sequence_number"] = json!(2);
            pending(&mut d, first);
            let mut bad = end();
            for (k, v) in change.as_object().unwrap() {
                bad[k] = v.clone()
            }
            let err = d.push(&bad.to_string()).err().unwrap();
            assert!(!err.contains("private"));
            poisoned(&mut d);
        }
        let mut d = Decoder::new("test-model");
        pending(&mut d, tools(json!([call(0, "a", "{}")])));
        pending(&mut d, end());
        assert!(d.push(&end().to_string()).is_err());
        poisoned(&mut d);
    }

    #[test]
    fn conflicting_identity_and_duplicate_indexes_never_escape() {
        for bad in [
            json!([call(0, "a", "{}")]),
            json!([call(1, "a", "{}")]),
            json!([call(1, "b", "{}"), call(1, "c", "{}")]),
            json!([call(MAX_CALLS, "x", "{}")]),
            json!([{"index":0,"id":"b","function":{"arguments":"{}"}}]),
            json!([{"index":0,"function":{"name":"other","arguments":"{}"}}]),
            json!([{"index":1,"function":{"arguments":"{}"}}]),
            json!([{"index":-1,"function":{"arguments":"{}"}}]),
            json!([{"index":0,"type":"custom","function":{"arguments":"{}"}}]),
            json!([{"index":0,"function":{"arguments":{"x":1}}}]),
        ] {
            let mut d = Decoder::new("test-model");
            pending(&mut d, tools(json!([call(0, "a", "")])));
            assert!(d.push(&tools(bad).to_string()).is_err());
            poisoned(&mut d);
        }
    }

    #[test]
    fn malformed_tools_or_missing_end_are_not_delivered() {
        for calls in [
            json!([call(1, "gap", "{}")]),
            json!([call(0, "a", "{}"), call(1, "b", "{")]),
            json!([call(0, "a", "[]")]),
            json!([call(0, "a", r#"{"x":1,"\u0078":2}"#)]),
            json!([
                call(0, "a", r#"{"x":1,"b":2}"#),
                call(1, "b", r#"{"b":2,"x":1}"#)
            ]),
        ] {
            let mut d = Decoder::new("test-model");
            pending(&mut d, tools(calls));
            pending(&mut d, end());
            poisoned(&mut d);
        }
        for reason in ["length", "content_filter", "stop", "function_call"] {
            let mut d = Decoder::new("test-model");
            pending(&mut d, tools(json!([call(0, "a", "{}")])));
            assert!(
                d.push(&chunk(json!({}), json!(reason)).to_string())
                    .is_err()
            );
            poisoned(&mut d);
        }
        let mut d = Decoder::new("test-model");
        pending(&mut d, tools(json!([call(0, "a", "{}")])));
        poisoned(&mut d);
    }

    #[test]
    fn invalid_complete_and_oversized_calls_fail_closed() {
        for invalid in [
            whole(json!({"role":"user","content":"not an answer"}), "stop"),
            whole(json!({"role":"assistant","content":""}), "stop"),
            whole(json!({"role":"assistant","content":"answer"}), "length"),
            whole(json!({"role":"assistant","content":"answer"}), "tool_calls"),
            whole(
                json!({"role":"assistant","tool_calls":[call(0,"x","{}")]}),
                "stop",
            ),
            whole(
                json!({"role":"assistant","tool_calls":[call(0,"", "{}")]}),
                "tool_calls",
            ),
            whole(
                json!({"role":"assistant","tool_calls":[call(0,"a",&"x".repeat(MAX_ARGUMENT_BYTES+1))]}),
                "tool_calls",
            ),
        ] {
            let mut d = Decoder::new("test-model");
            assert!(d.complete(&invalid.to_string()).is_err());
            poisoned(&mut d);
        }
        assert!(
            Decoder::new("test-model")
                .push(r#"{"id":"x","id":"x","choices":[]}"#)
                .is_err()
        );
    }
}
