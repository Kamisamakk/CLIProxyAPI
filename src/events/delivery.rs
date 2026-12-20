//! Present Chat text immediately and release verified tool calls atomically.
use std::collections::HashSet;

use super::{
    BATCH, COMPACT, Checked, Completed, Events, INVALID, Step, TOOL, WRAPPER, parse, string,
};
use crate::protocol::{BATCH_LIMIT, MAX_ARGUMENT_BYTES, MAX_CALL_ID_BYTES, MAX_CALLS};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

impl Events {
    pub(super) fn emit(&mut self, step: &mut Step, text: &str, reasoning: bool) {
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

    pub(super) fn finish(&mut self, resp: &Value, step: &mut Step) -> Checked<()> {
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

fn chat_call(id: &str, name: &str, args: &str) -> Value {
    json!({"type":"function","id":id,"function":{"name":name,"arguments":args}})
}
