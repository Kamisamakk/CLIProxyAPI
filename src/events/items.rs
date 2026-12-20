//! Resolve interleaved item identities and validate streamed fragments.
use std::collections::HashSet;

use super::{
    BATCH, COMPACT, Checked, Events, ID, INVALID, ORDER, Step, TOOL, bind, number, pair, string,
};
use crate::protocol::{BATCH_LIMIT, MAX_ARGUMENT_BYTES};
use serde_json::Value;

#[derive(Default)]
pub(super) struct Item {
    pub(super) index: Option<u64>,
    id: String,
    pub(super) call: String,
    pub(super) kind: String,
    pub(super) name: String,
    added: bool,
    pub(super) done: bool,
    pub(super) terminal: bool,
    commentary: bool,
    text: String,
    emitted_parts: HashSet<u64>,
    pub(super) arguments: String,
    pub(super) confirmed: bool,
    args_done: bool,
}

impl Events {
    pub(super) fn call_kind(&self) -> &'static str {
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

    pub(super) fn observe_item(
        &mut self,
        kind: &str,
        event: &Value,
        step: &mut Step,
    ) -> Checked<()> {
        match kind {
            "response.output_item.added" | "response.output_item.done" => {
                self.generated = true;
                let item = &event["item"];
                let t = item["type"].as_str().ok_or(INVALID)?;
                let i = self.slot(event, item, t, None)?;
                self.set_item(i, item, kind == "response.output_item.added", false, step)?;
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
                let i = self.slot(event, &Value::Null, self.call_kind(), None)?;
                let limit = self.argument_limit();
                let item = &mut self.items[i];
                if item.done || item.args_done {
                    return Err(ORDER);
                }
                bind(&mut item.name, string(event, "name")?)?;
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
                        string(event, if custom { "input" } else { "arguments" })?,
                        limit,
                    )?;
                }
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.output_text.done"
            | "response.refusal.done" => {
                self.generated = true;
                let i = self.slot(event, &Value::Null, "message", None)?;
                let index = number(event, "content_index")?.unwrap_or_default();
                let field = match kind {
                    "response.output_text.done" => "text",
                    "response.refusal.done" => "refusal",
                    _ => "delta",
                };
                let delta = string(event, field)?;
                if !delta.is_empty() {
                    let first = self.items[i].emitted_parts.insert(index);
                    if first || field == "delta" {
                        self.items[i].text.push_str(delta);
                        self.emit(step, delta, self.items[i].commentary);
                    }
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_summary_text.done" => {
                self.generated = true;
                let i = self.slot(event, &Value::Null, "reasoning", None)?;
                let index = number(event, "summary_index")?.unwrap_or_default();
                let streaming = kind.ends_with(".delta");
                let text = string(event, if streaming { "delta" } else { "text" })?;
                if !text.is_empty() && (self.items[i].emitted_parts.insert(index) || streaming) {
                    self.emit(step, text, true);
                }
            }
            _ => {
                if kind.ends_with(".delta") {
                    self.generated = true
                }
            }
        }
        Ok(())
    }

    // Resolve independent aliases, never attributing an ambiguous delta to
    // whichever function happened to be announced last.
    pub(super) fn slot(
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

    pub(super) fn set_item(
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
