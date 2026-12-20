//! Provider-neutral values. Only the API presenter can encode client chunks.
//! No provider can emit an executable delta before a terminal decision.
use crate::Failure;
use serde_json::Value;
use std::collections::HashSet;

#[derive(Default, Debug)]
pub(crate) struct Batch {
    pub deltas: Vec<Delta>,
    pub terminal: Option<Terminal>,
}
#[derive(Debug, PartialEq)]
pub(crate) enum Delta {
    Text(String),
    Reasoning(String),
}
#[derive(Debug)]
pub(crate) struct Terminal {
    pub id: String,
    pub assistant: Value,
    pub usage: Option<Value>,
}
#[derive(Debug)]
pub(crate) struct ToolPolicy {
    pub allowed: HashSet<String>,
    pub historical_ids: HashSet<String>,
    pub required: bool,
    pub parallel: bool,
}

impl ToolPolicy {
    pub fn validate(&self, assistant: &Value) -> Result<(), Failure> {
        let calls = match &assistant["tool_calls"] {
            Value::Array(a) => a.as_slice(),
            Value::Null => &[][..],
            _ => return Err("invalid_tool_call"),
        };
        if assistant["role"] != "assistant"
            || (self.required && calls.is_empty())
            || (!self.parallel && calls.len() > 1)
            || calls.len() > crate::protocol::MAX_CALLS
        {
            return Err("invalid_tool_call");
        }
        let mut ids = HashSet::new();
        let mut actions = HashSet::new();
        for call in calls {
            let id = call["id"].as_str().ok_or("invalid_tool_call")?;
            let name = call["function"]["name"]
                .as_str()
                .ok_or("invalid_tool_call")?;
            let raw = call["function"]["arguments"]
                .as_str()
                .ok_or("invalid_tool_call")?;
            if call["type"] != "function"
                || id.is_empty()
                || id.len() > crate::protocol::MAX_CALL_ID_BYTES
                || !id.bytes().all(|b| b.is_ascii_graphic())
                || self.historical_ids.contains(id)
                || !ids.insert(id)
                || !self.allowed.contains(name)
                || raw.len() > crate::protocol::MAX_ARGUMENT_BYTES
            {
                return Err("invalid_tool_call");
            }
            let args = crate::events::parse(raw).map_err(|_| "invalid_tool_call")?;
            if !args.is_object() || !actions.insert((name, args)) {
                return Err("invalid_tool_call");
            }
        }
        Ok(())
    }
}

// Only a provider's explicit rejection of a verified, unexposed parent may
// lead to a full rebuild. Other errors never re-enter provider selection.
pub(crate) enum DecodeError {
    MissingParent(crate::config::Hash),
    Failed(Failure),
}
