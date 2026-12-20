//! Only the core may project a complete tool batch onto a client stream.
use crate::{
    Failure,
    core::{Delta, Terminal},
};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};
pub(crate) struct Presenter {
    id: String,
    model: String,
    created: u64,
}
impl Presenter {
    pub fn new(model: &str) -> Self {
        Self {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
            model: model.into(),
            created: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        }
    }
    fn chunk(&self, delta: Value, reason: Option<&str>) -> Value {
        json!({"id":self.id,"object":"chat.completion.chunk","model":self.model,"created":self.created,
             "service_tier":"default","choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
    }
    pub fn delta(&self, d: &Delta) -> Value {
        self.chunk(
            match d {
                Delta::Text(t) => json!({"role":"assistant","content":t}),
                Delta::Reasoning(t) => json!({"role":"assistant","reasoning_content":t}),
            },
            None,
        )
    }
    pub fn final_chunk(&self, assistant: &Value, usage: Option<&Value>) -> Value {
        let mut chunk =
            if let Some(calls) = assistant["tool_calls"].as_array().filter(|a| !a.is_empty()) {
                let mut indexed = calls.clone();
                for (i, call) in indexed.iter_mut().enumerate() {
                    call["index"] = json!(i)
                }
                self.chunk(
                    json!({"role":"assistant","tool_calls":indexed}),
                    Some("tool_calls"),
                )
            } else {
                self.chunk(json!({}), Some("stop"))
            };
        if let Some(usage) = usage {
            chunk["usage"] = usage.clone();
        }
        chunk
    }
    pub fn response(&self, end: &Terminal, tools: usize) -> Result<Vec<u8>, Failure> {
        let mut body = json!({"id":self.id,"object":"chat.completion","model":self.model,"created":self.created,
            "service_tier":"default","choices":[{"index":0,"message":end.assistant,"finish_reason":if tools>0{"tool_calls"}else{"stop"}}]});
        if let Some(u) = &end.usage {
            body["usage"] = u.clone();
        }
        serde_json::to_vec(&body).map_err(|_| "stream_encode_failed")
    }
    pub fn sse(&self, parts: &[Delta], end: Option<&Terminal>) -> Result<Vec<u8>, Failure> {
        let mut bytes = Vec::new();
        let mut write = |v: Value| -> Result<(), Failure> {
            bytes.extend_from_slice(b"data: ");
            serde_json::to_writer(&mut bytes, &v).map_err(|_| "stream_encode_failed")?;
            bytes.extend_from_slice(b"\n\n");
            Ok(())
        };
        for part in parts {
            write(self.delta(part))?;
        }
        if let Some(t) = end {
            write(self.final_chunk(&t.assistant, t.usage.as_ref()))?;
            bytes.extend_from_slice(b"data: [DONE]\n\n");
        }
        Ok(bytes)
    }
}
