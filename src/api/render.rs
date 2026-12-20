//! Only the core may project a complete tool batch onto a client stream.
use crate::{
    Failure,
    core::{Delta, Terminal},
};
use serde::Serialize;
use serde_json::Value;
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
    fn chunk<'a>(
        &'a self,
        delta: Part<'a>,
        reason: Option<&'static str>,
        usage: Option<&'a Value>,
    ) -> Chunk<'a> {
        Chunk {
            id: &self.id,
            object: "chat.completion.chunk",
            model: &self.model,
            created: self.created,
            service_tier: "default",
            choices: [Choice {
                index: 0,
                delta,
                finish_reason: reason,
            }],
            usage,
        }
    }
    fn part<'a>(&'a self, d: &'a Delta) -> Chunk<'a> {
        self.chunk(
            match d {
                Delta::Text(t) => Part::Text {
                    role: "assistant",
                    content: t,
                },
                Delta::Reasoning(t) => Part::Reasoning {
                    role: "assistant",
                    reasoning_content: t,
                },
            },
            None,
            None,
        )
    }
    fn terminal<'a>(&'a self, assistant: &'a Value, usage: Option<&'a Value>) -> Chunk<'a> {
        if let Some(calls) = assistant["tool_calls"].as_array().filter(|a| !a.is_empty()) {
            let tool_calls = calls
                .iter()
                .enumerate()
                .map(|(index, call)| IndexedCall {
                    index,
                    id: &call["id"],
                    kind: "function",
                    function: &call["function"],
                })
                .collect();
            self.chunk(
                Part::Tools {
                    role: "assistant",
                    tool_calls,
                },
                Some("tool_calls"),
                usage,
            )
        } else {
            self.chunk(Part::Stop {}, Some("stop"), usage)
        }
    }

    #[cfg(test)]
    pub fn delta(&self, d: &Delta) -> Value {
        serde_json::to_value(self.part(d)).unwrap()
    }
    #[cfg(test)]
    pub fn final_chunk(&self, assistant: &Value, usage: Option<&Value>) -> Value {
        serde_json::to_value(self.terminal(assistant, usage)).unwrap()
    }
    pub fn response(&self, end: &Terminal, tools: usize) -> Result<Vec<u8>, Failure> {
        let reply = Reply {
            id: &self.id,
            object: "chat.completion",
            model: &self.model,
            created: self.created,
            service_tier: "default",
            choices: [Message {
                index: 0,
                message: &end.assistant,
                finish_reason: if tools > 0 { "tool_calls" } else { "stop" },
            }],
            usage: end.usage.as_ref(),
        };
        serde_json::to_vec(&reply).map_err(|_| "stream_encode_failed")
    }
    pub fn sse(&self, parts: &[Delta], end: Option<&Terminal>) -> Result<Vec<u8>, Failure> {
        let mut bytes = Vec::with_capacity(320);
        let mut write = |v: Chunk<'_>| -> Result<(), Failure> {
            bytes.extend_from_slice(b"data: ");
            serde_json::to_writer(&mut bytes, &v).map_err(|_| "stream_encode_failed")?;
            bytes.extend_from_slice(b"\n\n");
            Ok(())
        };
        for part in parts {
            write(self.part(part))?;
        }
        if let Some(t) = end {
            write(self.terminal(&t.assistant, t.usage.as_ref()))?;
            bytes.extend_from_slice(b"data: [DONE]\n\n");
        }
        Ok(bytes)
    }
}

// Serialize borrowed data directly. A text delta no longer needs a second
// owned JSON tree, and a tool batch never copies the argument strings.
type Chunk<'a> = Reply<'a, Choice<'a>>;
#[derive(Serialize)]
struct Reply<'a, T> {
    id: &'a str,
    object: &'static str,
    model: &'a str,
    created: u64,
    service_tier: &'static str,
    choices: [T; 1],
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<&'a Value>,
}
#[derive(Serialize)]
struct Choice<'a> {
    index: u8,
    delta: Part<'a>,
    finish_reason: Option<&'static str>,
}
#[derive(Serialize)]
struct Message<'a> {
    index: u8,
    message: &'a Value,
    finish_reason: &'static str,
}
#[derive(Serialize)]
#[serde(untagged)]
enum Part<'a> {
    Text {
        role: &'static str,
        content: &'a str,
    },
    Reasoning {
        role: &'static str,
        reasoning_content: &'a str,
    },
    Tools {
        role: &'static str,
        tool_calls: Vec<IndexedCall<'a>>,
    },
    Stop {},
}
#[derive(Serialize)]
struct IndexedCall<'a> {
    id: &'a Value,
    #[serde(rename = "type")]
    kind: &'static str,
    function: &'a Value,
    index: usize,
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn chunk_and_whole_preserve_strings_indexes_and_usage() {
        let api = Presenter::new("test-model");
        let call = |id: &str| json!({"type":"function","id":id,"function":{"name":"lookup","arguments":r#"{"x":"中文\\n"}"#}});
        let end = Terminal {
            id: "up".into(),
            assistant: json!({"role":"assistant","content":null,"tool_calls":[call("a"),call("b")]}),
            usage: Some(json!({"prompt_tokens":9})),
        };
        let bytes = api
            .sse(
                &[
                    Delta::Text("a\n中".into()),
                    Delta::Reasoning("trace".into()),
                ],
                Some(&end),
            )
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        let events: Vec<Value> = text
            .split("\n\n")
            .take(3)
            .map(|l| serde_json::from_str(l.strip_prefix("data: ").unwrap()).unwrap())
            .collect();
        assert!(text.ends_with("data: [DONE]\n\n"));
        assert_eq!(events[0]["choices"][0]["delta"]["content"], "a\n中");
        assert!(events[0].get("usage").is_none());
        assert!(events[0]["choices"][0]["finish_reason"].is_null());
        assert_eq!(
            events[1]["choices"][0]["delta"]["reasoning_content"],
            "trace"
        );
        let tools = &events[2]["choices"][0]["delta"]["tool_calls"];
        assert_eq!(tools[1]["index"], 1);
        assert_eq!(tools[1]["function"], call("b")["function"]);
        let whole: Value = serde_json::from_slice(&api.response(&end, 2).unwrap()).unwrap();
        assert_eq!(whole["choices"][0]["message"], end.assistant);
        assert_eq!(whole["usage"], events[2]["usage"]);
        assert_eq!(whole["id"], events[0]["id"]);
    }
}
