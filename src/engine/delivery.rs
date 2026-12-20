//! A terminal handoff is encoded and validated before a durable reservation
//! is committed. The client gets no tool bytes until that commit succeeds.
use super::{Attempt, Turn, timing::Timing};
use crate::{
    Failure,
    events::Completed,
    state::Link,
    transport::{self, Upstream},
};
use bytes::Bytes;
use serde_json::{Value, json};
use std::time::Instant;

pub(super) fn encode_sse(chunks: &[Value]) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    for c in chunks {
        bytes.extend_from_slice(b"data: ");
        serde_json::to_writer(&mut bytes, c).map_err(|_| "stream_encode_failed")?;
        bytes.extend_from_slice(b"\n\n");
    }
    Ok(bytes)
}
impl Turn {
    pub(super) async fn finish(
        &mut self,
        mut a: Attempt,
        t: &Timing,
        chunks: &[Value],
        end: Completed,
    ) -> Result<Bytes, Failure> {
        if !a
            .plan
            .validate_delivery(&end.assistant, end.outer_id.as_deref())
        {
            return Err("invalid_tool_call");
        }
        let last = chunks.last().ok_or("missing_terminal")?;
        let tools = end.assistant["tool_calls"].as_array().map_or(0, Vec::len);
        let checked = self.started.elapsed().as_micros();
        let bytes = if self.stream {
            let mut data = encode_sse(chunks)?;
            data.extend_from_slice(b"data: [DONE]\n\n");
            data
        } else {
            let reply = json!({
                "id":last["id"],"created":last["created"],"object":"chat.completion",
                "model":self.model,"service_tier":last["service_tier"],
                "choices":[{"index":0,"message":end.assistant,"finish_reason":last["choices"][0]["finish_reason"]}],
                "usage":last["usage"]
            });
            serde_json::to_vec(&reply).map_err(|_| "stream_encode_failed")?
        };
        if tools > 0
            && let Some(lease) = self.lease.take()
        {
            lease.mark().await?;
        }
        self.record(&a, t, tools, checked, &last["usage"]);
        if self.id.persistent
            && let Upstream::Ws(mut socket) = a.upstream
        {
            if tools > 0 {
                socket.turn_state = a.events.turn_state.take();
            }
            a.history.commit(
                a.plan,
                &end.response_id,
                &end.assistant,
                end.outer_id.as_deref(),
            );
            self.session.link = Some(Link {
                socket: transport::Parked::new(*socket),
                history: a.history,
                last_id: end.response_id,
                route: a.route,
            });
        }
        self.session.idle_from = Some(Instant::now());
        Ok(Bytes::from(bytes))
    }
}
