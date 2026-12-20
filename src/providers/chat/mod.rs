//! Stateless, explicitly configured OpenAI-compatible Chat Completions.
mod decoder;
mod request;
use crate::{
    Failure,
    catalog::ChatRoute,
    core::{Batch, ToolPolicy},
    engine::Turn,
};
use bytes::BytesMut;
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;
use tokio_tungstenite::tungstenite::Utf8Bytes;
const LIMIT: usize = 16 << 20;
pub(crate) struct Exchange {
    pub policy: ToolPolicy,
    pub bytes: usize,
    pub sse: bool,
    decoder: decoder::Decoder,
    response: reqwest::Response,
    pending: BytesMut,
    offset: usize,
    event: Vec<u8>,
    received: usize,
    _permit: OwnedSemaphorePermit,
}
impl Exchange {
    pub(super) async fn begin(turn: &mut Turn, target: &ChatRoute) -> Result<Self, Failure> {
        let endpoint = &target.endpoint;
        if !endpoint.ready() {
            return Err("upstream_rate_limit");
        }
        let permit = endpoint
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| "busy")?;
        let req = turn.req.take();
        let (body, policy, stream) = turn
            .app
            .work
            .run(turn.heavy, || {
                let (wire, policy) = request::prepare(req, target)?;
                let body = serde_json::to_vec(&wire).map_err(|_| "invalid_chat_request")?;
                if body.len() > 64 << 20 {
                    return Err("request_too_large");
                }
                Ok((body, policy, wire["stream"] == true))
            })
            .await?;
        let bytes = body.len();
        let mut post = endpoint
            .client
            .post(endpoint.url.clone())
            .header("content-type", "application/json")
            .header(
                "accept",
                if stream {
                    "text/event-stream"
                } else {
                    "application/json"
                },
            );
        if let Some(token) = &endpoint.token {
            post = post.header("authorization", token.clone());
        }
        // Only after local validation. Never donate a Codex parent to this provider.
        turn.session.link = None;
        let response = tokio::time::timeout(Duration::from_secs(300), post.body(body).send())
            .await
            .map_err(|_| "http_write_uncertain")?
            .map_err(|_| "http_write_uncertain")?;
        if response.status().as_u16() == 429 {
            endpoint.defer(response.headers());
        }
        if !response.status().is_success() {
            return Err(if response.status().as_u16() == 429 {
                "upstream_rate_limit"
            } else {
                "upstream_http_rejected"
            });
        }
        let content = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let sse = content.eq_ignore_ascii_case("text/event-stream");
        if !sse
            && !content.is_empty()
            && !content.eq_ignore_ascii_case("application/json")
            && !content.ends_with("+json")
        {
            return Err("invalid_response_frame");
        }
        Ok(Self {
            policy,
            bytes,
            sse,
            decoder: decoder::Decoder::new(&target.model).with_aliases(&target.response_models),
            response,
            pending: BytesMut::new(),
            offset: 0,
            event: Vec::new(),
            received: 0,
            _permit: permit,
        })
    }
    pub(super) fn decode(&mut self, raw: &str) -> Result<Batch, Failure> {
        if self.sse {
            self.decoder.push(raw)
        } else {
            self.decoder.complete(raw)
        }
    }
    pub(super) async fn next_frame(&mut self) -> Result<Utf8Bytes, Failure> {
        loop {
            if self.sse {
                if let Some(pos) = self.pending[self.offset..].iter().position(|b| *b == b'\n') {
                    let line = self.pending.split_to(self.offset + pos + 1);
                    self.offset = 0;
                    let row = &line[..line.len() - 1];
                    let row = row.strip_suffix(b"\r").unwrap_or(row);
                    if row.is_empty() {
                        if !self.event.is_empty() {
                            return String::from_utf8(std::mem::take(&mut self.event))
                                .map(Into::into)
                                .map_err(|_| "invalid_response_frame");
                        }
                    } else if let Some(part) = row.strip_prefix(b"data:") {
                        if !self.event.is_empty() {
                            self.event.push(b'\n');
                        }
                        self.event
                            .extend_from_slice(part.strip_prefix(b" ").unwrap_or(part));
                    }
                    continue;
                }
                self.offset = self.pending.len();
            }
            match self
                .response
                .chunk()
                .await
                .map_err(|_| "http_truncated_or_oversized")?
            {
                Some(chunk) if chunk.len() <= LIMIT - self.received => {
                    self.received += chunk.len();
                    self.pending.extend_from_slice(&chunk)
                }
                None if !self.sse && !self.pending.is_empty() => {
                    return Utf8Bytes::try_from(self.pending.split().freeze())
                        .map_err(|_| "invalid_response_frame");
                }
                _ => return Err("http_truncated_or_oversized"),
            }
        }
    }
}
