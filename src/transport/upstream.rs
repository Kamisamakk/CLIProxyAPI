//! Generation starts at send. No failure after submission can switch transports.
use super::{LIMIT, Socket, dial::headers};
use crate::config::Account;
use bytes::{Bytes, BytesMut};
use futures_util::{Sink, SinkExt, StreamExt};
use serde_json::Value;
use std::{pin::Pin, time::Duration};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes, error::ProtocolError};

/// A fixed diagnostic label, never the peer's close reason or error message.
fn read_failure(frame: Option<Result<Message, WsError>>) -> &'static str {
    match frame {
        None => "eof",
        Some(Ok(Message::Close(_))) => "peer_close",
        Some(Ok(_)) => "unexpected_frame",
        Some(Err(WsError::Io(e))) => match e.kind() {
            std::io::ErrorKind::ConnectionReset => "tcp_reset",
            std::io::ErrorKind::TimedOut => "timeout",
            std::io::ErrorKind::UnexpectedEof => "unexpected_eof",
            _ => "io",
        },
        Some(Err(WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake))) => {
            "no_close_handshake"
        }
        Some(Err(WsError::Protocol(_))) => "protocol",
        Some(Err(WsError::Capacity(_))) => "capacity",
        Some(Err(WsError::ConnectionClosed | WsError::AlreadyClosed)) => "closed",
        Some(Err(_)) => "other",
    }
}

const HTTPS: &str = "https://chatgpt.com/backend-api/codex/responses";

type Body = Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;
pub enum Upstream {
    Ws(Box<Socket>),
    Http {
        body: Body,
        pending: BytesMut,
        offset: usize,
    },
}

impl Upstream {
    pub fn encode(mut wire: Value, ws: bool) -> Result<String, &'static str> {
        if !ws {
            let map = wire.as_object_mut().ok_or("invalid_request")?;
            map.remove("type");
            if map.contains_key("previous_response_id") {
                return Err("http_requires_full_history");
            }
        }
        let b = serde_json::to_string(&wire).map_err(|_| "invalid_request")?;
        if b.len() > LIMIT {
            return Err("request_too_large");
        }
        Ok(b)
    }

    pub async fn send(
        mut socket: Socket,
        b: String,
        work: &crate::engine::WorkBudget,
    ) -> Result<(Self, usize), &'static str> {
        let size = b.len();
        let deadline = Duration::from_secs(15.max(size.div_ceil(128 << 10) as u64));
        let before = socket.begin_write();
        // Sink::start_send performs compression synchronously. Limit CPU jobs
        // for large frames, never hold a permit while awaiting socket readiness.
        let write = async {
            std::future::poll_fn(|cx| Pin::new(&mut socket.inner).poll_ready(cx)).await?;
            work.run(socket.compressed && size >= 256 << 10, || {
                Pin::new(&mut socket.inner).start_send(Message::Text(b.into()))
            })
            .await?;
            socket.inner.flush().await
        };
        tokio::time::timeout(deadline, write)
            .await
            .map_err(|_| "websocket_write_uncertain")?
            .map_err(|_| "websocket_write_uncertain")?;
        socket.end_write(before);
        Ok((Self::Ws(Box::new(socket)), size))
    }

    pub async fn http(
        client: &reqwest::Client,
        account: &Account,
        key: &str,
        body: String,
    ) -> Result<Self, &'static str> {
        // Never send test credentials or traffic outside the loopback test origin.
        if cfg!(feature = "mock") {
            return Err("mock_dial_failed");
        }
        let submission = client
            .post(HTTPS)
            .headers(headers(account, Some(key)).map_err(|_| "invalid_headers")?)
            .header("accept", "text/event-stream")
            .header("content-type", "application/json")
            .body(body)
            .send();
        let r = tokio::time::timeout(Duration::from_secs(300), submission)
            .await
            .map_err(|_| "http_write_uncertain")?
            .map_err(|_| "http_write_uncertain")?;
        if !r.status().is_success() {
            return Err("upstream_http_rejected");
        }
        Ok(Self::Http {
            body: Box::pin(r.bytes_stream()),
            pending: BytesMut::with_capacity(16384),
            offset: 0,
        })
    }

    pub async fn next_frame(&mut self) -> Result<Utf8Bytes, &'static str> {
        loop {
            match self {
                Self::Ws(socket) => match socket.inner.next().await {
                    Some(Ok(Message::Text(frame))) => return Ok(frame),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    failed => {
                        eprintln!("ws_read_failure kind={}", read_failure(failed));
                        return Err("websocket_closed_or_invalid");
                    }
                },
                Self::Http {
                    body,
                    pending,
                    offset,
                } => {
                    if let Some(n) = pending[*offset..].iter().position(|b| *b == b'\n') {
                        let end = *offset + n;
                        let line = pending.split_to(end + 1).freeze();
                        *offset = 0;
                        let Some(data) = line[..end].strip_prefix(b"data:") else {
                            continue;
                        };
                        // Slice the existing allocation for ordinary SSE lines.
                        let data = line.slice_ref(data.trim_ascii());
                        let frame = Utf8Bytes::try_from(data).map_err(|_| "invalid_response")?;
                        let text = frame.trim();
                        if text.is_empty() {
                            continue;
                        }
                        if text == "[DONE]" {
                            return Err("missing_terminal");
                        }
                        // Preserve trim() semantics for non-ASCII whitespace.
                        if text.len() != frame.len() {
                            return Ok(Utf8Bytes::from(text));
                        }
                        return Ok(frame);
                    }
                    // A large event can span many network chunks. Never rescan
                    // the already checked prefix or discard a partial UTF-8 codepoint.
                    *offset = pending.len();
                    match body.next().await {
                        Some(Ok(chunk)) if chunk.len() <= LIMIT - pending.len() => {
                            pending.extend_from_slice(&chunk)
                        }
                        _ => return Err("http_truncated_or_oversized"),
                    }
                }
            }
        }
    }
}
