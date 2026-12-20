//! Byte-bounded local admission, independent of upstream inference time.
use crate::Failure;
use axum::{body::Bytes, extract::Request};
use futures_util::StreamExt;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
const MAX_BODY: usize = 32 << 20;
pub(super) const UNIT: usize = 256 << 10;
// Claim capacity before collecting a declared body. Unframed uploads
// grow their reservation before each append, without blocking other lanes.
pub(super) async fn upload(
    request: Request,
    budget: Arc<Semaphore>,
) -> Result<(Bytes, OwnedSemaphorePermit), Failure> {
    let size = request
        .headers()
        .get("content-length")
        .map(|h| {
            h.to_str()
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or("invalid_upload")
        })
        .transpose()?;
    if size.is_some_and(|n| n > MAX_BODY) {
        return Err("request_too_large");
    }
    let reserve = |n: usize| {
        budget
            .clone()
            .try_acquire_many_owned(n as u32)
            .map_err(|_| "busy")
    };
    let mut permit = reserve(size.unwrap_or(0).max(UNIT))?;
    let mut stream = request.into_body().into_data_stream();
    let mut data = bytes::BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "invalid_upload")?;
        let n = data.len().saturating_add(chunk.len());
        if n > MAX_BODY {
            return Err("request_too_large");
        }
        if size.is_some_and(|len| n > len) {
            return Err("invalid_upload");
        }
        if n > permit.num_permits() {
            permit.merge(reserve(n.next_multiple_of(UNIT) - permit.num_permits())?);
        }
        if data.is_empty() && size == Some(n) && n > 0 {
            // HTTP/1 framing enforces Content-Length. Still verify EOF.
            if stream.next().await.is_some() {
                return Err("invalid_upload");
            }
            return Ok((chunk, permit));
        }
        if data.is_empty() {
            data.reserve(size.unwrap_or(n));
        }
        data.extend_from_slice(&chunk);
    }
    if size.is_some_and(|n| n != data.len()) {
        return Err("invalid_upload");
    }
    Ok((data.freeze(), permit))
}
