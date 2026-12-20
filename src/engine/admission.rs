//! Parse once, derive both history proofs and reserve any tool delivery identity.
use super::Turn;
use crate::{
    Failure,
    app::Shared,
    config::{Hash, MODELS},
    events,
    history::Summary,
    state::{Identity, Session},
};
use bytes::Bytes;
use http::HeaderMap;
use std::time::Instant;
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit};
pub struct Admission {
    pub app: Shared,
    pub id: Identity,
    pub caller: Hash,
    pub session: OwnedMutexGuard<Session>,
    pub started: Instant,
    pub queued_ms: u128,
    pub capacity: OwnedSemaphorePermit,
    pub heavy: bool,
}
impl Turn {
    pub async fn admit(a: Admission, headers: HeaderMap, body: Bytes) -> Result<Self, Failure> {
        let Admission {
            app,
            id,
            caller,
            session,
            started,
            queued_ms,
            capacity,
            heavy,
        } = a;
        let boundary = session.link.as_ref().and_then(|l| l.history.boundary());
        let (req, model, summary, keys) = app
            .work
            .run(heavy, || {
                let req = events::parse(std::str::from_utf8(&body).map_err(|_| "invalid_json")?)
                    .map_err(|_| "invalid_json")?;
                let model = req["model"]
                    .as_str()
                    .filter(|v| MODELS.contains(v))
                    .ok_or("unknown_model")?
                    .to_owned();
                if req.get("service_tier").is_some_and(|v| v != "default") {
                    return Err("default_tier_only");
                }
                if req["messages"].as_array().is_none_or(Vec::is_empty) {
                    return Err("invalid_chat_request");
                }
                let legacy = app.receipts.has_legacy();
                let summary = Summary::scan(
                    &req["messages"],
                    boundary,
                    Identity::needs_history(&headers),
                    legacy,
                );
                let keys =
                    id.receipt_from(&caller, &headers, legacy.then_some(body.as_ref()), &summary)?;
                Ok((req, model, summary, keys))
            })
            .await?;
        drop(body);
        let lease = keys
            .map(|(key, legacy)| app.receipts.reserve(key, legacy))
            .transpose()?;
        let stream = req["stream"].as_bool().unwrap_or(false);
        let tool_caller = req["messages"]
            .as_array()
            .and_then(|m| m.last())
            .filter(|m| m["role"] == "tool")
            .map(|_| caller);
        Ok(Self {
            app,
            req,
            summary,
            id,
            lease,
            _capacity: capacity,
            session,
            stream,
            model,
            started,
            queued_ms,
            heavy,
            tool_caller,
        })
    }
}
