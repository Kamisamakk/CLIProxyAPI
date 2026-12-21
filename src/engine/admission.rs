//! Parse once, derive both history proofs and reserve any tool delivery identity.
use super::Turn;
use crate::{
    Failure,
    app::Shared,
    config::Hash,
    events,
    history::Summary,
    state::{Identity, Session},
};
use bytes::Bytes;
use http::HeaderMap;
use std::time::Instant;
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit};
pub struct Admission {
    pub ticket: super::Ticket,
    pub app: Shared,
    pub id: Identity,
    pub caller: Hash,
    pub session: OwnedMutexGuard<Session>,
    pub started: Instant,
    pub queued_us: u128,
    pub capacity: OwnedSemaphorePermit,
    pub heavy: bool,
}
impl Turn {
    pub async fn admit(a: Admission, headers: HeaderMap, body: Bytes) -> Result<Self, Failure> {
        let Admission {
            ticket,
            app,
            id,
            caller,
            session,
            started,
            queued_us,
            capacity,
            heavy,
        } = a;
        let uploaded_us = started.elapsed().as_micros();
        let boundary = session.link.as_ref().and_then(|l| l.history.boundary());
        let (req, model, route, summary, keys) = app
            .work
            .run(heavy, || {
                let mut req = events::parse_bytes(&body).map_err(|_| "invalid_json")?;
                let model = req["model"].as_str().ok_or("unknown_model")?.to_owned();
                let route = app.catalog.resolve(&model)?;
                if req.get("service_tier").is_some_and(|v| v != "default") {
                    return Err("default_tier_only");
                }
                let messages = req
                    .get_mut("messages")
                    .and_then(serde_json::Value::as_array_mut)
                    .filter(|items| !items.is_empty())
                    .ok_or("invalid_chat_request")?;
                // Receipt, prefix and wire must agree on message semantics.
                // Other providers keep their own field validation.
                if matches!(route, crate::catalog::Route::Codex) {
                    crate::protocol::strip_message_metadata(messages);
                    crate::protocol::prune_cancelled_turns(messages);
                }
                let legacy = app.receipts.has_legacy();
                let can_issue = req["tools"].as_array().is_some_and(|v| !v.is_empty())
                    && req["tool_choice"] != "none";
                let summary = Summary::scan(
                    &req["messages"],
                    boundary,
                    Identity::needs_history(&headers, can_issue),
                    legacy,
                );
                let keys =
                    id.receipt_from(&caller, &headers, legacy.then_some(body.as_ref()), &summary)?;
                let keys = if keys.is_none() && can_issue {
                    if !id.persistent {
                        return Err("tool_identity_required");
                    }
                    let fingerprint = summary.receipts.ok_or("receipt_read")?.0;
                    Some((
                        crate::config::digest(&[&id.lane, b"tool-request-v2", &fingerprint]),
                        Vec::new(),
                    ))
                } else {
                    keys
                };
                Ok((req, model, route, summary, keys))
            })
            .await?;
        drop(body);
        let lease = keys
            .map(|(key, legacy)| app.receipts.reserve(key, legacy))
            .transpose()?;
        let stream = req["stream"].as_bool().unwrap_or(false);
        let tool_result = req["messages"]
            .as_array()
            .and_then(|m| m.last())
            .is_some_and(|m| m["role"] == "tool");
        let (bound_owner, final_bound) = if id.persistent && (tool_result || app.catalog.has_chat())
        {
            app.work
                .run(heavy, || {
                    app.receipts.check_history(
                        &id.lane,
                        req["messages"].as_array().unwrap(),
                        route.scope(&model),
                        session.pending,
                    )
                })
                .await?
        } else {
            (None, false)
        };
        // A drain can only continue an already verified pending tool chain.
        // New requests cannot bypass the gate with an invented tool ID.
        if app.activity.draining().await {
            let waiting = session
                .pending
                .is_some_and(|b| ticket.waiting_for(&id.lane, b.group));
            if !tool_result || !final_bound || !waiting {
                return Err("draining");
            }
        }
        Ok(Self {
            ticket,
            bound_owner,
            output_id: crate::api::render::Presenter::new(&model),
            route,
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
            queued_us,
            uploaded_us,
            admitted_us: started.elapsed().as_micros(),
            heavy,
            caller,
            tool_result,
        })
    }
}
