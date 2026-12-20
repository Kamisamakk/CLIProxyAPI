//! Authenticated loopback API, body admission and HTTP response lifetime.
mod body;
mod error;
pub(crate) mod render;
use crate::{
    app::Shared,
    engine::{Admission, Turn},
    state::Identity,
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Request, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use body::{UNIT, upload};
use error::{error_body, failure};
use futures_util::{StreamExt, stream as streams};
use serde_json::json;
use std::{convert::Infallible, time::Instant};
pub fn router(app: Shared) -> Router {
    Router::new()
        .route(
            "/healthz",
            get(|| async {
                Json(json!({"ok":true,"version":env!("CARGO_PKG_VERSION"),"tier":"default"}))
            }),
        )
        .route("/v1/models", get(models))
        .route("/v1/bridge/stats", get(stats))
        .route("/v1/chat/completions", post(chat))
        .with_state(app)
}
async fn models(State(app): State<Shared>, h: HeaderMap) -> Response {
    if app.config.authorize(&h).is_none() {
        return failure("unauthorized");
    }
    let ready = match &app.codex {
        Some(c) => c.accounts(&app.config).await.is_ok(),
        None => false,
    };
    let data = app.catalog.models(ready);
    Json(json!({"object":"list","data":data})).into_response()
}

async fn stats(State(app): State<Shared>, h: HeaderMap) -> Response {
    let Some(caller) = app.config.authorize(&h) else {
        return failure("unauthorized");
    };
    let mut stats = app.stats.snapshot(&caller);
    stats["activity"] = app.activity.status(&caller, app.activity.draining().await);
    ([("cache-control", "no-store")], Json(stats)).into_response()
}

async fn chat(State(app): State<Shared>, request: Request) -> Response {
    let started = Instant::now();
    let Some(caller) = app.config.authorize(request.headers()) else {
        return failure("unauthorized");
    };
    let ticket = app.activity.enter(caller);
    let id = match Identity::new(&caller, request.headers()) {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    // Enqueue at header admission. A small follower must not overtake a
    // large upload while the body extractor or JSON parser is still busy.
    let session = match app.sessions.enter(id.lane).await {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    let queued_us = started.elapsed().as_micros();
    let headers = request.headers().clone();
    let (body, capacity) =
        match tokio::time::timeout(app.upload, upload(request, app.admission.clone())).await {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return failure(e),
            Err(_) => return failure("upload_timeout"),
        };

    let heavy = body.len() >= UNIT;
    let turn = match Turn::admit(
        Admission {
            ticket,
            app,
            id,
            caller,
            session,
            started,
            queued_us,
            capacity,
            heavy,
        },
        headers,
        body,
    )
    .await
    {
        Ok(t) => t,
        Err(e) => return failure(e),
    };
    let streaming = turn.stream;
    let mut output = Box::pin(turn.output());
    match output.next().await {
        Some(Ok(first)) if !streaming => (
            [
                ("content-type", "application/json"),
                ("cache-control", "no-store"),
            ],
            first,
        )
            .into_response(),
        Some(Ok(first)) => {
            let rest = output.map(|r| {
                Ok::<_, Infallible>(
                    r.unwrap_or_else(|e| Bytes::from(format!("data: {}\n\n", error_body(e)))),
                )
            });
            let body = Body::from_stream(
                streams::once(async move { Ok::<_, Infallible>(first) }).chain(rest),
            );
            (
                [
                    ("content-type", "text/event-stream; charset=utf-8"),
                    ("cache-control", "no-cache, no-transform"),
                    ("x-accel-buffering", "no"),
                ],
                body,
            )
                .into_response()
        }
        Some(Err(e)) => failure(e),
        None => failure("empty_upstream"),
    }
}
