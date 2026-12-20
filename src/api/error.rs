//! Consistent HTTP and mid-stream error envelopes.
use crate::Failure;
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
pub(super) fn error_body(code: &str) -> Value {
    json!({"error":{"message":code,"type":"workbuddy_bridge_error","code":code}})
}
pub(super) fn failure(code: Failure) -> Response {
    let status = match code {
        "unauthorized" => 401,
        "draining" => 503,
        "upload_timeout" => 408,
        "invalid_upload" | "tool_identity_required" => 400,
        "tool_route_conflict"
        | "tool_already_released"
        | "request_in_flight"
        | "websocket_write_uncertain"
        | "http_write_uncertain"
        | "websocket_closed_or_invalid"
        | "wrong_parent"
        | "upstream_idle"
        | "invalid_response_order"
        | "conflicting_response_identity" => 409,
        "invalid_json" | "unknown_model" | "invalid_identifier" | "default_tier_only" => 400,
        "unsupported_chat_parameter"
        | "unsupported_model_capability"
        | "invalid_chat_request"
        | "invalid_tool_batch"
        | "invalid_tool_call" => 422,
        "request_too_large" => 413,
        "busy" | "upstream_rate_limit" => 429,
        "receipt_read" | "receipt_write" | "receipt_cleanup" | "no_access" | "session_registry" => {
            503
        }
        _ => 502,
    };
    (
        StatusCode::from_u16(status).unwrap(),
        Json(error_body(code)),
    )
        .into_response()
}
