//! Scope routing and numeric timing hints without advancing the response.
use super::{Checked, Events, ID, bind, pair, string};
use serde_json::{Map, Value};

impl Events {
    pub(super) fn observe_timing(&mut self, event: &Value) {
        if self.created_seen
            && event["response_id"]
                .as_str()
                .is_none_or(|rid| rid == self.response_id)
            && let Some(metrics) = event["timing_metrics"].as_object()
        {
            let mut observed = Map::new();
            for (k, v) in metrics {
                if v.as_f64().is_some_and(|n| (0.0..9e15).contains(&n))
                    && matches!(
                        k.as_str(),
                        "num_engine_calls"
                            | "num_sampled_tokens_total"
                            | "engine_total_prompt_tokens_total"
                            | "client_tool_pause_total_ms"
                            | "server_timing_total_ms"
                            | "pre_inference_ms"
                            | "engine_service_total_ms"
                            | "engine_iapi_ttft_total_ms"
                            | "engine_service_ttft_total_ms"
                            | "engine_iapi_tbt_across_engine_calls_ms"
                            | "engine_service_tbt_across_engine_calls_ms"
                            | "responses_duration_excl_engine_and_client_tool_time_ms"
                            | "websocket_output_text_delta_count"
                            | "websocket_output_text_delta_tbt_ms"
                            | "xapi_validation_time_s"
                            | "total_turn_time_s"
                    )
                {
                    observed.insert(k.clone(), v.clone());
                }
            }
            if !observed.is_empty() {
                self.timing_frames += 1;
                self.timing = Value::Object(observed);
            }
        }
    }

    pub(super) fn observe_metadata(&mut self, event: &Value) -> Checked<()> {
        // Metadata can precede response.created. It cannot start a response,
        // release an item, or overwrite an already established route.
        let rid = pair(
            string(event, "response_id")?,
            string(&event["response"], "id")?,
        )?;
        if !rid.is_empty() && self.previous.as_deref() == Some(rid) {
            return Err(ID);
        }
        if !rid.is_empty() {
            bind(&mut self.response_id, rid)?;
        }
        if self.turn_state.is_none()
            && (self.created_seen || self.previous.is_none() || !rid.is_empty())
            && let Some(headers) = event["headers"].as_object()
        {
            let mut candidates = headers
                .iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case(crate::transport::TURN_STATE));
            if let Some((_, v)) = candidates.next()
                && candidates.next().is_none()
            {
                let value = v
                    .as_str()
                    .or_else(|| v.as_array().filter(|a| a.len() == 1)?.first()?.as_str());
                self.turn_state = value.and_then(crate::transport::checked_state);
            }
        }
        Ok(())
    }
}
