//! Only numeric timings, route flags and counts leave the process.
use super::{Attempt, Turn};
use crate::metrics;
use serde_json::{Value, json};
use std::time::Instant;
pub(super) struct Timing {
    sent_at: Instant,
    submitted: u128,
    first: Option<u128>,
    first_frame: Option<f64>,
    created_ms: Option<f64>,
    text_ms: Option<f64>,
    timing_ms: Option<f64>,
    arrival: f64,
}
impl Timing {
    pub(super) fn start(turn: &Turn) -> Self {
        Self {
            sent_at: Instant::now(),
            submitted: turn.started.elapsed().as_millis(),
            first: None,
            first_frame: None,
            created_ms: None,
            text_ms: None,
            timing_ms: None,
            arrival: 0.,
        }
    }
    pub(super) fn received(&mut self) {
        self.arrival = self.sent_at.elapsed().as_secs_f64() * 1000.0;
        self.first_frame.get_or_insert(self.arrival);
    }
    pub(super) fn observe(&mut self, turn: &Turn, a: &Attempt, chunks: &[Value]) {
        if a.events.created_seen {
            self.created_ms.get_or_insert(self.arrival);
        }
        if !a.events.timing.is_null() {
            self.timing_ms.get_or_insert(self.arrival);
        }
        if !chunks.is_empty() {
            self.first
                .get_or_insert_with(|| turn.started.elapsed().as_millis());
        }
        if self.text_ms.is_none()
            && chunks.iter().any(|c| {
                c["choices"][0]["delta"]["content"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
            })
        {
            self.text_ms = Some(self.arrival);
        }
    }
}
impl Turn {
    pub(super) fn record(
        &self,
        a: &Attempt,
        t: &Timing,
        tools: usize,
        checked: u128,
        usage: &Value,
    ) {
        let Timing {
            submitted,
            first,
            first_frame,
            created_ms,
            text_ms,
            timing_ms,
            arrival,
            ..
        } = t;
        eprintln!(
            "turn transport={} mode={} reused={} batch={} frame_bytes={} submitted_ms={} output_ms={} total_ms={} calls={} dial={} wait_ms={} release_us={} compact={} input_tokens={} cached_tokens={} output_tokens={} reasoning_tokens={}",
            a.kind,
            a.plan.mode,
            a.reused,
            a.plan.batch,
            a.bytes,
            submitted,
            first.unwrap_or(0),
            self.started.elapsed().as_millis(),
            tools,
            a.dial,
            a.wait_ms,
            self.started.elapsed().as_micros() - checked,
            a.plan.compact,
            usage["prompt_tokens"],
            usage["prompt_tokens_details"]["cached_tokens"],
            usage["completion_tokens"],
            usage["completion_tokens_details"]["reasoning_tokens"]
        );
        if let Some(caller) = self.tool_caller {
            self.app.stats.observe(
                caller,
                metrics::Sample {
                    delta: a.plan.mode == "tool_delta",
                    queued_ms: self.queued_ms as u64,
                    submitted_ms: *submitted as u64,
                    total_ms: self.started.elapsed().as_millis() as u64,
                    server_ms: a.events.timing["server_timing_total_ms"]
                        .as_f64()
                        .map(|n| n.round() as u64),
                },
            );
        }
        if a.kind == "ws" {
            eprintln!(
                "timing {}",
                json!({"mode":a.plan.mode,"queued_ms":self.queued_ms,"first_frame_ms":first_frame,"created_ms":created_ms,"text_ms":text_ms,"timing_ms":timing_ms,"terminal_ms":arrival,"metrics":a.events.timing,"timing_frames":a.events.timing_frames,"state_seen":a.events.turn_state.is_some(),"state_sent":a.events.sent_state})
            );
        }
    }
}
