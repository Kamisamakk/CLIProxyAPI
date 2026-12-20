//! Only numeric timings, route flags and counts leave the process.
use super::Turn;
use crate::metrics;
use crate::{core::Delta, providers::Exchange};
use serde_json::{Value, json};
use std::time::Instant;
pub(super) struct Timing {
    sent_at: Instant,
    submitted: u128,
    submitted_us: u128,
    projected_us: Option<u128>,
    retry: bool,
    first: Option<u128>,
    first_frame: Option<f64>,
    created_ms: Option<f64>,
    text_ms: Option<f64>,
    timing_ms: Option<f64>,
    arrival: f64,
}
impl Timing {
    pub(super) fn start(turn: &Turn, retry: bool) -> Self {
        let sent_at = Instant::now();
        let submitted_us = sent_at.duration_since(turn.started).as_micros();
        Self {
            sent_at,
            submitted: submitted_us / 1000,
            submitted_us,
            projected_us: None,
            retry,
            first: None,
            first_frame: None,
            created_ms: None,
            text_ms: None,
            timing_ms: None,
            arrival: 0.,
        }
    }
    // Only record a first text projection when it is about to be yielded.
    // Reasoning, tools, heartbeats and non-streamed responses do not qualify.
    pub(super) fn projected(&mut self) {
        if let Some(arrived) = self.text_ms
            && self.projected_us.is_none()
        {
            self.projected_us = Some(
                self.sent_at
                    .elapsed()
                    .as_micros()
                    .saturating_sub((arrived * 1000.) as u128),
            );
        }
    }
    pub(super) fn received(&mut self) {
        self.arrival = self.sent_at.elapsed().as_secs_f64() * 1000.0;
        self.first_frame.get_or_insert(self.arrival);
    }
    pub(super) fn observe(&mut self, turn: &Turn, a: &Exchange, chunks: &[Delta]) {
        let a = a.telemetry();
        if a.created {
            self.created_ms.get_or_insert(self.arrival);
        }
        if !a.metrics.is_null() {
            self.timing_ms.get_or_insert(self.arrival);
        }
        if !chunks.is_empty() {
            self.first
                .get_or_insert_with(|| turn.started.elapsed().as_millis());
        }
        if self.text_ms.is_none()
            && chunks
                .iter()
                .any(|c| matches!(c,Delta::Text(t) if !t.is_empty()))
        {
            self.text_ms = Some(self.arrival);
        }
    }
}
impl Turn {
    pub(super) fn failed(
        &self,
        stage: &'static str,
        code: crate::Failure,
        attempt: Option<(&Exchange, &Timing)>,
    ) -> crate::Failure {
        let (mode, received, created, rebuilt) =
            attempt.map_or(("none", false, false, false), |(a, t)| {
                (
                    a.telemetry().mode,
                    t.first_frame.is_some(),
                    t.created_ms.is_some(),
                    t.retry,
                )
            });
        // Internal static codes only. Never log headers, frame bodies or IDs.
        eprintln!(
            "turn_failed stage={stage} code={code} mode={mode} received={received} created={created} rebuilt={rebuilt} elapsed_ms={}",
            self.started.elapsed().as_millis()
        );
        code
    }
    pub(super) fn record(
        &self,
        a: &Exchange,
        t: &Timing,
        tools: usize,
        checked: u128,
        usage: &Value,
    ) {
        let transfer = a.wire_measurement();
        let a = a.telemetry();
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
            a.mode,
            a.reused,
            a.batch,
            a.bytes,
            submitted,
            first.unwrap_or(0),
            self.started.elapsed().as_millis(),
            tools,
            a.dial,
            a.wait_ms,
            self.started.elapsed().as_micros() - checked,
            a.compact,
            usage["prompt_tokens"],
            usage["prompt_tokens_details"]["cached_tokens"],
            usage["completion_tokens"],
            usage["completion_tokens_details"]["reasoning_tokens"]
        );
        let server_ms = a.metrics["server_timing_total_ms"]
            .as_f64()
            .map(|n| n.round() as u64);
        if !self.tool_result
            && a.mode == "delta"
            && a.kind == "ws"
            && !t.retry
            && let (Some(text), Some(projected)) = (t.text_ms, t.projected_us)
        {
            self.app.stats.followup(
                self.caller,
                metrics::Followup {
                    submitted_us: t.submitted_us as u64,
                    upstream_text_us: (text * 1000.).round() as u64,
                    projection_us: projected as u64,
                    server_ms,
                },
            );
        }
        if self.tool_result {
            self.app.stats.observe(
                self.caller,
                self.route.provider(),
                metrics::Sample {
                    delta: a.mode == "tool_delta",
                    queued_ms: (self.queued_us / 1000) as u64,
                    submitted_ms: *submitted as u64,
                    total_ms: self.started.elapsed().as_millis() as u64,
                    server_ms,
                },
            );
        }
        if let Some((wire_bytes, send_us, first_read_us, deflate)) = transfer {
            eprintln!(
                "timing {}",
                json!({"mode":a.mode,"queued_ms":self.queued_us/1000,
                    "wire_bytes":wire_bytes,"send_us":send_us,"first_read_us":first_read_us,"deflate":deflate,
                    "queue_us":self.queued_us,"upload_us":self.uploaded_us-self.queued_us,
                    "admission_us":self.admitted_us-self.uploaded_us,
                    "dispatch_us":t.submitted_us-self.admitted_us,"submitted_us":t.submitted_us,
                    "rebuilt":t.retry,"first_frame_ms":first_frame,"created_ms":created_ms,
                    "text_ms":text_ms,"text_projection_us":t.projected_us,
                    "timing_ms":timing_ms,"terminal_ms":arrival,"metrics":a.metrics,
                    "timing_frames":a.timing_frames,"state_seen":a.state_seen,"state_sent":a.state_sent})
            );
        }
    }
}
