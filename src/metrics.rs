//! Caller-scoped, bounded observations for tool returns and streamed text follow-ups.
//! No user content, upstream IDs, account numbers or routing tokens.
use crate::config::Hash;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

const WINDOW: usize = 256;
#[derive(Clone, Copy)]
pub struct Sample {
    pub delta: bool,
    pub queued_ms: u64,
    pub submitted_ms: u64,
    pub total_ms: u64,
    pub server_ms: Option<u64>,
}

type Window = VecDeque<(String, Sample)>;
#[derive(Default)]
pub struct Stats {
    tools: Mutex<HashMap<Hash, Window>>,
    text: Mutex<HashMap<Hash, VecDeque<Followup>>>,
}

#[derive(Clone, Copy)]
pub struct Followup {
    pub submitted_us: u64,
    pub upstream_text_us: u64,
    pub projection_us: u64,
    pub server_ms: Option<u64>,
}
fn distribution(values: impl Iterator<Item = u64>) -> Value {
    let mut v: Vec<_> = values.collect();
    v.sort_unstable();
    let pct = |p: usize| {
        v.get((v.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
    };
    json!({"samples":v.len(),"p50":pct(50),"p95":pct(95),"max":v.last()})
}

impl Stats {
    pub fn observe(&self, caller: Hash, provider: &str, sample: Sample) {
        let Ok(mut map) = self.tools.lock() else {
            return;
        };
        let window = map.entry(caller).or_default();
        if window.len() == WINDOW {
            window.pop_front();
        }
        window.push_back((provider.to_owned(), sample));
    }

    pub fn followup(&self, caller: Hash, sample: Followup) {
        let Ok(mut map) = self.text.lock() else {
            return;
        };
        let window = map.entry(caller).or_default();
        if window.len() == WINDOW {
            window.pop_front();
        }
        window.push_back(sample);
    }

    pub fn snapshot(&self, caller: &Hash) -> Value {
        let samples = self
            .tools
            .lock()
            .ok()
            .and_then(|m| m.get(caller).cloned())
            .unwrap_or_default();
        let mut groups: HashMap<&str, Vec<Sample>> = HashMap::new();
        for (k, v) in &samples {
            groups.entry(k).or_default().push(*v)
        }
        let all: Vec<_> = samples.iter().map(|(_, s)| *s).collect();
        let mut total = Self::describe(&all);
        total["providers"] = Value::Object(
            groups
                .into_iter()
                .map(|(key, v)| (key.to_owned(), Self::describe(&v)))
                .collect(),
        );
        let text = self
            .text
            .lock()
            .ok()
            .and_then(|m| m.get(caller).cloned())
            .unwrap_or_default();
        total["codex_text_followups"] = json!({
            "completed":text.len(),
            "before_submit_us":distribution(text.iter().map(|t| t.submitted_us)),
            "upstream_to_text_us":distribution(text.iter().map(|t| t.upstream_text_us)),
            "text_projection_us":distribution(text.iter().map(|t| t.projection_us)),
            "server_total_ms":distribution(text.iter().filter_map(|t| t.server_ms))
        });
        total
    }
    fn describe(samples: &[Sample]) -> Value {
        let stats = |f: fn(&Sample) -> Option<u64>| distribution(samples.iter().filter_map(f));
        json!({"version":env!("CARGO_PKG_VERSION"),"window":WINDOW,
            "completed_tool_returns":samples.len(),
            "incremental":samples.iter().filter(|v|v.delta).count(),
            "over_5s":samples.iter().filter(|v|v.total_ms>5000).count(),
            "queued_ms":stats(|v|Some(v.queued_ms)),
            "before_submit_ms":stats(|v|Some(v.submitted_ms)),
            "server_ms":stats(|v|v.server_ms),
            "total_ms":stats(|v|Some(v.total_ms))})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn followups_are_scoped_and_exclude_missing_metrics() {
        let stats = Stats::default();
        for i in 0..=WINDOW {
            stats.followup(
                [1; 32],
                Followup {
                    submitted_us: i as u64,
                    upstream_text_us: 10,
                    projection_us: 3,
                    server_ms: (i % 2 == 0).then_some(8),
                },
            );
        }
        let a = stats.snapshot(&[1; 32]);
        assert_eq!(a["completed_tool_returns"], 0);
        assert_eq!(a["codex_text_followups"]["completed"], WINDOW);
        assert_eq!(
            a["codex_text_followups"]["server_total_ms"]["samples"],
            WINDOW / 2
        );
        assert_eq!(a["codex_text_followups"]["before_submit_us"]["p50"], 128);
        assert_eq!(
            stats.snapshot(&[2; 32])["codex_text_followups"]["completed"],
            0
        );
    }
    #[test]
    fn observations_are_bounded_and_private() {
        let s = Stats::default();
        for i in 0..=WINDOW as u64 {
            s.observe(
                [1; 32],
                "mock",
                Sample {
                    delta: i > 0,
                    queued_ms: 0,
                    submitted_ms: 1,
                    total_ms: if i == 0 { 9000 } else { i },
                    server_ms: (i % 2 == 0).then_some(i),
                },
            );
        }
        let one = s.snapshot(&[1; 32]);
        assert_eq!(one["incremental"], WINDOW);
        assert_eq!(one["over_5s"], 0);
        assert_eq!(one["server_ms"]["samples"], 128);
        assert_eq!(one["total_ms"]["p95"], 244);
        let empty = s.snapshot(&[2; 32]);
        assert_eq!(empty["completed_tool_returns"], 0);
        assert!(empty["total_ms"]["p50"].is_null());
    }
}
