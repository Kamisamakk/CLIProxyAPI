//! Caller-scoped, bounded observations for completed tool-result requests.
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
pub struct ToolStats(Mutex<HashMap<Hash, Window>>);

impl ToolStats {
    pub fn observe(&self, caller: Hash, provider: &str, sample: Sample) {
        let Ok(mut map) = self.0.lock() else { return };
        let window = map.entry(caller).or_default();
        if window.len() == WINDOW {
            window.pop_front();
        }
        window.push_back((provider.to_owned(), sample));
    }

    pub fn snapshot(&self, caller: &Hash) -> Value {
        let samples = self
            .0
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
        total
    }
    fn describe(samples: &[Sample]) -> Value {
        let stats = |f: fn(&Sample) -> Option<u64>| {
            let mut v: Vec<_> = samples.iter().filter_map(f).collect();
            v.sort_unstable();
            let pct = |p: usize| {
                v.get((v.len() * p).div_ceil(100).saturating_sub(1))
                    .copied()
            };
            json!({"samples":v.len(),"p50":pct(50),"p95":pct(95),"max":v.last()})
        };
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
    fn observations_are_bounded_and_private() {
        let s = ToolStats::default();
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
