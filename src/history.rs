//! One canonical walk for conversation continuity and delivery identity.
//! The receipt hash includes the legacy list header. The continuation hash
//! intentionally omits the length so an earlier prefix can be checked.
use crate::config::Hash;
use serde_json::Value;
use sha2::{Digest, Sha256};
pub(crate) trait Sink {
    fn absorb(&mut self, bytes: impl AsRef<[u8]>);
}
impl Sink for Sha256 {
    fn absorb(&mut self, bytes: impl AsRef<[u8]>) {
        self.update(bytes)
    }
}
#[derive(Default)]
struct Scan {
    chain: Sha256,
    receipt: Option<Sha256>,
}
impl Sink for Scan {
    fn absorb(&mut self, bytes: impl AsRef<[u8]>) {
        self.chain.update(bytes.as_ref());
        if let Some(other) = &mut self.receipt {
            other.update(bytes.as_ref());
        }
    }
}
pub struct Summary {
    prefix: Hash,
    boundary: Option<usize>,
    previous: Option<Hash>,
    pub(crate) receipts: Option<(Hash, Option<Hash>, Option<Hash>)>,
}
impl Summary {
    #[cfg(test)]
    pub fn new(messages: &Value, boundary: Option<usize>, receipt: bool) -> Self {
        Self::scan(messages, boundary, receipt, true)
    }
    pub fn scan(messages: &Value, boundary: Option<usize>, receipt: bool, legacy: bool) -> Self {
        let mut scan = Scan::default();
        let list = messages.as_array().map(Vec::as_slice).unwrap_or_default();
        let header = || {
            let mut h = Sha256::new();
            h.update([2]);
            h.update((list.len() as u64).to_le_bytes());
            h
        };
        scan.receipt = receipt.then(header);
        let (changed, previous, arguments_changed) = feed_list(&mut scan, list, boundary, true);
        let receipts = scan.receipt.map(|canonical| {
            let original = (legacy && changed).then(|| {
                let mut unmodified = Sha256::new();
                feed(&mut unmodified, messages, false);
                unmodified.finalize().into()
            });
            let before = (legacy && arguments_changed).then(|| {
                let mut old = Scan {
                    chain: header(),
                    receipt: None,
                };
                feed_list(&mut old, list, None, false);
                old.chain.finalize().into()
            });
            (canonical.finalize().into(), original, before)
        });
        Self {
            prefix: scan.chain.finalize().into(),
            boundary,
            previous,
            receipts,
        }
    }
    pub fn keys(&self, expected: Option<usize>) -> (Hash, Option<Hash>) {
        (
            self.prefix,
            self.previous.filter(|_| self.boundary == expected),
        )
    }
}
// Match the 0.2.0 structured encoding. Only assistant *message* fields
// can be omitted; keys inside results, schemas or user content are data.
pub(crate) fn feed(h: &mut impl Sink, v: &Value, omit_reasoning: bool) {
    match v {
        Value::Object(o) => {
            h.absorb([1]);
            let mut entries: Vec<_> = o
                .iter()
                .filter(|(k, _)| {
                    !omit_reasoning || !matches!(k.as_str(), "reasoning" | "reasoning_content")
                })
                .collect();
            h.absorb((entries.len() as u64).to_le_bytes());
            entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (k, value) in entries {
                h.absorb((k.len() as u64).to_le_bytes());
                h.absorb(k.as_bytes());
                feed(h, value, false);
            }
        }
        Value::Array(a) => {
            h.absorb([2]);
            h.absorb((a.len() as u64).to_le_bytes());
            for value in a {
                feed(h, value, false)
            }
        }
        Value::String(s) => {
            h.absorb([3]);
            h.absorb((s.len() as u64).to_le_bytes());
            h.absorb(s.as_bytes());
        }
        _ => {
            h.absorb([4]);
            h.absorb(v.to_string().as_bytes());
            h.absorb([0]);
        }
    }
}

fn feed_list(
    h: &mut Scan,
    list: &[Value],
    boundary: Option<usize>,
    normalize: bool,
) -> (bool, Option<Hash>, bool) {
    let mut arguments_changed = false;
    let mut prefix = None;
    let mut changed = false;
    let mut i = 0;
    while i < list.len() {
        if boundary == Some(i) {
            prefix = Some(h.chain.clone().finalize().into());
        }
        let m = &list[i];
        if m["role"] != "tool" {
            let drop_fields = m["role"] == "assistant"
                && (m.get("reasoning").is_some() || m.get("reasoning_content").is_some());
            changed |= drop_fields;
            let canonical = if normalize && m["role"] == "assistant" && m["tool_calls"].is_array() {
                crate::protocol::canonical_calls(m)
            } else {
                None
            };
            arguments_changed |= canonical.is_some();
            feed(h, canonical.as_ref().unwrap_or(m), drop_fields);
            i += 1;
            continue;
        }
        let start = i;
        while i < list.len() && list[i]["role"] == "tool" {
            i += 1;
        }
        let group = &list[start..i];
        // Keep both the call ID and its result intact, reordering only the
        // adjacent tool messages of a single batch for the receipt digest.
        fn id(v: &Value) -> Option<&str> {
            v["tool_call_id"].as_str()
        }
        if group.is_sorted_by(|a, b| id(a) <= id(b)) {
            for result in group {
                feed(h, result, false)
            }
        } else {
            let mut refs: Vec<_> = group.iter().collect();
            refs.sort_by(|a, b| id(a).cmp(&id(b)));
            for result in refs {
                feed(h, result, false)
            }
            changed = true;
        }
    }
    (changed, prefix, arguments_changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn both_consumers_get_the_same_canonical_history_with_or_without_legacy() {
        let m = json!([
            {"role":"assistant","reasoning":"omitted","tool_calls":[
                {"id":"a","type":"function","function":{"name":"one","arguments":"{ \"z\": 1, \"a\": 2 }"}},
                {"id":"b","type":"function","function":{"name":"two","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"b","content":"B"},
            {"role":"tool","tool_call_id":"a","content":"A"},
            {"role":"user","content":"next"}
        ]);
        let original = Summary::scan(&m, Some(3), true, true);
        let fast = Summary::scan(&m, Some(3), true, false);
        let no_receipt = Summary::scan(&m, Some(3), false, false);
        assert_eq!(fast.keys(Some(3)), original.keys(Some(3)));
        assert_eq!(fast.keys(Some(3)), no_receipt.keys(Some(3)));
        assert_eq!(original.receipts.unwrap().0, fast.receipts.unwrap().0);
        assert!(original.receipts.unwrap().1.is_some() && original.receipts.unwrap().2.is_some());
        assert_eq!(fast.receipts.unwrap().1, None);
        assert_eq!(fast.receipts.unwrap().2, None);
        assert!(no_receipt.receipts.is_none());
        let prefix = Summary::scan(&json!(&m.as_array().unwrap()[..3]), None, false, false);
        assert_eq!(fast.keys(Some(3)).1, Some(prefix.prefix));
        assert!(fast.keys(Some(1)).1.is_none());
        assert!(Summary::scan(&m, Some(2), false, false).previous.is_none());
    }
}
