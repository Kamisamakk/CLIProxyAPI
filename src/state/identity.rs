//! Strict, caller-scoped lane and idempotency key derivation.
use crate::config::{Hash, digest};
use http::HeaderMap;
#[cfg(test)]
use serde_json::Value;
use uuid::Uuid;
type ReceiptKeys = (Hash, Vec<Hash>);
fn one<'a>(h: &'a HeaderMap, key: &str) -> Result<Option<&'a str>, &'static str> {
    let mut values = h.get_all(key).iter();
    let Some(v) = values.next() else {
        return Ok(None);
    };
    let s = v.to_str().map_err(|_| "invalid_identifier")?.trim();
    if values.next().is_some() || s.len() > 512 || s.is_empty() {
        return Err("invalid_identifier");
    }
    Ok(Some(s))
}
pub struct Identity {
    pub lane: Hash,
    pub cache: String,
    pub persistent: bool,
}
impl Identity {
    pub fn new(caller: &Hash, h: &HeaderMap) -> Result<Self, &'static str> {
        let convo = one(h, "x-conversation-id")?.or(one(h, "x-session-id")?);
        // Missing conversation IDs must not turn into a shared global session.
        let conversation = convo
            .map(std::borrow::Cow::Borrowed)
            .unwrap_or_else(|| std::borrow::Cow::Owned(Uuid::new_v4().to_string()));
        let agent = one(h, "x-agent-id")?.unwrap_or("");
        let session = one(h, "x-session-id")?.unwrap_or("");
        let lane = digest(&[
            caller,
            conversation.as_bytes(),
            agent.as_bytes(),
            session.as_bytes(),
        ]);
        let cache = Uuid::from_bytes(lane[..16].try_into().expect("digest length")).to_string();
        Ok(Self {
            lane,
            cache,
            persistent: convo.is_some(),
        })
    }
    #[cfg(test)]
    pub fn receipt(
        &self,
        caller: &Hash,
        h: &HeaderMap,
        body: &[u8],
        messages: &Value,
    ) -> Result<Option<ReceiptKeys>, &'static str> {
        let scan = crate::history::Summary::new(messages, None, true);
        self.receipt_from(caller, h, Some(body), &scan)
    }

    pub fn needs_history(h: &HeaderMap, can_issue: bool) -> bool {
        // An explicit key identifies the operation on its own. The independent
        // prefix proof for context continuity must still be checked.
        !h.contains_key("idempotency-key")
            && (can_issue
                || [
                    "x-conversation-message-id",
                    "x-conversation-request-id",
                    "x-request-id",
                ]
                .iter()
                .any(|k| h.contains_key(*k)))
    }

    pub fn receipt_from(
        &self,
        caller: &Hash,
        h: &HeaderMap,
        legacy_body: Option<&[u8]>,
        summary: &crate::history::Summary,
    ) -> Result<Option<ReceiptKeys>, &'static str> {
        let scope = if self.persistent { &self.lane } else { caller };
        const IDEM: &str = "idempotency-key";
        const MESSAGE: &str = "x-conversation-message-id";
        const REQUEST: &str = "x-conversation-request-id";
        const TRACE: &str = "x-request-id";
        if let Some(s) = one(h, IDEM)? {
            return Ok(Some((
                digest(&[scope, IDEM.as_bytes(), s.as_bytes(), b""]),
                Vec::new(),
            )));
        }
        let (current, prior) = if let Some(s) = one(h, MESSAGE)? {
            ((MESSAGE, s), (MESSAGE, s))
        } else {
            // 0.2.0 used the transport request ID first. Keep checking its
            // receipt on upgrades, but prefer the WorkBuddy ID on retries.
            let trace = one(h, TRACE)?.map(|s| (TRACE, s));
            let request = one(h, REQUEST)?.map(|s| (REQUEST, s));
            let Some(now) = request.or(trace) else {
                return Ok(None);
            };
            (now, trace.unwrap_or(now))
        };
        let (history, original, before) = summary.receipts.ok_or("receipt_read")?;
        let keyed = |(name, id): (&str, &str), history: &Hash| {
            digest(&[
                scope,
                b"history-v2",
                name.as_bytes(),
                id.as_bytes(),
                history,
            ])
        };
        let key = keyed(current, &history);
        let mut legacy = Vec::new();
        if let Some(old) = before.as_ref() {
            legacy.push(keyed(current, old));
        }
        if prior != current || original.is_some() {
            legacy.push(keyed(
                prior,
                original.as_ref().or(before.as_ref()).unwrap_or(&history),
            ));
        }
        if prior.0 != REQUEST
            && let Some(body) = legacy_body
        {
            legacy.push(digest(&[
                scope,
                prior.0.as_bytes(),
                prior.1.as_bytes(),
                body,
            ]));
        }
        Ok(Some((key, legacy)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn explicit_key_does_not_need_a_history_receipt() {
        let mut h = HeaderMap::new();
        assert!(!Identity::needs_history(&h, false));
        assert!(Identity::needs_history(&h, true));
        h.insert("x-request-id", "trace".parse().unwrap());
        assert!(Identity::needs_history(&h, false));
        h.insert("idempotency-key", "operation".parse().unwrap());
        assert!(!Identity::needs_history(&h, true));
        let id = Identity::new(&[2; 32], &h).unwrap();
        let scan = crate::history::Summary::scan(&json!([]), None, false, false);
        assert!(
            id.receipt_from(&[2; 32], &h, None, &scan)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn semantic_receipt_only_normalizes_transport_artifacts() {
        let mut headers = HeaderMap::new();
        headers.insert("x-conversation-id", "lane".parse().unwrap());
        headers.insert("x-conversation-message-id", "message".parse().unwrap());
        let caller = [4; 32];
        let lane = Identity::new(&caller, &headers).unwrap();
        let primary = |m: &Value| lane.receipt(&caller, &headers, &[], m).unwrap().unwrap().0;
        let history = json!([
            {"role":"user","content":"request"},
            {"role":"assistant","tool_calls":[{"id":"a"},{"id":"b"}]},
            {"role":"tool","tool_call_id":"b","content":"two"},
            {"role":"tool","tool_call_id":"a","content":"one"},
            {"role":"assistant","tool_calls":[{"id":"c"},{"id":"d"}]},
            {"role":"tool","tool_call_id":"d","content":"four"},
            {"role":"tool","tool_call_id":"c","content":"three"}
        ]);
        let key = primary(&history);
        let mut retry = history.clone();
        retry[1]["reasoning"] = json!("visible summary");
        retry[4]["reasoning_content"] = json!("other summary");
        retry.as_array_mut().unwrap().swap(2, 3);
        retry.as_array_mut().unwrap().swap(5, 6);
        assert_eq!(primary(&retry), key);
        assert_eq!(history[2]["tool_call_id"], "b");

        // Different IDs and values, the caller's tool order, and the
        // boundary between two tool batches remain semantically significant.
        let mut edited = history.clone();
        edited[2]["tool_call_id"] = json!("another");
        assert_ne!(primary(&edited), key);
        edited[1]["tool_calls"][1]["id"] = json!("another");
        assert_ne!(primary(&edited), key);
        for (path, value) in [
            ("/2/content", json!("updated")),
            ("/1/tool_calls", json!([{"id":"b"},{"id":"a"}])),
            ("/0/content", json!("other")),
        ] {
            let mut altered = history.clone();
            *altered.pointer_mut(path).unwrap() = value;
            assert_ne!(primary(&altered), key);
        }
        let mut crossed = history.clone();
        crossed.as_array_mut().unwrap().swap(2, 5);
        assert_ne!(primary(&crossed), key);
        assert_ne!(
            primary(&json!([{"role":"user","content":[{"reasoning":"a"}]}])),
            primary(&json!([{"role":"user","content":[{"reasoning":"b"}]}]))
        );
        assert_ne!(
            primary(&json!([{"role":"tool","tool_call_id":"a","content":[1,2]}])),
            primary(&json!([{"role":"tool","tool_call_id":"a","content":[2,1]}]))
        );
    }
    #[test]
    fn receipt_prefers_stable_ids_and_reads_previous_formats() {
        fn vector(hex: &str) -> Hash {
            std::array::from_fn(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
        }
        let caller = [9; 32];
        let raw=br#"{"messages":[{"role":"assistant","content":"ok","reasoning":"abc"},{"role":"tool","tool_call_id":"b","content":"two"},{"role":"tool","tool_call_id":"a","content":"one"}]}"#;
        let request: Value = serde_json::from_slice(raw).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "trace".parse().unwrap());
        headers.insert("x-conversation-request-id", "request".parse().unwrap());
        let receipt = |h: &HeaderMap| {
            Identity::new(&caller, h)
                .unwrap()
                .receipt(&caller, h, raw, &request["messages"])
                .unwrap()
                .unwrap()
        };
        let (key, legacy) = receipt(&headers);
        // Fixed fixtures from the v1 byte-based and 0.2.0 structured encodings.
        let v1 = vector("d273ebdb811ba08790c19ca04a3c87b9db3e659682f00f6d95b361c1ea77ed90");
        let v2 = vector("43cf8054237b21d0e8e0788de6a201084ca2fa4c8cc3c4d37c77a1cf1009840e");
        assert_eq!(legacy, vec![v2, v1]);
        headers.insert("x-request-id", "retry".parse().unwrap());
        assert_eq!(receipt(&headers).0, key);
        headers.insert("x-conversation-message-id", "stable".parse().unwrap());
        let message = receipt(&headers).0;
        assert_ne!(message, key);
        headers.insert("x-conversation-request-id", "fresh".parse().unwrap());
        assert_eq!(receipt(&headers).0, message);
        headers.insert("idempotency-key", "same".parse().unwrap());
        let idem = receipt(&headers).0;
        headers.insert("x-conversation-message-id", "changed".parse().unwrap());
        assert_eq!(receipt(&headers).0, idem);
        assert_ne!(idem, message);
    }
    #[test]
    fn request_only_ids_and_anonymous_idempotency() {
        let caller = [1; 32];
        let mut h = HeaderMap::new();
        h.insert("x-conversation-request-id", "req".parse().unwrap());
        let a = Identity::new(&caller, &h).unwrap();
        let b = Identity::new(&caller, &h).unwrap();
        assert_ne!(a.lane, b.lane);
        let req = serde_json::json!([{"role":"user","content":"hi"}]);
        let r = |i: &Identity, h: &HeaderMap, m: &serde_json::Value| {
            i.receipt(&caller, h, &[], m).unwrap().unwrap().0
        };
        assert_eq!(r(&a, &h, &req), r(&b, &h, &req));
        assert_ne!(r(&a, &h, &req), r(&b, &h, &serde_json::json!([])));
        h.insert("idempotency-key", "stable".parse().unwrap());
        assert_eq!(r(&a, &h, &req), r(&b, &h, &serde_json::json!([])));
    }
    #[test]
    fn session_scope() {
        let mut h = HeaderMap::new();
        h.insert("x-conversation-id", "thread".parse().unwrap());
        h.insert("x-conversation-message-id", "msg".parse().unwrap());
        let a = Identity::new(&[1; 32], &h).unwrap();
        let receipt = |s: &str| {
            a.receipt(
                &[1; 32],
                &h,
                s.as_bytes(),
                &serde_json::from_str(s).unwrap(),
            )
            .unwrap()
            .unwrap()
            .0
        };
        assert_ne!(receipt("[1]"), receipt("[2]"));
        assert_eq!(
            receipt(r#"[{"a":1,"b":2}]"#),
            receipt(r#"[{ "b":2, "a":1 }]"#)
        );
        h.insert("x-agent-id", "child".parse().unwrap());
        assert_ne!(a.lane, Identity::new(&[1; 32], &h).unwrap().lane);
        assert_ne!(a.lane, Identity::new(&[2; 32], &h).unwrap().lane);
    }
}
