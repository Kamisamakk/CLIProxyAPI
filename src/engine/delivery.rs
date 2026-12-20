//! Terminal validation, commitment and release are shared across providers.
use super::{Turn, timing::Timing};
use crate::{
    Failure,
    core::{Delta, Terminal},
    providers::Exchange,
};
use bytes::Bytes;
use serde_json::Value;
use std::time::Instant;
impl Turn {
    pub(super) async fn finish(
        &mut self,
        a: Exchange,
        t: &Timing,
        deltas: &[Delta],
        end: Terminal,
    ) -> Result<Bytes, Failure> {
        a.validate(&end)?;
        let tools = end.assistant["tool_calls"].as_array().map_or(0, Vec::len);
        let checked = self.started.elapsed().as_micros();
        let bytes = if self.stream {
            self.output_id.sse(deltas, Some(&end))?
        } else {
            self.output_id.response(&end, tools)?
        };
        let binding = if tools > 0 && self.id.persistent {
            let route = self.route.scope(&self.model);
            let ids: Vec<_> = end.assistant["tool_calls"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| crate::state::Binding::key(&self.id.lane, c["id"].as_str().unwrap()))
                .collect();
            let claim = crate::state::Binding {
                route,
                owner: a.owner(route),
                group: crate::state::Binding::group(&ids),
            };
            Some((claim, ids))
        } else {
            None
        };
        let pending = binding.as_ref().map(|v| v.0);
        if tools > 0 {
            self.app
                .receipts
                .release(self.lease.take(), binding)
                .await?;
        }
        self.record(
            &a,
            t,
            tools,
            checked,
            end.usage.as_ref().unwrap_or(&Value::Null),
        );
        if self.id.persistent {
            self.ticket.record(self.id.lane, pending.map(|b| b.group));
            self.session.pending = pending;
            a.commit(&mut self.session, &end, tools);
        }
        self.session.idle_from = Some(Instant::now());
        Ok(Bytes::from(bytes))
    }
}
