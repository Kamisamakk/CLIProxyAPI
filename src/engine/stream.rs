//! A turn owns one upstream read. Only an explicit pre-output parent
//! rejection permits a single full recovery, pinned to the original route.
use super::{Turn, timing::Timing};
use crate::Failure;
use crate::{core::DecodeError, providers::Exchange};
use async_stream::stream;
use bytes::Bytes;
use serde_json::Value;
use std::time::Duration;
impl Turn {
    pub fn output(mut self) -> impl futures_util::Stream<Item = Result<Bytes, Failure>> + Send {
        stream! {
            let mut retry = None;
            let mut exposed = false;
            'attempts: loop {
                let mut a = match Exchange::start(&mut self,retry).await {
                    Ok(attempt) => attempt,
                    Err(e) => { yield Err(e); return; }
                };
                // Retain the original body only while an explicit parent rejection
                // can still require replay. It never enters the idle session.
                if !a.can_rebuild() {
                    self.req = Value::Null;
                }
                let mut timing=Timing::start(&self);
                let period=Duration::from_secs(15);
                let mut pulse = tokio::time::interval_at(tokio::time::Instant::now()+period,period);
                pulse.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    let raw = {
                        // A local SSE heartbeat must not reset the upstream idle
                        // timer or cancel a partly received upstream frame.
                        let read = tokio::time::timeout(Duration::from_secs(300), a.next_frame());
                        tokio::pin!(read);
                        loop {
                            tokio::select! {
                                result = &mut read => match result {
                                    Ok(Ok(frame)) => break frame,
                                    Ok(Err(e)) => { yield Err(e); return; }
                                    Err(_) => { yield Err("upstream_idle"); return; }
                                },
                                _ = pulse.tick(), if self.stream => {
                                    yield Ok(Bytes::from_static(b": keep-alive\n\n"));
                                }
                            }
                        }
                    };
                    timing.received();
                    let step = match self.app.work.run(raw.len() >= 256 << 10,||a.decode(&raw)).await {
                        Ok(s) => s,
                        Err(DecodeError::MissingParent(route)) if retry.is_none() && !exposed => {
                            retry=Some(route);continue 'attempts;
                        }
                        Err(DecodeError::MissingParent(_))=>{yield Err("wrong_parent");return;}
                        Err(DecodeError::Failed(e))=>{yield Err(e);return;}
                    };
                    timing.observe(&self,&a,&step.deltas);
                    if !step.deltas.is_empty(){
                        self.req=Value::Null;
                        exposed=true;
                    }
                    if let Some(end)=step.terminal{
                        yield self.finish(a,&timing,&step.deltas,end).await;
                        return;
                    }
                    if self.stream && !step.deltas.is_empty(){
                        match self.output_id.sse(&step.deltas,None){
                            Ok(bytes)=>yield Ok(Bytes::from(bytes)),
                            Err(e)=>{yield Err(e);return;}
                        }
                    }
                }
            }
        }
    }
}
