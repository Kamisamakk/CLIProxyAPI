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
                    Err(e) => { yield Err(self.failed("dispatch",e,None)); return; }
                };
                let mut timing=Timing::start(&self,retry.is_some());
                // Retain the original body only while an explicit parent rejection
                // can still require replay. It never enters the idle session.
                if !a.can_rebuild() {
                    self.req = Value::Null;
                }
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
                                result = &mut read => break result.unwrap_or(Err("upstream_idle")),
                                _ = pulse.tick(), if self.stream => {
                                    yield Ok(Bytes::from_static(b": keep-alive\n\n"));
                                }
                            }
                        }
                    };
                    let raw=match raw {
                        Ok(frame)=>frame,
                        Err(e)=>{yield Err(self.failed("read",e,Some((&a,&timing))));return;}
                    };
                    timing.received();
                    let step = match self.app.work.run(raw.len() >= 256 << 10,||a.decode(&raw)).await {
                        Ok(s) => s,
                        Err(DecodeError::MissingParent(route)) if retry.is_none() && !exposed => {
                            retry=Some(route);continue 'attempts;
                        }
                        Err(DecodeError::MissingParent(_))=>{yield Err(self.failed("parent","wrong_parent",Some((&a,&timing))));return;}
                        Err(DecodeError::Failed(e))=>{yield Err(self.failed("decode",e,Some((&a,&timing))));return;}
                    };
                    timing.observe(&self,&a,&step.deltas);
                    // Item creation can make a parent retry impossible before
                    // the first text. Drop the fallback history at that point.
                    // If the first useful frame already carries text, hand it
                    // downstream before destroying a potentially large tree.
                    exposed |= !step.deltas.is_empty();
                    if let Some(end)=step.terminal{
                        let result=self.finish(a,&timing,&step.deltas,end).await;
                        yield result.map_err(|e|self.failed("delivery",e,None));
                        return;
                    }
                    if self.stream && !step.deltas.is_empty(){
                        match self.output_id.sse(&step.deltas,None){
                            Ok(bytes)=>{timing.projected();yield Ok(Bytes::from(bytes));},
                            Err(e)=>{yield Err(self.failed("render",e,Some((&a,&timing))));return;}
                        }
                    }
                    if !self.req.is_null() && (exposed || !a.can_rebuild()) {
                        self.req=Value::Null;
                    }
                }
            }
        }
    }
}
