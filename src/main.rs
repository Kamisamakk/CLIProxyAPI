//! Single-process WorkBuddy bridge.
mod api;
mod app;
mod catalog;
mod config;
mod core;
mod engine;
mod events;
mod history;
mod metrics;
mod protocol;
mod providers;
mod state;
mod transport;

type Failure = &'static str;
#[tokio::main(worker_threads = 3)]
async fn main() {
    if let Err(e) = app::start().await {
        eprintln!("start failure: {e}");
        std::process::exit(1);
    }
}
