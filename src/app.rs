//! Runtime composition, credential discovery and lifecycle.
use crate::{
    config::Config,
    metrics,
    state::{DeliveryDb, Sessions},
};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
pub struct App {
    pub activity: Arc<crate::engine::Activity>,
    pub catalog: crate::catalog::Catalog,
    pub codex: Option<crate::providers::codex::Runtime>,
    pub work: crate::engine::WorkBudget,
    pub config: Arc<Config>,

    pub receipts: Arc<DeliveryDb>,
    pub sessions: Sessions,
    pub admission: Arc<Semaphore>,
    pub upload: Duration,

    pub stats: metrics::Stats,
}

pub type Shared = Arc<App>;

pub async fn start() -> Result<(), &'static str> {
    let config = Arc::new(Config::load()?);
    let addr = (Ipv4Addr::LOCALHOST, config.port);

    let catalog = crate::catalog::Catalog::load(&config)?;
    let codex = if catalog.codex {
        Some(crate::providers::codex::Runtime::new(
            &config,
            catalog.has_chat(),
        )?)
    } else {
        None
    };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|_| "port not available")?;
    let receipts = Arc::new(DeliveryDb::open(&config.state)?);

    let app = Arc::new(App {
        activity: crate::engine::Activity::load()?,
        catalog,
        codex,
        work: crate::engine::WorkBudget::new(),
        config,
        receipts,
        sessions: Sessions::default(),
        admission: Arc::new(Semaphore::new(128 << 20)),

        stats: metrics::Stats::default(),
        upload: Duration::from_millis(match std::env::var("WB_RS_UPLOAD_MS") {
            Ok(v) => v
                .parse::<u64>()
                .ok()
                .filter(|ms| (100..=300_000).contains(ms))
                .ok_or("invalid WB_RS_UPLOAD_MS")?,
            Err(std::env::VarError::NotPresent) => 30_000,
            Err(_) => return Err("invalid WB_RS_UPLOAD_MS"),
        }),
    });
    if let Some(provider) = &app.codex {
        if let Ok(accounts) = provider.accounts(&app.config).await {
            provider
                .standby
                .fill(&app.config, &accounts[0], crate::config::MODELS[0]);
        } else {
            eprintln!("Codex is not ready. Its login will be rechecked on demand.")
        }
    }
    let weak = Arc::downgrade(&app);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let Some(app) = weak.upgrade() else { break };
            app.sessions.reap();
            if let Some(c) = &app.codex {
                c.standby.reap();
            }
        }
    });
    let router = crate::api::router(app);
    eprintln!(
        "WorkBuddy Rust {} on loopback port {}",
        env!("CARGO_PKG_VERSION"),
        addr.1
    );
    use axum::serve::ListenerExt;
    let listener = listener.tap_io(|tcp| {
        // Small SSE deltas should not wait for a previous local ACK.
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|_| "server stopped")
}
