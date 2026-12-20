//! Runtime composition, credential discovery and lifecycle.
use crate::{
    Failure,
    config::{self, Config, MODELS},
    metrics,
    protocol::ToolWire,
    state::{self, DeliveryDb, Sessions},
    transport,
};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
pub struct App {
    source: state::AccountSource,
    pub work: crate::engine::WorkBudget,
    pub config: Arc<Config>,
    pub standby: transport::Standby,
    pub tool_wire: ToolWire,
    pub http: reqwest::Client,
    pub receipts: Arc<DeliveryDb>,
    pub sessions: Sessions,
    pub admission: Arc<Semaphore>,
    pub upload: Duration,
    pub rejected: state::Rejected,
    pub stats: metrics::ToolStats,
}

pub type Shared = Arc<App>;

impl App {
    pub async fn accounts(&self) -> Result<Vec<config::Account>, Failure> {
        let mut accounts = self.source.read(&self.config).await?;
        self.rejected.rank(&mut accounts);
        Ok(accounts)
    }
}
pub async fn start() -> Result<(), &'static str> {
    let config = Arc::new(Config::load()?);
    let addr = (Ipv4Addr::LOCALHOST, config.port);
    let accounts = config.accounts()?;
    let enabled = match std::env::var("WB_RS_PRECONNECT").as_deref() {
        Ok("0") => false,
        Ok("1") | Err(std::env::VarError::NotPresent) => true,
        _ => return Err("invalid WB_RS_PRECONNECT"),
    };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|_| "port not available")?;
    let receipts = Arc::new(DeliveryDb::open(&config.state)?);
    let http = transport::http_client(&config)?;
    let app = Arc::new(App {
        source: state::AccountSource::default(),
        work: crate::engine::WorkBudget::new(),
        config,
        tool_wire: match std::env::var("WB_RS_TOOL_PROTOCOL").as_deref() {
            Ok("compact") => ToolWire::Compact,
            Ok("typed") => ToolWire::Typed,
            Ok("batch") | Err(std::env::VarError::NotPresent) => ToolWire::Batch,
            _ => return Err("invalid WB_RS_TOOL_PROTOCOL"),
        },
        standby: transport::Standby::new(enabled),
        receipts,
        http,
        sessions: Sessions::default(),
        admission: Arc::new(Semaphore::new(128 << 20)),
        rejected: state::Rejected::default(),
        stats: metrics::ToolStats::default(),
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
    app.standby.fill(&app.config, &accounts[0], MODELS[0]);
    let weak = Arc::downgrade(&app);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let Some(app) = weak.upgrade() else { break };
            app.sessions.reap();
            app.standby.reap();
        }
    });
    let router = crate::api::router(app);
    eprintln!(
        "WorkBuddy Rust {} on loopback port {}",
        env!("CARGO_PKG_VERSION"),
        addr.1
    );
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|_| "server stopped")
}
