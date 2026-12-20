//! Immutable, startup-validated public model registry. No caller-supplied URL.
use crate::{
    Failure,
    config::{Config, Hash, MODELS, digest},
};
use http::HeaderValue;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;

#[derive(Clone)]
pub enum Route {
    Codex,
    Chat(Arc<ChatRoute>),
}
impl Route {
    pub fn scope(&self, public: &str) -> Hash {
        match self {
            Self::Codex => digest(&[b"codex", public.as_bytes()]),
            Self::Chat(r) => r.scope,
        }
    }
    pub fn provider(&self) -> &str {
        match self {
            Self::Codex => "codex",
            Self::Chat(r) => &r.endpoint.id,
        }
    }
}
pub struct Endpoint {
    pub id: String,
    pub url: reqwest::Url,
    pub token: Option<HeaderValue>,
    pub client: reqwest::Client,
    pub slots: Arc<Semaphore>,
    cooldown: std::sync::Mutex<Option<std::time::Instant>>,
}
impl Endpoint {
    pub fn ready(&self) -> bool {
        self.cooldown
            .lock()
            .is_ok_and(|t| t.is_none_or(|d| std::time::Instant::now() >= d))
    }
    pub fn defer(&self, headers: &http::HeaderMap) {
        let Some(value) = headers.get("retry-after").and_then(|v| v.to_str().ok()) else {
            return;
        };
        let seconds = value
            .trim()
            .parse::<u64>()
            .ok()
            .map(Duration::from_secs)
            .or_else(|| {
                httpdate::parse_http_date(value)
                    .ok()?
                    .duration_since(std::time::SystemTime::now())
                    .ok()
            });
        if let Some(delay) = seconds
            && let Ok(mut deadline) = self.cooldown.lock()
        {
            let next = std::time::Instant::now() + delay.min(Duration::from_secs(86400));
            *deadline = Some(deadline.map_or(next, |d| d.max(next)));
        }
    }
}
pub struct ChatRoute {
    pub endpoint: Arc<Endpoint>,
    pub model: String,
    pub response_models: Vec<String>,
    pub tools: bool,
    pub parallel: bool,
    pub images: bool,
    pub reasoning: bool,
    pub stream: bool,
    scope: Hash,
}
#[cfg(test)]
impl ChatRoute {
    pub fn fixture(model: &str) -> Self {
        Self {
            model: model.to_owned(),
            response_models: Vec::new(),
            tools: true,
            parallel: true,
            images: true,
            reasoning: true,
            stream: true,
            scope: [8; 32],
            endpoint: Arc::new(Endpoint {
                id: "test".into(),
                url: reqwest::Url::parse("http://127.0.0.1:1/v1/chat/completions").unwrap(),
                token: None,
                client: reqwest::Client::builder().no_proxy().build().unwrap(),
                slots: Arc::new(Semaphore::new(2)),
                cooldown: Default::default(),
            }),
        }
    }
}

pub struct Catalog {
    routes: BTreeMap<String, Route>,
    pub codex: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default = "enabled")]
    codex: bool,
    #[serde(default)]
    providers: Vec<Provider>,
}
fn enabled() -> bool {
    true
}
fn limit() -> usize {
    8
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    id: String,
    base_url: String,
    api_key_env: Option<String>,
    #[serde(default = "limit")]
    concurrency: usize,
    #[serde(default)]
    use_proxy: bool,
    models: Vec<Model>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    id: String,
    model: String,
    #[serde(default)]
    response_models: Vec<String>,
    #[serde(default)]
    tools: bool,
    #[serde(default)]
    parallel: bool,
    #[serde(default)]
    images: bool,
    #[serde(default)]
    reasoning: bool,
    #[serde(default = "enabled")]
    stream: bool,
}
fn slug(name: &str) -> bool {
    (1..=96).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}
fn address(base: &str, local_port: u16) -> Result<(reqwest::Url, bool), Failure> {
    let invalid = "invalid provider URL";
    if base.len() > 2048
        || base.trim() != base
        || base.contains(['@', '?', '#', '\\'])
        || base.chars().any(char::is_control)
    {
        return Err(invalid);
    }
    let u = reqwest::Url::parse(&format!("{}/chat/completions", base.trim_end_matches('/')))
        .map_err(|_| invalid)?;
    let local = matches!(u.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
    if !u.has_host()
        || !u.username().is_empty()
        || u.password().is_some()
        || u.port() == Some(0)
        || !(u.scheme() == "https" || (u.scheme() == "http" && local))
        || (local && u.port_or_known_default() == Some(local_port))
        || (cfg!(feature = "mock") && !local)
    {
        return Err(invalid);
    }
    Ok((u, local))
}
impl Catalog {
    pub fn load(config: &Config) -> Result<Self, Failure> {
        let file = if let Some(path) = std::env::var_os("WB_RS_PROVIDERS") {
            if cfg!(feature = "mock") {
                return Err("provider file disabled for mock");
            }
            let raw = std::fs::read(path).map_err(|_| "unable to read providers file")?;
            if raw.len() > 1 << 20 {
                return Err("providers file too large");
            }
            serde_yaml_ng::from_slice::<File>(&raw).map_err(|_| "invalid providers file")?
        } else {
            File {
                codex: true,
                providers: Vec::new(),
            }
        };
        Self::build(file, config, |name| std::env::var(name).ok())
    }
    fn build(
        file: File,
        config: &Config,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, Failure> {
        let mut routes = BTreeMap::new();
        let mut ids = HashSet::new();
        if file.codex {
            for &m in MODELS {
                routes.insert(m.to_owned(), Route::Codex);
            }
        }
        if file.providers.len() > 32 {
            return Err("too many providers");
        }
        for p in file.providers {
            if !slug(&p.id)
                || p.id.eq_ignore_ascii_case("codex")
                || !ids.insert(p.id.to_ascii_lowercase())
                || !(1..=24).contains(&p.concurrency)
                || p.models.is_empty()
                || p.models.len() > 128
            {
                return Err("invalid provider");
            }
            let (url, local) = address(&p.base_url, config.port)?;
            let (token, ready) = if let Some(name) = &p.api_key_env {
                if !slug(name) || name.starts_with("WB_RS_") {
                    return Err("invalid provider key reference");
                }
                match env(name).filter(|s| !s.trim().is_empty()) {
                    Some(s) => {
                        if s.len() > 8192 || s.trim() != s || config.is_local_key(&s) {
                            return Err("invalid provider key");
                        }
                        let mut h = HeaderValue::from_str(&format!("Bearer {s}"))
                            .map_err(|_| "invalid provider key")?;
                        h.set_sensitive(true);
                        (Some(h), true)
                    }
                    None => (None, false),
                }
            } else if local {
                (None, true)
            } else {
                return Err("remote provider requires key reference");
            };
            let mut client = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .connect_timeout(Duration::from_secs(20))
                .pool_max_idle_per_host(p.concurrency)
                .pool_idle_timeout(Duration::from_secs(60));
            if p.use_proxy && !local {
                let proxy = config
                    .proxy
                    .as_deref()
                    .ok_or("requested proxy not configured")?;
                client = client.proxy(
                    reqwest::Proxy::https(format!("http://{proxy}"))
                        .map_err(|_| "invalid provider proxy")?,
                );
            }
            let client = client.build().map_err(|_| "provider client unavailable")?;
            let mut seen = HashSet::new();
            let endpoint = Arc::new(Endpoint {
                id: p.id,
                url,
                token,
                client,
                slots: Arc::new(Semaphore::new(p.concurrency.min(24))),
                cooldown: Default::default(),
            });
            for m in p.models {
                if !slug(&m.id)
                    || !seen.insert(m.id.to_ascii_lowercase())
                    || m.model.is_empty()
                    || m.model.len() > 256
                    || !m.model.bytes().all(|b| b.is_ascii_graphic())
                    || m.response_models.len() > 16
                    || m.response_models.iter().any(|s| {
                        s.is_empty() || s.len() > 256 || !s.bytes().all(|b| b.is_ascii_graphic())
                    })
                    || (m.parallel && !m.tools)
                {
                    return Err("invalid provider model");
                }
                if !ready {
                    continue;
                }
                let public = format!("{}/{}", endpoint.id, m.id);
                let scope = digest(&[
                    b"chat",
                    public.as_bytes(),
                    endpoint.url.as_str().as_bytes(),
                    m.model.as_bytes(),
                    endpoint
                        .token
                        .as_ref()
                        .map_or(&[][..], HeaderValue::as_bytes),
                ]);
                let route = ChatRoute {
                    endpoint: endpoint.clone(),
                    model: m.model,
                    response_models: m.response_models,
                    tools: m.tools,
                    parallel: m.parallel,
                    images: m.images,
                    reasoning: m.reasoning,
                    stream: m.stream,
                    scope,
                };
                routes.insert(public, Route::Chat(Arc::new(route)));
            }
            if !ready {
                eprintln!("provider unavailable: missing configured credential")
            }
        }
        Ok(Self {
            routes,
            codex: file.codex,
        })
    }
    pub fn has_chat(&self) -> bool {
        self.routes.values().any(|v| matches!(v, Route::Chat(_)))
    }
    pub fn resolve(&self, name: &str) -> Result<Route, Failure> {
        self.routes.get(name).cloned().ok_or("unknown_model")
    }
    pub fn models(&self, codex_ready: bool) -> Vec<Value> {
        self.routes
            .iter()
            .filter(|(_, r)| codex_ready || !matches!(r, Route::Codex))
            .map(|(id, r)| json!({"id":id,"object":"model","owned_by":r.provider()}))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn input() -> Value {
        json!({"codex":true,"providers":[{
        "id":"edge","base_url":"http://127.0.0.1:9966/v1/","api_key_env":"EDGE_KEY",
        "models":[{"id":"model","model":"edge-v1","tools":true,"parallel":true}]}]})
    }
    fn make(input: Value, token: Option<&str>) -> Result<Catalog, Failure> {
        let file = serde_json::from_value(input).map_err(|_| "invalid providers file")?;
        Catalog::build(file, &Config::sample(), |_| token.map(str::to_owned))
    }
    #[test]
    fn fixed_origin_and_local_only_cleartext() {
        for url in [
            "https://user:pass@host.tld/v1",
            "http://127.0.0.1:8318/v1",
            "http://example.com/v1",
            "file:///foo",
            "https://example.com/v1?key=test",
            "http://localhost:8318",
        ] {
            assert!(address(url, 8318).is_err(), "{url}");
        }
        assert_eq!(
            address("http://127.0.0.1:8999/v1/", 8318).unwrap().0.path(),
            "/v1/chat/completions"
        );
    }
    #[test]
    fn key_isolation_and_disabled_providers() {
        let c = make(input(), None).unwrap();
        assert!(c.resolve("edge/model").is_err());
        assert!(c.resolve(MODELS[0]).is_ok());
        assert!(c.models(false).is_empty());
        assert!(make(input(), Some("local")).is_err());
        let c = make(input(), Some("vendor")).unwrap();
        assert_eq!(c.models(false).len(), 1);
        assert_eq!(c.models(true).len(), MODELS.len() + 1);
        let a = c.resolve("edge/model").unwrap();
        let b = make(input(), Some("rotated"))
            .unwrap()
            .resolve("edge/model")
            .unwrap();
        assert_ne!(a.scope("edge/model"), b.scope("edge/model"));
        let Route::Chat(route) = a else { panic!() };
        assert!(route.endpoint.token.as_ref().unwrap().is_sensitive());
    }
    #[test]
    fn duplicate_or_ambiguous_route_rejected() {
        let mut v = input();
        let mut p = v["providers"][0].clone();
        p["id"] = json!("Edge");
        v["providers"].as_array_mut().unwrap().push(p);
        assert!(make(v, Some("vendor")).is_err());
        let mut v = input();
        v["providers"][0]["models"][0]["tools"] = json!(false);
        assert!(make(v, Some("vendor")).is_err());
        let mut v = input();
        v["providers"][0]["api_key"] = json!("inline");
        assert!(make(v, Some("vendor")).is_err());
    }
}
