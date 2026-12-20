use http::HeaderMap;
#[cfg(not(feature = "mock"))]
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{env, path::PathBuf};
#[cfg(not(feature = "mock"))]
use std::{fs, path::Path};
use subtle::ConstantTimeEq;

pub type Hash = [u8; 32];
pub fn digest(parts: &[&[u8]]) -> Hash {
    let mut h = Sha256::new();
    for p in parts {
        h.update((p.len() as u64).to_le_bytes());
        h.update(p);
    }
    h.finalize().into()
}

pub const MODELS: &[&str] = &[
    "gpt-6.3-astra",
    "gpt-6.2-astra",
    "gpt-6.2-sol",
    "gpt-6.1-sol",
    "gpt-6-astra",
    "gpt-6-sol",
    "gpt-6-luna",
    "gpt-5.6-terra",
];

#[cfg(not(feature = "mock"))]
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "kebab-case")]
struct Yaml {
    api_keys: Vec<String>,
    auth_dir: String,
    proxy_url: String,
}

pub struct Config {
    pub deflate: bool,
    pub port: u16,
    pub state: PathBuf,
    pub proxy: Option<String>,
    #[cfg(not(feature = "mock"))]
    pub auth_dir: PathBuf,
    keys: Vec<Hash>,
    #[cfg(feature = "mock")]
    pub mock: String,
}

#[derive(Clone)]
pub struct Account {
    pub token: String,
    pub account: String,
    pub scope: Hash,
}

#[cfg(not(feature = "mock"))]
#[derive(Deserialize, Default)]
#[serde(default)]
struct Login {
    #[serde(rename = "type")]
    kind: String,
    access_token: String,
    account_id: String,
    disabled: bool,
    priority: i64,
}

fn setting(name: &str, default: PathBuf) -> PathBuf {
    env::var_os(name).map(PathBuf::from).unwrap_or(default)
}
#[cfg(not(feature = "mock"))]
fn resolve(home: &Path, s: &str) -> PathBuf {
    if let Some(name) = s.strip_prefix("~/").or_else(|| s.strip_prefix("~\\")) {
        home.join(name)
    } else {
        PathBuf::from(s)
    }
}

impl Config {
    #[cfg(test)]
    pub(crate) fn sample() -> Self {
        Self {
            deflate: true,
            port: 8318,
            state: PathBuf::new(),
            proxy: None,
            keys: vec![digest(&[b"local"])],
            #[cfg(feature = "mock")]
            mock: "ws://127.0.0.1:1".into(),
            #[cfg(not(feature = "mock"))]
            auth_dir: PathBuf::new(),
        }
    }
    pub fn load() -> Result<Self, &'static str> {
        let port = env::var("WB_RS_PORT")
            .unwrap_or_else(|_| "8318".into())
            .parse::<u16>()
            .map_err(|_| "invalid port")?;
        if port == 0 || port == 8317 {
            return Err("reserved port");
        }
        let home = PathBuf::from(
            env::var_os("USERPROFILE")
                .or_else(|| env::var_os("HOME"))
                .ok_or("no user directory")?,
        );
        let deflate = match env::var("WB_RS_WS_DEFLATE").as_deref() {
            Ok("1") | Err(env::VarError::NotPresent) => true,
            Ok("0") => false,
            _ => return Err("invalid WB_RS_WS_DEFLATE"),
        };
        let state = setting("WB_RS_STATE", home.join(".workbuddy-rs"));
        #[cfg(feature = "mock")]
        {
            let mock = env::var("WB_RS_MOCK_WS").map_err(|_| "test endpoint required")?;
            if !mock.starts_with("ws://127.0.0.1:")
                || mock
                    .parse::<http::Uri>()
                    .ok()
                    .and_then(|u| u.host().map(str::to_owned))
                    .as_deref()
                    != Some("127.0.0.1")
            {
                return Err("tests require a loopback endpoint");
            }
            let key = env::var("WB_RS_KEY").map_err(|_| "test key required")?;
            if key.is_empty() || env::var_os("WB_RS_STATE").is_none() {
                return Err("test state and key required");
            }
            Ok(Self {
                deflate,
                port,
                state,
                proxy: None,
                keys: vec![digest(&[key.as_bytes()])],
                mock,
            })
        }
        #[cfg(not(feature = "mock"))]
        {
            if env::var_os("WB_RS_MOCK_WS").is_some() {
                return Err("mock endpoint refused in release build");
            }
            let file = setting("WB_RS_CONFIG", home.join(".cli-proxy-api/config.yaml"));
            let parsed: Yaml = match fs::read(file) {
                Ok(raw) => {
                    serde_yaml_ng::from_slice(&raw).map_err(|_| "invalid local bridge config")?
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound
                        && env::var_os("WB_RS_CONFIG").is_none()
                        && env::var_os("WB_RS_KEY").is_some()
                        && env::var_os("WB_RS_PROVIDERS").is_some() =>
                {
                    Yaml::default()
                }
                Err(_) => return Err("cannot read local bridge config"),
            };
            let keys = if let Ok(k) = env::var("WB_RS_KEY") {
                vec![k]
            } else {
                parsed.api_keys
            };
            let keys: Vec<_> = keys
                .into_iter()
                .filter(|s| !s.is_empty())
                .map(|s| digest(&[s.as_bytes()]))
                .collect();
            if keys.is_empty() {
                return Err("no client key configured");
            }
            let auth_dir = if parsed.auth_dir.is_empty() {
                home.join(".cli-proxy-api")
            } else {
                resolve(&home, &parsed.auth_dir)
            };
            let proxy = match parsed.proxy_url.trim() {
                "" | "none" | "direct" => None,
                p => {
                    let uri = p.parse::<http::Uri>().map_err(|_| "invalid proxy URI")?;
                    if uri.scheme_str() != Some("http")
                        || !matches!(uri.host(), Some("127.0.0.1" | "localhost"))
                        || uri.port_u16().is_none()
                        || p.contains('@')
                    {
                        return Err("only local HTTP CONNECT proxies are supported");
                    }
                    Some(format!("127.0.0.1:{}", uri.port_u16().unwrap()))
                }
            };
            Ok(Self {
                deflate,
                port,
                state,
                auth_dir,
                proxy,
                keys,
            })
        }
    }
    pub fn is_local_key(&self, key: &str) -> bool {
        let hash = digest(&[key.as_bytes()]);
        self.keys.iter().any(|k| bool::from(k[..].ct_eq(&hash)))
    }
    pub fn authorize(&self, h: &HeaderMap) -> Option<Hash> {
        let mut values = h.get_all("authorization").iter();
        let first = values.next()?.to_str().ok()?;
        if values.next().is_some() {
            return None;
        }
        let (kind, key) = first.split_once(' ')?;
        if !kind.eq_ignore_ascii_case("bearer") || key.trim().is_empty() {
            return None;
        }
        let hash = digest(&[key.trim().as_bytes()]);
        self.keys
            .iter()
            .find(|k| bool::from(k[..].ct_eq(&hash)))
            .copied()
    }
    pub fn accounts(&self) -> Result<Vec<Account>, &'static str> {
        #[cfg(feature = "mock")]
        {
            Ok(vec![Account {
                token: "mock".into(),
                account: "mock".into(),
                scope: [1; 32],
            }])
        }
        #[cfg(not(feature = "mock"))]
        {
            let mut choices = Vec::new();
            for f in fs::read_dir(&self.auth_dir)
                .map_err(|_| "credential directory unavailable")?
                .flatten()
            {
                let path = f.path();
                let name = f.file_name();
                let Some(name) = name.to_str() else { continue };
                if !name.starts_with("codex-")
                    || !name.ends_with(".json")
                    || !f.file_type().is_ok_and(|t| t.is_file())
                    || !f.metadata().is_ok_and(|m| m.len() < 512 * 1024)
                {
                    continue;
                }
                let Ok(bytes) = fs::read(&path) else { continue };
                let Ok(v) = serde_json::from_slice::<Login>(&bytes) else {
                    continue;
                };
                if v.disabled
                    || v.kind != "codex"
                    || v.access_token.is_empty()
                    || v.account_id.is_empty()
                {
                    continue;
                }
                let scope = digest(&[
                    v.account_id.as_bytes(),
                    v.access_token.as_bytes(),
                    name.as_bytes(),
                ]);
                choices.push((
                    v.priority,
                    name.to_owned(),
                    Account {
                        token: v.access_token,
                        account: v.account_id,
                        scope,
                    },
                ));
            }
            choices.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            if choices.is_empty() {
                return Err("no enabled Codex login");
            }
            Ok(choices.into_iter().map(|(_, _, v)| v).collect())
        }
    }
}
