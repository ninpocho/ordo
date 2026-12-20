use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;

use serde::Deserialize;
use yezelhlev::common::v1::AuthScope;

#[derive(Debug, Clone)]
pub struct TokenPrincipal {
    pub label: String,
    pub scopes: HashSet<AuthScope>,
    pub bound_node_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub bind_addr: SocketAddr,
    pub db_path: PathBuf,
    pub spool_dir: PathBuf,
    pub max_spool_blob_bytes: u64,
    pub max_spool_total_bytes: u64,
    pub heartbeat_interval_seconds: u32,
    pub tokens: HashMap<String, TokenPrincipal>,
}

#[derive(Debug, Deserialize)]
struct RawTokenEntry {
    token: String,
    label: String,
    scopes: Vec<String>,
    #[serde(default)]
    bound_node_id: Option<String>,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let bind_raw = std::env::var("ORDO_BIND").unwrap_or_else(|_| "127.0.0.1:8080".into());
        let bind_addr: SocketAddr = bind_raw
            .parse()
            .map_err(|e| format!("invalid ORDO_BIND '{bind_raw}': {e}"))?;

        let db_path = PathBuf::from(
            std::env::var("ORDO_DB_PATH").unwrap_or_else(|_| "./ordo.db".into()),
        );
        let spool_dir = PathBuf::from(
            std::env::var("ORDO_SPOOL_DIR").unwrap_or_else(|_| "./spool".into()),
        );

        let dev_mode = matches!(
            std::env::var("ORDO_DEV_MODE")
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "1" | "true" | "yes"
        );

        let tokens = match std::env::var("ORDO_TOKENS_JSON") {
            Ok(raw) if !raw.trim().is_empty() => parse_tokens_json(&raw)?,
            _ if dev_mode => {
                tracing::warn!(
                    "ORDO_DEV_MODE=1 enabled without ORDO_TOKENS_JSON: loading insecure dev tokens!"
                );
                default_dev_tokens()
            }
            _ => {
                return Err(
                    "ORDO_TOKENS_JSON is required (fail-closed). Set ORDO_DEV_MODE=1 explicitly for local dev."
                        .into(),
                );
            }
        };

        Ok(Self {
            bind_addr,
            db_path,
            spool_dir,
            max_spool_blob_bytes: 5 * 1024 * 1024,      // 5 MiB per patch/report artifact
            max_spool_total_bytes: 1024 * 1024 * 1024,  // 1 GiB total spool cap
            heartbeat_interval_seconds: 30,
            tokens,
        })
    }

    pub fn for_tests(db_path: PathBuf, spool_dir: PathBuf) -> Self {
        let mut tokens = default_dev_tokens();
        tokens.insert(
            "bound-oracle-token".into(),
            TokenPrincipal {
                label: "oracle-exec-01".into(),
                scopes: HashSet::from([AuthScope::RunnerRegister, AuthScope::RunnerLease]),
                bound_node_id: Some("oracle-exec-01".into()),
            },
        );
        Self {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            db_path,
            spool_dir,
            max_spool_blob_bytes: 5 * 1024 * 1024,
            max_spool_total_bytes: 64 * 1024 * 1024,
            heartbeat_interval_seconds: 15,
            tokens,
        }
    }
}

fn parse_scope(name: &str) -> Result<AuthScope, String> {
    match name {
        "AUTH_SCOPE_RUNNER_REGISTER" | "runner:register" => Ok(AuthScope::RunnerRegister),
        "AUTH_SCOPE_RUNNER_LEASE" | "runner:lease" => Ok(AuthScope::RunnerLease),
        "AUTH_SCOPE_GIFTIA_READ" | "giftia:read" => Ok(AuthScope::GiftiaRead),
        "AUTH_SCOPE_GIFTIA_APPROVE" | "giftia:approve" => Ok(AuthScope::GiftiaApprove),
        "AUTH_SCOPE_GIFTIA_ADMIN" | "giftia:admin" => Ok(AuthScope::GiftiaAdmin),
        "AUTH_SCOPE_KNOWLEDGE_READ" | "knowledge:read" => Ok(AuthScope::KnowledgeRead),
        "AUTH_SCOPE_KNOWLEDGE_WRITE" | "knowledge:write" => Ok(AuthScope::KnowledgeWrite),
        "AUTH_SCOPE_CHANNEL_DM" | "channel:dm" => Ok(AuthScope::ChannelDm),
        other => Err(format!("unknown auth scope '{other}'")),
    }
}

fn parse_tokens_json(raw: &str) -> Result<HashMap<String, TokenPrincipal>, String> {
    let entries: Vec<RawTokenEntry> =
        serde_json::from_str(raw).map_err(|e| format!("invalid ORDO_TOKENS_JSON: {e}"))?;
    let mut map = HashMap::new();
    for entry in entries {
        let mut scopes = HashSet::new();
        for s in &entry.scopes {
            scopes.insert(parse_scope(s)?);
        }
        map.insert(
            entry.token,
            TokenPrincipal {
                label: entry.label,
                scopes,
                bound_node_id: entry.bound_node_id,
            },
        );
    }
    Ok(map)
}

pub fn default_dev_tokens() -> HashMap<String, TokenPrincipal> {
    let mut map = HashMap::new();
    map.insert(
        "dev-runner-token".into(),
        TokenPrincipal {
            label: "dev-runner".into(),
            scopes: HashSet::from([AuthScope::RunnerRegister, AuthScope::RunnerLease]),
            bound_node_id: None,
        },
    );
    map.insert(
        "dev-giftia-token".into(),
        TokenPrincipal {
            label: "dev-giftia".into(),
            scopes: HashSet::from([
                AuthScope::GiftiaRead,
                AuthScope::GiftiaApprove,
                AuthScope::GiftiaAdmin,
            ]),
            bound_node_id: None,
        },
    );
    map
}
