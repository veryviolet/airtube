use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024; // 16 MiB
pub const MAX_CAPSULE_BYTES: usize = 2 * 1024 * 1024; // 2 MiB (guarantees even worst-case MCP JSON double-escaping fits in 16 MiB)
pub const MAX_RESPONSE_BYTES: usize = 14 * 1024 * 1024; // 14 MiB
pub const MAX_BLOB_BYTES: u64 = 100 * 1024 * 1024; // 100 MiB
pub const MAX_PREVIEW_BYTES: usize = 256 * 1024; // 256 KiB
pub const MAX_JSON_DEPTH: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlobMeta {
    pub blob_id: String,
    pub sha256: String,
    pub name: String,
    pub mime: String,
    pub size: u64,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Part {
    Text {
        text: String,
    },
    Data {
        data: Value,
        #[serde(default = "default_json_mime")]
        media_type: String,
    },
    Blob {
        blob_id: String,
        name: String,
        mime: String,
        size: u64,
        path: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        width: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        height: Option<u32>,
    },
}

fn default_json_mime() -> String {
    "application/json".to_string()
}

impl Part {
    pub fn from_blob(meta: &BlobMeta) -> Self {
        Self::Blob {
            blob_id: meta.blob_id.clone(),
            name: meta.name.clone(),
            mime: meta.mime.clone(),
            size: meta.size,
            path: meta.path.clone(),
            width: meta.width,
            height: meta.height,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Capsule {
    pub seq: i64,
    pub id: String,
    pub from: String,
    pub to: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_sec: Option<i64>,
    pub parts: Vec<Part>,
}

impl Capsule {
    pub fn summary(&self) -> String {
        for part in &self.parts {
            if let Part::Text { text } = part {
                let single: String = text
                    .chars()
                    .map(|c| if c.is_control() { ' ' } else { c })
                    .collect();
                if single.chars().count() > 120 {
                    let s: String = single.chars().take(117).collect();
                    return format!("{s}...");
                }
                return single;
            }
        }
        let blobs = self
            .parts
            .iter()
            .filter(|p| matches!(p, Part::Blob { .. }))
            .count();
        let data = self
            .parts
            .iter()
            .filter(|p| matches!(p, Part::Data { .. }))
            .count();
        format!("[{data} data, {blobs} blob(s)]")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentInfo {
    pub name: String,
    pub harness: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ref: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub last_seen: String,
    pub connected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStats {
    pub pid: u32,
    pub socket_path: String,
    pub data_dir: String,
    pub capsules_count: i64,
    pub blobs_count: i64,
    pub agents_count: i64,
    pub connected_agents: usize,
    #[serde(default)]
    pub max_seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    Ping,
    Status,
    Register {
        name: String,
        #[serde(default = "default_harness")]
        harness: String,
        #[serde(default = "default_status")]
        status: String,
        #[serde(default)]
        role: Option<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        session_ref: Option<String>,
        #[serde(default)]
        capabilities: Option<Vec<String>>,
        #[serde(default)]
        force: bool,
    },
    Rename {
        old_name: String,
        new_name: String,
        #[serde(default = "default_harness")]
        harness: String,
        #[serde(default = "default_status")]
        status: String,
        #[serde(default)]
        role: Option<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        session_ref: Option<String>,
        #[serde(default)]
        capabilities: Option<Vec<String>>,
        #[serde(default)]
        force: bool,
    },
    Heartbeat {
        name: String,
    },
    GetAgent {
        name: String,
    },
    Unregister {
        name: String,
    },
    ListAgents,
    PutBlobFile {
        source_path: String,
        #[serde(default)]
        name: Option<String>,
    },
    PutBlobBytes {
        base64_data: String,
        name: String,
        #[serde(default)]
        mime: Option<String>,
    },
    GetBlobInfo {
        blob_id: String,
    },
    Send {
        from: String,
        to: String,
        parts: Vec<Part>,
        #[serde(default)]
        reply_to: Option<String>,
        #[serde(default)]
        thread_id: Option<String>,
        #[serde(default)]
        ttl_sec: Option<i64>,
    },
    Inbox {
        #[serde(default)]
        agent: Option<String>,
        #[serde(default)]
        channel: Option<String>,
        #[serde(default)]
        unread_only: bool,
        #[serde(default)]
        mark_read: bool,
        #[serde(default = "default_limit")]
        limit: usize,
        #[serde(default)]
        since_id: Option<String>,
        #[serde(default)]
        since_seq: Option<i64>,
    },
    MarkRead {
        agent: String,
        capsule_ids: Vec<String>,
    },
    GetCapsule {
        id: String,
    },
    Wait {
        #[serde(default)]
        agent: Option<String>,
        #[serde(default)]
        channel: Option<String>,
        #[serde(default)]
        reply_to: Option<String>,
        #[serde(default)]
        since_id: Option<String>,
        #[serde(default)]
        since_seq: Option<i64>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    Subscribe {
        #[serde(default)]
        agent: Option<String>,
        #[serde(default)]
        channel: Option<String>,
        #[serde(default)]
        since_seq: Option<i64>,
    },
}

fn default_harness() -> String {
    "cli".to_string()
}

fn default_status() -> String {
    "online".to_string()
}

fn default_limit() -> usize {
    20
}

fn default_timeout_ms() -> u64 {
    30_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Response {
    Ok,
    Pong { version: String },
    Status { stats: DaemonStats },
    Agent { agent: AgentInfo },
    Agents { agents: Vec<AgentInfo> },
    Blob { blob: BlobMeta },
    Capsule { capsule: Capsule },
    Capsules {
        capsules: Vec<Capsule>,
        #[serde(default)]
        has_more: bool,
    },
    Timeout,
    Event { capsule: Capsule },
    Conflict { message: String },
    Error { message: String },
}

fn is_valid_ident_segment(s: &str) -> bool {
    if s.is_empty() || s.len() > 64 {
        return false;
    }
    if s == "." || s == ".." || s == "*" {
        return false;
    }
    let first = s.as_bytes()[0];
    if !(first.is_ascii_alphanumeric() || first == b'_') {
        return false;
    }
    s.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

pub fn validate_agent_name(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.starts_with('#') {
        bail!("agent name cannot start with '#': {raw:?}");
    }
    let name = trimmed.strip_prefix('@').unwrap_or(trimmed);
    if !is_valid_ident_segment(name) {
        bail!(
            "invalid agent name {raw:?}: expected 1..64 ASCII [A-Za-z0-9_.-], starting with alphanumeric or '_'"
        );
    }
    Ok(name.to_string())
}

pub fn validate_channel_name(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.starts_with('@') {
        bail!("channel name cannot start with '@': {raw:?}");
    }
    let name = trimmed.strip_prefix('#').unwrap_or(trimmed);
    if !is_valid_ident_segment(name) {
        bail!(
            "invalid channel name {raw:?}: expected 1..64 ASCII [A-Za-z0-9_.-], starting with alphanumeric or '_'"
        );
    }
    Ok(format!("#{name}"))
}

pub fn validate_json_depth(val: &Value, max_depth: usize) -> Result<()> {
    fn walk(v: &Value, depth: usize, max: usize) -> Result<()> {
        if depth > max {
            bail!("JSON data exceeds maximum nesting depth of {max}");
        }
        match v {
            Value::Array(arr) => {
                for item in arr {
                    walk(item, depth + 1, max)?;
                }
            }
            Value::Object(map) => {
                for item in map.values() {
                    walk(item, depth + 1, max)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    walk(val, 0, max_depth)
}

pub fn validate_session_ref(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        bail!("invalid session_ref: expected 1..=256 non-empty bytes");
    }
    if trimmed.starts_with('-') || trimmed.contains("..") {
        bail!("invalid session_ref: cannot start with '-' or contain '..'");
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'/'))
    {
        bail!("invalid session_ref: allowed ASCII [A-Za-z0-9_.:/-]");
    }
    Ok(trimmed.to_string())
}

pub fn validate_target(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed == "@*" {
        return Ok("@*".to_string());
    }
    if let Some(ch) = trimmed.strip_prefix('#') {
        return validate_channel_name(ch);
    }
    let ag = validate_agent_name(trimmed)?;
    Ok(format!("@{ag}"))
}
