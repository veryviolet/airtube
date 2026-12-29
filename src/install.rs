use crate::protocol::validate_agent_name;
use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::ValueEnum;
use serde::Serialize;
use serde_json::{Map, Value};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, Value as TomlValue, value as toml_value};
use ulid::Ulid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HarnessTarget {
    Claude,
    Codex,
    Grok,
    Openclaw,
    #[value(alias = "kimi")]
    Kimicode,
    Zcode,
    Antigravity,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConcreteHarness {
    Claude,
    Codex,
    Grok,
    Openclaw,
    Kimicode,
    Zcode,
    Antigravity,
}

impl ConcreteHarness {
    const ALL: [ConcreteHarness; 7] = [
        ConcreteHarness::Claude,
        ConcreteHarness::Codex,
        ConcreteHarness::Grok,
        ConcreteHarness::Openclaw,
        ConcreteHarness::Kimicode,
        ConcreteHarness::Zcode,
        ConcreteHarness::Antigravity,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Grok => "grok",
            Self::Openclaw => "openclaw",
            Self::Kimicode => "kimicode",
            Self::Antigravity => "antigravity",
            Self::Zcode => "zcode",
        }
    }

    fn default_rel_path(self, home: &Path) -> &'static str {
        match self {
            Self::Claude => ".claude.json",
            Self::Codex => ".codex/config.toml",
            Self::Grok => ".grok/config.toml",
            Self::Openclaw => ".openclaw/openclaw.json",
            Self::Kimicode => {
                // Prefer current Kimi Code CLI (~/.kimi-code/mcp.json); fall back to legacy kimi-cli (~/.kimi/mcp.json) only if ~/.kimi-code does not exist.
                if home.join(".kimi-code").symlink_metadata().is_ok() {
                    ".kimi-code/mcp.json"
                } else if home.join(".kimi").symlink_metadata().is_ok() {
                    ".kimi/mcp.json"
                } else {
                    ".kimi-code/mcp.json"
                }
            }
            Self::Antigravity => ".gemini/config/mcp_config.json",
            Self::Zcode => ".zcode/v2/mcp.json",
        }
    }

    fn is_detected(self, home: &Path) -> bool {
        match self {
            Self::Claude => home.join(".claude.json").exists() || home.join(".claude").is_dir(),
            Self::Codex => home.join(".codex").is_dir(),
            Self::Grok => home.join(".grok").is_dir(),
            Self::Openclaw => home.join(".openclaw").is_dir(),
            Self::Kimicode => home.join(".kimi-code").is_dir() || home.join(".kimi").is_dir(),
            Self::Antigravity => home.join(".gemini/antigravity").is_dir()
                || home.join(".gemini/antigravity-cli").is_dir()
                || home.join(".gemini/config/mcp_config.json").is_file(),
            Self::Zcode => home.join(".zcode").is_dir(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstallOptions {
    pub target: HarnessTarget,
    pub bin_path: Option<PathBuf>,
    pub agent: Option<String>,
    pub server_name: String,
    pub config_override: Option<PathBuf>,
    pub dry_run: bool,
    pub create_missing: bool,
    pub force: bool,
}

#[derive(Debug, Clone)]
pub struct UninstallOptions {
    pub target: HarnessTarget,
    pub server_name: String,
    pub config_override: Option<PathBuf>,
    pub dry_run: bool,
    pub force: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct InstallReportItem {
    pub harness: String,
    pub config_path: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

fn validate_server_name(raw: &str) -> Result<String> {
    let s = raw.trim();
    if s.is_empty()
        || s.len() > 64
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        bail!("invalid server name {raw:?}: expected 1..=64 ASCII [A-Za-z0-9_-]");
    }
    Ok(s.to_string())
}

fn resolve_home() -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| anyhow::anyhow!("HOME environment variable is not set"))?;
    Ok(home)
}

fn resolve_bin_path(explicit: Option<&Path>) -> Result<String> {
    let p = match explicit {
        Some(p) => {
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                std::env::current_dir()?.join(p)
            }
        }
        None => std::env::current_exe().context("cannot determine airtube executable path")?,
    };
    let s = p
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("airtube binary path is not valid UTF-8"))?;
    Ok(s.to_string())
}

fn resolve_targets(
    target: HarnessTarget,
    config_override: Option<&Path>,
) -> Result<Vec<ConcreteHarness>> {
    if target == HarnessTarget::All && config_override.is_some() {
        bail!("--config cannot be used with target 'all'");
    }
    Ok(match target {
        HarnessTarget::Claude => vec![ConcreteHarness::Claude],
        HarnessTarget::Codex => vec![ConcreteHarness::Codex],
        HarnessTarget::Grok => vec![ConcreteHarness::Grok],
        HarnessTarget::Openclaw => vec![ConcreteHarness::Openclaw],
        HarnessTarget::Kimicode => vec![ConcreteHarness::Kimicode],
        HarnessTarget::Zcode => vec![ConcreteHarness::Zcode],
        HarnessTarget::Antigravity => vec![ConcreteHarness::Antigravity],
        HarnessTarget::All => ConcreteHarness::ALL.to_vec(),
    })
}

/// Resolves config path to an absolute path (fixing bare '--config config.toml') and verifies
/// EVERY existing ancestor component below base_root has no symlinks (fixing symlinked ~/.zcode).
fn resolve_and_validate_config_path(
    base_root: &Path,
    rel_or_override: &Path,
) -> Result<PathBuf> {
    let abs = if rel_or_override.is_absolute() {
        rel_or_override.to_path_buf()
    } else {
        base_root.join(rel_or_override)
    };
    if abs.components().any(|c| matches!(c, Component::ParentDir)) {
        bail!("parent traversal ('..') is not allowed in config path: {}", abs.display());
    }

    // Walk every existing component from base_root (if abs starts with base_root) or '/'
    let mut cur = if let Ok(rel) = abs.strip_prefix(base_root) {
        let mut p = base_root.to_path_buf();
        let total = rel.components().count();
        for (idx, comp) in rel.components().enumerate() {
            p.push(comp);
            let is_final = idx + 1 == total;
            if let Ok(meta) = fs::symlink_metadata(&p) {
                if meta.file_type().is_symlink() {
                    bail!("refusing to traverse/modify symlink path: {}", p.display());
                }
                if is_final && !meta.is_file() {
                    bail!("config path exists and is not a regular file: {}", p.display());
                }
                if !is_final && !meta.is_dir() {
                    bail!("config ancestor exists and is not a directory: {}", p.display());
                }
            }
        }
        p
    } else {
        let mut p = PathBuf::new();
        let comps: Vec<_> = abs.components().collect();
        for (idx, comp) in comps.iter().enumerate() {
            p.push(comp);
            let is_final = idx + 1 == comps.len();
            if idx == 0 {
                continue;
            }
            if let Ok(meta) = fs::symlink_metadata(&p) {
                if meta.file_type().is_symlink() {
                    bail!("refusing to traverse/modify symlink path: {}", p.display());
                }
                if is_final && !meta.is_file() {
                    bail!("config path exists and is not a regular file: {}", p.display());
                }
                if !is_final && !meta.is_dir() {
                    bail!("config ancestor exists and is not a directory: {}", p.display());
                }
            }
        }
        p
    };

    if cur.file_name().is_none() {
        bail!("config path has no file name: {}", cur.display());
    }
    if cur.parent().is_none() {
        cur = std::env::current_dir()?.join(cur);
    }
    Ok(cur)
}

fn acquire_config_lock(cfg_path: &Path) -> Result<File> {
    let parent = cfg_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| anyhow::anyhow!("invalid config path: {}", cfg_path.display()))?;
    if !parent.exists() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let file_name = cfg_path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("config path has no file name"))?
        .to_string_lossy();
    let lock_path = parent.join(format!(".{file_name}.airtube.lock"));
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .custom_flags(libc::O_NOFOLLOW)
        .mode(0o600)
        .open(&lock_path)
        .with_context(|| format!("failed to open config lock {}", lock_path.display()))?;
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        bail!("failed to acquire config lock {}", lock_path.display());
    }
    Ok(lock_file)
}

fn sync_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let d = File::open(parent)
            .with_context(|| format!("failed to open parent dir {}", parent.display()))?;
        d.sync_all()
            .with_context(|| format!("failed to fsync parent dir {}", parent.display()))?;
    }
    Ok(())
}

fn write_atomic_with_backup(
    path: &Path,
    expected_orig: Option<&[u8]>,
    new_content: &str,
) -> Result<Option<PathBuf>> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| anyhow::anyhow!("invalid config path: {}", path.display()))?;
    if !parent.exists() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let (orig_mode, backup_path) = if path.exists() {
        let meta = fs::symlink_metadata(path)?;
        if meta.file_type().is_symlink() {
            bail!("refusing to overwrite symlink config: {}", path.display());
        }
        let mode = meta.mode() & 0o777;
        let ts = Utc::now().format("%Y%m%d-%H%M%S");
        let short_id = &Ulid::new().to_string()[18..];
        let file_name = path
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("config path has no file name"))?
            .to_string_lossy();
        let bak_path = parent.join(format!("{file_name}.airtube-bak.{ts}-{short_id}"));
        let orig_bytes = fs::read(path)?;
        {
            let mut bf = OpenOptions::new()
                .write(true)
                .create_new(true)
                .custom_flags(libc::O_NOFOLLOW)
                .mode(0o600)
                .open(&bak_path)
                .with_context(|| format!("failed to create backup {}", bak_path.display()))?;
            bf.write_all(&orig_bytes)?;
            bf.flush()?;
            bf.sync_all()?;
        }
        (mode, Some(bak_path))
    } else {
        (0o600, None)
    };

    let tmp_name = format!(
        ".{}.airtube-tmp.{}",
        path.file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "config".to_string()),
        Ulid::new()
    );
    let tmp_path = parent.join(tmp_name);
    let mut renamed = false;
    let write_res: Result<()> = (|| {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW)
            .mode(orig_mode)
            .open(&tmp_path)
            .with_context(|| format!("failed to create temp file {}", tmp_path.display()))?;
        f.write_all(new_content.as_bytes())?;
        f.flush()?;
        f.sync_all()?;
        drop(f);
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(orig_mode))?;
        match expected_orig {
            Some(exp) => {
                let current = fs::read(path)
                    .with_context(|| format!("failed to re-read {} before commit", path.display()))?;
                if current.as_slice() != exp {
                    bail!(
                        "config file {} was modified concurrently by an external process; aborting to avoid losing updates",
                        path.display()
                    );
                }
            }
            None => {
                if path.exists() {
                    bail!(
                        "config file {} was created concurrently by an external process; aborting",
                        path.display()
                    );
                }
            }
        }
        fs::rename(&tmp_path, path)
            .with_context(|| format!("failed to replace {}", path.display()))?;
        renamed = true;
        if let Err(e) = sync_parent_dir(path) {
            let bak_note = backup_path
                .as_ref()
                .map(|b| format!(" (backup retained at {})", b.display()))
                .unwrap_or_default();
            return Err(e.context(format!(
                "config replaced at {} but parent directory sync failed{bak_note}",
                path.display()
            )));
        }
        Ok(())
    })();

    if write_res.is_err() && !renamed {
        let _ = fs::remove_file(&tmp_path);
        if let Some(ref bak) = backup_path {
            let _ = fs::remove_file(bak);
        }
    }
    write_res?;
    Ok(backup_path)
}

fn build_mcp_args(harness: ConcreteHarness, agent: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "mcp".to_string(),
        "--harness".to_string(),
        harness.name().to_string(),
    ];
    if let Some(a) = agent {
        args.push("--agent".to_string());
        args.push(a.to_string());
    }
    args
}

fn is_airtube_command(command: Option<&str>, first_arg: Option<&str>) -> bool {
    let Some(cmd) = command else {
        return false;
    };
    let name_matches = Path::new(cmd)
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == "airtube" || n.starts_with("airtube-") || n.starts_with("airtube_"));
    name_matches && first_arg == Some("mcp")
}

fn merge_json_install(
    existing: Option<&str>,
    harness: ConcreteHarness,
    server_name: &str,
    bin_path: &str,
    agent: Option<&str>,
    force: bool,
) -> Result<Option<String>> {
    // Existing whitespace-only files are invalid JSON and must be rejected (P2-4)
    let mut root: Value = match existing {
        // Antigravity ships an uninitialized, zero-byte file. Never accept malformed JSON.
        Some("") if harness == ConcreteHarness::Antigravity => Value::Object(Map::new()),
        Some(raw) => serde_json::from_str(raw)
            .context("existing JSON config is invalid; refusing to overwrite")?,
        None => Value::Object(Map::new()),
    };
    let Some(root_obj) = root.as_object_mut() else {
        bail!("existing JSON config root must be a JSON object");
    };

    let args = build_mcp_args(harness, agent);
    let args_val: Value = Value::Array(args.iter().cloned().map(Value::String).collect());

    let servers_map = match harness {
        ConcreteHarness::Openclaw => {
            let mcp_entry = root_obj
                .entry("mcp".to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            let Some(mcp_obj) = mcp_entry.as_object_mut() else {
                bail!("existing 'mcp' field in OpenClaw config is not a JSON object");
            };
            let servers_entry = mcp_obj
                .entry("servers".to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            servers_entry
                .as_object_mut()
                .ok_or_else(|| anyhow::anyhow!("existing 'mcp.servers' field is not a JSON object"))?
        }
        _ => {
            let entry = root_obj
                .entry("mcpServers".to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            entry
                .as_object_mut()
                .ok_or_else(|| anyhow::anyhow!("existing 'mcpServers' field is not a JSON object"))?
        }
    };

    if let Some(existing_entry) = servers_map.get_mut(server_name) {
        let existing_obj = existing_entry.as_object_mut();
        let managed = existing_obj.as_ref().is_some_and(|o| {
            let cmd = o.get("command").and_then(|v| v.as_str());
            let first_arg = o
                .get("args")
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|v| v.as_str());
            is_airtube_command(cmd, first_arg)
        });

        if !managed && !force {
            bail!(
                "existing MCP server '{server_name}' is not managed by AirTube (pass --force to replace)"
            );
        }

        if managed {
            // Update managed fields IN PLACE, preserving unmanaged fields like env (P1-2)
            let obj = existing_obj.unwrap();
            let mut changed = false;
            if harness == ConcreteHarness::Claude && obj.get("type").and_then(|v| v.as_str()) != Some("stdio") {
                obj.insert("type".to_string(), Value::String("stdio".to_string()));
                changed = true;
            }
            if obj.get("command").and_then(|v| v.as_str()) != Some(bin_path) {
                obj.insert("command".to_string(), Value::String(bin_path.to_string()));
                changed = true;
            }
            if obj.get("args") != Some(&args_val) {
                obj.insert("args".to_string(), args_val);
                changed = true;
            }
            if !changed {
                return Ok(None);
            }
        } else {
            // --force replacing an unrelated entry
            let mut obj = Map::new();
            if harness == ConcreteHarness::Claude {
                obj.insert("type".to_string(), Value::String("stdio".to_string()));
            }
            obj.insert("command".to_string(), Value::String(bin_path.to_string()));
            obj.insert("args".to_string(), args_val);
            *existing_entry = Value::Object(obj);
        }
    } else {
        let mut obj = Map::new();
        if harness == ConcreteHarness::Claude {
            obj.insert("type".to_string(), Value::String("stdio".to_string()));
        }
        obj.insert("command".to_string(), Value::String(bin_path.to_string()));
        obj.insert("args".to_string(), args_val);
        servers_map.insert(server_name.to_string(), Value::Object(obj));
    }

    let mut out = serde_json::to_string_pretty(&root)?;
    out.push('\n');
    Ok(Some(out))
}

fn merge_json_uninstall(
    existing: &str,
    harness: ConcreteHarness,
    server_name: &str,
    force: bool,
) -> Result<Option<String>> {
    if harness == ConcreteHarness::Antigravity && existing.is_empty() {
        return Ok(None);
    }
    let mut root: Value =
        serde_json::from_str(existing).context("existing JSON config is invalid")?;
    let Some(root_obj) = root.as_object_mut() else {
        bail!("existing JSON config root must be a JSON object");
    };

    let servers_opt = match harness {
        ConcreteHarness::Openclaw => root_obj
            .get_mut("mcp")
            .and_then(|v| v.as_object_mut())
            .and_then(|m| m.get_mut("servers"))
            .and_then(|v| v.as_object_mut()),
        _ => root_obj.get_mut("mcpServers").and_then(|v| v.as_object_mut()),
    };

    let Some(servers) = servers_opt else {
        return Ok(None);
    };
    let Some(entry) = servers.get(server_name) else {
        return Ok(None);
    };

    let managed = entry.as_object().is_some_and(|o| {
        let cmd = o.get("command").and_then(|v| v.as_str());
        let first_arg = o
            .get("args")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_str());
        is_airtube_command(cmd, first_arg)
    });
    if !managed && !force {
        bail!(
            "existing MCP server '{server_name}' is not managed by AirTube (pass --force to remove)"
        );
    }

    servers.remove(server_name);
    let mut out = serde_json::to_string_pretty(&root)?;
    out.push('\n');
    Ok(Some(out))
}

fn merge_toml_install(
    existing: Option<&str>,
    harness: ConcreteHarness,
    server_name: &str,
    bin_path: &str,
    agent: Option<&str>,
    force: bool,
) -> Result<Option<String>> {
    let mut doc: DocumentMut = match existing {
        Some(raw) => raw
            .parse::<DocumentMut>()
            .context("existing TOML config is invalid; refusing to overwrite")?,
        None => DocumentMut::new(),
    };

    let args = build_mcp_args(harness, agent);
    let include_enabled = harness == ConcreteHarness::Grok;

    if !doc.contains_key("mcp_servers") {
        let mut t = Table::new();
        t.set_implicit(true);
        doc["mcp_servers"] = Item::Table(t);
    }

    let is_inline_parent = doc["mcp_servers"].is_inline_table();
    let servers_tbl = doc["mcp_servers"]
        .as_table_like_mut()
        .ok_or_else(|| anyhow::anyhow!("existing 'mcp_servers' in TOML config is not a table"))?;

    let make_toml_args = || {
        let mut toml_args = Array::new();
        for a in &args {
            toml_args.push(a.as_str());
        }
        toml_args
    };

    let make_new_server_item = || -> Item {
        if is_inline_parent {
            let mut it = InlineTable::new();
            it.insert("command", TomlValue::from(bin_path));
            it.insert("args", TomlValue::Array(make_toml_args()));
            if include_enabled {
                it.insert("enabled", TomlValue::from(true));
            }
            Item::Value(TomlValue::InlineTable(it))
        } else {
            let mut srv_tbl = Table::new();
            srv_tbl["command"] = toml_value(bin_path);
            srv_tbl["args"] = toml_value(make_toml_args());
            if include_enabled {
                srv_tbl["enabled"] = toml_value(true);
            }
            Item::Table(srv_tbl)
        }
    };

    let update_value_preserving_decor = |tbl: &mut dyn toml_edit::TableLike, key: &str, mut new_val: TomlValue| {
        // Mutate existing entry in place via get_mut so BOTH leading key comments AND trailing value comments survive
        if let Some(existing_item) = tbl.get_mut(key) {
            if let Some(old_val) = existing_item.as_value() {
                *new_val.decor_mut() = old_val.decor().clone();
            }
            *existing_item = Item::Value(new_val);
        } else {
            tbl.insert(key, Item::Value(new_val));
        }
    };

    if let Some(existing_item) = servers_tbl.get_mut(server_name) {
        let existing_tbl = existing_item.as_table_like_mut();
        let managed = existing_tbl.as_ref().is_some_and(|t| {
            let cmd = t.get("command").and_then(|v| v.as_str());
            let first_arg = t
                .get("args")
                .and_then(|v| v.as_array())
                .and_then(|a| a.get(0))
                .and_then(|v| v.as_str());
            is_airtube_command(cmd, first_arg)
        });

        if !managed && !force {
            bail!(
                "existing MCP server '{server_name}' is not managed by AirTube (pass --force to replace)"
            );
        }

        if managed {
            let tbl = existing_tbl.unwrap();
            let mut changed = false;
            if tbl.get("command").and_then(|v| v.as_str()) != Some(bin_path) {
                update_value_preserving_decor(tbl, "command", TomlValue::from(bin_path));
                changed = true;
            }
            let cur_args: Option<Vec<String>> = tbl
                .get("args")
                .and_then(|v| v.as_array())
                .map(|arr| arr.iter().filter_map(|v| v.as_str().map(ToString::to_string)).collect());
            if cur_args.as_deref() != Some(args.as_slice()) {
                update_value_preserving_decor(tbl, "args", TomlValue::Array(make_toml_args()));
                changed = true;
            }
            if include_enabled && tbl.get("enabled").and_then(|v| v.as_bool()) != Some(true) {
                update_value_preserving_decor(tbl, "enabled", TomlValue::from(true));
                changed = true;
            }
            if !changed {
                return Ok(None);
            }
        } else {
            // Forced replacement: construct InlineTable when parent is an inline table (P1-1)
            servers_tbl.insert(server_name, make_new_server_item());
        }
    } else {
        servers_tbl.insert(server_name, make_new_server_item());
    }

    let mut out = doc.to_string();
    if !out.ends_with('\n') {
        out.push('\n');
    }
    // Verify reparsed TOML actually contains the installed server entry (P1-1)
    let verify_doc: DocumentMut = out
        .parse()
        .context("internal error: generated invalid TOML")?;
    if verify_doc
        .get("mcp_servers")
        .and_then(|i| i.as_table_like())
        .and_then(|t| t.get(server_name))
        .is_none()
    {
        bail!("internal error: server '{server_name}' missing after TOML serialization");
    }
    Ok(Some(out))
}

fn merge_toml_uninstall(existing: &str, server_name: &str, force: bool) -> Result<Option<String>> {
    let mut doc: DocumentMut = existing
        .parse::<DocumentMut>()
        .context("existing TOML config is invalid")?;
    let Some(servers_tbl) = doc.get_mut("mcp_servers").and_then(|i| i.as_table_like_mut()) else {
        return Ok(None);
    };
    let Some(existing_item) = servers_tbl.get(server_name) else {
        return Ok(None);
    };
    let managed = existing_item.as_table_like().is_some_and(|t| {
        let cmd = t.get("command").and_then(|v| v.as_str());
        let first_arg = t
            .get("args")
            .and_then(|v| v.as_array())
            .and_then(|a| a.get(0))
            .and_then(|v| v.as_str());
        is_airtube_command(cmd, first_arg)
    });
    if !managed && !force {
        bail!(
            "existing MCP server '{server_name}' is not managed by AirTube (pass --force to remove)"
        );
    }
    servers_tbl.remove(server_name);
    let mut out = doc.to_string();
    if !out.ends_with('\n') {
        out.push('\n');
    }
    Ok(Some(out))
}

fn app_bridge(home: &Path, bin: Option<&str>, dry: bool) -> Result<Option<InstallReportItem>> {
    let path = resolve_and_validate_config_path(home, Path::new(".gemini/config/sidecars/airtube/sidecar.json"))?;
    if bin.is_none() && !path.exists() { return Ok(None); }
    let _lock = if dry { None } else { Some(acquire_config_lock(&path)?) };
    let old = match fs::read_to_string(&path) {
        Ok(s) => Some(s),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let manifest = |exe: &str| serde_json::json!({
        "command":exe, "args":["antigravity-sidecar"], "restart_policy":"always",
        "display_name":"AirTube", "description":"Deliver AirTube notifications to named conversations",
        "has_web_ui":false
    });
    if let Some(raw) = old.as_ref() {
        let v: Value = serde_json::from_str(raw)?;
        let exe = v["command"].as_str().context("invalid sidecar command")?;
        if v != manifest(exe) || !Path::new(exe).is_absolute() {
            bail!("refusing to replace an unmanaged Antigravity sidecar");
        }
    }
    let mut backup_path = None;
    let status = if let Some(exe) = bin {
        let content = serde_json::to_string_pretty(&manifest(exe))? + "\n";
        if old.as_ref() == Some(&content) { "unchanged" }
        else if dry { "would_install" }
        else {
            backup_path = write_atomic_with_backup(&path, old.as_deref().map(str::as_bytes), &content)?
                .map(|p| p.to_string_lossy().into_owned());
            "installed"
        }
    } else if dry { "would_uninstall" }
    else if let Some(raw) = old {
        anyhow::ensure!(fs::read_to_string(&path)? == raw, "sidecar changed during uninstall");
        let bak = path.with_extension(format!("json.airtube-bak.{}", Ulid::new()));
        fs::rename(&path, &bak)?;
        sync_parent_dir(&path)?;
        backup_path = Some(bak.to_string_lossy().into_owned());
        "uninstalled"
    } else { return Ok(None); };
    Ok(Some(InstallReportItem {harness:"antigravity-sidecar".into(), config_path:path.to_string_lossy().into_owned(),status:status.into(),backup_path,note:None}))
}

pub fn run_install(opts: InstallOptions) -> Result<Vec<InstallReportItem>> {
    let server_name = validate_server_name(&opts.server_name)?;
    let agent = opts
        .agent
        .as_deref()
        .map(validate_agent_name)
        .transpose()?;
    let bin_path = resolve_bin_path(opts.bin_path.as_deref())?;
    let home = resolve_home()?;
    let cwd = std::env::current_dir()?;
    let targets = resolve_targets(opts.target, opts.config_override.as_deref())?;

    // Keep both manifests in one serialization domain, including preflight.
    let _bundle_lock = if !opts.dry_run && opts.config_override.is_none()
        && targets.contains(&ConcreteHarness::Antigravity) && server_name == "airtube"
        && (opts.target == HarnessTarget::Antigravity || ConcreteHarness::Antigravity.is_detected(&home) || opts.create_missing) {
        Some(acquire_config_lock(&resolve_and_validate_config_path(&home, Path::new(".gemini/config/airtube-bundle"))?)?)
    } else { None };

    // Phase 1: Pre-validate ALL targets before mutating ANY file on disk (P2-2)
    struct PlannedTarget {
        harness: ConcreteHarness,
        cfg_path: PathBuf,
        skip: bool,
    }
    let mut planned = Vec::with_capacity(targets.len());
    for h in targets {
        let (base, rel) = match opts.config_override.as_deref() {
            Some(ov) => (cwd.as_path(), ov),
            None => (home.as_path(), Path::new(h.default_rel_path(&home))),
        };
        let skip = opts.target == HarnessTarget::All && !opts.create_missing && !h.is_detected(&home);
        // Preserve the legacy all-report shape on hosts without Antigravity.
        if skip && h == ConcreteHarness::Antigravity {
            continue;
        }
        if skip {
            planned.push(PlannedTarget {
                harness: h,
                cfg_path: base.join(rel),
                skip: true,
            });
            continue;
        }
        let cfg_path = resolve_and_validate_config_path(base, rel)?;
        if cfg_path.exists() {
            let raw = fs::read_to_string(&cfg_path)
                .with_context(|| format!("failed to read {}", cfg_path.display()))?;
            match h {
                ConcreteHarness::Codex | ConcreteHarness::Grok => {
                    let _ = merge_toml_install(
                        Some(&raw),
                        h,
                        &server_name,
                        &bin_path,
                        agent.as_deref(),
                        opts.force,
                    )?;
                }
                _ => {
                    let _ = merge_json_install(
                        Some(&raw),
                        h,
                        &server_name,
                        &bin_path,
                        agent.as_deref(),
                        opts.force,
                    )?;
                }
            }
        }
        planned.push(PlannedTarget {
            harness: h,
            cfg_path,
            skip: false,
        });
    }

    let bridge = opts.config_override.is_none() && server_name == "airtube"
        && planned.iter().any(|p| p.harness == ConcreteHarness::Antigravity && !p.skip);
    if bridge { app_bridge(&home, Some(&bin_path), true)?; }
    // Phase 2: Execute each target under its exclusive per-config flock (P1-1)
    let mut report = Vec::with_capacity(planned.len());
    for item in planned {
        if item.skip {
            report.push(InstallReportItem {
                harness: item.harness.name().to_string(),
                config_path: item.cfg_path.to_string_lossy().to_string(),
                status: "skipped".to_string(),
                backup_path: None,
                note: Some("harness config directory not detected (pass --create-missing to create)".to_string()),
            });
            continue;
        }

        let _lock = if opts.dry_run {
            None
        } else {
            Some(acquire_config_lock(&item.cfg_path)?)
        };

        let existing = if item.cfg_path.exists() {
            Some(
                fs::read_to_string(&item.cfg_path)
                    .with_context(|| format!("failed to read {}", item.cfg_path.display()))?,
            )
        } else {
            None
        };

        let updated = match item.harness {
            ConcreteHarness::Codex | ConcreteHarness::Grok => merge_toml_install(
                existing.as_deref(),
                item.harness,
                &server_name,
                &bin_path,
                agent.as_deref(),
                opts.force,
            )?,
            _ => merge_json_install(
                existing.as_deref(),
                item.harness,
                &server_name,
                &bin_path,
                agent.as_deref(),
                opts.force,
            )?,
        };

        match updated {
            None => {
                report.push(InstallReportItem {
                    harness: item.harness.name().to_string(),
                    config_path: item.cfg_path.to_string_lossy().to_string(),
                    status: "unchanged".to_string(),
                    backup_path: None,
                    note: Some(format!("MCP server '{server_name}' is already configured")),
                });
            }
            Some(new_content) => {
                if opts.dry_run {
                    report.push(InstallReportItem {
                        harness: item.harness.name().to_string(),
                        config_path: item.cfg_path.to_string_lossy().to_string(),
                        status: "would_install".to_string(),
                        backup_path: None,
                        note: Some(format!("would configure MCP server '{server_name}' -> {bin_path}")),
                    });
                } else {
                    let backup = write_atomic_with_backup(
                        &item.cfg_path,
                        existing.as_deref().map(str::as_bytes),
                        &new_content,
                    )?;
                    report.push(InstallReportItem {
                        harness: item.harness.name().to_string(),
                        config_path: item.cfg_path.to_string_lossy().to_string(),
                        status: "installed".to_string(),
                        backup_path: backup.map(|p| p.to_string_lossy().to_string()),
                        note: None,
                    });
                }
            }
        }
    }

    if bridge && let Some(item) = app_bridge(&home, Some(&bin_path), opts.dry_run)? { report.push(item); }
    Ok(report)
}

pub fn run_uninstall(opts: UninstallOptions) -> Result<Vec<InstallReportItem>> {
    let server_name = validate_server_name(&opts.server_name)?;
    let home = resolve_home()?;
    let cwd = std::env::current_dir()?;
    let targets = resolve_targets(opts.target, opts.config_override.as_deref())?;

    let _bundle_lock = if !opts.dry_run && opts.config_override.is_none()
        && targets.contains(&ConcreteHarness::Antigravity) && server_name == "airtube"
        && home.join(".gemini/config").is_dir() {
        Some(acquire_config_lock(&resolve_and_validate_config_path(&home, Path::new(".gemini/config/airtube-bundle"))?)?)
    } else { None };

    // Phase 1: Pre-validate ALL targets before mutating any file (P2-2)
    let mut planned = Vec::with_capacity(targets.len());
    for h in targets {
        let (base, rel) = match opts.config_override.as_deref() {
            Some(ov) => (cwd.as_path(), ov),
            None => (home.as_path(), Path::new(h.default_rel_path(&home))),
        };
        let cfg_path = resolve_and_validate_config_path(base, rel)?;
        if cfg_path.exists() {
            let raw = fs::read_to_string(&cfg_path)
                .with_context(|| format!("failed to read {}", cfg_path.display()))?;
            match h {
                ConcreteHarness::Codex | ConcreteHarness::Grok => {
                    let _ = merge_toml_uninstall(&raw, &server_name, opts.force)?;
                }
                _ => {
                    let _ = merge_json_uninstall(&raw, h, &server_name, opts.force)?;
                }
            }
        }
        planned.push((h, cfg_path));
    }

    let bridge = opts.config_override.is_none() && server_name == "airtube"
        && planned.iter().any(|(h, _)| *h == ConcreteHarness::Antigravity);
    if bridge { app_bridge(&home, None, true)?; }
    // Phase 2: Execute under per-config flock
    let mut report = Vec::with_capacity(planned.len());
    for (h, cfg_path) in planned {
        if !cfg_path.exists() {
            report.push(InstallReportItem {
                harness: h.name().to_string(),
                config_path: cfg_path.to_string_lossy().to_string(),
                status: "not_installed".to_string(),
                backup_path: None,
                note: None,
            });
            continue;
        }

        let _lock = if opts.dry_run {
            None
        } else {
            Some(acquire_config_lock(&cfg_path)?)
        };

        let existing = fs::read_to_string(&cfg_path)
            .with_context(|| format!("failed to read {}", cfg_path.display()))?;

        let updated = match h {
            ConcreteHarness::Codex | ConcreteHarness::Grok => {
                merge_toml_uninstall(&existing, &server_name, opts.force)?
            }
            _ => merge_json_uninstall(&existing, h, &server_name, opts.force)?,
        };

        match updated {
            None => {
                report.push(InstallReportItem {
                    harness: h.name().to_string(),
                    config_path: cfg_path.to_string_lossy().to_string(),
                    status: "not_installed".to_string(),
                    backup_path: None,
                    note: None,
                });
            }
            Some(new_content) => {
                if opts.dry_run {
                    report.push(InstallReportItem {
                        harness: h.name().to_string(),
                        config_path: cfg_path.to_string_lossy().to_string(),
                        status: "would_uninstall".to_string(),
                        backup_path: None,
                        note: Some(format!("would remove MCP server '{server_name}'")),
                    });
                } else {
                    let backup = write_atomic_with_backup(
                        &cfg_path,
                        Some(existing.as_bytes()),
                        &new_content,
                    )?;
                    report.push(InstallReportItem {
                        harness: h.name().to_string(),
                        config_path: cfg_path.to_string_lossy().to_string(),
                        status: "uninstalled".to_string(),
                        backup_path: backup.map(|p| p.to_string_lossy().to_string()),
                        note: None,
                    });
                }
            }
        }
    }

    if bridge && let Some(item) = app_bridge(&home, None, opts.dry_run)? { report.push(item); }
    Ok(report)
}
