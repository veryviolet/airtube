use crate::paths::{AirTubePaths, verify_private_file};
use crate::protocol::{Capsule, validate_agent_name};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use ulid::Ulid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeHook {
    pub argv: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WakeConfig {
    #[serde(default)]
    pub hooks: BTreeMap<String, WakeHook>,
}

fn lock_wake_config(path: &Path) -> Result<File> {
    let lock_path = path.with_extension("json.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .with_context(|| format!("failed to open wake lock {}", lock_path.display()))?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        bail!("failed to acquire wake config lock {}", lock_path.display());
    }
    Ok(file)
}

pub fn load_wake_config(path: &Path) -> Result<WakeConfig> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(WakeConfig::default());
        }
        Err(e) => {
            return Err(e).with_context(|| format!("failed to stat wake config {}", path.display()));
        }
    }
    verify_private_file(path)?;
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read wake config {}", path.display()))?;
    let cfg: WakeConfig = serde_json::from_str(&raw)
        .with_context(|| format!("invalid JSON in wake config {}", path.display()))?;
    Ok(cfg)
}

pub fn save_wake_config(path: &Path, cfg: &WakeConfig) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("invalid wake config path"))?;
    let tmp = parent.join(format!(".wake.json.tmp.{}", Ulid::new()));
    let body = serde_json::to_string_pretty(cfg)?;
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.flush()?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

pub fn set_wake_hook(
    paths: &AirTubePaths,
    agent: &str,
    argv: Vec<String>,
    cwd: Option<String>,
) -> Result<()> {
    paths.ensure_dirs()?;
    let norm = validate_agent_name(agent)?;
    if argv.is_empty() || argv[0].trim().is_empty() {
        bail!("wake hook argv cannot be empty");
    }
    let _lock = lock_wake_config(&paths.wake_config_path)?;
    let mut cfg = load_wake_config(&paths.wake_config_path)?;
    cfg.hooks.insert(norm, WakeHook { argv, cwd });
    save_wake_config(&paths.wake_config_path, &cfg)
}

pub fn remove_wake_hook(paths: &AirTubePaths, agent: &str) -> Result<bool> {
    let norm = validate_agent_name(agent)?;
    if !paths.wake_config_path.exists() {
        return Ok(false);
    }
    let _lock = lock_wake_config(&paths.wake_config_path)?;
    let mut cfg = load_wake_config(&paths.wake_config_path)?;
    let removed = cfg.hooks.remove(&norm).is_some();
    if removed {
        save_wake_config(&paths.wake_config_path, &cfg)?;
    }
    Ok(removed)
}

pub fn spawn_wake_hook(
    hook: WakeHook,
    cap: &Capsule,
    paths: &AirTubePaths,
    sem: Arc<Semaphore>,
) {
    if hook.argv.is_empty() {
        return;
    }
    let summary = cap.summary();
    let cap_id = cap.id.clone();
    let from = cap.from.clone();
    let to = cap.to.clone();
    let sock = paths.socket_path.to_string_lossy().to_string();
    let data_dir = paths.data_dir.to_string_lossy().to_string();
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
    let home_env = std::env::var("HOME").unwrap_or_default();

    tokio::spawn(async move {
        let permit = match tokio::time::timeout(Duration::from_secs(5), sem.acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => {
                eprintln!("airtube wake hook skipped for {to} ({cap_id}): concurrency limit busy");
                return;
            }
        };
        let _permit = permit;
        let mut cmd = tokio::process::Command::new(&hook.argv[0]);
        if hook.argv.len() > 1 {
            cmd.args(&hook.argv[1..]);
        }
        if let Some(ref cwd) = hook.cwd {
            cmd.current_dir(cwd);
        }
        cmd.env_clear()
            .env("PATH", &path_env)
            .env("HOME", &home_env)
            .env("AIRTUBE_CAPSULE_ID", &cap_id)
            .env("AIRTUBE_FROM", &from)
            .env("AIRTUBE_TO", &to)
            .env("AIRTUBE_SUMMARY", &summary)
            .env("AIRTUBE_SOCKET", &sock)
            .env("AIRTUBE_DATA_DIR", &data_dir)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);

        if let Ok(mut child) = cmd.spawn()
            && tokio::time::timeout(Duration::from_secs(30), child.wait())
                .await
                .is_err()
            {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
    });
}
