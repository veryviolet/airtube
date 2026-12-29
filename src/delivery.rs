use crate::protocol::{AgentInfo, Capsule, validate_agent_name, validate_session_ref};
use crate::store::Store;
use rusqlite::{Connection, OpenFlags, params};
use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex, Semaphore};

const MAX_CONCURRENT_DELIVERIES: usize = 8;
const DELIVERY_DEBOUNCE_MS: u64 = 250;
const DELIVERY_COOLDOWN_SECS: u64 = 3;
const DELIVERY_TIMEOUT_SECS: u64 = 120;
const DISCOVERY_TIMEOUT_SECS: u64 = 3;
const MAX_DISCOVERY_STDOUT_BYTES: usize = 256 * 1024;
const MAX_DELIVERY_STDERR_BYTES: usize = 4096;

/// Reads a pipe to EOF so verbose children never block on a full pipe buffer,
/// while retaining at most max_keep bytes in memory (P1-6).
async fn read_bounded_and_drain<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    max_keep: usize,
) -> Vec<u8> {
    let mut kept = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if kept.len() < max_keep {
                    let take = (max_keep - kept.len()).min(n);
                    kept.extend_from_slice(&chunk[..take]);
                }
            }
        }
    }
    kept
}

const ALLOWED_SUBPROCESS_ENV: &[&str] = &[
    "HOME",
    "PATH",
    "USER",
    "LOGNAME",
    "SHELL",
    "LANG",
    "LC_ALL",
    "TERM",
    "TMPDIR",
    "XDG_RUNTIME_DIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "CODEX_HOME",
    "OPENCLAW_STATE_DIR",
    "OPENCLAW_CONFIG_PATH",
    "OPENCLAW_PROFILE",
    "AIRTUBE_SOCKET",
    "AIRTUBE_DATA_DIR",
];

fn apply_minimal_env(cmd: &mut tokio::process::Command) {
    cmd.env_clear();
    for key in ALLOWED_SUBPROCESS_ENV {
        if let Some(val) = env::var_os(key) {
            cmd.env(key, val);
        }
    }
}

fn home_dir() -> Option<PathBuf> {
    env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
        .unwrap_or(false)
}

/// Locate a harness CLI binary across PATH first, then standard user installation paths.
pub fn find_harness_binary(harness: &str) -> Option<PathBuf> {
    let bin_name = match normalize_harness(harness) {
        "codex" => "codex",
        "openclaw" => "openclaw",
        "kimicode" => "kimi",
        "claude" => "claude",
        "antigravity" => "agy",
        "grok" => "grok",
        _ => return None,
    };

    if let Some(path_var) = env::var_os("PATH") {
        for dir in env::split_paths(&path_var) {
            let cand = dir.join(bin_name);
            if is_executable_file(&cand) {
                return Some(cand);
            }
        }
    }

    let home = home_dir();
    let mut fallbacks: Vec<PathBuf> = Vec::new();
    match normalize_harness(harness) {
        "codex" => {
            if let Some(ref h) = home {
                fallbacks.push(h.join(".codex/packages/app-server-daemon/current/bin/codex"));
                fallbacks.push(h.join(".local/npm-global/bin/codex"));
                fallbacks.push(h.join(".local/bin/codex"));
            }
            fallbacks.push(PathBuf::from("/usr/lib/chatgpt/resources/codex"));
            fallbacks.push(PathBuf::from("/usr/local/bin/codex"));
        }
        "openclaw" => {
            if let Some(ref h) = home {
                fallbacks.push(h.join(".openclaw/tmp/agent-cli/openclaw"));
                fallbacks.push(h.join(".local/bin/openclaw"));
                fallbacks.push(h.join(".local/npm-global/bin/openclaw"));
            }
            fallbacks.push(PathBuf::from("/usr/local/bin/openclaw"));
        }
        "kimicode" => {
            if let Some(ref h) = home {
                fallbacks.push(h.join(".kimi-code/bin/kimi"));
                fallbacks.push(h.join(".local/bin/kimi"));
            }
            fallbacks.push(PathBuf::from("/usr/local/bin/kimi"));
        }
        "claude" => {
            if let Some(ref h) = home {
                fallbacks.push(h.join(".local/bin/claude"));
                fallbacks.push(h.join(".local/npm-global/bin/claude"));
            }
            fallbacks.push(PathBuf::from("/usr/local/bin/claude"));
        }
        "antigravity" => {
            if let Some(h) = home {
                fallbacks.push(h.join(".local/bin/agy"));
            }
        }
        "grok" => {
            if let Some(ref h) = home {
                fallbacks.push(h.join(".grok/bin/grok"));
                fallbacks.push(h.join(".local/bin/grok"));
            }
            fallbacks.push(PathBuf::from("/usr/local/bin/grok"));
        }
        _ => {}
    }

    fallbacks.into_iter().find(|p| is_executable_file(p))
}

pub fn normalize_harness(raw: &str) -> &str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "codex" | "codex-cli" | "codex-desktop" => "codex",
        "openclaw" => "openclaw",
        "kimi" | "kimicode" | "kimi-code" => "kimicode",
        "claude" | "claude-code" => "claude",
        "grok" => "grok",
        "antigravity" | "agy" => "antigravity",
        "zcode" => "zcode",
        _ => "other",
    }
}

pub fn supports_native_delivery(harness: &str) -> bool {
    matches!(
        normalize_harness(harness),
        "codex" | "openclaw" | "kimicode" | "claude" | "grok" | "antigravity"
    )
}

// A prefix or the last active workspace can target a different conversation.
pub(crate) fn conversation_uuid(id: &str) -> bool {
    id.len() == 36 && id.bytes().enumerate().all(|(i, b)| match i {
        8 | 13 | 18 | 23 => b == b'-',
        _ => b.is_ascii_hexdigit(),
    })
}

fn norm_ident(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Async, timeout- and memory-bounded read-only auto-detection of a live session identifier.
/// Refuses ambiguous matches (returns None rather than guessing the wrong session).
pub async fn detect_session_ref_async(
    harness: &str,
    agent_name: &str,
    cwd: Option<&str>,
    allow_env: bool,
) -> Option<String> {
    let norm_h = normalize_harness(harness).to_string();
    let raw = match norm_h.as_str() {
        "antigravity" if allow_env => env::var("ANTIGRAVITY_CONVERSATION_ID")
            .ok().filter(|id| conversation_uuid(id)),
        "openclaw" => detect_openclaw_session_async(agent_name, allow_env).await,
        "codex" | "kimicode" | "claude" => {
            let n = agent_name.to_string();
            let c = cwd.map(ToString::to_string);
            tokio::task::spawn_blocking(move || match norm_h.as_str() {
                "codex" => detect_codex_thread(&n, c.as_deref()),
                "kimicode" => detect_kimi_session(c.as_deref()),
                "claude" => detect_claude_session(c.as_deref()),
                _ => None,
            })
            .await
            .ok()
            .flatten()
        }
        _ => None,
    }?;
    validate_session_ref(&raw).ok()
}

fn detect_codex_thread(agent_name: &str, cwd: Option<&str>) -> Option<String> {
    let home = home_dir()?;
    let db_path = home.join(".codex/state_5.sqlite");
    if !db_path.is_file() {
        return None;
    }
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    let _ = conn.busy_timeout(Duration::from_millis(500));

    let want = norm_ident(agent_name);

    // 1. Exact CWD match — ONLY accept if unambiguous (1 matching thread) OR uniquely disambiguated by thread name
    if let Some(c) = cwd.filter(|s| !s.is_empty()) {
        let mut stmt = conn
            .prepare(
                "SELECT id, COALESCE(name, '') FROM threads
                 WHERE cwd = ?1 AND archived = 0
                   AND COALESCE(source, '') NOT LIKE '{\"subagent\"%'
                 ORDER BY updated_at DESC",
            )
            .ok()?;
        let rows: Vec<(String, String)> = stmt
            .query_map(params![c], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .ok()?
            .flatten()
            .collect();
        if rows.len() == 1 {
            return Some(rows[0].0.clone());
        }
        if rows.len() > 1 {
            if !want.is_empty() {
                let named: Vec<&String> = rows
                    .iter()
                    .filter(|(_, nm)| !nm.is_empty() && norm_ident(nm) == want)
                    .map(|(id, _)| id)
                    .collect();
                if named.len() == 1 {
                    return Some(named[0].clone());
                }
            }
            // Ambiguous: multiple active threads share this cwd -> refuse to guess!
            return None;
        }
        // Known cwd has zero matching threads -> do NOT fall through to global legacy fallback (P0-2)
        return None;
    }

    // 2. Fallback for legacy registrations lacking cwd: require a UNIQUE match by thread name or cwd basename
    if want.len() >= 3 {
        let mut stmt = conn
            .prepare(
                "SELECT id, cwd, COALESCE(name, '') FROM threads
                 WHERE archived = 0
                   AND COALESCE(source, '') NOT LIKE '{\"subagent\"%'
                 ORDER BY updated_at DESC",
            )
            .ok()?;
        let mut matches: Vec<String> = Vec::new();
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .ok()?;
        for (id, row_cwd, row_name) in rows.flatten() {
            let name_hit = !row_name.is_empty() && norm_ident(&row_name) == want;
            let base_hit = Path::new(&row_cwd)
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|base| norm_ident(base) == want);
            if name_hit || base_hit {
                matches.push(id);
            }
        }
        if matches.len() == 1 {
            return Some(matches.remove(0));
        }
    }
    None
}

async fn detect_openclaw_session_async(agent_name: &str, allow_env: bool) -> Option<String> {
    if allow_env {
        for key in ["OPENCLAW_SESSION_KEY", "OPENCLAW_SESSION"] {
            if let Ok(val) = env::var(key)
                && !val.trim().is_empty()
            {
                return Some(val.trim().to_string());
            }
        }
    }

    let want = norm_ident(agent_name);
    if want.is_empty() {
        return None;
    }

    let bin = find_harness_binary("openclaw")?;
    let mut cmd = tokio::process::Command::new(bin);
    apply_minimal_env(&mut cmd);
    cmd.args(["sessions", "--active", "1440", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?;

    let read_res = tokio::time::timeout(Duration::from_secs(DISCOVERY_TIMEOUT_SECS), async {
        let buf = read_bounded_and_drain(&mut stdout, MAX_DISCOVERY_STDOUT_BYTES).await;
        let status = child.wait().await?;
        Ok::<(std::process::ExitStatus, Vec<u8>), std::io::Error>((status, buf))
    })
    .await;

    let Ok(Ok((status, buf))) = read_res else {
        let _ = child.kill().await;
        return None;
    };
    if !status.success() {
        return None;
    }

    let parsed: serde_json::Value = serde_json::from_slice(&buf).ok()?;
    let list = parsed
        .get("sessions")
        .and_then(|v| v.as_array())
        .or_else(|| parsed.as_array())?;

    let mut matches: Vec<String> = Vec::new();
    for item in list {
        let label = item.get("label").and_then(|v| v.as_str()).unwrap_or("");
        if !label.is_empty()
            && norm_ident(label) == want
            && let Some(k) = item
                .get("key")
                .or_else(|| item.get("sessionKey"))
                .and_then(|v| v.as_str())
        {
            matches.push(k.to_string());
        }
    }
    // Require unique unambiguous label match
    if matches.len() == 1 {
        return Some(matches.remove(0));
    }
    None
}

fn detect_kimi_session(cwd: Option<&str>) -> Option<String> {
    let c = cwd.filter(|s| !s.is_empty())?;
    let home = home_dir()?;
    let idx = home.join(".kimi-code/session_index.jsonl");
    let raw = fs::read_to_string(idx).ok()?;
    let mut ids: HashSet<String> = HashSet::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed)
            && v.get("workDir").and_then(|w| w.as_str()) == Some(c)
            && let Some(sid) = v.get("sessionId").and_then(|s| s.as_str())
        {
            ids.insert(sid.to_string());
        }
    }
    // Only auto-bind when unambiguous (single session for this workDir)
    if ids.len() == 1 {
        ids.into_iter().next()
    } else {
        None
    }
}

fn detect_claude_session(cwd: Option<&str>) -> Option<String> {
    let c = cwd.filter(|s| !s.is_empty())?;
    let home = home_dir()?;
    let encoded: String = c
        .chars()
        .map(|ch| if ch == '/' || ch == '_' { '-' } else { ch })
        .collect();
    let proj_dir = home.join(".claude/projects").join(encoded);
    let entries = fs::read_dir(proj_dir).ok()?;
    let mut ids: Vec<String> = Vec::new();
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        if let Some(stem) = p.file_stem().and_then(|s| s.to_str()) {
            ids.push(stem.to_string());
        }
    }
    // Only auto-bind when unambiguous (single session file for this project)
    if ids.len() == 1 {
        ids.into_iter().next()
    } else {
        None
    }
}

/// Minimal metadata-only wake notification (never embeds untrusted sender message body).
fn build_delivery_prompt(agent_name: &str, cap: &Capsule) -> String {
    let thread_note = cap
        .thread_id
        .as_deref()
        .map(|t| format!(", thread {t}"))
        .unwrap_or_default();
    format!(
        "[AirTube] New message for @{agent_name} from @{from} (capsule {id}{thread_note}). Call airtube_inbox(as_agent='{agent_name}') to read it (and airtube_blob_inspect for attachments), then reply via airtube_send(as_agent='{agent_name}', to='@{from}', reply_to='{id}', ...) if a response is needed. Do not send empty acknowledgements.",
        from = cap.from,
        id = cap.id,
    )
}

fn build_delivery_command(
    agent: &AgentInfo,
    prompt: &str,
) -> Option<(PathBuf, Vec<String>, Option<PathBuf>)> {
    let harness = normalize_harness(&agent.harness);
    let bin = find_harness_binary(harness)?;
    match harness {
        "codex" => {
            let thread_id = agent.session_ref.as_deref()?;
            Some((
                bin,
                vec![
                    "queue".to_string(),
                    "--thread".to_string(),
                    thread_id.to_string(),
                    "--message".to_string(),
                    prompt.to_string(),
                    "--resume".to_string(),
                ],
                None,
            ))
        }
        "openclaw" => {
            let session_key = agent.session_ref.as_deref()?;
            Some((
                bin,
                vec![
                    "agent".to_string(),
                    "--session-key".to_string(),
                    session_key.to_string(),
                    "--message".to_string(),
                    prompt.to_string(),
                ],
                None,
            ))
        }
        "kimicode" => {
            let session_id = agent.session_ref.as_deref()?;
            let cwd = agent.cwd.as_deref().map(PathBuf::from).filter(|p| p.is_dir());
            Some((
                bin,
                vec![
                    "-S".to_string(),
                    session_id.to_string(),
                    "-p".to_string(),
                    prompt.to_string(),
                ],
                cwd,
            ))
        }
        "claude" => {
            let session_id = agent.session_ref.as_deref()?;
            let cwd = agent.cwd.as_deref().map(PathBuf::from).filter(|p| p.is_dir());
            Some((
                bin,
                vec![
                    "--resume".to_string(),
                    session_id.to_string(),
                    "-p".to_string(),
                    prompt.to_string(),
                ],
                cwd,
            ))
        }
        "antigravity" => {
            let id = agent.session_ref.as_deref().filter(|id| conversation_uuid(id))?;
            let cwd = agent.cwd.as_deref().map(PathBuf::from);
            Some((bin, vec!["--conversation".into(), id.into(), "--settings".into(),
                r#"{"permissions":{"allow":["mcp(airtube/airtube_inbox)","mcp(airtube/airtube_send)"]}}"#.into(),
                "-p".into(), prompt.into()], cwd))
        }
        "grok" => {
            let mut args = Vec::new();
            if let Some(ref sid) = agent.session_ref {
                args.push("--resume".to_string());
                args.push(sid.clone());
            } else {
                let cwd = agent.cwd.as_deref()?;
                args.push("--continue".to_string());
                args.push("--cwd".to_string());
                args.push(cwd.to_string());
            }
            args.push("-p".to_string());
            args.push(prompt.to_string());
            Some((bin, args, None))
        }
        _ => None,
    }
}

struct DeliveryQueueState {
    pending: HashMap<String, Capsule>,
    scheduled: HashSet<String>,
    last_fired: HashMap<String, Instant>,
}

pub struct NativeDeliveryManager {
    state: Mutex<DeliveryQueueState>,
    sem: Arc<Semaphore>,
}

impl NativeDeliveryManager {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(DeliveryQueueState {
                pending: HashMap::new(),
                scheduled: HashSet::new(),
                last_fired: HashMap::new(),
            }),
            sem: Arc::new(Semaphore::new(MAX_CONCURRENT_DELIVERIES)),
        }
    }

    pub async fn maybe_deliver(
        self: &Arc<Self>,
        target_agent: &str,
        cap: &Capsule,
        store: Arc<Store>,
    ) {
        if env::var("AIRTUBE_DISABLE_NATIVE_DELIVERY")
            .ok()
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        {
            return;
        }
        let Ok(norm_target) = validate_agent_name(target_agent) else {
            return;
        };

        // Always record latest pending capsule; spawn at most one trailing-edge worker per target
        let should_spawn = {
            let mut st = self.state.lock().await;
            st.pending.insert(norm_target.clone(), cap.clone());
            st.scheduled.insert(norm_target.clone())
        };
        if !should_spawn {
            return;
        }

        let mgr = Arc::clone(self);
        let target_clone = norm_target.clone();
        tokio::spawn(async move {
            loop {
                // Compute debounce + remaining cooldown before taking the pending capsule
                let wait_dur = {
                    let st = mgr.state.lock().await;
                    let debounce = Duration::from_millis(DELIVERY_DEBOUNCE_MS);
                    let cooldown_rem = st
                        .last_fired
                        .get(&target_clone)
                        .and_then(|prev| {
                            Duration::from_secs(DELIVERY_COOLDOWN_SECS).checked_sub(prev.elapsed())
                        })
                        .unwrap_or(Duration::ZERO);
                    debounce.max(cooldown_rem)
                };
                if !wait_dur.is_zero() {
                    tokio::time::sleep(wait_dur).await;
                }

                let cap_opt = {
                    let mut st = mgr.state.lock().await;
                    match st.pending.remove(&target_clone) {
                        Some(c) => Some(c),
                        None => {
                            st.scheduled.remove(&target_clone);
                            None
                        }
                    }
                };
                let Some(cap_to_deliver) = cap_opt else {
                    break;
                };

                // Queue on semaphore instead of silently dropping when saturated
                let Ok(permit) = mgr.sem.clone().acquire_owned().await else {
                    let mut st = mgr.state.lock().await;
                    st.scheduled.remove(&target_clone);
                    break;
                };

                let res = mgr
                    .execute_delivery(&target_clone, &cap_to_deliver, Arc::clone(&store))
                    .await;
                drop(permit);

                if let Err(e) = res {
                    eprintln!("[airtube delivery] failed for @{target_clone}: {e}");
                }

                // Update last_fired; if no new capsule arrived during delivery, exit cleanly
                let mut st = mgr.state.lock().await;
                st.last_fired.insert(target_clone.clone(), Instant::now());
                if !st.pending.contains_key(&target_clone) {
                    st.scheduled.remove(&target_clone);
                    break;
                }
            }
        });
    }

    async fn execute_delivery(
        &self,
        target_agent: &str,
        cap: &Capsule,
        store: Arc<Store>,
    ) -> anyhow::Result<()> {
        let store_c = Arc::clone(&store);
        let target_c = target_agent.to_string();
        let agent = match tokio::task::spawn_blocking(move || store_c.get_agent(&target_c)).await??
        {
            Some(a) => a,
            None => return Ok(()),
        };

        if !supports_native_delivery(&agent.harness) {
            return Ok(());
        }

        // Lazy backfill for pre-v0.2 registrations: conditional UPDATE WHERE session_ref IS NULL AND harness = ?
        // so it can NEVER overwrite an explicit registration or a harness change that raced with discovery!
        let agent = if agent.session_ref.is_none() {
            // Daemon-side discovery MUST NOT trust inherited OPENCLAW_SESSION_KEY env (allow_env=false) (P0-1)
            let detected =
                detect_session_ref_async(&agent.harness, &agent.name, agent.cwd.as_deref(), false)
                    .await;
            if let Some(sref) = detected {
                let store_u = Arc::clone(&store);
                let name_u = agent.name.clone();
                let harness_u = agent.harness.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    store_u.update_agent_session_ref_if_null(&name_u, &harness_u, &sref)
                })
                .await;
            }
            // Re-read authoritative agent binding from SQLite right before dispatch
            let store_r = Arc::clone(&store);
            let target_r = target_agent.to_string();
            match tokio::task::spawn_blocking(move || store_r.get_agent(&target_r)).await?? {
                Some(a) if supports_native_delivery(&a.harness) => a,
                _ => return Ok(()),
            }
        } else {
            agent
        };

        let gravity = normalize_harness(&agent.harness) == "antigravity";
        if gravity {
            let Some(id) = agent.session_ref.as_deref().filter(|id| conversation_uuid(id)) else {
                return Ok(());
            };
            let home = home_dir().ok_or_else(|| anyhow::anyhow!("no home directory"))?;
            let db = format!("conversations/{id}.db");
            let app = home.join(".gemini/antigravity").join(&db).try_exists()?;
            let cli = home.join(".gemini/antigravity-cli").join(&db).try_exists()?;
            anyhow::ensure!(app != cli, "unknown or ambiguous Antigravity conversation");
            if app {
                return crate::antigravity::notify(id, &agent.name).await;
            }
        }
        let prompt = if normalize_harness(&agent.harness) == "openclaw" {
            format!("AirTube · @{} → @{} · Check your AirTube inbox and reply if needed.", cap.from, agent.name)
        } else if gravity {
            format!("[AirTube] New mail for @{0}. Call airtube_inbox(as_agent='{0}'), then reply if needed via airtube_send(as_agent='{0}', to=<sender>, reply_to=<capsule id>).", agent.name)
        } else {
            build_delivery_prompt(&agent.name, cap)
        };
        let Some((bin, args, cwd)) = build_delivery_command(&agent, &prompt) else {
            return Ok(());
        };

        let mut cmd = tokio::process::Command::new(&bin);
        apply_minimal_env(&mut cmd);
        if gravity {
            cmd.env("AIRTUBE_AGENT", &agent.name)
                .env("ANTIGRAVITY_CONVERSATION_ID", agent.session_ref.as_deref().unwrap_or_default());
        }
        cmd.args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }

        let mut child = cmd.spawn()?;
        let mut stderr = child.stderr.take();

        let wait_res = tokio::time::timeout(Duration::from_secs(DELIVERY_TIMEOUT_SECS), async {
            let err_buf = if let Some(ref mut se) = stderr {
                read_bounded_and_drain(se, MAX_DELIVERY_STDERR_BYTES).await
            } else {
                Vec::new()
            };
            let status = child.wait().await?;
            Ok::<(std::process::ExitStatus, Vec<u8>), std::io::Error>((status, err_buf))
        })
        .await;

        match wait_res {
            Ok(Ok((status, err_buf))) if !status.success() => {
                let err_str = String::from_utf8_lossy(&err_buf);
                let snippet: String = err_str.trim().chars().take(240).collect();
                anyhow::bail!("{} exited with {}: {}", bin.display(), status, snippet);
            }
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => {
                let _ = child.kill().await;
                anyhow::bail!("{} timed out after {DELIVERY_TIMEOUT_SECS}s", bin.display())
            }
        }
    }
}
