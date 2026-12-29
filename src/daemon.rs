use crate::blobs::BlobStore;
use crate::delivery::NativeDeliveryManager;
use crate::paths::{AirTubePaths, effective_uid, path_is_within_strict};
use crate::protocol::{
    Capsule, DaemonStats, MAX_CAPSULE_BYTES, MAX_FRAME_BYTES, MAX_JSON_DEPTH, MAX_RESPONSE_BYTES,
    Part, Request, Response, validate_agent_name, validate_channel_name, validate_json_depth,
    validate_target,
};
use crate::store::Store;
use crate::wake::{load_wake_config, spawn_wake_hook};
use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{RwLock, Semaphore, broadcast};
use ulid::Ulid;

const MAX_CONNECTIONS: usize = 256;
const MAX_CONCURRENT_WAKE_HOOKS: usize = 4;

#[derive(Debug, Clone)]
struct WaiterFilter {
    agent: Option<String>,
    channel: Option<String>,
    reply_to: Option<String>,
    since_seq: Option<i64>,
}

struct DaemonState {
    registration_gate: tokio::sync::Mutex<()>,
    paths: AirTubePaths,
    store: Arc<Store>,
    blobs: Arc<BlobStore>,
    /// Wake-up signal carrying only committed seq numbers (zero payload retention in RAM)
    wake_tx: broadcast::Sender<i64>,
    connected: RwLock<HashMap<String, usize>>,
    waiters: RwLock<HashMap<u64, WaiterFilter>>,
    next_waiter_id: AtomicU64,
    last_wake: RwLock<HashMap<String, Instant>>,
    wake_sem: Arc<Semaphore>,
    delivery: Arc<NativeDeliveryManager>,
}

impl DaemonState {
    // Caller holds registration_gate through the subsequent store write. Disconnects
    // can only reduce the number of other owners while we inspect the current row.
    async fn reserve_identity(
        &self, name: &str, mine: bool, harness: &str, session: Option<&str>, force: bool,
    ) -> anyhow::Result<Option<bool>> {
        let owners = self.connected.read().await.get(name).copied().unwrap_or(0);
        if owners > 0 {
            let store = Arc::clone(&self.store);
            let key = name.to_owned();
            let previous = tokio::task::spawn_blocking(move || store.get_agent(&key)).await??;
            let gravity = crate::delivery::normalize_harness(harness) == "antigravity";
            let was_gravity = previous.as_ref().is_some_and(|a|
                crate::delivery::normalize_harness(&a.harness) == "antigravity");
            if gravity || was_gravity {
                // One physical MCP connection may represent multiple conversations.
                // Only an unbound, exclusively owned name can acquire its first UUID.
                if mine && owners == 1 && gravity && was_gravity
                    && previous.as_ref().is_some_and(|a| a.session_ref.is_none()) {
                    return Ok(Some(false));
                }
                // Even force must not leave another live owner on a different conversation.
                if !gravity || !was_gravity || !session.is_some_and(crate::delivery::conversation_uuid)
                    || previous.as_ref().and_then(|a| a.session_ref.as_deref()) != session {
                    return Ok(None);
                }
            } else if !mine && !force {
                return Ok(None);
            }
        }
        if !mine {
            *self.connected.write().await.entry(name.to_owned()).or_insert(0) += 1;
        }
        Ok(Some(!mine))
    }

    async fn connected_set(&self) -> HashSet<String> {
        self.connected
            .read()
            .await
            .iter()
            .filter_map(|(k, &v)| if v > 0 { Some(k.clone()) } else { None })
            .collect()
    }

    async fn dec_connected(&self, agent: &str) {
        let mut map = self.connected.write().await;
        if let Some(v) = map.get_mut(agent) {
            if *v > 1 {
                *v -= 1;
            } else {
                map.remove(agent);
            }
        }
    }

    async fn add_waiter(&self, filter: WaiterFilter) -> u64 {
        let id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        self.waiters.write().await.insert(id, filter);
        id
    }

    async fn remove_waiter(&self, id: u64) {
        self.waiters.write().await.remove(&id);
    }

    /// Suppress wake hook ONLY if an active waiter belongs to target_agent and matches cap
    async fn has_matching_waiter_for(&self, target_agent: &str, cap: &Capsule) -> bool {
        let map = self.waiters.read().await;
        map.values().any(|f| {
            let Some(ref ag) = f.agent else {
                return false;
            };
            let Ok(norm_ag) = validate_agent_name(ag) else {
                return false;
            };
            if norm_ag != target_agent {
                return false;
            }
            matches_filter(
                cap,
                f.agent.as_deref(),
                f.channel.as_deref(),
                f.reply_to.as_deref(),
                f.since_seq,
            )
        })
    }

    async fn maybe_trigger_wake(&self, cap: &Capsule) {
        if !cap.to.starts_with('@') || cap.to == "@*" {
            return;
        }
        let Ok(target_agent) = validate_agent_name(&cap.to) else {
            return;
        };
        if target_agent == cap.from {
            return;
        }
        if self.has_matching_waiter_for(&target_agent, cap).await {
            return;
        }
        // Priority 1: explicit trusted wake hook if configured in wake.json (fail closed if unreadable/malformed)
        match load_wake_config(&self.paths.wake_config_path) {
            Ok(cfg) => {
                if let Some(hook) = cfg.hooks.get(&target_agent).cloned() {
                    {
                        let mut wakes = self.last_wake.write().await;
                        let now = Instant::now();
                        if let Some(prev) = wakes.get(&target_agent)
                            && now.duration_since(*prev) < Duration::from_secs(2)
                        {
                            return;
                        }
                        wakes.insert(target_agent.clone(), now);
                    }
                    spawn_wake_hook(hook, cap, &self.paths, Arc::clone(&self.wake_sem));
                    return;
                }
            }
            Err(e) => {
                eprintln!(
                    "[airtube wake] refusing fallback because {} failed to load: {e}",
                    self.paths.wake_config_path.display()
                );
                return;
            }
        }

        // Priority 2: built-in native delivery driver for the target agent's harness
        self.delivery
            .maybe_deliver(&target_agent, cap, Arc::clone(&self.store))
            .await;
    }
}

fn acquire_instance_lock(lock_path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)
        .with_context(|| format!("failed to open lock file {}", lock_path.display()))?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        bail!("another airtube daemon holds lock {}", lock_path.display());
    }
    Ok(file)
}

pub async fn run_daemon(paths: AirTubePaths) -> Result<()> {
    paths.ensure_dirs()?;
    let paths = paths.canonicalized()?;
    let _lock_file = acquire_instance_lock(&paths.lock_path)?;

    if let Ok(meta) = std::fs::symlink_metadata(&paths.socket_path) {
        let uid = effective_uid();
        if !meta.file_type().is_socket() {
            bail!(
                "refusing to remove non-socket path at {}",
                paths.socket_path.display()
            );
        }
        if meta.uid() != uid {
            bail!(
                "refusing to remove socket owned by uid {} at {}",
                meta.uid(),
                paths.socket_path.display()
            );
        }
        match UnixStream::connect(&paths.socket_path).await {
            Ok(_) => {
                bail!(
                    "airtube daemon is already running on {}",
                    paths.socket_path.display()
                );
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                ) =>
            {
                std::fs::remove_file(&paths.socket_path).with_context(|| {
                    format!(
                        "failed to remove stale socket {}",
                        paths.socket_path.display()
                    )
                })?;
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!(
                        "cannot probe existing socket {}",
                        paths.socket_path.display()
                    )
                });
            }
        }
    }

    let store = Arc::new(Store::open(&paths.db_path, paths.blobs_dir.clone())?);
    let blobs = Arc::new(BlobStore::new(paths.blobs_dir.clone()));
    let (wake_tx, _) = broadcast::channel::<i64>(1024);

    let listener = UnixListener::bind(&paths.socket_path)
        .with_context(|| format!("failed to bind {}", paths.socket_path.display()))?;

    std::fs::set_permissions(&paths.socket_path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to chmod 0600 {}", paths.socket_path.display()))?;

    let state = Arc::new(DaemonState {
        paths: paths.clone(),
        store,
        blobs,
        wake_tx,
        registration_gate: tokio::sync::Mutex::new(()),
        connected: RwLock::new(HashMap::new()),
        waiters: RwLock::new(HashMap::new()),
        next_waiter_id: AtomicU64::new(1),
        last_wake: RwLock::new(HashMap::new()),
        wake_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_WAKE_HOOKS)),
        delivery: Arc::new(NativeDeliveryManager::new()),
    });

    let conn_sem = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let expected_uid = effective_uid();

    eprintln!(
        "airtube daemon listening on {} (data: {})",
        paths.socket_path.display(),
        paths.data_dir.display()
    );

    let sock_for_cleanup = paths.socket_path.clone();

    loop {
        tokio::select! {
            accept = listener.accept() => {
                match accept {
                    Ok((stream, _)) => {
                        match stream.peer_cred() {
                            Ok(cred) if cred.uid() == expected_uid => {}
                            Ok(cred) => {
                                eprintln!("rejected connection from unauthorized uid {}", cred.uid());
                                continue;
                            }
                            Err(e) => {
                                eprintln!("rejected connection with unreadable peer_cred: {e}");
                                continue;
                            }
                        }

                        let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                            eprintln!("connection limit ({MAX_CONNECTIONS}) reached; dropping client");
                            continue;
                        };
                        let st = Arc::clone(&state);
                        tokio::spawn(async move {
                            let _permit = permit;
                            handle_connection(stream, st).await;
                        });
                    }
                    Err(e) => {
                        eprintln!("accept error: {e}");
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                let _ = std::fs::remove_file(&sock_for_cleanup);
                break;
            }
        }
    }

    Ok(())
}

async fn write_resp<W: AsyncWriteExt + Unpin>(writer: &mut W, resp: &Response) -> Result<()> {
    let mut line = serde_json::to_string(resp)?;
    line.push('\n');
    if line.len() > MAX_FRAME_BYTES {
        // Send a compact recoverable error instead of tearing down the shared connection (P1-3)
        let fallback = Response::Error {
            message: format!(
                "response exceeds wire frame limit ({} > {MAX_FRAME_BYTES} bytes)",
                line.len()
            ),
        };
        line = serde_json::to_string(&fallback)?;
        line.push('\n');
    }
    writer.write_all(line.as_bytes()).await?;
    writer.flush().await?;
    Ok(())
}

pub async fn read_line_limited<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len() + pos + 1 > max_bytes {
                bail!("frame exceeds maximum size of {max_bytes} bytes");
            }
            buf.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            break;
        } else {
            if buf.len() + available.len() > max_bytes {
                bail!("frame exceeds maximum size of {max_bytes} bytes");
            }
            buf.extend_from_slice(available);
            let len = available.len();
            reader.consume(len);
        }
    }
    let s = String::from_utf8(buf).context("frame is not valid UTF-8")?;
    Ok(Some(s))
}

fn matches_filter(
    cap: &Capsule,
    agent: Option<&str>,
    channel: Option<&str>,
    reply_to: Option<&str>,
    since_seq: Option<i64>,
) -> bool {
    if let Some(seq) = since_seq
        && cap.seq <= seq {
            return false;
        }
    if let Some(rt) = reply_to
        && cap.reply_to.as_deref() != Some(rt) && cap.thread_id.as_deref() != Some(rt) {
            return false;
        }
    if let Some(ch) = channel {
        let Ok(norm) = validate_channel_name(ch) else {
            return false;
        };
        return cap.to == norm;
    }
    if let Some(ag) = agent {
        let Ok(norm) = validate_agent_name(ag) else {
            return false;
        };
        let dm = format!("@{norm}");
        return cap.to == dm || cap.to == "@*";
    }
    true
}

async fn handle_connection(stream: UnixStream, state: Arc<DaemonState>) {
    let mut registered_agents: Vec<String> = Vec::new();
    let _ = handle_connection_inner(stream, &state, &mut registered_agents).await;
    for ag in registered_agents {
        state.dec_connected(&ag).await;
    }
}

async fn handle_connection_inner(
    stream: UnixStream,
    state: &Arc<DaemonState>,
    registered_agents: &mut Vec<String>,
) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    loop {
        let line = match read_line_limited(&mut reader, MAX_FRAME_BYTES).await {
            Ok(Some(l)) => l,
            Ok(None) => break,
            Err(e) => {
                let _ = write_resp(
                    &mut write_half,
                    &Response::Error {
                        message: e.to_string(),
                    },
                )
                .await;
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Request = match serde_json::from_str(trimmed) {
            Ok(r) => r,
            Err(e) => {
                write_resp(
                    &mut write_half,
                    &Response::Error {
                        message: format!("invalid request json: {e}"),
                    },
                )
                .await?;
                continue;
            }
        };

        match req {
            Request::Ping => {
                write_resp(
                    &mut write_half,
                    &Response::Pong {
                        version: env!("CARGO_PKG_VERSION").to_string(),
                    },
                )
                .await?;
            }
            Request::Status => {
                let store = Arc::clone(&state.store);
                let (capsules_count, blobs_count, agents_count, max_seq, db_id) =
                    tokio::task::spawn_blocking(move || -> Result<(i64, i64, i64, i64, String)> {
                        let (c, b, a) = store.counts()?;
                        let ms = store.max_seq()?;
                        let did = store.db_id()?;
                        Ok((c, b, a, ms, did))
                    })
                    .await??;
                let connected_agents = state.connected_set().await.len();
                let stats = DaemonStats {
                    pid: std::process::id(),
                    socket_path: state.paths.socket_path.to_string_lossy().to_string(),
                    data_dir: state.paths.data_dir.to_string_lossy().to_string(),
                    capsules_count,
                    blobs_count,
                    agents_count,
                    connected_agents,
                    max_seq,
                    db_id: Some(db_id),
                };
                write_resp(&mut write_half, &Response::Status { stats }).await?;
            }
            Request::Register {
                name,
                harness,
                status,
                role,
                cwd,
                session_ref,
                capabilities,
                force,
            } => {
                let norm = match validate_agent_name(&name) {
                    Ok(n) => n,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };

                let gate = state.registration_gate.lock().await;
                let Some(newly_reserved) = state.reserve_identity(
                    &norm, registered_agents.contains(&norm), &harness, session_ref.as_deref(), force,
                ).await? else {
                    drop(gate);
                    write_resp(&mut write_half, &Response::Conflict {
                        message: format!("agent '@{norm}' is already online in another session; use a matching conversation or pick another name"),
                    }).await?;
                    continue;
                };

                let store = Arc::clone(&state.store);
                let norm_c = norm.clone();
                let upsert_res = tokio::task::spawn_blocking(move || {
                    store.upsert_agent(
                        &norm_c,
                        &harness,
                        &status,
                        role.as_deref(),
                        cwd.as_deref(),
                        session_ref.as_deref(),
                        capabilities.as_deref(),
                    )
                })
                .await?;

                drop(gate);
                match upsert_res {
                    Ok(mut agent) => {
                        if newly_reserved {
                            registered_agents.push(norm);
                        }
                        agent.connected = true;
                        write_resp(&mut write_half, &Response::Agent { agent }).await?;
                    }
                    Err(e) => {
                        if newly_reserved {
                            state.dec_connected(&norm).await;
                        }
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Rename {
                old_name,
                new_name,
                harness,
                status,
                role,
                cwd,
                session_ref,
                capabilities,
                force,
            } => {
                let norm_old = match validate_agent_name(&old_name) {
                    Ok(n) => n,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };
                let norm_new = match validate_agent_name(&new_name) {
                    Ok(n) => n,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };

                if !registered_agents.contains(&norm_old) {
                    write_resp(
                        &mut write_half,
                        &Response::Error {
                            message: format!(
                                "source agent '@{norm_old}' is not owned by this connection"
                            ),
                        },
                    )
                    .await?;
                    continue;
                }

                // Atomic check-and-reserve for new_name under one write lock
                let gate = state.registration_gate.lock().await;
                let Some(newly_reserved) = state.reserve_identity(
                    &norm_new, registered_agents.contains(&norm_new), &harness, session_ref.as_deref(), force,
                ).await? else {
                    drop(gate);
                    write_resp(&mut write_half, &Response::Conflict {
                        message: format!("agent '@{norm_new}' is already online in another session; use a matching conversation or pick another name"),
                    }).await?;
                    continue;
                };

                let store = Arc::clone(&state.store);
                let new_c = norm_new.clone();
                let upsert_res = tokio::task::spawn_blocking(move || {
                    store.upsert_agent(
                        &new_c,
                        &harness,
                        &status,
                        role.as_deref(),
                        cwd.as_deref(),
                        session_ref.as_deref(),
                        capabilities.as_deref(),
                    )
                })
                .await?;

                drop(gate);
                match upsert_res {
                    Ok(mut agent) => {
                        if newly_reserved {
                            registered_agents.push(norm_new.clone());
                        }
                        if norm_old != norm_new
                            && let Some(pos) = registered_agents.iter().position(|x| x == &norm_old) {
                                registered_agents.remove(pos);
                                state.dec_connected(&norm_old).await;
                            }
                        agent.connected = true;
                        write_resp(&mut write_half, &Response::Agent { agent }).await?;
                    }
                    Err(e) => {
                        if newly_reserved {
                            state.dec_connected(&norm_new).await;
                        }
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Heartbeat { name } => {
                let store = Arc::clone(&state.store);
                let res = tokio::task::spawn_blocking(move || store.touch_heartbeat(&name)).await?;
                match res {
                    Ok(()) => write_resp(&mut write_half, &Response::Ok).await?,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::GetAgent { name } => {
                let norm = match validate_agent_name(&name) {
                    Ok(n) => n,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };
                let store = Arc::clone(&state.store);
                let norm_c = norm.clone();
                let res = tokio::task::spawn_blocking(move || store.get_agent(&norm_c)).await?;
                match res {
                    Ok(Some(mut agent)) => {
                        agent.connected = state.connected_set().await.contains(&norm);
                        write_resp(&mut write_half, &Response::Agent { agent }).await?;
                    }
                    Ok(None) => {
                        write_resp(
                            &mut write_half,
                            &Response::Error {
                                message: format!("agent not found: @{norm}"),
                            },
                        )
                        .await?;
                    }
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Unregister { name } => {
                if let Ok(norm) = validate_agent_name(&name)
                    && let Some(pos) = registered_agents.iter().position(|x| x == &norm) {
                        registered_agents.remove(pos);
                        state.dec_connected(&norm).await;
                    }
                write_resp(&mut write_half, &Response::Ok).await?;
            }
            Request::ListAgents => {
                let connected = state.connected_set().await;
                let store = Arc::clone(&state.store);
                let res =
                    tokio::task::spawn_blocking(move || store.list_agents(&connected)).await?;
                match res {
                    Ok(agents) => write_resp(&mut write_half, &Response::Agents { agents }).await?,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::PutBlobFile { source_path, name } => {
                let blobs = Arc::clone(&state.blobs);
                let store = Arc::clone(&state.store);
                let data_root = state.paths.data_dir.clone();
                let sock_root = state
                    .paths
                    .socket_path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty() && *p != Path::new("/tmp"))
                    .map(Path::to_path_buf);
                let res = tokio::task::spawn_blocking(move || {
                    let src = Path::new(&source_path);
                    if path_is_within_strict(src, &data_root)? {
                        bail!("refusing to ingest protected AirTube internal file: {source_path}");
                    }
                    if let Some(ref sr) = sock_root
                        && path_is_within_strict(src, sr)?
                    {
                        bail!("refusing to ingest protected AirTube runtime file: {source_path}");
                    }
                    blobs
                        .put_file(src, name.as_deref())
                        .and_then(|b| store.upsert_blob(&b))
                })
                .await?;
                match res {
                    Ok(blob) => write_resp(&mut write_half, &Response::Blob { blob }).await?,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::PutBlobBytes {
                base64_data,
                name,
                mime,
            } => {
                if base64_data.len() > MAX_FRAME_BYTES {
                    write_resp(
                        &mut write_half,
                        &Response::Error {
                            message: "base64 payload exceeds frame limit".to_string(),
                        },
                    )
                    .await?;
                    continue;
                }
                let blobs = Arc::clone(&state.blobs);
                let store = Arc::clone(&state.store);
                let res = tokio::task::spawn_blocking(move || {
                    let bytes = BASE64.decode(base64_data.as_bytes())?;
                    let b = blobs.put_bytes(&bytes, &name, mime.as_deref())?;
                    store.upsert_blob(&b)
                })
                .await?;
                match res {
                    Ok(blob) => write_resp(&mut write_half, &Response::Blob { blob }).await?,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::GetBlobInfo { blob_id } => {
                let store = Arc::clone(&state.store);
                let res = tokio::task::spawn_blocking(move || store.get_blob(&blob_id)).await?;
                match res {
                    Ok(Some(blob)) => write_resp(&mut write_half, &Response::Blob { blob }).await?,
                    Ok(None) => {
                        write_resp(
                            &mut write_half,
                            &Response::Error {
                                message: "blob not found".to_string(),
                            },
                        )
                        .await?;
                    }
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Send {
                from,
                to,
                parts,
                reply_to,
                thread_id,
                ttl_sec,
            } => {
                let norm_from = match validate_agent_name(&from) {
                    Ok(v) => v,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };
                let norm_to = match validate_target(&to) {
                    Ok(v) => v,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };
                if parts.is_empty() {
                    write_resp(
                        &mut write_half,
                        &Response::Error {
                            message: "capsule parts cannot be empty".to_string(),
                        },
                    )
                    .await?;
                    continue;
                }
                if let Some(ref rt) = reply_to
                    && (rt.is_empty()
                        || rt.len() > 128
                        || !rt.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
                    {
                        write_resp(
                            &mut write_half,
                            &Response::Error {
                                message: "invalid reply_to identifier".to_string(),
                            },
                        )
                        .await?;
                        continue;
                    }

                let store = Arc::clone(&state.store);
                let insert_res = tokio::task::spawn_blocking(move || -> Result<Capsule> {
                    let mut validated_parts = Vec::with_capacity(parts.len());
                    for part in parts {
                        match part {
                            Part::Blob { blob_id, name, .. } => {
                                let Some(mut persisted) = store.get_blob(&blob_id)? else {
                                    bail!("referenced blob does not exist: {blob_id}");
                                };
                                if !name.trim().is_empty() {
                                    persisted.name = name;
                                }
                                validated_parts.push(Part::from_blob(&persisted));
                            }
                            Part::Data { data, media_type } => {
                                validate_json_depth(&data, MAX_JSON_DEPTH)?;
                                validated_parts.push(Part::Data { data, media_type });
                            }
                            other => validated_parts.push(other),
                        }
                    }

                    let is_valid_id = |s: &str| {
                        !s.is_empty()
                            && s.len() <= 128
                            && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                    };
                    if let Some(ref tid) = thread_id
                        && !is_valid_id(tid) {
                            bail!("invalid thread_id identifier");
                        }
                    // Apply identical grammar validator to BOTH explicit and inherited thread_id (P2-5)
                    let resolved_thread = if thread_id.is_some() {
                        thread_id
                    } else if let Some(ref rt) = reply_to {
                        match store.resolve_thread_id(rt)? {
                            Some(t) if is_valid_id(&t) => Some(t),
                            _ => Some(rt.clone()),
                        }
                    } else {
                        None
                    };

                    let mut cap = Capsule {
                        seq: 0,
                        id: format!("cap_{}", Ulid::new()),
                        from: norm_from,
                        to: norm_to,
                        thread_id: resolved_thread,
                        reply_to,
                        created_at: Utc::now().to_rfc3339(),
                        ttl_sec,
                        parts: validated_parts,
                    };

                    // Ensure accepted capsule can always fit inside wire response budgets
                    let est_len = serde_json::to_string(&cap)?.len();
                    if est_len > MAX_CAPSULE_BYTES {
                        bail!(
                            "capsule exceeds maximum serialized size of {MAX_CAPSULE_BYTES} bytes (use blob attachments for large payloads)"
                        );
                    }

                    store.insert_capsule(&mut cap)?;
                    Ok(cap)
                })
                .await?;

                match insert_res {
                    Ok(cap) => {
                        let _ = state.wake_tx.send(cap.seq);
                        state.maybe_trigger_wake(&cap).await;
                        write_resp(&mut write_half, &Response::Capsule { capsule: cap }).await?;
                    }
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Inbox {
                agent,
                channel,
                unread_only,
                mark_read,
                limit,
                since_id,
                since_seq,
            } => {
                if mark_read {
                    write_resp(
                        &mut write_half,
                        &Response::Error {
                            message: "implicit mark_read on Inbox is disabled; call explicit MarkRead after receiving capsules".to_string(),
                        },
                    )
                    .await?;
                    continue;
                }
                let store = Arc::clone(&state.store);
                let res = tokio::task::spawn_blocking(move || -> Result<(Vec<Capsule>, bool)> {
                    let resolved_seq = store.resolve_since_seq(since_seq, since_id.as_deref())?;
                    store.query_capsules_budgeted(
                        agent.as_deref(),
                        channel.as_deref(),
                        None,
                        unread_only,
                        resolved_seq,
                        limit,
                        MAX_RESPONSE_BYTES,
                    )
                })
                .await?;

                match res {
                    Ok((capsules, has_more)) => {
                        write_resp(&mut write_half, &Response::Capsules { capsules, has_more })
                            .await?;
                    }
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::MarkRead { agent, capsule_ids } => {
                let store = Arc::clone(&state.store);
                let res =
                    tokio::task::spawn_blocking(move || store.mark_read(&agent, &capsule_ids))
                        .await?;
                match res {
                    Ok(()) => write_resp(&mut write_half, &Response::Ok).await?,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::GetCapsule { id } => {
                let store = Arc::clone(&state.store);
                let res = tokio::task::spawn_blocking(move || store.get_capsule(&id)).await?;
                match res {
                    Ok(Some(capsule)) => {
                        write_resp(&mut write_half, &Response::Capsule { capsule }).await?
                    }
                    Ok(None) => {
                        write_resp(
                            &mut write_half,
                            &Response::Error {
                                message: "capsule not found".to_string(),
                            },
                        )
                        .await?;
                    }
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Wait {
                agent,
                channel,
                reply_to,
                since_id,
                since_seq,
                timeout_ms,
            } => {
                // Subscribe to wake-up signal BEFORE querying SQLite
                let mut rx = state.wake_tx.subscribe();

                let store = Arc::clone(&state.store);
                let ag_c = agent.clone();
                let ch_c = channel.clone();
                let rt_c = reply_to.clone();
                let initial = tokio::task::spawn_blocking(move || -> Result<(Option<i64>, Option<Capsule>)> {
                    let seq = store.resolve_since_seq(since_seq, since_id.as_deref())?;
                    let unread_only = seq.is_none() && rt_c.is_none();
                    let (caps, _) = store.query_capsules_budgeted(
                        ag_c.as_deref(),
                        ch_c.as_deref(),
                        rt_c.as_deref(),
                        unread_only,
                        seq,
                        1,
                        MAX_RESPONSE_BYTES,
                    )?;
                    Ok((seq, caps.into_iter().next()))
                })
                .await?;

                let (resolved_seq, existing) = match initial {
                    Ok(v) => v,
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                };

                if let Some(found) = existing {
                    // Do NOT auto-mark read on Wait; caller explicitly acknowledges via MarkRead
                    write_resp(&mut write_half, &Response::Capsule { capsule: found }).await?;
                    continue;
                }

                let waiter_id = state
                    .add_waiter(WaiterFilter {
                        agent: agent.clone(),
                        channel: channel.clone(),
                        reply_to: reply_to.clone(),
                        since_seq: resolved_seq,
                    })
                    .await;

                let deadline = tokio::time::sleep(Duration::from_millis(timeout_ms.clamp(1, 300_000)));
                tokio::pin!(deadline);
                let mut eof_probe = [0u8; 1];
                let mut peer_closed = false;
                let mut pipelined_err = false;
                let unread_only = resolved_seq.is_none() && reply_to.is_none();

                let result: Result<Option<Capsule>> = loop {
                    tokio::select! {
                        _ = &mut deadline => break Ok(None),
                        read_res = reader.read(&mut eof_probe) => {
                            match read_res {
                                Ok(0) | Err(_) => {
                                    peer_closed = true;
                                    break Ok(None);
                                }
                                Ok(_) => {
                                    pipelined_err = true;
                                    break Ok(None);
                                }
                            }
                        }
                        evt = rx.recv() => {
                            match evt {
                                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {
                                    // Always query SQLite in strict committed seq order
                                    let store = Arc::clone(&state.store);
                                    let ag_c = agent.clone();
                                    let ch_c = channel.clone();
                                    let rt_c = reply_to.clone();
                                    let q_res = tokio::task::spawn_blocking(move || {
                                        store.query_capsules_budgeted(
                                            ag_c.as_deref(),
                                            ch_c.as_deref(),
                                            rt_c.as_deref(),
                                            unread_only,
                                            resolved_seq,
                                            1,
                                            MAX_RESPONSE_BYTES,
                                        )
                                    })
                                    .await?;
                                    match q_res {
                                        Ok((mut caps, _)) => {
                                            if let Some(cap) = caps.drain(..).next() {
                                                break Ok(Some(cap));
                                            }
                                        }
                                        Err(e) => break Err(e),
                                    }
                                }
                                Err(broadcast::error::RecvError::Closed) => break Ok(None),
                            }
                        }
                    }
                };

                state.remove_waiter(waiter_id).await;

                if peer_closed {
                    break;
                }
                if pipelined_err {
                    write_resp(
                        &mut write_half,
                        &Response::Error {
                            message: "pipelined input is not supported while waiting".to_string(),
                        },
                    )
                    .await?;
                    break;
                }

                match result {
                    Ok(Some(capsule)) => {
                        write_resp(&mut write_half, &Response::Capsule { capsule }).await?;
                    }
                    Ok(None) => {
                        write_resp(&mut write_half, &Response::Timeout).await?;
                    }
                    Err(e) => {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                    }
                }
            }
            Request::Subscribe {
                agent,
                channel,
                since_seq,
            } => {
                // Validate filters BEFORE acknowledging subscription
                if let Some(ref ag) = agent
                    && let Err(e) = validate_agent_name(ag) {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }
                if let Some(ref ch) = channel
                    && let Err(e) = validate_channel_name(ch) {
                        write_resp(&mut write_half, &Response::Error { message: e.to_string() }).await?;
                        continue;
                    }

                let mut rx = state.wake_tx.subscribe();
                let mut cursor_seq = match since_seq {
                    Some(s) => s,
                    None => {
                        let store = Arc::clone(&state.store);
                        tokio::task::spawn_blocking(move || store.max_seq()).await??
                    }
                };
                write_resp(&mut write_half, &Response::Ok).await?;

                let drain_committed = |store: Arc<Store>,
                                       ag: Option<String>,
                                       ch: Option<String>,
                                       from_seq: i64| async move {
                    tokio::task::spawn_blocking(move || {
                        store
                            .query_capsules_budgeted(
                                ag.as_deref(),
                                ch.as_deref(),
                                None,
                                false,
                                Some(from_seq),
                                100,
                                MAX_RESPONSE_BYTES,
                            )
                            .map(|(caps, _)| caps)
                    })
                    .await?
                };

                // Initial multi-page catch-up if since_seq was supplied
                if since_seq.is_some() {
                    loop {
                        let batch = drain_committed(
                            Arc::clone(&state.store),
                            agent.clone(),
                            channel.clone(),
                            cursor_seq,
                        )
                        .await?;
                        if batch.is_empty() {
                            break;
                        }
                        for cap in batch {
                            let seq = cap.seq;
                            if write_resp(&mut write_half, &Response::Event { capsule: cap })
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                            cursor_seq = seq;
                        }
                    }
                }

                let mut eof_probe = [0u8; 1];
                loop {
                    tokio::select! {
                        read_res = reader.read(&mut eof_probe) => {
                            if matches!(read_res, Ok(0) | Err(_)) {
                                break;
                            }
                            let _ = write_resp(
                                &mut write_half,
                                &Response::Error {
                                    message: "pipelined input is not supported during subscribe".to_string(),
                                },
                            )
                            .await;
                            break;
                        }
                        evt = rx.recv() => {
                            match evt {
                                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {
                                    loop {
                                        let batch = match drain_committed(
                                            Arc::clone(&state.store),
                                            agent.clone(),
                                            channel.clone(),
                                            cursor_seq,
                                        )
                                        .await
                                        {
                                            Ok(b) => b,
                                            Err(e) => {
                                                let _ = write_resp(
                                                    &mut write_half,
                                                    &Response::Error { message: e.to_string() },
                                                )
                                                .await;
                                                return Ok(());
                                            }
                                        };
                                        if batch.is_empty() {
                                            break;
                                        }
                                        for cap in batch {
                                            let seq = cap.seq;
                                            if write_resp(&mut write_half, &Response::Event { capsule: cap })
                                                .await
                                                .is_err()
                                            {
                                                return Ok(());
                                            }
                                            cursor_seq = seq;
                                        }
                                    }
                                }
                                Err(broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
                break;
            }
        }
    }

    Ok(())
}
