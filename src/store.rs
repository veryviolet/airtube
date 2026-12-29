use crate::blobs::BlobStore;
use crate::protocol::{
    AgentInfo, BlobMeta, Capsule, MAX_CAPSULE_BYTES, MAX_JSON_DEPTH, Part, validate_agent_name,
    validate_channel_name, validate_json_depth, validate_session_ref,
};
use anyhow::{Context, Result, bail};
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const CURRENT_SCHEMA_VERSION: i64 = 3;

pub struct Store {
    conn: Mutex<Connection>,
    blobs_dir: PathBuf,
    spill_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

fn table_has_column(conn: &Connection, table: &str, col: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols = stmt.query_map([], |r| r.get::<_, String>(1))?;
    for c in cols {
        if c? == col {
            return Ok(true);
        }
    }
    Ok(false)
}

fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    let exists: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
        params![table],
        |r| r.get(0),
    )?;
    Ok(exists > 0)
}

impl Store {
    pub fn open(path: &Path, blobs_dir: PathBuf) -> Result<Self> {
        let mut conn = Connection::open(path)
            .with_context(|| format!("failed to open sqlite db at {}", path.display()))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            ",
        )?;

        let user_ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if user_ver > CURRENT_SCHEMA_VERSION {
            bail!(
                "database schema version {user_ver} is newer than supported version {CURRENT_SCHEMA_VERSION}"
            );
        }

        let tx = conn.transaction()?;
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS blobs (
                blob_id TEXT PRIMARY KEY,
                sha256 TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                mime TEXT NOT NULL,
                size INTEGER NOT NULL,
                path TEXT NOT NULL,
                width INTEGER,
                height INTEGER,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS reads (
                agent TEXT NOT NULL,
                capsule_id TEXT NOT NULL,
                read_at TEXT NOT NULL,
                PRIMARY KEY (agent, capsule_id)
            );

            CREATE TABLE IF NOT EXISTS agents (
                name TEXT PRIMARY KEY,
                harness TEXT NOT NULL,
                status TEXT NOT NULL,
                role TEXT,
                cwd TEXT,
                session_ref TEXT,
                capabilities_json TEXT NOT NULL,
                last_seen TEXT NOT NULL
            );
            ",
        )?;

        if !table_has_column(&tx, "agents", "role")? {
            tx.execute("ALTER TABLE agents ADD COLUMN role TEXT", [])?;
        }
        if !table_has_column(&tx, "agents", "session_ref")? {
            tx.execute("ALTER TABLE agents ADD COLUMN session_ref TEXT", [])?;
        }

        if table_exists(&tx, "capsules")? {
            if !table_has_column(&tx, "capsules", "seq")? {
                tx.execute_batch(
                    "
                    CREATE TABLE capsules_v2 (
                        seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        id TEXT NOT NULL UNIQUE,
                        from_agent TEXT NOT NULL,
                        to_target TEXT NOT NULL,
                        thread_id TEXT,
                        reply_to TEXT,
                        created_at TEXT NOT NULL,
                        ttl_sec INTEGER,
                        parts_json TEXT NOT NULL
                    );
                    INSERT INTO capsules_v2 (id, from_agent, to_target, thread_id, reply_to, created_at, ttl_sec, parts_json)
                    SELECT id, from_agent, to_target, thread_id, reply_to, created_at, ttl_sec, parts_json
                    FROM capsules
                    ORDER BY created_at ASC, id ASC;
                    DROP TABLE capsules;
                    ALTER TABLE capsules_v2 RENAME TO capsules;
                    ",
                )?;
            }
        } else {
            tx.execute_batch(
                "
                CREATE TABLE capsules (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    id TEXT NOT NULL UNIQUE,
                    from_agent TEXT NOT NULL,
                    to_target TEXT NOT NULL,
                    thread_id TEXT,
                    reply_to TEXT,
                    created_at TEXT NOT NULL,
                    ttl_sec INTEGER,
                    parts_json TEXT NOT NULL
                );
                ",
            )?;
        }

        tx.execute_batch(
            "
            CREATE INDEX IF NOT EXISTS idx_capsules_to_seq ON capsules(to_target, seq);
            CREATE INDEX IF NOT EXISTS idx_capsules_reply_seq ON capsules(reply_to, seq);
            CREATE INDEX IF NOT EXISTS idx_capsules_thread_seq ON capsules(thread_id, seq);
            PRAGMA user_version = 3;
            ",
        )?;
        let existing_db_id: Option<String> = tx
            .query_row("SELECT value FROM meta WHERE key = 'db_id'", [], |r| r.get(0))
            .optional()?;
        if existing_db_id.is_none() {
            let new_id = ulid::Ulid::new().to_string();
            tx.execute(
                "INSERT INTO meta (key, value) VALUES ('db_id', ?1)",
                params![new_id],
            )?;
        }
        tx.commit()?;

        for suffix in ["", "-wal", "-shm"] {
            let p = Path::new(&format!("{}{suffix}", path.display())).to_path_buf();
            if p.exists() {
                fs::set_permissions(&p, fs::Permissions::from_mode(0o600))
                    .with_context(|| format!("failed to chmod 0600 {}", p.display()))?;
            }
        }

        Ok(Self {
            conn: Mutex::new(conn),
            blobs_dir,
            spill_locks: Mutex::new(HashMap::new()),
        })
    }

    /// Truncates s to at most max_bytes on a valid UTF-8 char boundary (P2-3).
    fn bound_str(s: String, max_bytes: usize) -> String {
        if s.len() <= max_bytes {
            return s;
        }
        let mut end = max_bytes;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        s[..end].to_string()
    }

    fn normalize_agent_info(mut info: AgentInfo) -> AgentInfo {
        info.harness = Self::bound_str(info.harness, 64);
        info.status = Self::bound_str(info.status, 32);
        info.role = info.role.map(|r| Self::bound_str(r, 256));
        info.cwd = info.cwd.map(|c| Self::bound_str(c, 4096));
        info.session_ref = info.session_ref.map(|s| Self::bound_str(s, 256));
        info.capabilities = info
            .capabilities
            .into_iter()
            .take(32)
            .map(|c| Self::bound_str(c, 64))
            .collect();
        info
    }

    fn canonical_blob_path(&self, sha256: &str) -> Result<String> {
        let hex = sha256.strip_prefix("sha256:").unwrap_or(sha256);
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            bail!("invalid stored sha256 digest: {sha256:?}");
        }
        let lower = hex.to_lowercase();
        Ok(self
            .blobs_dir
            .join("sha256")
            .join(&lower[0..2])
            .join(&lower[2..4])
            .join(&lower)
            .to_string_lossy()
            .to_string())
    }

    /// Fast pure-memory hydration without touching disk or holding SQLite locks for I/O.
    /// Returns Ok(Some(parts)) if normal, or Ok(None) if this historical capsule needs a one-time CAS spill.
    fn try_hydrate_parts_inline(&self, parts_json: &str) -> Result<Option<Vec<Part>>> {
        if parts_json.len() > MAX_CAPSULE_BYTES {
            return Ok(None);
        }
        let mut parts: Vec<Part> = serde_json::from_str(parts_json)?;
        for part in &mut parts {
            match part {
                Part::Blob {
                    blob_id,
                    name,
                    mime,
                    path,
                    ..
                } => {
                    *name = Self::bound_str(std::mem::take(name), 256);
                    *mime = Self::bound_str(std::mem::take(mime), 128);
                    match self.canonical_blob_path(blob_id) {
                        Ok(canon) => *path = canon,
                        Err(_) => *path = String::new(),
                    }
                }
                Part::Data { data, .. } => {
                    if validate_json_depth(data, MAX_JSON_DEPTH).is_err() {
                        return Ok(None);
                    }
                }
                Part::Text { .. } => {}
            }
        }
        Ok(Some(parts))
    }

    /// Coordinates per-capsule conversion outside the global SQLite mutex, rechecks persisted
    /// state after acquiring the per-capsule lock, and commits blob+capsule update transactionally (P2-4).
    fn spill_historical_capsule_once(&self, cap_id: &str, parts_json: &str) -> Result<Vec<Part>> {
        let cap_lock = {
            let mut locks = self.spill_locks.lock().unwrap();
            Arc::clone(
                locks
                    .entry(cap_id.to_string())
                    .or_insert_with(|| Arc::new(Mutex::new(()))),
            )
        };
        let _guard = cap_lock.lock().unwrap();

        // Recheck persisted parts_json in case a concurrent reader already converted it
        let current_json: Option<String> = {
            let conn = self.conn.lock().unwrap();
            conn.query_row(
                "SELECT parts_json FROM capsules WHERE id = ?1",
                params![cap_id],
                |r| r.get(0),
            )
            .optional()?
        };
        let source_json = current_json.as_deref().unwrap_or(parts_json);
        if let Some(already_compact) = self.try_hydrate_parts_inline(source_json)? {
            return Ok(already_compact);
        }

        // Perform CAS disk I/O OUTSIDE the global SQLite mutex
        let bs = BlobStore::new(self.blobs_dir.clone());
        let blob = bs.put_bytes(
            source_json.as_bytes(),
            &format!("{cap_id}-parts.json"),
            Some("application/json"),
        )?;
        let new_parts = vec![
            Part::Text {
                text: format!(
                    "Historical oversized/deeply-nested capsule spilled losslessly to CAS blob ({} bytes)",
                    source_json.len()
                ),
            },
            Part::from_blob(&blob),
        ];
        let new_parts_json = serde_json::to_string(&new_parts)?;

        // Commit blob metadata and capsule update together in one transaction
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO blobs (blob_id, sha256, name, mime, size, path, width, height, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(blob_id) DO NOTHING",
            params![
                blob.blob_id,
                blob.sha256,
                blob.name,
                blob.mime,
                blob.size as i64,
                blob.path,
                blob.width.map(|v| v as i64),
                blob.height.map(|v| v as i64),
                blob.created_at,
            ],
        )?;
        tx.execute(
            "UPDATE capsules SET parts_json = ?1 WHERE id = ?2",
            params![new_parts_json, cap_id],
        )?;
        tx.commit()?;
        drop(conn);

        // Best-effort cleanup of lock map entry when no other waiter holds it
        let mut locks = self.spill_locks.lock().unwrap();
        if Arc::strong_count(&cap_lock) <= 2 {
            locks.remove(cap_id);
        }
        Ok(new_parts)
    }

    /// Metadata-only thread resolution without hydrating parent capsule parts (P1-2).
    pub fn resolve_thread_id(&self, reply_to: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let tid: Option<String> = conn
            .query_row(
                "SELECT COALESCE(thread_id, id) FROM capsules WHERE id = ?1",
                params![reply_to],
                |r| r.get(0),
            )
            .optional()?;
        Ok(tid)
    }

    pub fn db_id(&self) -> Result<String> {
        let conn = self.conn.lock().unwrap();
        let id: String = conn.query_row(
            "SELECT value FROM meta WHERE key = 'db_id'",
            [],
            |r| r.get(0),
        )?;
        Ok(id)
    }

    pub fn max_seq(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let seq: i64 =
            conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM capsules", [], |r| r.get(0))?;
        Ok(seq)
    }

    pub fn upsert_blob(&self, blob: &BlobMeta) -> Result<BlobMeta> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO blobs (blob_id, sha256, name, mime, size, path, width, height, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(blob_id) DO NOTHING",
            params![
                blob.blob_id,
                blob.sha256,
                blob.name,
                blob.mime,
                blob.size as i64,
                blob.path,
                blob.width.map(|v| v as i64),
                blob.height.map(|v| v as i64),
                blob.created_at,
            ],
        )?;
        let mut persisted = conn.query_row(
            "SELECT blob_id, sha256, name, mime, size, path, width, height, created_at
             FROM blobs WHERE blob_id = ?1",
            params![blob.blob_id],
            |row| {
                Ok(BlobMeta {
                    blob_id: row.get(0)?,
                    sha256: row.get(1)?,
                    name: Self::bound_str(row.get(2)?, 256),
                    mime: Self::bound_str(row.get(3)?, 128),
                    size: row.get::<_, i64>(4)? as u64,
                    path: row.get(5)?,
                    width: row.get::<_, Option<i64>>(6)?.map(|v| v as u32),
                    height: row.get::<_, Option<i64>>(7)?.map(|v| v as u32),
                    created_at: row.get(8)?,
                })
            },
        )?;
        persisted.path = self.canonical_blob_path(&persisted.sha256)?;
        Ok(persisted)
    }

    pub fn get_blob(&self, blob_id: &str) -> Result<Option<BlobMeta>> {
        let raw = blob_id.trim();
        let hex = raw.strip_prefix("sha256:").unwrap_or(raw).to_lowercase();
        if hex.len() < 8 || hex.len() > 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            bail!("invalid blob_id {blob_id:?}: expected sha256 hex digest (8..64 hex chars)");
        }
        let conn = self.conn.lock().unwrap();
        if hex.len() == 64 {
            let mut stmt = conn.prepare(
                "SELECT blob_id, sha256, name, mime, size, path, width, height, created_at
                 FROM blobs WHERE sha256 = ?1",
            )?;
            let res = stmt
                .query_row(params![hex], |row| {
                    Ok(BlobMeta {
                        blob_id: row.get(0)?,
                        sha256: row.get(1)?,
                        name: Self::bound_str(row.get(2)?, 256),
                        mime: Self::bound_str(row.get(3)?, 128),
                        size: row.get::<_, i64>(4)? as u64,
                        path: row.get(5)?,
                        width: row.get::<_, Option<i64>>(6)?.map(|v| v as u32),
                        height: row.get::<_, Option<i64>>(7)?.map(|v| v as u32),
                        created_at: row.get(8)?,
                    })
                })
                .optional()?
                .map(|mut b| -> Result<BlobMeta> {
                    b.path = self.canonical_blob_path(&b.sha256)?;
                    Ok(b)
                })
                .transpose()?;
            return Ok(res);
        }

        let glob_pat = format!("{hex}*");
        let mut stmt = conn.prepare(
            "SELECT blob_id, sha256, name, mime, size, path, width, height, created_at
             FROM blobs WHERE sha256 GLOB ?1 LIMIT 2",
        )?;
        let rows = stmt.query_map(params![glob_pat], |row| {
            Ok(BlobMeta {
                blob_id: row.get(0)?,
                sha256: row.get(1)?,
                name: Self::bound_str(row.get(2)?, 256),
                mime: Self::bound_str(row.get(3)?, 128),
                size: row.get::<_, i64>(4)? as u64,
                path: row.get(5)?,
                width: row.get::<_, Option<i64>>(6)?.map(|v| v as u32),
                height: row.get::<_, Option<i64>>(7)?.map(|v| v as u32),
                created_at: row.get(8)?,
            })
        })?;
        let mut matches = Vec::new();
        for r in rows {
            matches.push(r?);
        }
        match matches.len() {
            0 => Ok(None),
            1 => {
                let mut b = matches.remove(0);
                b.path = self.canonical_blob_path(&b.sha256)?;
                Ok(Some(b))
            }
            _ => bail!("ambiguous blob_id prefix: {blob_id:?}"),
        }
    }

    pub fn insert_capsule(&self, cap: &mut Capsule) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let parts_json = serde_json::to_string(&cap.parts)?;
        conn.execute(
            "INSERT INTO capsules (id, from_agent, to_target, thread_id, reply_to, created_at, ttl_sec, parts_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                cap.id,
                cap.from,
                cap.to,
                cap.thread_id,
                cap.reply_to,
                cap.created_at,
                cap.ttl_sec,
                parts_json,
            ],
        )?;
        cap.seq = conn.last_insert_rowid();
        Ok(())
    }

    pub fn get_capsule(&self, id: &str) -> Result<Option<Capsule>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT seq, id, from_agent, to_target, thread_id, reply_to, created_at, ttl_sec, parts_json
             FROM capsules WHERE id = ?1",
        )?;
        let row = stmt
            .query_row(params![id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, Option<i64>>(7)?,
                    r.get::<_, String>(8)?,
                ))
            })
            .optional()?;
        drop(stmt);
        drop(conn);
        match row {
            Some((seq, id, from, to, thread_id, reply_to, created_at, ttl_sec, parts_json)) => {
                let parts = match self.try_hydrate_parts_inline(&parts_json)? {
                    Some(p) => p,
                    None => self.spill_historical_capsule_once(&id, &parts_json)?,
                };
                Ok(Some(Capsule {
                    seq,
                    id: Self::bound_str(id, 128),
                    from: Self::bound_str(from, 64),
                    to: Self::bound_str(to, 65),
                    thread_id: thread_id.map(|s| Self::bound_str(s, 128)),
                    reply_to: reply_to.map(|s| Self::bound_str(s, 128)),
                    created_at: Self::bound_str(created_at, 64),
                    ttl_sec,
                    parts,
                }))
            }
            None => Ok(None),
        }
    }

    pub fn resolve_since_seq(&self, since_seq: Option<i64>, since_id: Option<&str>) -> Result<Option<i64>> {
        if let Some(s) = since_seq {
            return Ok(Some(s));
        }
        if let Some(id) = since_id {
            let conn = self.conn.lock().unwrap();
            let seq: Option<i64> = conn
                .query_row("SELECT seq FROM capsules WHERE id = ?1", params![id], |r| r.get(0))
                .optional()?;
            return match seq {
                Some(s) => Ok(Some(s)),
                None => bail!("unknown since_id capsule: {id}"),
            };
        }
        Ok(None)
    }

    // Forward ascending cursor query that enforces BOTH item limit AND serialized byte budget
    // incrementally during SQLite row iteration (never materializes GiBs in RAM).
    #[allow(clippy::too_many_arguments)]
    pub fn query_capsules_budgeted(
        &self,
        agent: Option<&str>,
        channel: Option<&str>,
        reply_to: Option<&str>,
        unread_only: bool,
        since_seq: Option<i64>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<(Vec<Capsule>, bool)> {
        let conn = self.conn.lock().unwrap();
        let mut sql = String::from(
            "SELECT c.seq, c.id, c.from_agent, c.to_target, c.thread_id, c.reply_to, c.created_at, c.ttl_sec, c.parts_json
             FROM capsules c WHERE 1=1",
        );
        let mut bind_vals: Vec<rusqlite::types::Value> = Vec::new();

        if let Some(ch) = channel {
            let norm = validate_channel_name(ch)?;
            bind_vals.push(rusqlite::types::Value::Text(norm));
            sql.push_str(&format!(" AND c.to_target = ?{}", bind_vals.len()));
        } else if let Some(ag) = agent {
            let norm = validate_agent_name(ag)?;
            let target = format!("@{norm}");
            bind_vals.push(rusqlite::types::Value::Text(target));
            sql.push_str(&format!(
                " AND (c.to_target = ?{} OR c.to_target = '@*')",
                bind_vals.len()
            ));
        }

        if let Some(rt) = reply_to {
            bind_vals.push(rusqlite::types::Value::Text(rt.to_string()));
            let idx = bind_vals.len();
            sql.push_str(&format!(" AND (c.reply_to = ?{idx} OR c.thread_id = ?{idx})"));
        }

        if let Some(seq) = since_seq {
            bind_vals.push(rusqlite::types::Value::Integer(seq));
            sql.push_str(&format!(" AND c.seq > ?{}", bind_vals.len()));
        }

        if unread_only
            && let Some(ag) = agent {
                let norm = validate_agent_name(ag)?;
                bind_vals.push(rusqlite::types::Value::Text(norm));
                sql.push_str(&format!(
                    " AND NOT EXISTS (SELECT 1 FROM reads r WHERE r.agent = ?{} AND r.capsule_id = c.id)",
                    bind_vals.len()
                ));
            }

        let capped = limit.clamp(1, 500);
        // Fetch up to capped + 1 so lookahead works even at limit=500!
        sql.push_str(&format!(" ORDER BY c.seq ASC LIMIT {}", capped + 1));

        let mut stmt = conn.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            bind_vals.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
        let mut rows = stmt.query(params_refs.as_slice())?;

        // Read raw rows under conn lock, then release lock BEFORE any historical CAS disk I/O (P1-2)
        struct RawRow {
            seq: i64,
            id: String,
            from: String,
            to: String,
            thread_id: Option<String>,
            reply_to: Option<String>,
            created_at: String,
            ttl_sec: Option<i64>,
            parts_json: String,
            inline_parts: Option<Vec<Part>>,
        }
        let mut raw_rows = Vec::new();
        let mut has_more = false;
        let mut total_bytes: usize = 128;

        while let Some(r) = rows.next()? {
            if raw_rows.len() >= capped {
                has_more = true;
                break;
            }
            let cap_id: String = r.get(1)?;
            let parts_json: String = r.get(8)?;
            // Charge ACTUAL retained raw bytes (including historical unspilled rows) so
            // multi-gigabyte raw pages can never be materialized in RAM (P1-2)!
            let retained_row_bytes = parts_json.len().saturating_add(256);
            if !raw_rows.is_empty() && total_bytes.saturating_add(retained_row_bytes) > max_bytes {
                has_more = true;
                break;
            }
            let inline_parts = self.try_hydrate_parts_inline(&parts_json)?;
            total_bytes = total_bytes.saturating_add(retained_row_bytes);
            raw_rows.push(RawRow {
                seq: r.get(0)?,
                id: Self::bound_str(cap_id, 128),
                from: Self::bound_str(r.get(2)?, 64),
                to: Self::bound_str(r.get(3)?, 65),
                thread_id: r.get::<_, Option<String>>(4)?.map(|s| Self::bound_str(s, 128)),
                reply_to: r.get::<_, Option<String>>(5)?.map(|s| Self::bound_str(s, 128)),
                created_at: Self::bound_str(r.get(6)?, 64),
                ttl_sec: r.get(7)?,
                parts_json,
                inline_parts,
            });
        }
        drop(rows);
        drop(stmt);
        drop(conn);

        let mut page = Vec::with_capacity(raw_rows.len());
        let mut exact_bytes: usize = 128;
        for rr in raw_rows {
            let parts = match rr.inline_parts {
                Some(p) => p,
                None => self.spill_historical_capsule_once(&rr.id, &rr.parts_json)?,
            };
            let cap = Capsule {
                seq: rr.seq,
                id: rr.id,
                from: rr.from,
                to: rr.to,
                thread_id: rr.thread_id.map(|s| Self::bound_str(s, 128)),
                reply_to: rr.reply_to.map(|s| Self::bound_str(s, 128)),
                created_at: rr.created_at,
                ttl_sec: rr.ttl_sec,
                parts,
            };
            let actual_bytes = serde_json::to_string(&cap)?.len() + 2;
            if !page.is_empty() && exact_bytes.saturating_add(actual_bytes) > max_bytes {
                has_more = true;
                break;
            }
            exact_bytes = exact_bytes.saturating_add(actual_bytes);
            page.push(cap);
        }

        Ok((page, has_more))
    }

    pub fn mark_read(&self, agent: &str, capsule_ids: &[String]) -> Result<()> {
        if capsule_ids.is_empty() {
            return Ok(());
        }
        let norm = validate_agent_name(agent)?;
        let now = Utc::now().to_rfc3339();
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO reads (agent, capsule_id, read_at) VALUES (?1, ?2, ?3)",
            )?;
            for id in capsule_ids {
                stmt.execute(params![norm, id, now])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_agent(
        &self,
        name: &str,
        harness: &str,
        status: &str,
        role: Option<&str>,
        cwd: Option<&str>,
        session_ref: Option<&str>,
        capabilities: Option<&[String]>,
    ) -> Result<AgentInfo> {
        let norm = validate_agent_name(name)?;
        if harness.len() > 64 {
            bail!("harness exceeds 64 bytes");
        }
        if status.len() > 32 {
            bail!("status exceeds 32 bytes");
        }
        if let Some(r) = role
            && r.len() > 256 {
                bail!("role exceeds 256 bytes");
            }
        if let Some(c) = cwd
            && c.len() > 4096 {
                bail!("cwd exceeds 4096 bytes");
            }
        let validated_session_ref = match session_ref {
            Some(sr) => Some(validate_session_ref(sr)?),
            None => None,
        };
        if let Some(caps) = capabilities
            && (caps.len() > 32 || caps.iter().any(|c| c.len() > 64)) {
                bail!("capabilities exceed limits (max 32 items, 64 bytes each)");
            }
        let now = Utc::now().to_rfc3339();
        let caps_json: Option<String> = capabilities
            .map(serde_json::to_string)
            .transpose()?;
        let insert_caps = caps_json.as_deref().unwrap_or("[]");
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO agents (name, harness, status, role, cwd, session_ref, capabilities_json, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(name) DO UPDATE SET
               harness = excluded.harness,
               status = excluded.status,
               role = COALESCE(excluded.role, agents.role),
               cwd = COALESCE(excluded.cwd, agents.cwd),
               session_ref = CASE WHEN lower(trim(excluded.harness)) IN ('antigravity', 'agy') OR excluded.harness != agents.harness OR (excluded.cwd IS NOT NULL AND agents.cwd IS NOT NULL AND excluded.cwd != agents.cwd) THEN excluded.session_ref ELSE COALESCE(excluded.session_ref, agents.session_ref) END,
               capabilities_json = COALESCE(?9, agents.capabilities_json),
               last_seen = excluded.last_seen",
            params![norm, harness, status, role, cwd, validated_session_ref, insert_caps, now, caps_json],
        )?;
        drop(conn);
        Ok(self.get_agent(&norm)?.unwrap())
    }

    pub fn update_agent_session_ref_if_null(
        &self,
        name: &str,
        expected_harness: &str,
        session_ref: &str,
    ) -> Result<bool> {
        let norm = validate_agent_name(name)?;
        let validated = validate_session_ref(session_ref)?;
        let conn = self.conn.lock().unwrap();
        let rows = conn.execute(
            "UPDATE agents SET session_ref = ?1 WHERE name = ?2 AND harness = ?3 AND session_ref IS NULL",
            params![validated, norm, expected_harness],
        )?;
        Ok(rows > 0)
    }

    pub fn touch_heartbeat(&self, name: &str) -> Result<()> {
        let norm = validate_agent_name(name)?;
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE agents SET last_seen = ?1 WHERE name = ?2",
            params![now, norm],
        )?;
        Ok(())
    }

    pub fn get_agent(&self, name: &str) -> Result<Option<AgentInfo>> {
        let norm = validate_agent_name(name)?;
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT name, harness, status, role, cwd, session_ref, capabilities_json, last_seen
             FROM agents WHERE name = ?1",
        )?;
        let res = stmt
            .query_row(params![norm], |r| {
                let caps_json: String = r.get(6)?;
                let capabilities: Vec<String> =
                    serde_json::from_str(&caps_json).unwrap_or_default();
                Ok(Self::normalize_agent_info(AgentInfo {
                    name: r.get(0)?,
                    harness: r.get(1)?,
                    status: r.get(2)?,
                    role: r.get(3)?,
                    cwd: r.get(4)?,
                    session_ref: r.get(5)?,
                    capabilities,
                    last_seen: r.get(7)?,
                    connected: false,
                }))
            })
            .optional()?;
        Ok(res)
    }

    pub fn list_agents(&self, connected: &HashSet<String>) -> Result<Vec<AgentInfo>> {
        let conn = self.conn.lock().unwrap();
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut total_bytes: usize = 128;
        let max_bytes = crate::protocol::MAX_RESPONSE_BYTES;

        // 1. Always prioritize connected identities first (P2-2)
        if !connected.is_empty() {
            let mut stmt = conn.prepare(
                "SELECT name, harness, status, role, cwd, session_ref, capabilities_json, last_seen
                 FROM agents WHERE name = ?1",
            )?;
            let mut names: Vec<&String> = connected.iter().collect();
            names.sort();
            for name in names {
                if let Some(info) = stmt
                    .query_row(params![name], |r| {
                        let caps_json: String = r.get(6)?;
                        let capabilities: Vec<String> =
                            serde_json::from_str(&caps_json).unwrap_or_default();
                        Ok(Self::normalize_agent_info(AgentInfo {
                            name: r.get(0)?,
                            harness: r.get(1)?,
                            status: r.get(2)?,
                            role: r.get(3)?,
                            cwd: r.get(4)?,
                            session_ref: r.get(5)?,
                            capabilities,
                            last_seen: r.get(7)?,
                            connected: true,
                        }))
                    })
                    .optional()?
                {
                    let sz = serde_json::to_string(&info)?.len() + 2;
                    if !out.is_empty() && total_bytes.saturating_add(sz) > max_bytes {
                        return Ok(out);
                    }
                    total_bytes = total_bytes.saturating_add(sz);
                    seen.insert(info.name.clone());
                    out.push(info);
                }
            }
        }

        // 2. Fill remaining slots up to 500 with recently seen offline agents
        let mut stmt = conn.prepare(
            "SELECT name, harness, status, role, cwd, session_ref, capabilities_json, last_seen
             FROM agents ORDER BY last_seen DESC LIMIT 500",
        )?;
        let rows = stmt.query_map([], |r| {
            let name: String = r.get(0)?;
            let caps_json: String = r.get(6)?;
            let capabilities: Vec<String> = serde_json::from_str(&caps_json).unwrap_or_default();
            Ok(Self::normalize_agent_info(AgentInfo {
                name,
                harness: r.get(1)?,
                status: "offline".to_string(),
                role: r.get(3)?,
                cwd: r.get(4)?,
                session_ref: r.get(5)?,
                capabilities,
                last_seen: r.get(7)?,
                connected: false,
            }))
        })?;
        for item in rows {
            if out.len() >= 500 {
                break;
            }
            let info = item?;
            if seen.contains(&info.name) {
                continue;
            }
            let sz = serde_json::to_string(&info)?.len() + 2;
            if !out.is_empty() && total_bytes.saturating_add(sz) > max_bytes {
                break;
            }
            total_bytes = total_bytes.saturating_add(sz);
            out.push(info);
        }
        Ok(out)
    }

    pub fn counts(&self) -> Result<(i64, i64, i64)> {
        let conn = self.conn.lock().unwrap();
        let capsules: i64 = conn.query_row("SELECT COUNT(*) FROM capsules", [], |r| r.get(0))?;
        let blobs: i64 = conn.query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))?;
        let agents: i64 = conn.query_row("SELECT COUNT(*) FROM agents", [], |r| r.get(0))?;
        Ok((capsules, blobs, agents))
    }
}
