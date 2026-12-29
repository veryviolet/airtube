use image::{ImageBuffer, Rgb};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant};

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_airtube"))
}

struct TestEnv {
    dir: PathBuf,
    sock: PathBuf,
    daemon: Child,
}

impl TestEnv {
    fn start() -> Self {
        let dir = std::env::temp_dir().join(format!("airtube-test-{}", ulid::Ulid::new()));
        std::fs::create_dir_all(&dir).unwrap();
        Self::start_in(dir)
    }

    fn start_in(dir: PathBuf) -> Self {
        let sock = dir.join("airtube.sock");
        let daemon_cwd = dir.join("daemon-cwd");
        std::fs::create_dir_all(&daemon_cwd).unwrap();

        std::fs::create_dir_all(dir.join("home")).unwrap();
        let daemon = Command::new(bin())
            .arg("daemon")
            .current_dir(&daemon_cwd)
            .env_remove("AIRTUBE_AGENT")
            .env("HOME", sock.parent().unwrap().join("home"))
            .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
            .env_remove("CODEX_HOME")
            .env("AIRTUBE_SOCKET", &sock)
            .env("AIRTUBE_DATA_DIR", &dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn daemon");

        let env = Self { dir, sock, daemon };

        for _ in 0..60 {
            if env.sock.exists() {
                let status = env.cmd().args(["status"]).output().unwrap();
                if status.status.success() {
                    return env;
                }
            }
            std::thread::sleep(Duration::from_millis(40));
        }
        panic!("daemon did not become ready");
    }

    fn cmd(&self) -> Command {
        let mut c = Command::new(bin());
        c.arg("--no-autostart")
            .env_remove("AIRTUBE_AGENT")
            .env_remove("AIRTUBE_HARNESS")
            .env("HOME", self.sock.parent().unwrap().join("home"))
            .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
            .env_remove("CODEX_HOME")
            .env("AIRTUBE_SOCKET", &self.sock)
            .env("AIRTUBE_DATA_DIR", &self.dir);
        c
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = self.daemon.kill();
        let _ = self.daemon.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct McpHarness {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<Value>,
    notifications: Vec<Value>,
}

impl McpHarness {
    fn spawn(env: &TestEnv, harness: &str, agent: Option<&str>, cwd: Option<&Path>) -> Self {
        let mut cmd = env.cmd();
        cmd.args(["mcp", "--harness", harness]);
        if let Some(a) = agent {
            cmd.args(["--agent", a]);
        }
        if let Some(d) = cwd {
            cmd.current_dir(d);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel::<Value>();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if let Ok(v) = serde_json::from_str::<Value>(line.trim())
                            && tx.send(v).is_err() {
                                break;
                            }
                    }
                }
            }
        });
        Self {
            child,
            stdin: Some(stdin),
            rx,
            notifications: Vec::new(),
        }
    }

    fn send_raw(&mut self, msg: &Value) {
        let stdin = self.stdin.as_mut().expect("stdin already closed");
        writeln!(stdin, "{}", serde_json::to_string(msg).unwrap()).unwrap();
        stdin.flush().unwrap();
    }

    fn read_value_timeout(&mut self, timeout: Duration) -> Value {
        self.rx
            .recv_timeout(timeout)
            .expect("timed out waiting for MCP stdout message")
    }

    fn rpc(&mut self, req: Value) -> Value {
        let expected_id = req.get("id").cloned().expect("rpc requires id");
        self.send_raw(&req);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            let v = self.read_value_timeout(rem);
            if v.get("id") == Some(&expected_id) {
                return v;
            }
            if v.get("id").is_none() {
                self.notifications.push(v);
            } else {
                panic!("unexpected response id while waiting for {expected_id}: {v}");
            }
        }
    }

    fn initialize(&mut self) -> Value {
        let init = self.rpc(json!({
            "jsonrpc": "2.0",
            "id": "init",
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "e2e-test", "version": "1" }
            }
        }));
        self.send_raw(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }));
        // Sync barrier so notifications/initialized is processed before next request
        let _ = self.rpc(json!({ "jsonrpc": "2.0", "id": "init-sync", "method": "ping" }));
        init
    }

    fn close_stdin_and_wait_exit(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        drop(self.stdin.take());
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Ok(Some(st)) = self.child.try_wait() {
                return Some(st);
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        None
    }
}

impl Drop for McpHarness {
    fn drop(&mut self) {
        let _ = self.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn e2e_multimodal_resize_wake_and_live_reply() {
    let env = TestEnv::start();

    let fixtures_dir = std::env::temp_dir().join(format!("airtube-fixtures-{}-{}", std::process::id(), ulid::Ulid::new()));
    std::fs::create_dir_all(&fixtures_dir).unwrap();
    let img_path = fixtures_dir.join("large.png");
    let img: ImageBuffer<Rgb<u8>, Vec<u8>> =
        ImageBuffer::from_fn(2000, 1200, |x, y| Rgb([(x % 255) as u8, (y % 255) as u8, 90]));
    img.save(&img_path).unwrap();

    let diff_path = fixtures_dir.join("patch.diff");
    std::fs::write(&diff_path, "--- a/foo.rs\n+++ b/foo.rs\n+println!(\"ok\");\n").unwrap();

    let wake_marker = env.dir.join("grok_woke.txt");
    let wake_script = env.dir.join("wake.sh");
    let wake_tmp = env.dir.join("grok_woke.tmp");
    std::fs::write(
        &wake_script,
        format!(
            "#!/bin/sh\nprintf '%s|%s' \"$AIRTUBE_FROM\" \"$AIRTUBE_CAPSULE_ID\" > {} && mv {} {}\n",
            wake_tmp.display(),
            wake_tmp.display(),
            wake_marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wake_script, std::fs::Permissions::from_mode(0o700)).unwrap();

    let set_wake = env
        .cmd()
        .args(["wake", "set", "grok", "--", wake_script.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(set_wake.status.success());

    let send = env
        .cmd()
        .args([
            "--json-out",
            "send",
            "@grok",
            "Проверь скрин и патч",
            "--from",
            "claude",
            "--data",
            r#"{"repo":"/tmp/example-repo","priority":1}"#,
            "-f",
            img_path.to_str().unwrap(),
            "-f",
            diff_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(send.status.success());
    let sent_cap: Value = serde_json::from_slice(&send.stdout).unwrap();
    let cap_id = sent_cap["id"].as_str().unwrap().to_string();
    let img_blob_id = sent_cap["parts"][2]["blob_id"].as_str().unwrap().to_string();

    let start = Instant::now();
    while !wake_marker.exists() && start.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(std::fs::read_to_string(&wake_marker).unwrap(), format!("claude|{cap_id}"));

    let mut mcp = McpHarness::spawn(&env, "grok", Some("grok"), None);
    mcp.initialize();

    let inbox = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "airtube_inbox", "arguments": { "unread_only": true, "mark_read": true } }
    }));
    assert_eq!(inbox["result"]["isError"], false);
    assert!(inbox["result"]["content"][0]["text"].as_str().unwrap().contains(&cap_id));

    let inspect = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "airtube_blob_inspect", "arguments": { "blob_id": img_blob_id, "max_dim": 512 } }
    }));
    let blocks = inspect["result"]["content"].as_array().unwrap();
    let meta: Value = serde_json::from_str(blocks[0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(meta["rendered"]["resized"], true);
    assert!(meta["rendered"]["width"].as_u64().unwrap() <= 512);
    assert_eq!(blocks[1]["type"], "image");

    let sock_c = env.sock.clone();
    let dir_c = env.dir.clone();
    let reply_thread = std::thread::spawn(move || {
        Command::new(bin())
            .args([
                "--no-autostart", "--json-out", "send", "@grok", "Жду ответ!", "--from", "claude",
                "--wait", "5",
            ])
            .env_remove("AIRTUBE_AGENT")
            .env("HOME", sock_c.parent().unwrap().join("home"))
            .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
            .env_remove("CODEX_HOME")
            .env("AIRTUBE_SOCKET", &sock_c)
            .env("AIRTUBE_DATA_DIR", &dir_c)
            .output()
            .unwrap()
    });

    let waited = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "airtube_wait", "arguments": { "timeout_sec": 5 } }
    }));
    let waited_json: Value =
        serde_json::from_str(waited["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let req_cap_id = waited_json["capsule"]["id"].as_str().unwrap().to_string();

    let _ = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {
            "name": "airtube_send",
            "arguments": { "to": "@claude", "text": "Всё чисто!", "reply_to": req_cap_id }
        }
    }));

    let claude_out = reply_thread.join().unwrap();
    assert!(claude_out.status.success());
    let claude_json: Value = serde_json::from_slice(&claude_out.stdout).unwrap();
    assert_eq!(claude_json["reply"]["capsule"]["parts"][0]["text"], "Всё чисто!");

    // Verify graceful EOF shutdown exits cleanly with status 0 (P1-1)
    let exit_status = mcp
        .close_stdin_and_wait_exit(Duration::from_secs(3))
        .expect("MCP process hung on graceful stdin EOF");
    assert!(exit_status.success(), "MCP exited non-zero on EOF: {exit_status}");
}

#[test]
fn e2e_concurrent_register_race_and_simultaneous_renames() {
    let env = TestEnv::start();

    let n = 6;
    let b_start = Arc::new(Barrier::new(n));
    let b_done = Arc::new(Barrier::new(n));
    let mut handles = Vec::new();
    for _ in 0..n {
        let sock = env.sock.clone();
        let dir = env.dir.clone();
        let bs = Arc::clone(&b_start);
        let bd = Arc::clone(&b_done);
        handles.push(std::thread::spawn(move || {
            let mut cmd = Command::new(bin());
            cmd.args(["--no-autostart", "mcp", "--harness", "claude"])
                .env_remove("AIRTUBE_AGENT")
                .env("HOME", sock.parent().unwrap().join("home"))
                .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
                .env_remove("CODEX_HOME")
                .env("AIRTUBE_SOCKET", &sock)
                .env("AIRTUBE_DATA_DIR", &dir)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            let mut child = cmd.spawn().unwrap();
            let mut stdin = child.stdin.take().unwrap();
            let mut stdout = BufReader::new(child.stdout.take().unwrap());

            let send_rpc = |s: &mut ChildStdin, o: &mut BufReader<ChildStdout>, v: Value| -> Value {
                writeln!(s, "{}", serde_json::to_string(&v).unwrap()).unwrap();
                s.flush().unwrap();
                let mut line = String::new();
                o.read_line(&mut line).unwrap();
                serde_json::from_str(line.trim()).unwrap()
            };

            let _ = send_rpc(
                &mut stdin,
                &mut stdout,
                json!({
                    "jsonrpc": "2.0", "id": 1, "method": "initialize",
                    "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "t", "version": "1" } }
                }),
            );
            writeln!(stdin, "{}", json!({"jsonrpc":"2.0","method":"notifications/initialized"})).unwrap();
            stdin.flush().unwrap();
            let _ = send_rpc(&mut stdin, &mut stdout, json!({"jsonrpc":"2.0","id":2,"method":"ping"}));

            bs.wait();
            let res = send_rpc(
                &mut stdin,
                &mut stdout,
                json!({
                    "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                    "params": { "name": "airtube_register", "arguments": { "name": "race-winner" } }
                }),
            );
            bd.wait();
            let _ = child.kill();
            let _ = child.wait();
            res["result"]["isError"].as_bool().unwrap_or(true)
        }));
    }

    let winners = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|is_err| !*is_err)
        .count();
    assert_eq!(winners, 1);

    // 4 overlapping renames inside ONE MCP session must leave strictly ONE name online (P1-2)
    let mut mcp = McpHarness::spawn(&env, "claude", None, None);
    mcp.initialize();
    for i in 1..=4 {
        mcp.send_raw(&json!({
            "jsonrpc": "2.0",
            "id": format!("ren-{i}"),
            "method": "tools/call",
            "params": { "name": "airtube_register", "arguments": { "name": format!("alias-{i}") } }
        }));
    }
    for _ in 0..4 {
        let r = mcp.read_value_timeout(Duration::from_secs(5));
        assert_eq!(r["result"]["isError"], false);
    }

    let agents_out = env.cmd().args(["--json-out", "agents"]).output().unwrap();
    let agents_json: Value = serde_json::from_slice(&agents_out.stdout).unwrap();
    let online_count = agents_json["agents"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["connected"] == true)
        .count();
    assert_eq!(online_count, 1, "expected strictly 1 online identity after 4 concurrent renames");
}

#[test]
fn e2e_concurrent_live_delivery_and_multipage_replay() {
    let env = TestEnv::start();

    // Start live watcher on #firehose
    let mut watcher = env
        .cmd()
        .args(["--json-out", "watch", "--channel", "#firehose"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let watch_out = watcher.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel::<i64>();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(watch_out);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Ok(v) = serde_json::from_str::<Value>(line.trim())
                && let Some(seq) = v["seq"].as_i64() {
                    let _ = tx.send(seq);
                }
            line.clear();
        }
    });
    std::thread::sleep(Duration::from_millis(120));

    // 4 concurrent writers sending 55 messages each = 220 total (> 200 page boundary!)
    let mut writers = Vec::new();
    for w in 0..4 {
        let sock = env.sock.clone();
        let dir = env.dir.clone();
        writers.push(std::thread::spawn(move || {
            for i in 0..55 {
                let out = Command::new(bin())
                    .args([
                        "--no-autostart",
                        "send",
                        "#firehose",
                        &format!("w{w}-m{i}"),
                        "--from",
                        &format!("writer{w}"),
                    ])
                    .env_remove("AIRTUBE_AGENT")
                    .env("HOME", sock.parent().unwrap().join("home"))
                    .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
                    .env_remove("CODEX_HOME")
                    .env("AIRTUBE_SOCKET", &sock)
                    .env("AIRTUBE_DATA_DIR", &dir)
                    .output()
                    .unwrap();
                assert!(out.status.success());
            }
        }));
    }
    for h in writers {
        h.join().unwrap();
    }

    // Live watcher must receive ALL 220 in strictly ascending seq order (P0-1)
    let mut live_seqs = Vec::with_capacity(220);
    for _ in 0..220 {
        let seq = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("missing live event from concurrent writers");
        live_seqs.push(seq);
    }
    let _ = watcher.kill();
    let _ = watcher.wait();

    assert_eq!(live_seqs.len(), 220);
    for pair in live_seqs.windows(2) {
        assert!(pair[1] > pair[0], "live sequence not strictly ascending: {pair:?}");
    }

    // Fresh replay from since-seq 0 must also deliver ALL 220 across multiple pages (P1-3)
    let mut replayer = env
        .cmd()
        .args(["--json-out", "watch", "--channel", "#firehose", "--since-seq", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let rep_out = replayer.stdout.take().unwrap();
    let (rtx, rrx) = mpsc::channel::<i64>();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(rep_out);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Ok(v) = serde_json::from_str::<Value>(line.trim())
                && let Some(seq) = v["seq"].as_i64() {
                    let _ = rtx.send(seq);
                }
            line.clear();
        }
    });
    let mut rep_seqs = Vec::with_capacity(220);
    for _ in 0..220 {
        rep_seqs.push(rrx.recv_timeout(Duration::from_secs(10)).expect("replay skipped messages"));
    }
    let _ = replayer.kill();
    let _ = replayer.wait();
    assert_eq!(rep_seqs, live_seqs);
}

#[test]
fn e2e_round1_db_upgrade_and_byte_budget_pagination() {
    // Create a Round 1 schema database (NO seq column in capsules, NO role in agents)
    let dir = std::env::temp_dir().join(format!("airtube-upgrade-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("airtube.db");
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE blobs (
                blob_id TEXT PRIMARY KEY, sha256 TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
                mime TEXT NOT NULL, size INTEGER NOT NULL, path TEXT NOT NULL,
                width INTEGER, height INTEGER, created_at TEXT NOT NULL
            );
            CREATE TABLE capsules (
                id TEXT PRIMARY KEY, from_agent TEXT NOT NULL, to_target TEXT NOT NULL,
                thread_id TEXT, reply_to TEXT, created_at TEXT NOT NULL,
                ttl_sec INTEGER, parts_json TEXT NOT NULL
            );
            CREATE TABLE reads (
                agent TEXT NOT NULL, capsule_id TEXT NOT NULL, read_at TEXT NOT NULL,
                PRIMARY KEY (agent, capsule_id)
            );
            CREATE TABLE agents (
                name TEXT PRIMARY KEY, harness TEXT NOT NULL, status TEXT NOT NULL,
                cwd TEXT, capabilities_json TEXT NOT NULL, wake_cmd TEXT, last_seen TEXT NOT NULL
            );
            INSERT INTO capsules VALUES (
                'cap_LEGACY_1', 'alice', '@bob', NULL, NULL,
                '2026-12-25T10:00:00Z', NULL, '[{"kind":"text","text":"legacy-survived"}]'
            );
            "#,
        )
        .unwrap();
    }

    // Start daemon against legacy Round 1 DB -> must migrate cleanly (P1-4)
    let env = TestEnv::start_in(dir);
    let inbox = env
        .cmd()
        .args(["--json-out", "inbox", "--agent", "bob"])
        .output()
        .unwrap();
    assert!(inbox.status.success());
    let inbox_json: Value = serde_json::from_slice(&inbox.stdout).unwrap();
    assert_eq!(inbox_json["capsules"][0]["parts"][0]["text"], "legacy-survived");

    // Send 9 x 1.8 MiB JSON capsules (> 14 MiB MAX_RESPONSE_BYTES) -> inbox must paginate by byte budget without overflow
    let big_json_path = env.dir.join("big.json");
    let big_json = format!(r#"{{"blob":"{}"}}"#, "A".repeat(1800 * 1024));
    std::fs::write(&big_json_path, big_json).unwrap();
    let data_arg = format!("@{}", big_json_path.display());
    for _ in 0..9 {
        let out = env
            .cmd()
            .args(["send", "@heavy", "--from", "alice", "--data", &data_arg])
            .output()
            .unwrap();
        assert!(out.status.success(), "1.8 MiB send failed: {}", String::from_utf8_lossy(&out.stderr));
    }

    let page1 = env
        .cmd()
        .args(["--json-out", "inbox", "--agent", "heavy"])
        .output()
        .unwrap();
    assert!(page1.status.success(), "page1 failed: {}", String::from_utf8_lossy(&page1.stderr));
    let p1: Value = serde_json::from_slice(&page1.stdout).unwrap();
    let p1_caps = p1["capsules"].as_array().unwrap();
    assert!(!p1_caps.is_empty() && p1_caps.len() < 9);
    assert_eq!(p1["has_more"], true);

    let p1_last_seq = p1_caps.last().unwrap()["seq"].as_i64().unwrap();
    let page2 = env
        .cmd()
        .args(["--json-out", "inbox", "--agent", "heavy", "--since-seq", &p1_last_seq.to_string()])
        .output()
        .unwrap();
    assert!(page2.status.success());
    let p2: Value = serde_json::from_slice(&page2.stdout).unwrap();
    let p2_caps = p2["capsules"].as_array().unwrap();
    assert_eq!(p1_caps.len() + p2_caps.len(), 9);
    assert_eq!(p2["has_more"], false);

    // Forward pagination with 5 messages & limit=2 must return [m1,m2], [m3,m4], [m5] without skipping (P1-1)
    for i in 1..=5 {
        let out = env
            .cmd()
            .args(["send", "@pager", &format!("m{i}"), "--from", "alice"])
            .output()
            .unwrap();
        assert!(out.status.success());
    }
    let pg1: Value = serde_json::from_slice(
        &env.cmd()
            .args(["--json-out", "inbox", "--agent", "pager", "--all", "--no-mark-read", "--limit", "2"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(pg1["capsules"].as_array().unwrap().len(), 2);
    assert_eq!(pg1["capsules"][0]["parts"][0]["text"], "m1");
    assert_eq!(pg1["capsules"][1]["parts"][0]["text"], "m2");
    assert_eq!(pg1["has_more"], true);
    let s2 = pg1["capsules"][1]["seq"].as_i64().unwrap();

    let pg2: Value = serde_json::from_slice(
        &env.cmd()
            .args([
                "--json-out", "inbox", "--agent", "pager", "--all", "--no-mark-read",
                "--limit", "2", "--since-seq", &s2.to_string(),
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(pg2["capsules"][0]["parts"][0]["text"], "m3");
    assert_eq!(pg2["capsules"][1]["parts"][0]["text"], "m4");
    assert_eq!(pg2["has_more"], true);
    let s4 = pg2["capsules"][1]["seq"].as_i64().unwrap();

    let pg3: Value = serde_json::from_slice(
        &env.cmd()
            .args([
                "--json-out", "inbox", "--agent", "pager", "--all", "--no-mark-read",
                "--limit", "2", "--since-seq", &s4.to_string(),
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(pg3["capsules"].as_array().unwrap().len(), 1);
    assert_eq!(pg3["capsules"][0]["parts"][0]["text"], "m5");
    assert_eq!(pg3["has_more"], false);
}

#[test]
fn e2e_mcp_lifecycle_batch_cancel_cli_channel_and_security() {
    let env = TestEnv::start();

    // CLI channel waits without --agent default to 'human' and must NOT repeat the same capsule (P1-6)
    let _ = env.cmd().args(["send", "#room", "one", "--from", "alice"]).output().unwrap();
    let _ = env.cmd().args(["send", "#room", "two", "--from", "alice"]).output().unwrap();
    let cw1 = env.cmd().args(["--json-out", "wait", "--channel", "#room", "--timeout", "2"]).output().unwrap();
    let cw2 = env.cmd().args(["--json-out", "wait", "--channel", "#room", "--timeout", "2"]).output().unwrap();
    let v1: Value = serde_json::from_slice(&cw1.stdout).unwrap();
    let v2: Value = serde_json::from_slice(&cw2.stdout).unwrap();
    assert_eq!(v1["capsule"]["parts"][0]["text"], "one");
    assert_eq!(v2["capsule"]["parts"][0]["text"], "two");

    let bridge_cwd = std::env::temp_dir().join(format!("airtube-bridge-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&bridge_cwd).unwrap();
    std::fs::write(bridge_cwd.join("note.txt"), "BRIDGE_FILE_RIGHT").unwrap();

    let mut mcp = McpHarness::spawn(&env, "claude", Some("sec"), Some(&bridge_cwd));

    // Null ID must be rejected with -32600 (P1-9)
    mcp.send_raw(&json!({ "jsonrpc": "2.0", "id": null, "method": "ping" }));
    let null_resp = mcp.read_value_timeout(Duration::from_secs(3));
    assert_eq!(null_resp["error"]["code"], -32600);

    // Invalid initialize parameters must be rejected with -32602 (P2)
    let bad_init = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 99, "method": "initialize",
        "params": { "protocolVersion": 42 }
    }));
    assert_eq!(bad_init["error"]["code"], -32602);

    // Calling tools/list before initialize must fail with -32002 (P1-9)
    let pre = mcp.rpc(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }));
    assert_eq!(pre["error"]["code"], -32002);

    mcp.initialize();

    // Repeated initialize must fail with -32600 (P1-9)
    let dup_init = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 2, "method": "initialize",
        "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "t", "version": "1" } }
    }));
    assert_eq!(dup_init["error"]["code"], -32600);

    // Immediate batch + immediate cancellation (NO sleep!) must cancel cleanly without consuming next message (P0-1)
    mcp.send_raw(&json!([
        { "jsonrpc": "2.0", "id": "batch-ping", "method": "ping" },
        { "jsonrpc": "2.0", "id": "batch-wait", "method": "tools/call",
          "params": { "name": "airtube_wait", "arguments": { "timeout_sec": 30 } } }
    ]));
    mcp.send_raw(&json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled",
        "params": { "requestId": "batch-wait" }
    }));
    let batch_out = mcp.read_value_timeout(Duration::from_secs(3));
    assert_eq!(batch_out.as_array().unwrap().len(), 1);
    assert_eq!(batch_out[0]["id"], "batch-ping");

    // Now send a message to @sec -> must remain unread in inbox!
    let _ = env.cmd().args(["send", "@sec", "still-unread", "--from", "alice"]).output().unwrap();
    let inbox = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "airtube_inbox", "arguments": { "unread_only": true } }
    }));
    assert!(inbox["result"]["content"][0]["text"].as_str().unwrap().contains("still-unread"));

    // MCP blob export MUST refuse writing into AirTube internal data_dir (wake.json) (P0-4)
    let sent = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@alice", "files": ["note.txt"] } }
    }));
    let sent_json: Value =
        serde_json::from_str(sent["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let blob_id = sent_json["capsule"]["parts"][0]["blob_id"].as_str().unwrap().to_string();

    let wake_target = env.dir.join("wake.json");
    let evil_export = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {
            "name": "airtube_blob_save",
            "arguments": { "blob_id": blob_id, "dest_path": wake_target.to_str().unwrap(), "overwrite": true }
        }
    }));
    assert_eq!(evil_export["result"]["isError"], true);
    assert!(!wake_target.exists());

    // Symlink attachment rejected
    let link_path = bridge_cwd.join("evil-link.txt");
    symlink(bridge_cwd.join("note.txt"), &link_path).unwrap();
    let sym_send = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 6, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@alice", "files": ["evil-link.txt"] } }
    }));
    assert_eq!(sym_send["result"]["isError"], true);

    // Explicit resources/subscribe receives notification, unsubscribe stops it
    let sub_ok = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 7, "method": "resources/subscribe",
        "params": { "uri": "airtube://inbox/sec" }
    }));
    assert!(sub_ok.get("result").is_some());

    let _ = env.cmd().args(["send", "@sec", "push-me", "--from", "alice"]).output().unwrap();
    let notif = mcp.read_value_timeout(Duration::from_secs(3));
    assert_eq!(notif["method"], "notifications/resources/updated");
    assert_eq!(notif["params"]["uri"], "airtube://inbox/sec");

    let unsub_ok = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 8, "method": "resources/unsubscribe",
        "params": { "uri": "airtube://inbox/sec" }
    }));
    assert!(unsub_ok.get("result").is_some());

    // After unsubscribe, sending a new message must NOT emit a notification
    let _ = env.cmd().args(["send", "@sec", "after-unsub", "--from", "alice"]).output().unwrap();
    let _ = mcp.rpc(json!({ "jsonrpc": "2.0", "id": 9, "method": "ping" }));
    assert!(mcp.notifications.is_empty(), "notification arrived after unsubscribe");

    // 12 MiB text blob_save must return a recoverable error WITHOUT breaking subsequent session RPCs (P1-2)
    let huge_text = "X".repeat(12 * 1024 * 1024);
    let huge_res = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 10, "method": "tools/call",
        "params": { "name": "airtube_blob_save", "arguments": { "name": "huge.txt", "text": huge_text } }
    }));
    assert_eq!(huge_res["result"]["isError"], true);
    let still_alive = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 11, "method": "tools/call",
        "params": { "name": "airtube_whoami", "arguments": {} }
    }));
    assert_eq!(still_alive["result"]["isError"], false);

    // Invalid watch filter with replay must exit non-zero (P1-5)
    let bad_watch = env
        .cmd()
        .args(["watch", "--channel", "@invalid", "--since-seq", "0"])
        .output()
        .unwrap();
    assert!(!bad_watch.status.success(), "watch with invalid channel exited 0");

    // 25-message reply backlog still found by reply_to wait
    let root = env
        .cmd()
        .args(["--json-out", "send", "@alice", "q", "--from", "sec"])
        .output()
        .unwrap();
    let root_id = serde_json::from_slice::<Value>(&root.stdout).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = env
        .cmd()
        .args(["send", "@sec", "buried-reply", "--from", "alice", "--reply-to", &root_id])
        .output()
        .unwrap();
    for i in 0..25 {
        let _ = env
            .cmd()
            .args(["send", "@sec", &format!("noise-{i}"), "--from", "spam"])
            .output()
            .unwrap();
    }
    let rep_wait = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 12, "method": "tools/call",
        "params": { "name": "airtube_wait", "arguments": { "reply_to": root_id, "timeout_sec": 2 } }
    }));
    assert!(rep_wait["result"]["content"][0]["text"].as_str().unwrap().contains("buried-reply"));

    // Disconnected waiter preserves unread state
    let mut doomed = env
        .cmd()
        .args(["wait", "--agent", "charlie", "--timeout", "10"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(120));
    let _ = doomed.kill();
    let _ = doomed.wait();
    std::thread::sleep(Duration::from_millis(80));
    let _ = env
        .cmd()
        .args(["send", "@charlie", "unread-after-disconnect", "--from", "alice"])
        .output()
        .unwrap();
    let ch_inbox: Value = serde_json::from_slice(
        &env.cmd().args(["--json-out", "inbox", "--agent", "charlie"]).output().unwrap().stdout,
    )
    .unwrap();
    assert_eq!(ch_inbox["capsules"][0]["parts"][0]["text"], "unread-after-disconnect");

    let _ = std::fs::remove_dir_all(&bridge_cwd);
}

#[test]
fn e2e_round4_eof_mixed_batch_symlink_overwrite_caps_and_prevalidation() {
    let env = TestEnv::start();
    let bridge_cwd = std::env::temp_dir().join(format!("airtube-r4-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&bridge_cwd).unwrap();

    // 1. CLI register omitting --cap preserves previously stored capabilities (P2-2)
    let r1 = env
        .cmd()
        .args(["register", "cap-agent", "--cap", "read", "--cap", "vision"])
        .output()
        .unwrap();
    assert!(r1.status.success());
    let r2 = env
        .cmd()
        .args(["register", "cap-agent", "--role", "updated-role"])
        .output()
        .unwrap();
    assert!(r2.status.success());
    let r2_json: Value = serde_json::from_slice(&r2.stdout).unwrap();
    assert_eq!(r2_json["agent"]["capabilities"], json!(["read", "vision"]));
    assert_eq!(r2_json["agent"]["role"], "updated-role");

    // 2. Invalid send destination with valid attachment MUST NOT ingest blob (P2-1)
    let good_file = bridge_cwd.join("sample.txt");
    std::fs::write(&good_file, "sample-content").unwrap();

    let mut mcp = McpHarness::spawn(&env, "claude", Some("r4-agent"), Some(&bridge_cwd));
    mcp.initialize();

    let bad_send = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "bad target!", "files": ["sample.txt"] } }
    }));
    assert_eq!(bad_send["error"]["code"], -32602);
    let st: Value = serde_json::from_slice(
        &env.cmd().args(["--json-out", "status"]).output().unwrap().stdout,
    )
    .unwrap();
    assert_eq!(st["stats"]["blobs_count"], 0, "blob was persisted despite invalid target");

    // 3. Export permissions (0600), existing file refusal, and symlink refusal EVEN WITH overwrite=true (P1-1)
    let ok_send = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@alice", "files": ["sample.txt"] } }
    }));
    assert_eq!(ok_send["result"]["isError"], false);
    let sent_json: Value =
        serde_json::from_str(ok_send["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let blob_id = sent_json["capsule"]["parts"][0]["blob_id"].as_str().unwrap().to_string();

    let export_dst = bridge_cwd.join("exported.txt");
    let exp_ok = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "airtube_blob_save", "arguments": { "blob_id": blob_id, "dest_path": export_dst.to_str().unwrap() } }
    }));
    assert_eq!(exp_ok["result"]["isError"], false);
    assert_eq!(std::fs::metadata(&export_dst).unwrap().permissions().mode() & 0o777, 0o600);

    // Existing destination refused without overwrite
    let exp_dup = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "airtube_blob_save", "arguments": { "blob_id": blob_id, "dest_path": export_dst.to_str().unwrap() } }
    }));
    assert_eq!(exp_dup["result"]["isError"], true);

    // Symlink target MUST NOT be overwritten even when overwrite=true!
    let victim = bridge_cwd.join("victim.txt");
    std::fs::write(&victim, "original-untouched").unwrap();
    let sym_dst = bridge_cwd.join("sym-export.txt");
    symlink(&victim, &sym_dst).unwrap();
    let exp_sym = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {
            "name": "airtube_blob_save",
            "arguments": { "blob_id": blob_id, "dest_path": sym_dst.to_str().unwrap(), "overwrite": true }
        }
    }));
    assert_eq!(exp_sym["result"]["isError"], true);
    assert_eq!(
        std::fs::read_to_string(&victim).unwrap(),
        "original-untouched",
        "symlink target was overwritten!"
    );

    // 4. EOF during mixed batch (inbox read + long wait) MUST deliver committed inbox response before exit 0 (P0-1)
    let _ = env
        .cmd()
        .args(["send", "@r4-agent", "must-deliver-on-eof", "--from", "alice"])
        .output()
        .unwrap();
    mcp.send_raw(&json!([
        { "jsonrpc": "2.0", "id": "eof-inbox", "method": "tools/call",
          "params": { "name": "airtube_inbox", "arguments": { "unread_only": true, "mark_read": true } } },
        { "jsonrpc": "2.0", "id": "eof-wait", "method": "tools/call",
          "params": { "name": "airtube_wait", "arguments": { "channel": "#never-fires", "timeout_sec": 30 } } }
    ]));
    // Brief moment for inbox to commit while wait stays pending, then close stdin immediately
    std::thread::sleep(Duration::from_millis(80));
    let exit_st = mcp
        .close_stdin_and_wait_exit(Duration::from_secs(3))
        .expect("MCP hung on EOF during mixed batch");
    assert!(exit_st.success(), "MCP exited non-zero: {exit_st}");

    let batch_resp = mcp.read_value_timeout(Duration::from_secs(2));
    let arr = batch_resp.as_array().expect("expected batch array response on EOF");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "eof-inbox");
    assert!(
        arr[0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("must-deliver-on-eof")
    );

    let _ = std::fs::remove_dir_all(&bridge_cwd);
}

#[test]
fn e2e_round5_oversized_mcp_preserves_unread_and_rename_preserves_metadata() {
    let env = TestEnv::start();

    // 1. Dynamic rename preserves persisted role & capabilities loaded at startup (P2-1)
    let r = env
        .cmd()
        .args(["register", "meta-orig", "--role", "editor", "--cap", "vision"])
        .output()
        .unwrap();
    assert!(r.status.success());

    let mut mcp = McpHarness::spawn(&env, "claude", Some("meta-orig"), None);
    mcp.initialize();
    let ren = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "airtube_register", "arguments": { "name": "meta-renamed" } }
    }));
    assert_eq!(ren["result"]["isError"], false);
    let who = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "airtube_whoami", "arguments": {} }
    }));
    let who_json: Value =
        serde_json::from_str(who["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(who_json["agent"]["role"], "editor");
    assert_eq!(who_json["agent"]["capabilities"], json!(["vision"]));

    // 2. Worst-case quote-heavy capsule (900 KiB of '"') succeeds on send AND retrieves via MCP inbox(limit=1) (P0-1)
    let quotes = "\"".repeat(900 * 1024);
    let q_send = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 100, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@meta-renamed", "text": quotes } }
    }));
    assert_eq!(q_send["result"]["isError"], false);
    let q_inbox = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 101, "method": "tools/call",
        "params": { "name": "airtube_inbox", "arguments": { "limit": 1, "unread_only": true, "mark_read": true } }
    }));
    assert_eq!(q_inbox["result"]["isError"], false);
    let q_body: Value = serde_json::from_str(q_inbox["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(q_body["capsules"][0]["parts"][0]["text"].as_str().unwrap(), quotes);

    // 3. 50 sequential inbox(limit=1) calls produce strictly 50 distinct sequences with zero duplicates (P1-1)
    for i in 0..50 {
        let out = env
            .cmd()
            .args(["send", "@meta-renamed", &format!("seq-{i}"), "--from", "alice"])
            .output()
            .unwrap();
        assert!(out.status.success());
    }
    let mut seen_seqs = std::collections::HashSet::new();
    for i in 0..50 {
        let r = mcp.rpc(json!({
            "jsonrpc": "2.0", "id": 200 + i, "method": "tools/call",
            "params": { "name": "airtube_inbox", "arguments": { "limit": 1, "unread_only": true, "mark_read": true } }
        }));
        let body: Value = serde_json::from_str(r["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        let caps = body["capsules"].as_array().unwrap();
        assert_eq!(caps.len(), 1, "expected 1 unread on step {i}");
        assert!(seen_seqs.insert(caps[0]["seq"].as_i64().unwrap()), "duplicate seq returned!");
    }

    // 4. Oversized batch of two 10 MiB channel inboxes returns per-ID error on oversized item and preserves its unread state (P0-1)
    let big_file = env.dir.join("big1800k.json");
    std::fs::write(&big_file, format!(r#"{{"s":"{}"}}"#, "B".repeat(1800 * 1024))).unwrap();
    let darg = format!("@{}", big_file.display());
    for ch in ["#big1", "#big2"] {
        for _ in 0..6 {
            let out = env
                .cmd()
                .args(["send", ch, "--from", "alice", "--data", &darg])
                .output()
                .unwrap();
            assert!(out.status.success());
        }
    }
    mcp.send_raw(&json!([
        { "jsonrpc": "2.0", "id": "b-ch1", "method": "tools/call",
          "params": { "name": "airtube_inbox", "arguments": { "channel": "#big1", "unread_only": true, "mark_read": true } } },
        { "jsonrpc": "2.0", "id": "b-ch2", "method": "tools/call",
          "params": { "name": "airtube_inbox", "arguments": { "channel": "#big2", "unread_only": true, "mark_read": true } } }
    ]));
    let batch_resp = mcp.read_value_timeout(Duration::from_secs(10));
    let arr = batch_resp.as_array().expect("expected JSON-RPC batch array");
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["id"], "b-ch1");
    assert_eq!(arr[1]["id"], "b-ch2");
    let err_idx = arr
        .iter()
        .position(|v| v.get("error").is_some())
        .expect("expected at least one oversized per-ID error");
    let err_ch = if err_idx == 0 { "#big1" } else { "#big2" };
    let ok_ch = if err_idx == 0 { "#big2" } else { "#big1" };
    let check_unread = env
        .cmd()
        .args(["--json-out", "inbox", "--agent", "meta-renamed", "--channel", err_ch, "--no-mark-read"])
        .output()
        .unwrap();
    let cu: Value = serde_json::from_slice(&check_unread.stdout).unwrap();
    assert_eq!(cu["capsules"].as_array().unwrap().len(), 6, "undelivered oversized channel was wrongly marked read!");
    let check_ok = env
        .cmd()
        .args(["--json-out", "inbox", "--agent", "meta-renamed", "--channel", ok_ch, "--no-mark-read"])
        .output()
        .unwrap();
    let cok: Value = serde_json::from_slice(&check_ok.stdout).unwrap();
    assert_eq!(cok["capsules"].as_array().unwrap().len(), 0, "delivered batch channel was not marked read!");

    // 5. Broken stdout with stdin HELD OPEN must trigger immediate non-zero exit & leave unread (P1-3)
    let _ = env
        .cmd()
        .args(["send", "@closed-out", "stay-unread-on-broken-pipe", "--from", "alice"])
        .output()
        .unwrap();
    let mut child = env
        .cmd()
        .args(["mcp", "--harness", "claude", "--agent", "closed-out"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut c_in = child.stdin.take().unwrap();
    let c_out = child.stdout.take().unwrap();
    writeln!(c_in, "{}", json!({
        "jsonrpc":"2.0","id":1,"method":"initialize",
        "params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}
    })).unwrap();
    c_in.flush().unwrap();
    let mut br = BufReader::new(c_out);
    let mut tmp_line = String::new();
    br.read_line(&mut tmp_line).unwrap();
    writeln!(c_in, "{}", json!({"jsonrpc":"2.0","method":"notifications/initialized"})).unwrap();
    c_in.flush().unwrap();
    drop(br); // Close stdout reader while keeping c_in OPEN!

    let _ = writeln!(c_in, "{}", json!({
        "jsonrpc":"2.0","id":2,"method":"tools/call",
        "params":{"name":"airtube_inbox","arguments":{"unread_only":true,"mark_read":true}}
    }));
    let _ = c_in.flush();

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut exit_status = None;
    while Instant::now() < deadline {
        if let Ok(Some(s)) = child.try_wait() {
            exit_status = Some(s);
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    drop(c_in);
    let st = match exit_status {
        Some(s) => s,
        None => {
            let _ = child.kill();
            let _ = child.wait();
            panic!("MCP stayed alive with broken stdout while stdin remained open!");
        }
    };

    assert!(!st.success(), "MCP exited 0 despite broken stdout pipe");

    let verify_unread: Value = serde_json::from_slice(
        &env.cmd()
            .args(["--json-out", "inbox", "--agent", "closed-out", "--no-mark-read"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(verify_unread["capsules"].as_array().unwrap().len(), 1);
}

#[test]
fn e2e_round7_json_depth_oversized_precheck_and_batch_send_receipt() {
    let env = TestEnv::start();
    let work = std::env::temp_dir().join(format!("airtube-r7-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&work).unwrap();
    let sample = work.join("good.txt");
    std::fs::write(&sample, "hello").unwrap();

    let mut mcp = McpHarness::spawn(&env, "claude", Some("r7-sender"), Some(&work));
    mcp.initialize();

    // 1. Deeply nested JSON (depth 124) rejected cleanly AND session stays alive (P0-2)
    let mut deep = json!(1);
    for _ in 0..124 {
        deep = json!([deep]);
    }
    let deep_res = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@alice", "data": deep } }
    }));
    assert_eq!(deep_res["error"]["code"], -32602);
    let alive = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "airtube_whoami", "arguments": {} }
    }));
    assert_eq!(alive["result"]["isError"], false);

    // 2. Oversized text + valid attachment rejected BEFORE ingesting blob (blobs_count stays 0) (P2-2)
    let oversized_text = "Z".repeat(2 * 1024 * 1024 + 4096);
    let ov_res = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@alice", "text": oversized_text, "files": ["good.txt"] } }
    }));
    assert_eq!(ov_res["result"]["isError"], true);
    let st: Value = serde_json::from_slice(
        &env.cmd().args(["--json-out", "status"]).output().unwrap().stdout,
    )
    .unwrap();
    assert_eq!(st["stats"]["blobs_count"], 0, "orphan blob persisted on oversized send!");

    // 3. Batch of 5 airtube_send(wait_reply_sec) receiving 5 x 900 KiB quote-heavy replies:
    //    ALL 5 must return isError=false with their committed send receipt (never -32603)! (P0-1)
    let sock_c = env.sock.clone();
    let dir_c = env.dir.clone();
    let responder = std::thread::spawn(move || {
        let q_reply = "\"".repeat(900 * 1024);
        let q_file = dir_c.join("qreply.json");
        std::fs::write(&q_file, serde_json::to_string(&json!({"q": q_reply})).unwrap()).unwrap();
        let darg = format!("@{}", q_file.display());
        for _ in 0..5 {
            let w = Command::new(bin())
                .args(["--no-autostart", "--json-out", "wait", "--agent", "r7-peer", "--timeout", "10"])
                .env_remove("AIRTUBE_AGENT")
                .env("HOME", sock_c.parent().unwrap().join("home"))
                .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
                .env_remove("CODEX_HOME")
                .env("AIRTUBE_SOCKET", &sock_c)
                .env("AIRTUBE_DATA_DIR", &dir_c)
                .output()
                .unwrap();
            let wv: Value = serde_json::from_slice(&w.stdout).unwrap();
            let cap_id = wv["capsule"]["id"].as_str().unwrap();
            let out = Command::new(bin())
                .args([
                    "--no-autostart", "send", "@r7-sender", "--from", "r7-peer",
                    "--reply-to", cap_id, "--data", &darg,
                ])
                .env_remove("AIRTUBE_AGENT")
                .env("HOME", sock_c.parent().unwrap().join("home"))
                .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
                .env_remove("CODEX_HOME")
                .env("AIRTUBE_SOCKET", &sock_c)
                .env("AIRTUBE_DATA_DIR", &dir_c)
                .output()
                .unwrap();
            assert!(out.status.success());
        }
    });

    let batch: Vec<Value> = (1..=5)
        .map(|i| {
            json!({
                "jsonrpc": "2.0",
                "id": format!("swr-{i}"),
                "method": "tools/call",
                "params": {
                    "name": "airtube_send",
                    "arguments": { "to": "@r7-peer", "text": format!("req-{i}"), "wait_reply_sec": 10 }
                }
            })
        })
        .collect();
    mcp.send_raw(&Value::Array(batch));
    let batch_resp = mcp.read_value_timeout(Duration::from_secs(15));
    responder.join().unwrap();

    let arr = batch_resp.as_array().expect("expected 5-element batch response");
    assert_eq!(arr.len(), 5);
    let mut omitted_count = 0;
    for item in arr {
        assert!(item.get("error").is_none(), "send-with-reply turned into error: {item}");
        assert_eq!(item["result"]["isError"], false);
        let body: Value = serde_json::from_str(item["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert!(body["sent"]["id"].as_str().unwrap().starts_with("cap_"));
        if body.get("reply_omitted") == Some(&json!(true)) {
            omitted_count += 1;
        }
    }
    assert!(omitted_count >= 1, "expected at least one reply omitted under 16 MiB batch budget");

    // Verify omitted replies stayed unread in @r7-sender's inbox!
    let unread: Value = serde_json::from_slice(
        &env.cmd()
            .args(["--json-out", "inbox", "--agent", "r7-sender", "--no-mark-read"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(unread["capsules"].as_array().unwrap().len(), omitted_count);

    let _ = std::fs::remove_dir_all(&work);
}

#[test]
fn e2e_round8_ordinary_send_preserved_in_oversized_batch_and_attach_budget() {
    let env = TestEnv::start();
    let work = std::env::temp_dir().join(format!("airtube-r8-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&work).unwrap();
    let mut files = Vec::new();
    for i in 0..4 {
        let p = work.join(format!("f{i}.txt"));
        std::fs::write(&p, format!("file-{i}")).unwrap();
        files.push(p.to_str().unwrap().to_string());
    }

    let mut mcp = McpHarness::spawn(&env, "claude", Some("r8-agent"), Some(&work));
    mcp.initialize();

    // 1. Text 800 bytes below 2 MiB + 4 files rejected BEFORE ingesting any blobs (P2-1)
    let near_limit_text = "Q".repeat(2 * 1024 * 1024 - 800);
    let rej = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "airtube_send", "arguments": { "to": "@alice", "text": near_limit_text, "files": files } }
    }));
    assert_eq!(rej["result"]["isError"], true);
    let st: Value = serde_json::from_slice(
        &env.cmd().args(["--json-out", "status"]).output().unwrap().stdout,
    )
    .unwrap();
    assert_eq!(st["stats"]["blobs_count"], 0, "attachment blobs orphaned on near-limit send!");

    // 2. Genuinely oversized quote-heavy inbox + ordinary send + register in one batch (both orders!):
    //    inbox MUST be reduced to -32603 while BOTH send receipt AND register receipt survive! (P0-1 & P1-1)
    let q_file = env.dir.join("r8_quotes.json");
    let q_str = "\"".repeat(900 * 1024);
    std::fs::write(&q_file, serde_json::to_string(&json!({"q": q_str})).unwrap()).unwrap();
    let darg = format!("@{}", q_file.display());
    for _ in 0..5 {
        let out = env
            .cmd()
            .args(["send", "#huge-r8", "--from", "alice", "--data", &darg])
            .output()
            .unwrap();
        assert!(out.status.success());
    }

    for (tag, inbox_first, new_name) in [
        ("inbox-first", true, "r8-ren-1"),
        ("send-first", false, "r8-ren-2"),
    ] {
        let inbox_req = json!({
            "jsonrpc": "2.0", "id": format!("{tag}-inbox"), "method": "tools/call",
            "params": { "name": "airtube_inbox", "arguments": { "channel": "#huge-r8", "unread_only": false, "mark_read": false } }
        });
        let send_req = json!({
            "jsonrpc": "2.0", "id": format!("{tag}-send"), "method": "tools/call",
            "params": { "name": "airtube_send", "arguments": { "to": "@alice", "text": format!("small-{tag}") } }
        });
        let reg_req = json!({
            "jsonrpc": "2.0", "id": format!("{tag}-reg"), "method": "tools/call",
            "params": { "name": "airtube_register", "arguments": { "name": new_name } }
        });
        let batch = if inbox_first {
            json!([inbox_req, send_req, reg_req])
        } else {
            json!([send_req, reg_req, inbox_req])
        };
        mcp.send_raw(&batch);
        let resp = mcp.read_value_timeout(Duration::from_secs(10));
        let arr = resp.as_array().expect("expected batch array");
        let inbox_item = arr.iter().find(|v| v["id"] == format!("{tag}-inbox")).unwrap();
        assert_eq!(inbox_item["error"]["code"], -32603, "expected inbox item to be reduced");

        let send_item = arr.iter().find(|v| v["id"] == format!("{tag}-send")).unwrap();
        assert!(send_item.get("error").is_none(), "ordinary send lost receipt: {send_item}");
        assert_eq!(send_item["result"]["isError"], false);
        let body: Value =
            serde_json::from_str(send_item["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert!(body["capsule"]["id"].as_str().unwrap().starts_with("cap_"));

        let reg_item = arr.iter().find(|v| v["id"] == format!("{tag}-reg")).unwrap();
        assert!(reg_item.get("error").is_none(), "register lost receipt: {reg_item}");
        assert_eq!(reg_item["result"]["isError"], false);
    }

    // 3. Historical 12 MiB plain-text capsule injected into SQLite is spilled directly to CAS by daemon (P1-2)
    let big12m = "H".repeat(12 * 1024 * 1024 - 1024);
    let big_parts = serde_json::to_string(&json!([{"kind": "text", "text": big12m}])).unwrap();
    {
        let conn = Connection::open(env.dir.join("airtube.db")).unwrap();
        conn.execute(
            "INSERT INTO capsules (id, from_agent, to_target, created_at, parts_json)
             VALUES ('cap_HIST_12M', 'alice', '@r8-ren-2', '2026-12-25T10:00:00Z', ?1)",
            rusqlite::params![big_parts],
        )
        .unwrap();
    }
    let hist_in = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 50, "method": "tools/call",
        "params": { "name": "airtube_inbox", "arguments": { "limit": 1, "unread_only": true, "mark_read": true } }
    }));
    assert_eq!(hist_in["result"]["isError"], false);
    let hist_body: Value =
        serde_json::from_str(hist_in["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let blob_path = hist_body["capsules"][0]["parts"][1]["path"].as_str().unwrap();
    assert_eq!(std::fs::read_to_string(blob_path).unwrap(), big_parts);

    let _ = std::fs::remove_dir_all(&work);
}

#[test]
fn e2e_round11_export_path_bound_utf8_agent_norm_and_thread_validation() {
    let env = TestEnv::start();
    let work = std::env::temp_dir().join(format!("airtube-r11-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&work).unwrap();

    // 1. Historical emoji role (100 emojis = 400 bytes) + 33 capabilities normalized safely on read (P2-3)
    let emoji_role = "🔥".repeat(100);
    let many_caps: Vec<String> = (0..33).map(|i| format!("cap-{i}")).collect();
    {
        let conn = Connection::open(env.dir.join("airtube.db")).unwrap();
        conn.execute(
            "INSERT INTO agents (name, harness, status, role, cwd, capabilities_json, last_seen)
             VALUES ('hist-emoji', 'claude', 'online', ?1, '/tmp', ?2, '2026-12-25T10:00:00Z')",
            rusqlite::params![emoji_role, serde_json::to_string(&many_caps).unwrap()],
        )
        .unwrap();
        // Also insert a historical parent with invalid thread_id grammar (P2-5)
        conn.execute(
            r#"INSERT INTO capsules (id, from_agent, to_target, thread_id, created_at, parts_json)
             VALUES ('cap_BAD_THREAD_PARENT', 'alice', '@hist-emoji', 'bad thread!', '2026-12-25T10:00:00Z', '[{"kind":"text","text":"hi"}]')"#,
            [],
        )
        .unwrap();
    }

    let mut mcp = McpHarness::spawn(&env, "claude", Some("hist-emoji"), Some(&work));
    mcp.initialize();

    // Subsequent rename must succeed (emoji role & 33 caps were normalized to valid byte/count limits!)
    let ren = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "airtube_register", "arguments": { "name": "hist-emoji-2" } }
    }));
    assert_eq!(ren["result"]["isError"], false);

    // airtube_agents must succeed cleanly
    let agents = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "airtube_agents", "arguments": {} }
    }));
    assert_eq!(agents["result"]["isError"], false);

    // 2. Reply to parent with invalid thread_id='bad thread!' must NOT inherit invalid thread_id (P2-5)
    let rep = env
        .cmd()
        .args([
            "--json-out", "send", "@alice", "reply-body", "--from", "hist-emoji-2",
            "--reply-to", "cap_BAD_THREAD_PARENT",
        ])
        .output()
        .unwrap();
    assert!(rep.status.success());
    let rep_json: Value = serde_json::from_slice(&rep.stdout).unwrap();
    assert_eq!(rep_json["thread_id"], "cap_BAD_THREAD_PARENT");

    // 3. Export with >4096-byte dest_path rejected cleanly with -32602 BEFORE writing (P1-1)
    let b = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "airtube_blob_save", "arguments": { "name": "a.txt", "text": "abc" } }
    }));
    let b_json: Value = serde_json::from_str(b["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let blob_id = b_json["blob"]["blob_id"].as_str().unwrap();
    let huge_path = format!("{}/{}", "/".repeat(5000), "x.txt");
    let bad_exp = mcp.rpc(json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "airtube_blob_save", "arguments": { "blob_id": blob_id, "dest_path": huge_path } }
    }));
    assert_eq!(bad_exp["error"]["code"], -32602);

    // 4. CLI blob get must protect daemon's authoritative data_dir even when client AIRTUBE_DATA_DIR differs
    let fake_client_dir = std::env::temp_dir().join(format!("airtube-fake-cli-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&fake_client_dir).unwrap();
    let cli_evil = Command::new(bin())
        .args([
            "--no-autostart", "blob", "get", blob_id,
            "-o", env.dir.join("wake.json").to_str().unwrap(), "--overwrite",
        ])
        .env("HOME", env.sock.parent().unwrap().join("home"))
        .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
        .env_remove("CODEX_HOME")
        .env("AIRTUBE_SOCKET", &env.sock)
        .env("AIRTUBE_DATA_DIR", &fake_client_dir)
        .output()
        .unwrap();
    assert!(!cli_evil.status.success(), "CLI blob get bypassed daemon data_dir protection!");
    assert!(!env.dir.join("wake.json").exists());
    let _ = std::fs::remove_dir_all(&fake_client_dir);

    let _ = std::fs::remove_dir_all(&work);
}
