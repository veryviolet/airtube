use rusqlite::Connection;
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_airtube"))
}

struct TestEnv {
    dir: PathBuf,
    home: PathBuf,
    bin_dir: PathBuf,
    data_dir: PathBuf,
    sock: PathBuf,
    log_file: PathBuf,
    daemon: Option<Child>,
}

impl TestEnv {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "airtube-delivery-{}-{}-{}",
            tag,
            std::process::id(),
            ulid::Ulid::new()
        ));
        let home = dir.join("home");
        let bin_dir = dir.join("bin");
        let data_dir = dir.join("data");
        let sock = dir.join("run/airtube.sock");
        let log_file = dir.join("delivery.jsonl");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&bin_dir).unwrap();
        fs::create_dir_all(&data_dir).unwrap();
        Self {
            dir,
            home,
            bin_dir,
            data_dir,
            sock,
            log_file,
            daemon: None,
        }
    }

    /// Structured newline-safe JSONL mock CLI (records exact [name, ...argv] per invocation).
    fn write_mock_cli(&self, name: &str, sleep_ms: u64) {
        let p = self.bin_dir.join(name);
        let sleep_py = if sleep_ms > 0 {
            format!("import time; time.sleep({:.3}); ", (sleep_ms as f64) / 1000.0)
        } else {
            String::new()
        };
        let script = format!(
            "#!/usr/bin/env python3\nimport json, sys, fcntl\n{sleep_py}rec = json.dumps({{\"bin\": \"{name}\", \"argv\": sys.argv[1:]}}) + \"\\n\"\nwith open(\"{log}\", \"a\") as f:\n    fcntl.flock(f, fcntl.LOCK_EX)\n    f.write(rec)\n    f.flush()\n",
            log = self.log_file.display()
        );
        fs::write(&p, script).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn path_env(&self) -> String {
        let cur = std::env::var("PATH").unwrap_or_default();
        format!("{}:{cur}", self.bin_dir.display())
    }

    fn start_daemon(&mut self) {
        let child = Command::new(bin())
            .arg("daemon")
            .env("HOME", &self.home)
            .env("PATH", self.path_env())
            .env("AIRTUBE_DATA_DIR", &self.data_dir)
            .env("AIRTUBE_SOCKET", &self.sock)
            .env_remove("AIRTUBE_DISABLE_NATIVE_DELIVERY")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.daemon = Some(child);
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if self.sock.exists() {
                let ok = self.cli().args(["status"]).output().is_ok_and(|o| o.status.success());
                if ok {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("daemon failed to start");
    }

    fn stop_daemon(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn cli(&self) -> Command {
        let mut c = Command::new(bin());
        c.env("HOME", &self.home)
            .env("PATH", self.path_env())
            .env("AIRTUBE_DATA_DIR", &self.data_dir)
            .env("AIRTUBE_SOCKET", &self.sock)
            .arg("--no-autostart");
        c
    }

    fn read_records(&self) -> Vec<Value> {
        fs::read_to_string(&self.log_file)
            .unwrap_or_default()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }

    fn wait_records(&self, pred: impl Fn(&[Value]) -> bool, timeout: Duration) -> Vec<Value> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let recs = self.read_records();
            if pred(&recs) {
                return recs;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        self.read_records()
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        self.stop_daemon();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn mcp_call(stdin: &mut impl Write, reader: &mut BufReader<impl std::io::Read>, req: Value) -> Value {
    writeln!(stdin, "{}", serde_json::to_string(&req).unwrap()).unwrap();
    stdin.flush().unwrap();
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "unexpected MCP EOF");
        let v: Value = serde_json::from_str(line.trim()).unwrap();
        if v.get("id").is_some() {
            return v;
        }
    }
}

fn init_mcp(stdin: &mut impl Write, reader: &mut BufReader<impl std::io::Read>) {
    let r = mcp_call(
        stdin,
        reader,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "1.0" }
            }
        }),
    );
    assert!(r.get("result").is_some());
    writeln!(
        stdin,
        "{}",
        serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .unwrap()
    )
    .unwrap();
    stdin.flush().unwrap();
}

#[test]
fn native_delivery_across_all_harnesses_and_v2_migration_and_debounce() {
    let mut env = TestEnv::new("all");
    for cli in ["codex", "openclaw", "kimi", "claude", "grok", "agy"] {
        env.write_mock_cli(cli, 0);
    }

    let codex_dir = env.home.join(".codex");
    fs::create_dir_all(&codex_dir).unwrap();
    let cdb = Connection::open(codex_dir.join("state_5.sqlite")).unwrap();
    cdb.execute_batch(
        "CREATE TABLE threads (id TEXT PRIMARY KEY, cwd TEXT, source TEXT, archived INTEGER, updated_at INTEGER, name TEXT);
         INSERT INTO threads VALUES ('00000000-1111-4222-8333-444444444444', '/tmp/proj-nest', 'vscode', 0, 1000, NULL);
         INSERT INTO threads VALUES ('ambig-1', '/tmp/proj-shared', 'vscode', 0, 1000, NULL);
         INSERT INTO threads VALUES ('ambig-2', '/tmp/proj-shared', 'vscode', 0, 2000, NULL);",
    )
    .unwrap();
    drop(cdb);

    // Seed a v2 AirTube DB with pre-existing DemoReviewer registration and mail (no session_ref column yet!)
    let adb = Connection::open(env.data_dir.join("airtube.db")).unwrap();
    adb.execute_batch(
        "CREATE TABLE blobs (blob_id TEXT PRIMARY KEY, sha256 TEXT NOT NULL UNIQUE, name TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, path TEXT NOT NULL, width INTEGER, height INTEGER, created_at TEXT NOT NULL);
         CREATE TABLE reads (agent TEXT NOT NULL, capsule_id TEXT NOT NULL, read_at TEXT NOT NULL, PRIMARY KEY (agent, capsule_id));
         CREATE TABLE agents (name TEXT PRIMARY KEY, harness TEXT NOT NULL, status TEXT NOT NULL, role TEXT, cwd TEXT, capabilities_json TEXT NOT NULL, last_seen TEXT NOT NULL);
         CREATE TABLE capsules (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, from_agent TEXT NOT NULL, to_target TEXT NOT NULL, thread_id TEXT, reply_to TEXT, created_at TEXT NOT NULL, ttl_sec INTEGER, parts_json TEXT NOT NULL);
         INSERT INTO agents VALUES ('DemoReviewer', 'codex', 'offline', NULL, '/tmp/proj-nest', '[]', '2026-12-25T20:00:00Z');
         INSERT INTO agents VALUES ('AmbigAgent', 'codex', 'offline', NULL, '/tmp/proj-shared', '[]', '2026-12-25T20:00:00Z');
         INSERT INTO capsules (id, from_agent, to_target, thread_id, reply_to, created_at, ttl_sec, parts_json)
         VALUES ('cap_old_1', 'DemoBuilder', '@DemoReviewer', NULL, NULL, '2026-12-25T20:00:00Z', NULL, '[{\"kind\":\"text\",\"text\":\"preserved mail\"}]');
         PRAGMA user_version = 2;",
    )
    .unwrap();
    drop(adb);

    env.start_daemon();

    // 1. Verify v2->v3 preserved existing agent & mail
    let inbox_out = env
        .cli()
        .args(["--json-out", "inbox", "--agent", "DemoReviewer", "--no-mark-read"])
        .output()
        .unwrap();
    assert!(inbox_out.status.success());
    assert!(String::from_utf8_lossy(&inbox_out.stdout).contains("preserved mail"));

    // 2. Burst of 3 messages -> 1 coalesced codex queue --thread ... --resume,
    //    AND verify untrusted message body ("SECRET_BODY_DO_NOT_LEAK") is NOT embedded in argv!
    for i in 0..3 {
        let s = env
            .cli()
            .args([
                "send",
                "@DemoReviewer",
                &format!("SECRET_BODY_DO_NOT_LEAK {i}"),
                "--from",
                "DemoBuilder",
            ])
            .output()
            .unwrap();
        assert!(s.status.success());
    }
    let recs = env.wait_records(
        |r| r.iter().any(|v| v["bin"] == "codex"),
        Duration::from_secs(5),
    );
    let codex_recs: Vec<&Value> = recs.iter().filter(|v| v["bin"] == "codex").collect();
    assert_eq!(codex_recs.len(), 1, "expected 1 coalesced codex delivery, got: {recs:?}");
    let argv = codex_recs[0]["argv"].as_array().unwrap();
    assert_eq!(argv[0], "queue");
    assert_eq!(argv[1], "--thread");
    assert_eq!(argv[2], "00000000-1111-4222-8333-444444444444");
    assert_eq!(argv[3], "--message");
    assert!(!argv[4].as_str().unwrap().contains("SECRET_BODY_DO_NOT_LEAK"));
    assert_eq!(argv[5], "--resume");

    // 3. Ambiguous 2 Codex threads sharing /tmp/proj-shared MUST NOT dispatch to either thread (P0-2)
    assert!(
        env.cli()
            .args(["send", "@AmbigAgent", "do not misroute", "--from", "DemoBuilder"])
            .output()
            .unwrap()
            .status
            .success()
    );
    std::thread::sleep(Duration::from_millis(500));
    let recs_after_ambig = env.read_records();
    assert!(
        !recs_after_ambig
            .iter()
            .any(|v| v["argv"].to_string().contains("ambig-")),
        "ambiguous cwd must not auto-route: {recs_after_ambig:?}"
    );

    let conv = env.home.join(".gemini/antigravity-cli/conversations");
    fs::create_dir_all(&conv).unwrap();
    fs::write(conv.join("00000000-0000-4000-8000-000000000005.db"), "").unwrap();
    // 4. Register OpenClaw, Kimi, Claude, Grok agents and verify native delivery to each
    for (name, harness, sref) in [
        ("DemoBuilder", "openclaw", "agent:main:dashboard:sample"),
        ("KimiDev", "kimicode", "kimi-sess-42"),
        ("ClaudeDev", "claude", "claude-sess-99"),
        ("Gravity", "antigravity", "00000000-0000-4000-8000-000000000005"),
        ("GrokDev", "grok", "grok-sess-77"),
    ] {
        assert!(
            env.cli()
                .args(["register", name, "--harness", harness, "--session-ref", sref])
                .output()
                .unwrap()
                .status
                .success()
        );
        assert!(
            env.cli()
                .args(["send", &format!("@{name}"), "hello native", "--from", "DemoReviewer"])
                .output()
                .unwrap()
                .status
                .success()
        );
    }

    let recs_all = env.wait_records(
        |r| ["openclaw", "kimi", "claude", "agy", "grok"].iter().all(|b| r.iter().any(|v| v["bin"] == *b)),
        Duration::from_secs(5),
    );
    assert!(recs_all.iter().any(|v| {
        v["bin"] == "agy" && v["argv"][0] == "--conversation"
            && v["argv"][1] == "00000000-0000-4000-8000-000000000005" && v["argv"][4] == "-p"
    }));
    assert!(recs_all.iter().any(|v| {
        v["bin"] == "openclaw"
            && v["argv"][0] == "agent"
            && v["argv"][1] == "--session-key"
            && v["argv"][2] == "agent:main:dashboard:sample"
            && v["argv"][3] == "--message"
            && v["argv"][4] == "AirTube · @DemoReviewer → @DemoBuilder · Check your AirTube inbox and reply if needed."
    }));
    assert!(recs_all.iter().any(|v| {
        v["bin"] == "kimi" && v["argv"][0] == "-S" && v["argv"][1] == "kimi-sess-42" && v["argv"][2] == "-p"
    }));
    assert!(recs_all.iter().any(|v| {
        v["bin"] == "claude" && v["argv"][0] == "--resume" && v["argv"][1] == "claude-sess-99" && v["argv"][2] == "-p"
    }));
    assert!(recs_all.iter().any(|v| {
        v["bin"] == "grok" && v["argv"][0] == "--resume" && v["argv"][1] == "grok-sess-77" && v["argv"][2] == "-p"
    }));

    // 5. Changing harness from codex -> claude MUST invalidate old codex session_ref (P0-2)
    assert!(
        env.cli()
            .args(["register", "DemoReviewer", "--harness", "claude", "--force"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let ag_out = env.cli().args(["--json-out", "agents"]).output().unwrap();
    let ag_json: Value = serde_json::from_slice(&ag_out.stdout).unwrap();
    let rn = ag_json["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == "DemoReviewer")
        .unwrap();
    assert_eq!(rn["harness"], "claude");
    assert!(rn.get("session_ref").is_none(), "stale codex session_ref survived harness change: {rn}");

    // 6. Shared OpenClaw MCP:
    //    - explicit 'openclaw-project' is NOT treated as ephemeral (P1-8)
    //    - sibling 'Sketch' joins without disconnecting 'openclaw-project'
    //    - role-only update preserves explicit session_ref (P0-2)
    //    - as_agent for unowned identity ('DemoReviewer') is REJECTED (P1-3)
    //    - daemon restart transparently reconnects and restores BOTH owned identities (P1-4, P1-5)
    let mut mcp = Command::new(bin())
        .args(["mcp", "--harness", "openclaw"])
        .env("HOME", &env.home)
        .env("PATH", env.path_env())
        .env("AIRTUBE_DATA_DIR", &env.data_dir)
        .env("AIRTUBE_SOCKET", &env.sock)
        .env("AIRTUBE_DISABLE_NATIVE_DELIVERY", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = mcp.stdin.take().unwrap();
    let mut reader = BufReader::new(mcp.stdout.take().unwrap());
    init_mcp(&mut stdin, &mut reader);

    let r1 = mcp_call(
        &mut stdin,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "airtube_register",
                "arguments": { "name": "openclaw-project", "session_ref": "agent:main:dashboard:proj" }
            }
        }),
    );
    assert_eq!(r1["result"]["isError"], json!(false));

    // Role-only update preserves explicit session_ref
    let r1b = mcp_call(
        &mut stdin,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 21,
            "method": "tools/call",
            "params": {
                "name": "airtube_whoami",
                "arguments": { "role": "lead" }
            }
        }),
    );
    assert_eq!(r1b["result"]["isError"], json!(false));
    assert!(r1b["result"]["content"][0]["text"].as_str().unwrap().contains("agent:main:dashboard:proj"));

    // Register sibling 'Sketch' -> 'openclaw-project' must remain connected
    let r2 = mcp_call(
        &mut stdin,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "airtube_register",
                "arguments": { "name": "Sketch", "session_ref": "agent:main:dashboard:sketch" }
            }
        }),
    );
    assert_eq!(r2["result"]["isError"], json!(false));

    // Impersonating unowned agent via as_agent MUST fail (P1-3)
    let r_imp = mcp_call(
        &mut stdin,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 31,
            "method": "tools/call",
            "params": {
                "name": "airtube_inbox",
                "arguments": { "as_agent": "DemoReviewer" }
            }
        }),
    );
    assert!(r_imp.get("error").is_some(), "unowned as_agent must be rejected: {r_imp}");

    // Restart daemon while MCP is alive -> reconnect restores BOTH openclaw-project and Sketch!
    env.stop_daemon();
    env.start_daemon();

    let r3 = mcp_call(
        &mut stdin,
        &mut reader,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "airtube_agents", "arguments": {} }
        }),
    );
    assert_eq!(r3["result"]["isError"], json!(false));
    let parsed: Value = serde_json::from_str(r3["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let agents = parsed["agents"].as_array().unwrap();
    let proj = agents.iter().find(|a| a["name"] == "openclaw-project").unwrap();
    let sketch = agents.iter().find(|a| a["name"] == "Sketch").unwrap();
    assert_eq!(proj["connected"], json!(true), "openclaw-project lost!");
    assert_eq!(sketch["connected"], json!(true), "Sketch lost!");

    drop(stdin);
    let _ = mcp.wait();
    let _ = Path::new(&env.dir);
}

#[test]
fn delivery_queues_beyond_semaphore_and_fails_closed_on_malformed_wake_json() {
    let mut env = TestEnv::new("queue");
    env.write_mock_cli("codex", 150);
    env.start_daemon();

    // 10 simultaneous targets (> MAX_CONCURRENT_DELIVERIES=8): ALL 10 must be delivered (P1-6)
    for i in 0..10 {
        let name = format!("Agent{i}");
        assert!(
            env.cli()
                .args(["register", &name, "--harness", "codex", "--session-ref", &format!("thr-{i}")])
                .output()
                .unwrap()
                .status
                .success()
        );
        assert!(
            env.cli()
                .args(["send", &format!("@{name}"), "go", "--from", "Dispatcher"])
                .output()
                .unwrap()
                .status
                .success()
        );
    }

    let recs = env.wait_records(|r| r.len() >= 10, Duration::from_secs(10));
    assert_eq!(recs.len(), 10, "expected all 10 queued targets to be delivered, got {}", recs.len());

    // Verbose 1 MiB stderr from mock harness must NOT stall the semaphore (P1-6)
    let noisy_p = env.bin_dir.join("kimi");
    let noisy_script = format!(
        "#!/usr/bin/env python3\nimport json, sys, fcntl\nsys.stderr.write('E' * (1024 * 1024))\nsys.stderr.flush()\nwith open(\"{log}\", \"a\") as f:\n    fcntl.flock(f, fcntl.LOCK_EX)\n    f.write(json.dumps({{\"bin\": \"kimi\", \"argv\": sys.argv[1:]}}) + \"\\n\")\n",
        log = env.log_file.display()
    );
    fs::write(&noisy_p, noisy_script).unwrap();
    fs::set_permissions(&noisy_p, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        env.cli()
            .args(["register", "NoisyKimi", "--harness", "kimicode", "--session-ref", "kimi-noisy-1"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        env.cli()
            .args(["send", "@NoisyKimi", "go noisy", "--from", "Dispatcher"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let recs_noisy = env.wait_records(
        |r| r.iter().any(|v| v["bin"] == "kimi"),
        Duration::from_secs(5),
    );
    assert!(recs_noisy.iter().any(|v| v["bin"] == "kimi"), "verbose stderr stalled delivery!");

    // Dangling symlink wake.json must FAIL CLOSED (Hardening)
    let wake_path = env.data_dir.join("wake.json");
    std::os::unix::fs::symlink(env.dir.join("nonexistent-target"), &wake_path).unwrap();
    assert!(
        env.cli()
            .args(["register", "SymlinkTarget", "--harness", "codex", "--session-ref", "thr-symlink"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        env.cli()
            .args(["send", "@SymlinkTarget", "should not fire", "--from", "Dispatcher"])
            .output()
            .unwrap()
            .status
            .success()
    );
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !env.read_records().iter().any(|v| v["argv"].to_string().contains("thr-symlink")),
        "dangling wake.json symlink fell through to native delivery!"
    );
    let _ = fs::remove_file(&wake_path);

    // Malformed wake.json must FAIL CLOSED and NOT fall through to native delivery
    fs::write(env.data_dir.join("wake.json"), "{ invalid json").unwrap();
    fs::set_permissions(env.data_dir.join("wake.json"), fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        env.cli()
            .args(["register", "ClosedTarget", "--harness", "codex", "--session-ref", "thr-closed"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        env.cli()
            .args(["send", "@ClosedTarget", "should not fire", "--from", "Dispatcher"])
            .output()
            .unwrap()
            .status
            .success()
    );
    std::thread::sleep(Duration::from_millis(600));
    let recs_after = env.read_records();
    assert!(
        !recs_after.iter().any(|v| v["argv"].to_string().contains("thr-closed")),
        "malformed wake.json fell through to native delivery!"
    );
}

#[test]
fn antigravity_mcp_only_binds_full_conversation_ids() {
    let mut env = TestEnv::new("agy-id");
    env.start_daemon();
    let id = "00000000-0000-4000-8000-000000000005";
    for (name, value) in [("Valid", Some(id)), ("Prefix", Some("f7ebf570")), ("Missing", None)] {
        let mut cmd = env.cli();
        cmd.args(["mcp", "--harness", "antigravity"])
            .env_remove("ANTIGRAVITY_CONVERSATION_ID");
        if let Some(v) = value {
            cmd.env("ANTIGRAVITY_CONVERSATION_ID", v);
        }
        let mut child = cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        init_mcp(&mut input, &mut output);
        let reply = mcp_call(&mut input, &mut output, json!({
            "jsonrpc":"2.0", "id":2, "method":"tools/call",
            "params":{"name":"airtube_register", "arguments":{"name":name}}
        }));
        let list = env.cli().args(["--json-out", "agents"]).output().unwrap();
        drop(input);
        let _ = child.kill();
        let _ = child.wait();
        let parsed: Value = serde_json::from_slice(&list.stdout).unwrap();
        let agent = parsed["agents"].as_array().unwrap().iter().find(|a| a["name"] == name)
            .unwrap_or_else(|| panic!("registration failed: {reply}"));
        assert_eq!(agent["session_ref"].as_str(), value.filter(|s| *s == id));
    }
}

#[test]
fn antigravity_app_uses_sidecar_without_cli_fallback() {
    let mut env = TestEnv::new("agapp");
    env.write_mock_cli("agentapi", 0);
    env.write_mock_cli("agy", 0);
    let id = "00000000-0000-4000-8000-000000000003";
    let both = "00000000-0000-4000-8000-000000000004";
    for profile in ["antigravity", "antigravity-cli"] {
        let dir = env.home.join(".gemini").join(profile).join("conversations");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(format!("{both}.db")), "").unwrap();
        if profile == "antigravity" {
            fs::write(dir.join(format!("{id}.db")), "").unwrap();
        }
    }
    env.start_daemon();
    let mut bridge = env.cli().arg("antigravity-sidecar")
        .env("ANTIGRAVITY_LS_ADDRESS", "test").spawn().unwrap();
    for (name, session) in [("Duplicate", both), ("ShortId", "af1a"), ("AppName", id)] {
        assert!(env.cli().args(["register", name, "--harness", "antigravity", "--session-ref", session]).output().unwrap().status.success());
        assert!(env.cli().args(["send", &format!("@{name}"), "not-for-argv", "--from", "Src"]).output().unwrap().status.success());
    }
    let recs = env.wait_records(|r| !r.is_empty(), Duration::from_secs(5));
    let _ = bridge.kill();
    let _ = bridge.wait();
    assert_eq!(recs.len(), 1, "{recs:?}");
    assert_eq!(recs[0]["bin"], "agentapi");
    assert_eq!(recs[0]["argv"][0], "send-message");
    assert_eq!(recs[0]["argv"][1], id);
    assert!(recs[0]["argv"][2].as_str().unwrap().contains("@AppName"));
    assert!(!recs[0].to_string().contains("not-for-argv"));
}

#[test]
fn antigravity_ownership_is_bound_to_conversation_not_just_name() {
    let mut env = TestEnv::new("agid");
    env.start_daemon();
    let id = "00000000-0000-4000-8000-000000000001";
    let other = "00000000-0000-4000-8000-000000000002";
    let open = |value: Option<&str>| {
        let mut cmd = env.cli();
        cmd.args(["mcp", "--harness", "antigravity", "--agent", "Live"])
            .env_remove("ANTIGRAVITY_CONVERSATION_ID");
        if let Some(v) = value { cmd.env("ANTIGRAVITY_CONVERSATION_ID", v); }
        let mut child = cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        init_mcp(&mut input, &mut output);
        (child, input, output)
    };
    let (mut owner, mut stdin, mut stdout) = open(Some(id));
    for (uuid, denied) in [(id, false), (other, true)] {
        let (mut child, mut input, mut output) = open(Some(uuid));
        let r = mcp_call(&mut input, &mut output, json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
            "params":{"name":"airtube_inbox","arguments":{"as_agent":"Live"}}}));
        drop(input);
        child.wait().unwrap();
        assert_eq!(r.get("error").is_some() || r["result"]["isError"] == true, denied, "{r}");
    }
    let mut joined = env.cli().args(["mcp", "--harness", "antigravity"]).env_remove("AIRTUBE_AGENT")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    let mut input = joined.stdin.take().unwrap();
    let mut output = BufReader::new(joined.stdout.take().unwrap());
    init_mcp(&mut input, &mut output);
    for (uuid, denied) in [(id, false), (other, true)] {
        let r = mcp_call(&mut input, &mut output, json!({"jsonrpc":"2.0","id":uuid,"method":"tools/call",
            "params":{"name":"airtube_register","arguments":{"name":"Live","session_ref":uuid}}}));
        assert_eq!(r.get("error").is_some() || r["result"]["isError"] == true, denied, "{r}");
    }
    drop(input);
    joined.wait().unwrap();
    let reg = mcp_call(&mut stdin, &mut stdout, json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
        "params":{"name":"airtube_register","arguments":{"name":"Sibling","session_ref":other}}}));
    assert_eq!(reg["result"]["isError"], false, "{reg}");
    for (name, uuid, denied) in [("Live", other, true), ("Sibling", id, true),
                                 ("Live", id, false), ("Sibling", other, false)] {
        let r = mcp_call(&mut stdin, &mut stdout, json!({"jsonrpc":"2.0","id":5,"method":"tools/call",
            "params":{"name":"airtube_register","arguments":{"name":name,"session_ref":uuid}}}));
        assert_eq!(r.get("error").is_some() || r["result"]["isError"] == true, denied, "{r}");
    }
    let r = mcp_call(&mut stdin, &mut stdout, json!({"jsonrpc":"2.0","id":3,"method":"tools/call",
        "params":{"name":"airtube_inbox","arguments":{}}}));
    assert!(r.to_string().contains("as_agent is required"), "{r}");
    let r = mcp_call(&mut stdin, &mut stdout, json!({"jsonrpc":"2.0","id":4,"method":"tools/call",
        "params":{"name":"airtube_whoami","arguments":{"session_ref":other}}}));
    assert!(r.to_string().contains("name is required"), "{r}");
    drop(stdin);
    owner.wait().unwrap();
    let (mut fresh, input, _out) = open(None);
    let list = env.cli().args(["--json-out", "agents"]).output().unwrap();
    let parsed: Value = serde_json::from_slice(&list.stdout).unwrap();
    let live = parsed["agents"].as_array().unwrap().iter().find(|a| a["name"] == "Live").unwrap();
    drop(input);
    fresh.wait().unwrap();
    assert!(live["session_ref"].is_null(), "{live}");
}
