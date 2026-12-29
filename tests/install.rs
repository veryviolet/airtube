use serde_json::Value;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::process::Command;

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_airtube"))
}

struct FakeHome {
    dir: PathBuf,
}

impl FakeHome {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("airtube-install-test-{}", ulid::Ulid::new()));
        fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }

    fn cmd(&self) -> Command {
        let mut c = Command::new(bin());
        c.env("HOME", &self.dir)
            .env_remove("AIRTUBE_AGENT")
            .env_remove("AIRTUBE_HARNESS");
        c
    }
}

impl Drop for FakeHome {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn install_all_six_harnesses_preserves_existing_content_perms_and_is_idempotent() {
    let home = FakeHome::new();

    // Seed existing configs for claude, codex, grok, openclaw, zcode (leave .kimi absent to test 'all' skip!)
    let claude_path = home.dir.join(".claude.json");
    fs::write(
        &claude_path,
        r#"{"theme":"dark","mcpServers":{"other":{"command":"/bin/true","args":[]}}}"#,
    )
    .unwrap();
    fs::set_permissions(&claude_path, fs::Permissions::from_mode(0o600)).unwrap();

    fs::create_dir_all(home.dir.join(".codex")).unwrap();
    let codex_path = home.dir.join(".codex/config.toml");
    fs::write(
        &codex_path,
        r#"# keep this comment
model = "example-model"

[mcp_servers.existing]
command = "/bin/echo"
args = ["hi"]
"#,
    )
    .unwrap();
    fs::set_permissions(&codex_path, fs::Permissions::from_mode(0o600)).unwrap();

    fs::create_dir_all(home.dir.join(".grok")).unwrap();
    let grok_path = home.dir.join(".grok/config.toml");
    fs::write(&grok_path, r#"# grok top comment
default_model = "grok"
"#).unwrap();

    fs::create_dir_all(home.dir.join(".openclaw")).unwrap();
    let openclaw_path = home.dir.join(".openclaw/openclaw.json");
    fs::write(
        &openclaw_path,
        r#"{"gateway":{"port":3000},"mcp":{"servers":{"keep":{"command":"/bin/true"}}}}"#,
    )
    .unwrap();
    fs::set_permissions(&openclaw_path, fs::Permissions::from_mode(0o600)).unwrap();

    fs::create_dir_all(home.dir.join(".zcode/v2")).unwrap();

    // 1. --dry-run must not modify or create any files
    let dry = home
        .cmd()
        .args(["--json-out", "install", "all", "--dry-run", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(dry.status.success(), "dry-run failed: {}", String::from_utf8_lossy(&dry.stderr));
    let dry_items: Vec<Value> = serde_json::from_slice(&dry.stdout).unwrap();
    assert_eq!(dry_items.len(), 6);
    assert_eq!(
        dry_items.iter().find(|i| i["harness"] == "kimicode").unwrap()["status"],
        "skipped"
    );
    assert!(!home.dir.join(".zcode/v2/mcp.json").exists());

    // 2. Real install all (detected harnesses)
    let inst = home
        .cmd()
        .args(["--json-out", "install", "all", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(inst.status.success(), "install failed: {}", String::from_utf8_lossy(&inst.stderr));
    let items: Vec<Value> = serde_json::from_slice(&inst.stdout).unwrap();
    assert_eq!(items.iter().find(|i| i["harness"] == "claude").unwrap()["status"], "installed");
    assert_eq!(items.iter().find(|i| i["harness"] == "codex").unwrap()["status"], "installed");
    assert_eq!(items.iter().find(|i| i["harness"] == "grok").unwrap()["status"], "installed");
    assert_eq!(items.iter().find(|i| i["harness"] == "openclaw").unwrap()["status"], "installed");
    assert_eq!(items.iter().find(|i| i["harness"] == "zcode").unwrap()["status"], "installed");
    assert_eq!(items.iter().find(|i| i["harness"] == "kimicode").unwrap()["status"], "skipped");

    // Verify claude preserved theme + other server + 0600 permissions + backup created
    let claude_json: Value = serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
    assert_eq!(claude_json["theme"], "dark");
    assert_eq!(claude_json["mcpServers"]["other"]["command"], "/bin/true");
    assert_eq!(claude_json["mcpServers"]["airtube"]["type"], "stdio");
    assert_eq!(claude_json["mcpServers"]["airtube"]["command"], "/usr/local/bin/airtube");
    assert_eq!(fs::metadata(&claude_path).unwrap().permissions().mode() & 0o777, 0o600);
    let claude_bak = items.iter().find(|i| i["harness"] == "claude").unwrap()["backup_path"]
        .as_str()
        .unwrap();
    assert!(PathBuf::from(claude_bak).exists());
    assert_eq!(fs::metadata(claude_bak).unwrap().permissions().mode() & 0o777, 0o600);

    // Verify codex preserved comment, model, and existing mcp_servers + 0600 perms
    let codex_raw = fs::read_to_string(&codex_path).unwrap();
    assert!(codex_raw.contains("# keep this comment"));
    assert!(codex_raw.contains("[mcp_servers.existing]"));
    assert!(codex_raw.contains("[mcp_servers.airtube]"));
    assert_eq!(fs::metadata(&codex_path).unwrap().permissions().mode() & 0o777, 0o600);

    // Verify grok has enabled = true and preserved comment
    let grok_raw = fs::read_to_string(&grok_path).unwrap();
    assert!(grok_raw.contains("# grok top comment"));
    assert!(grok_raw.contains("enabled = true"));

    // Verify openclaw preserved gateway + keep server under mcp.servers
    let oc_json: Value = serde_json::from_str(&fs::read_to_string(&openclaw_path).unwrap()).unwrap();
    assert_eq!(oc_json["gateway"]["port"], 3000);
    assert_eq!(oc_json["mcp"]["servers"]["keep"]["command"], "/bin/true");
    assert_eq!(oc_json["mcp"]["servers"]["airtube"]["command"], "/usr/local/bin/airtube");

    // 3. Idempotency: re-running install all reports 'unchanged' with NO new backups
    let inst2 = home
        .cmd()
        .args(["--json-out", "install", "all", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(inst2.status.success());
    let items2: Vec<Value> = serde_json::from_slice(&inst2.stdout).unwrap();
    for h in ["claude", "codex", "grok", "openclaw", "zcode"] {
        let it = items2.iter().find(|i| i["harness"] == h).unwrap();
        assert_eq!(it["status"], "unchanged", "expected unchanged for {h}");
        assert!(it.get("backup_path").is_none());
    }

    // 4. Explicit kimi/kimicode install creates ~/.kimi-code/mcp.json with 0600
    let kimi = home
        .cmd()
        .args(["--json-out", "install", "kimi", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(kimi.status.success(), "kimi alias install failed: {}", String::from_utf8_lossy(&kimi.stderr));
    let kimi_path = home.dir.join(".kimi-code/mcp.json");
    assert!(kimi_path.exists());
    assert_eq!(fs::metadata(&kimi_path).unwrap().permissions().mode() & 0o777, 0o600);

    // 4b. Legacy ~/.kimi fallback when ~/.kimi-code does not exist
    let legacy_home = FakeHome::new();
    fs::create_dir_all(legacy_home.dir.join(".kimi")).unwrap();
    let legacy_kimi = legacy_home
        .cmd()
        .args(["--json-out", "install", "kimicode", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(legacy_kimi.status.success());
    assert!(legacy_home.dir.join(".kimi/mcp.json").exists());
    assert!(!legacy_home.dir.join(".kimi-code").exists());

    // 5. Uninstall removes ONLY airtube, preserving other servers & comments
    let un = home
        .cmd()
        .args(["--json-out", "uninstall", "all"])
        .output()
        .unwrap();
    assert!(un.status.success());
    let claude_after: Value = serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
    assert!(claude_after["mcpServers"].get("airtube").is_none());
    assert_eq!(claude_after["mcpServers"]["other"]["command"], "/bin/true");
    let codex_after = fs::read_to_string(&codex_path).unwrap();
    assert!(codex_after.contains("# keep this comment"));
    assert!(codex_after.contains("[mcp_servers.existing]"));
    assert!(!codex_after.contains("[mcp_servers.airtube]"));
}

#[test]
fn install_rejects_symlinks_corrupt_configs_and_ambiguous_flags() {
    let home = FakeHome::new();

    // Symlink target refused
    let real_target = home.dir.join("real.json");
    fs::write(&real_target, "{}").unwrap();
    let claude_link = home.dir.join(".claude.json");
    symlink(&real_target, &claude_link).unwrap();

    let sym_res = home
        .cmd()
        .args(["install", "claude", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(!sym_res.status.success(), "symlink config should be rejected");
    assert_eq!(fs::read_to_string(&real_target).unwrap(), "{}");

    // Corrupted TOML refused without overwriting
    fs::create_dir_all(home.dir.join(".codex")).unwrap();
    let codex_path = home.dir.join(".codex/config.toml");
    fs::write(&codex_path, "this is = [not valid toml
").unwrap();
    let bad_toml = home
        .cmd()
        .args(["install", "codex", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(!bad_toml.status.success());
    assert_eq!(fs::read_to_string(&codex_path).unwrap(), "this is = [not valid toml
");

    // --config with 'all' rejected
    let bad_flags = home
        .cmd()
        .args(["install", "all", "--config", "/tmp/foo.json"])
        .output()
        .unwrap();
    assert!(!bad_flags.status.success());
}

#[test]
fn install_concurrency_field_preservation_ancestor_symlink_inline_toml_and_atomic_all() {
    let home = FakeHome::new();

    // 1. Concurrent installs with different server names against the same claude config: BOTH survive (P1-1)
    let claude_path = home.dir.join(".claude.json");
    fs::write(&claude_path, "{}
").unwrap();
    let dir_a = home.dir.clone();
    let dir_b = home.dir.clone();
    let t1 = std::thread::spawn(move || {
        Command::new(bin())
            .env("HOME", &dir_a)
            .args(["install", "claude", "--server-name", "airtube_a", "--bin", "/usr/local/bin/airtube"])
            .output()
            .unwrap()
    });
    let t2 = std::thread::spawn(move || {
        Command::new(bin())
            .env("HOME", &dir_b)
            .args(["install", "claude", "--server-name", "airtube_b", "--bin", "/usr/local/bin/airtube"])
            .output()
            .unwrap()
    });
    assert!(t1.join().unwrap().status.success());
    assert!(t2.join().unwrap().status.success());
    let cj: Value = serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
    assert!(cj["mcpServers"].get("airtube_a").is_some());
    assert!(cj["mcpServers"].get("airtube_b").is_some());

    // 2. Preserve unmanaged fields (env) on reinstall & refuse unrelated entry without --force (P1-2)
    fs::write(
        &claude_path,
        r#"{"mcpServers":{"airtube":{"type":"stdio","command":"/usr/local/bin/airtube","args":["mcp","--harness","claude"],"env":{"AIRTUBE_SOCKET":"/tmp/custom.sock"}},"foreign":{"command":"/bin/other","args":[]}}}"#,
    )
    .unwrap();
    let upd = home
        .cmd()
        .args(["install", "claude", "--bin", "/usr/local/bin/airtube", "--agent", "main"])
        .output()
        .unwrap();
    assert!(upd.status.success());
    let cj2: Value = serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
    assert_eq!(cj2["mcpServers"]["airtube"]["env"]["AIRTUBE_SOCKET"], "/tmp/custom.sock");

    let conflict = home
        .cmd()
        .args(["install", "claude", "--server-name", "foreign", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(!conflict.status.success(), "must refuse overwriting unrelated server without --force");
    let un_conflict = home
        .cmd()
        .args(["uninstall", "claude", "--server-name", "foreign"])
        .output()
        .unwrap();
    assert!(!un_conflict.status.success(), "must refuse removing unrelated server without --force");

    // 3. Ancestor symlink (~/.zcode -> external dir) MUST be rejected on 'install zcode' (P1-3)
    let ext = home.dir.join("external");
    fs::create_dir_all(&ext).unwrap();
    symlink(&ext, home.dir.join(".zcode")).unwrap();
    let zres = home
        .cmd()
        .args(["install", "zcode", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(!zres.status.success(), "install zcode traversed symlinked ~/.zcode!");
    assert!(!ext.join("v2/mcp.json").exists());

    // 4. Bare relative '--config config.toml' works in both dry-run and real install (P2-1)
    let rel_dir = home.dir.join("relwork");
    fs::create_dir_all(&rel_dir).unwrap();
    let rel_dry = Command::new(bin())
        .current_dir(&rel_dir)
        .env("HOME", &home.dir)
        .args(["install", "codex", "--config", "config.toml", "--dry-run", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(rel_dry.status.success());
    let rel_real = Command::new(bin())
        .current_dir(&rel_dir)
        .env("HOME", &home.dir)
        .args(["install", "codex", "--config", "config.toml", "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(rel_real.status.success(), "bare relative --config failed: {}", String::from_utf8_lossy(&rel_real.stderr));
    assert!(rel_dir.join("config.toml").exists());

    // 5. Inline TOML mcp_servers table supported on install and uninstall (P2-3)
    let inline_toml = rel_dir.join("inline.toml");
    fs::write(&inline_toml, r#"mcp_servers = { keep = { command = "/bin/true", args = [] } }"#).unwrap();
    let inl_inst = home
        .cmd()
        .args(["install", "codex", "--config", inline_toml.to_str().unwrap(), "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(inl_inst.status.success(), "inline toml install failed: {}", String::from_utf8_lossy(&inl_inst.stderr));
    let inl_un = home
        .cmd()
        .args(["uninstall", "codex", "--config", inline_toml.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(inl_un.status.success());
    assert!(fs::read_to_string(&inline_toml).unwrap().contains("keep"));

    // 6. Forced replacement inside inline TOML preserves the new airtube entry (P1-1)
    let inline_force = rel_dir.join("inline_force.toml");
    fs::write(&inline_force, r#"mcp_servers = { airtube = { command = "/bin/other" } }"#).unwrap();
    let inf_res = home
        .cmd()
        .args(["install", "codex", "--force", "--config", inline_force.to_str().unwrap(), "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(inf_res.status.success(), "forced inline toml failed: {}", String::from_utf8_lossy(&inf_res.stderr));
    let inf_raw = fs::read_to_string(&inline_force).unwrap();
    assert!(inf_raw.contains("airtube") && inf_raw.contains("/usr/local/bin/airtube"), "inline force lost entry: {inf_raw}");

    // 7. Custom binary name (/opt/airtube-v2) can be reinstalled & uninstalled without --force (P2-1)
    let custom_cfg = rel_dir.join("custom.json");
    assert!(home.cmd().args(["install", "claude", "--config", custom_cfg.to_str().unwrap(), "--bin", "/opt/airtube-v2"]).output().unwrap().status.success());
    assert!(home.cmd().args(["install", "claude", "--config", custom_cfg.to_str().unwrap(), "--bin", "/opt/airtube-v2"]).output().unwrap().status.success());
    assert!(home.cmd().args(["uninstall", "claude", "--config", custom_cfg.to_str().unwrap()]).output().unwrap().status.success());

    // 8. Whitespace-only existing JSON file rejected (P2-4)
    let ws_json = rel_dir.join("ws.json");
    fs::write(&ws_json, "   \n  ").unwrap();
    let ws_res = home
        .cmd()
        .args(["install", "claude", "--config", ws_json.to_str().unwrap(), "--bin", "/usr/local/bin/airtube"])
        .output()
        .unwrap();
    assert!(!ws_res.status.success());
}

#[test]
fn antigravity_empty_config_install_all_and_safe_removal() {
    let home = FakeHome::new();
    let path = home.dir.join(".gemini/config/mcp_config.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, "").unwrap();
    let run = |args: &[&str]| home.cmd().args(args).status().unwrap().success();
    assert!(run(&["uninstall", "antigravity"]));
    assert!(run(&["install", "antigravity", "--dry-run"]));
    assert_eq!(fs::read(&path).unwrap().len(), 0);
    assert!(run(&["install", "all"]));
    let side = home.dir.join(".gemini/config/sidecars/airtube/sidecar.json");
    assert!(side.exists());
    let mut cfg: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(cfg["mcpServers"]["airtube"]["args"], serde_json::json!(["mcp", "--harness", "antigravity"]));
    cfg["mcpServers"]["other"] = serde_json::json!({"command":"other"});
    fs::write(&path, cfg.to_string()).unwrap();
    assert!(run(&["install", "antigravity"]));
    assert!(run(&["uninstall", "antigravity"]));
    assert!(!side.exists());
    let after: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(after["mcpServers"].get("airtube").is_none());
    assert_eq!(after["mcpServers"]["other"], cfg["mcpServers"]["other"]);
    fs::write(&path, "{").unwrap();
    assert!(!run(&["install", "antigravity"]));
    assert_eq!(fs::read_to_string(path).unwrap(), "{");
}

#[test]
fn antigravity_concurrent_bundle_changes_leave_consistent_manifests() {
    let home = FakeHome::new();
    for _ in 0..8 {
        let mut install = home.cmd().args(["install", "antigravity"]).stdout(std::process::Stdio::null()).spawn().unwrap();
        let mut remove = home.cmd().args(["uninstall", "antigravity"]).stdout(std::process::Stdio::null()).spawn().unwrap();
        assert!(install.wait().unwrap().success());
        assert!(remove.wait().unwrap().success());
        let config = home.dir.join(".gemini/config");
        let mcp: Value = serde_json::from_slice(&fs::read(config.join("mcp_config.json")).unwrap()).unwrap();
        assert_eq!(mcp["mcpServers"]["airtube"].is_object(), config.join("sidecars/airtube/sidecar.json").is_file());
    }
}
