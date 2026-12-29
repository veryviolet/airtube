use crate::blobs::export_blob_safe;
use crate::client::Client;
use crate::daemon;
use crate::install::{self, HarnessTarget, InstallOptions, UninstallOptions};
use crate::mcp::{self, McpConfig};
use crate::paths::AirTubePaths;
use crate::protocol::{Capsule, Part, Request, Response};
use crate::wake::{load_wake_config, remove_wake_hook, set_wake_hook};
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Parser, Debug)]
#[command(
    name = "airtube",
    version,
    about = "Fast local multimodal message, data, image, and file bus for AI agent harnesses"
)]
pub struct Cli {
    /// Do not auto-start the local daemon if it is not running
    #[arg(long, global = true)]
    pub no_autostart: bool,

    /// Emit raw JSON output instead of human-friendly formatting
    #[arg(long, global = true)]
    pub json_out: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Run the local AirTube daemon (Unix socket + SQLite + CAS blob store)
    Daemon,
    /// Internal notification bridge launched by Antigravity App
    AntigravitySidecar,

    /// Show daemon status and storage statistics
    Status,

    /// List connected and known local agents
    Agents,

    /// Register or update an agent's metadata
    Register {
        name: String,
        #[arg(long, default_value = "cli")]
        harness: String,
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        session_ref: Option<String>,
        #[arg(long = "cap")]
        capabilities: Vec<String>,
        #[arg(long)]
        force: bool,
    },

    /// Manage trusted local wake hooks (stored in 0600 wake.json, never exposed to MCP)
    Wake {
        #[command(subcommand)]
        action: WakeAction,
    },

    /// Send a capsule (text, JSON data, files/images) to @agent, #channel, or @*
    Send {
        /// Target: @agent, #channel, or @*
        to: String,
        /// Text message body
        text: Option<String>,
        /// Sender name
        #[arg(long, env = "AIRTUBE_AGENT", default_value = "human")]
        from: String,
        /// Structured JSON payload (literal JSON or @path/to/file.json)
        #[arg(long = "data")]
        data_json: Option<String>,
        /// Attach local files or images (repeatable)
        #[arg(short = 'f', long = "file")]
        files: Vec<PathBuf>,
        /// Forward existing sha256 blob IDs (repeatable)
        #[arg(long = "blob")]
        blob_ids: Vec<String>,
        /// Reply to a specific capsule ID
        #[arg(long)]
        reply_to: Option<String>,
        /// Wait up to N seconds for a reply to this capsule
        #[arg(long)]
        wait: Option<u64>,
    },

    /// Read messages from an agent inbox or a #channel
    Inbox {
        #[arg(long, env = "AIRTUBE_AGENT", default_value = "human")]
        agent: String,
        #[arg(long)]
        channel: Option<String>,
        /// Include already-read messages
        #[arg(long)]
        all: bool,
        /// Do not mark fetched messages as read
        #[arg(long)]
        no_mark_read: bool,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        since_id: Option<String>,
        #[arg(long)]
        since_seq: Option<i64>,
    },

    /// Block until a matching capsule arrives
    Wait {
        #[arg(long, env = "AIRTUBE_AGENT", default_value = "human")]
        agent: String,
        #[arg(long)]
        channel: Option<String>,
        #[arg(long)]
        reply_to: Option<String>,
        #[arg(long)]
        since_id: Option<String>,
        #[arg(long)]
        since_seq: Option<i64>,
        #[arg(long, default_value_t = 30)]
        timeout: u64,
    },

    /// Live-tail incoming capsules in the terminal
    Watch {
        #[arg(long)]
        agent: Option<String>,
        #[arg(long)]
        channel: Option<String>,
        #[arg(long)]
        since_seq: Option<i64>,
    },

    /// Content-addressed blob store commands
    Blob {
        #[command(subcommand)]
        action: BlobAction,
    },

    /// Run stdio MCP server bridge for an AI harness
    Mcp {
        /// Optional fixed agent name (if omitted, assigns a unique session name until airtube_register is called)
        #[arg(long, env = "AIRTUBE_AGENT")]
        agent: Option<String>,
        #[arg(long, env = "AIRTUBE_HARNESS", default_value = "mcp")]
        harness: String,
        #[arg(long)]
        role: Option<String>,
        #[arg(long = "cap")]
        capabilities: Vec<String>,
    },

    /// Print ready-to-use MCP configuration snippets for supported harnesses
    Setup {
        /// Harness name (claude, codex, openclaw, kimicode, grok, zcode, antigravity)
        #[arg(long, default_value = "claude")]
        harness: String,
        /// Optional fixed agent name (omit to let each window auto-name and register from chat)
        #[arg(long)]
        agent: Option<String>,
    },

    /// Automatically install AirTube MCP server into harness config(s) with safe merge and backup
    Install {
        /// Target harness (claude, codex, grok, openclaw, kimicode, zcode, antigravity, or all)
        #[arg(value_enum)]
        target: HarnessTarget,
        /// Preview changes without modifying any files
        #[arg(long)]
        dry_run: bool,
        /// Override path to the airtube binary written into harness config
        #[arg(long)]
        bin: Option<PathBuf>,
        /// Optional fixed --agent name (omit for automatic collision-free session names)
        #[arg(long)]
        agent: Option<String>,
        /// MCP server entry key name
        #[arg(long, default_value = "airtube")]
        server_name: String,
        /// Override target config file path (cannot be used with 'all')
        #[arg(long)]
        config: Option<PathBuf>,
        /// With 'all', also create config files for harnesses not yet detected on this machine
        #[arg(long)]
        create_missing: bool,
        /// Replace an existing non-AirTube MCP server entry with the same name
        #[arg(long)]
        force: bool,
    },

    /// Remove AirTube MCP server entry from harness config(s) with safe backup
    Uninstall {
        /// Target harness (claude, codex, grok, openclaw, kimicode, zcode, antigravity, or all)
        #[arg(value_enum)]
        target: HarnessTarget,
        /// Preview removals without modifying any files
        #[arg(long)]
        dry_run: bool,
        /// MCP server entry key name to remove
        #[arg(long, default_value = "airtube")]
        server_name: String,
        /// Override target config file path (cannot be used with 'all')
        #[arg(long)]
        config: Option<PathBuf>,
        /// Remove an existing non-AirTube MCP server entry with the same name
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand, Debug)]
pub enum WakeAction {
    /// Set a trusted wake command argv for an agent (pass after '--')
    Set {
        agent: String,
        #[arg(long)]
        cwd: Option<String>,
        #[arg(required = true, last = true)]
        argv: Vec<String>,
    },
    /// Remove a wake hook for an agent
    Remove { agent: String },
    /// List configured wake hooks
    List,
}

#[derive(Subcommand, Debug)]
pub enum BlobAction {
    /// Ingest a local file into the CAS blob store
    Put {
        path: PathBuf,
        #[arg(long)]
        name: Option<String>,
    },
    /// Show metadata and local path for a blob ID
    Info { blob_id: String },
    /// Export a blob to a destination file path
    Get {
        blob_id: String,
        #[arg(short = 'o', long = "out")]
        out: PathBuf,
        /// Overwrite existing destination file
        #[arg(long)]
        overwrite: bool,
    },
}

fn timeout_sec_to_ms(sec: u64) -> Result<u64> {
    let clamped = sec.clamp(1, 300);
    clamped
        .checked_mul(1000)
        .ok_or_else(|| anyhow::anyhow!("timeout overflow"))
}

pub async fn run(cli: Cli) -> Result<()> {
    let paths = AirTubePaths::resolve();
    let autostart = !cli.no_autostart;

    match cli.command {
        Commands::Daemon => daemon::run_daemon(paths).await,
        Commands::AntigravitySidecar => crate::antigravity::serve().await,
        Commands::Mcp {
            agent,
            harness,
            role,
            capabilities,
        } => {
            mcp::run_mcp(
                paths,
                McpConfig {
                    agent,
                    harness,
                    role,
                    capabilities,
                    autostart,
                },
            )
            .await
        }
        Commands::Wake { action } => match action {
            WakeAction::Set { agent, cwd, argv } => {
                set_wake_hook(&paths, &agent, argv, cwd)?;
                println!("Configured wake hook for @{agent}");
                Ok(())
            }
            WakeAction::Remove { agent } => {
                let removed = remove_wake_hook(&paths, &agent)?;
                println!(
                    "{}",
                    if removed {
                        format!("Removed wake hook for @{agent}")
                    } else {
                        format!("No wake hook configured for @{agent}")
                    }
                );
                Ok(())
            }
            WakeAction::List => {
                let cfg = load_wake_config(&paths.wake_config_path)?;
                println!("{}", serde_json::to_string_pretty(&cfg)?);
                Ok(())
            }
        },
        Commands::Setup { harness, agent } => {
            let exe = std::env::current_exe()
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_else(|_| "airtube".to_string());
            let mut args = vec!["mcp".to_string(), "--harness".to_string(), harness];
            if let Some(a) = agent {
                args.push("--agent".to_string());
                args.push(a);
            }
            println!("# AirTube MCP snippet (Claude Code / Codex / OpenClaw / KimiCode / Grok / zcode / Antigravity)");
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "mcpServers": {
                        "airtube": {
                            "command": exe,
                            "args": args
                        }
                    }
                }))?
            );
            Ok(())
        }
        Commands::Install {
            target,
            dry_run,
            bin,
            agent,
            server_name,
            config,
            create_missing,
            force,
        } => {
            let items = install::run_install(InstallOptions {
                target,
                bin_path: bin,
                agent,
                server_name,
                config_override: config,
                dry_run,
                create_missing,
                force,
            })?;
            if cli.json_out {
                println!("{}", serde_json::to_string_pretty(&items)?);
            } else {
                for item in &items {
                    let bak = item
                        .backup_path
                        .as_deref()
                        .map(|b| format!(" (backup: {b})"))
                        .unwrap_or_default();
                    let note = item
                        .note
                        .as_deref()
                        .map(|n| format!(" — {n}"))
                        .unwrap_or_default();
                    println!(
                        "{:<10} {:<15} {}{}{}",
                        item.harness, item.status, item.config_path, bak, note
                    );
                }
            }
            Ok(())
        }
        Commands::Uninstall {
            target,
            dry_run,
            server_name,
            config,
            force,
        } => {
            let items = install::run_uninstall(UninstallOptions {
                target,
                server_name,
                config_override: config,
                dry_run,
                force,
            })?;
            if cli.json_out {
                println!("{}", serde_json::to_string_pretty(&items)?);
            } else {
                for item in &items {
                    let bak = item
                        .backup_path
                        .as_deref()
                        .map(|b| format!(" (backup: {b})"))
                        .unwrap_or_default();
                    println!("{:<10} {:<15} {}{}", item.harness, item.status, item.config_path, bak);
                }
            }
            Ok(())
        }
        Commands::Status => {
            let mut client = Client::connect(&paths, autostart).await?;
            let resp = client.call(&Request::Status).await?;
            if cli.json_out {
                println!("{}", serde_json::to_string_pretty(&resp)?);
            } else if let Response::Status { stats } = resp {
                println!("AirTube daemon PID : {}", stats.pid);
                println!("Socket             : {}", stats.socket_path);
                println!("Data dir           : {}", stats.data_dir);
                println!(
                    "Counts             : {} capsules, {} blobs, {} agents ({} online)",
                    stats.capsules_count,
                    stats.blobs_count,
                    stats.agents_count,
                    stats.connected_agents
                );
            }
            Ok(())
        }
        Commands::Agents => {
            let mut client = Client::connect(&paths, autostart).await?;
            let resp = client.call(&Request::ListAgents).await?;
            if cli.json_out {
                println!("{}", serde_json::to_string_pretty(&resp)?);
            } else if let Response::Agents { agents } = resp {
                if agents.is_empty() {
                    println!("No agents registered yet.");
                } else {
                    for a in agents {
                        let dot = if a.connected { "●" } else { "○" };
                        let wake = a
                            .session_ref
                            .as_deref()
                            .map(|sr| format!("  session={sr}"))
                            .unwrap_or_default();
                        let role = a
                            .role
                            .as_deref()
                            .map(|r| format!("  role={r:?}"))
                            .unwrap_or_default();
                        println!(
                            "{dot} @{:<16} harness={:<10} status={:<8}{}{}",
                            a.name, a.harness, a.status, wake, role
                        );
                    }
                }
            }
            Ok(())
        }
        Commands::Register {
            name,
            harness,
            role,
            session_ref,
            capabilities,
            force,
        } => {
            let mut client = Client::connect(&paths, autostart).await?;
            let cwd = std::env::current_dir()
                .ok()
                .map(|p| p.to_string_lossy().to_string());
            let resp = client
                .call(&Request::Register {
                    name,
                    harness,
                    status: "online".to_string(),
                    role,
                    cwd,
                    session_ref,
                    capabilities: if capabilities.is_empty() { None } else { Some(capabilities) },
                    force,
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            Ok(())
        }
        Commands::Send {
            to,
            text,
            from,
            data_json,
            files,
            blob_ids,
            reply_to,
            wait,
        } => {
            let mut client = Client::connect(&paths, autostart).await?;
            let mut parts: Vec<Part> = Vec::new();

            if let Some(t) = text
                && !t.is_empty() {
                    parts.push(Part::Text { text: t });
                }
            if let Some(raw_data) = data_json {
                let json_str = if let Some(path) = raw_data.strip_prefix('@') {
                    std::fs::read_to_string(path)
                        .with_context(|| format!("failed to read JSON file {path}"))?
                } else {
                    raw_data
                };
                let data: serde_json::Value =
                    serde_json::from_str(&json_str).context("invalid JSON in --data")?;
                parts.push(Part::Data {
                    data,
                    media_type: "application/json".to_string(),
                });
            }
            for f in files {
                let abs = if f.is_absolute() {
                    f.clone()
                } else {
                    std::env::current_dir()?.join(&f)
                };
                let resp = client
                    .call(&Request::PutBlobFile {
                        source_path: abs.to_string_lossy().to_string(),
                        name: None,
                    })
                    .await?;
                if let Response::Blob { blob } = resp {
                    parts.push(Part::from_blob(&blob));
                }
            }
            for bid in blob_ids {
                let resp = client
                    .call(&Request::GetBlobInfo { blob_id: bid })
                    .await?;
                if let Response::Blob { blob } = resp {
                    parts.push(Part::from_blob(&blob));
                }
            }
            if parts.is_empty() {
                bail!("nothing to send: provide text, --data, --file, or --blob");
            }

            let resp = client
                .call(&Request::Send {
                    from: from.clone(),
                    to,
                    parts,
                    reply_to,
                    thread_id: None,
                    ttl_sec: None,
                })
                .await?;

            let Response::Capsule { capsule } = resp else {
                bail!("unexpected response from daemon");
            };

            if let Some(wait_sec) = wait {
                let timeout_ms = timeout_sec_to_ms(wait_sec)?;
                let reply = client
                    .call(&Request::Wait {
                        agent: Some(from.clone()),
                        channel: None,
                        reply_to: Some(capsule.id.clone()),
                        since_id: None,
                        since_seq: Some(capsule.seq),
                        timeout_ms,
                    })
                    .await?;
                // Flush stdout BEFORE calling MarkRead so a broken pipe never consumes unread replies
                {
                    let mut out = std::io::stdout().lock();
                    if cli.json_out {
                        writeln!(
                            out,
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "sent": capsule,
                                "reply": reply
                            }))?
                        )?;
                    } else {
                        writeln!(out, "Sent {} -> {}", capsule.id, capsule.to)?;
                        match &reply {
                            Response::Capsule { capsule: r } => write_capsule(&mut out, r)?,
                            Response::Timeout => writeln!(out, "(timed out waiting for reply)")?,
                            other => writeln!(out, "{other:?}")?,
                        }
                    }
                    out.flush()?;
                }
                if let Response::Capsule { capsule: ref r } = reply {
                    client
                        .call(&Request::MarkRead {
                            agent: from,
                            capsule_ids: vec![r.id.clone()],
                        })
                        .await?;
                }
                return Ok(());
            }

            if cli.json_out {
                println!("{}", serde_json::to_string_pretty(&capsule)?);
            } else {
                println!("Sent {} ({} -> {})", capsule.id, capsule.from, capsule.to);
            }
            Ok(())
        }
        Commands::Inbox {
            agent,
            channel,
            all,
            no_mark_read,
            limit,
            since_id,
            since_seq,
        } => {
            let mut client = Client::connect(&paths, autostart).await?;
            let resp = client
                .call(&Request::Inbox {
                    agent: Some(agent.clone()),
                    channel,
                    unread_only: !all,
                    mark_read: false,
                    limit,
                    since_id,
                    since_seq,
                })
                .await?;
            // Flush stdout BEFORE calling MarkRead so broken pipe never loses unread messages
            {
                let mut out = std::io::stdout().lock();
                if cli.json_out {
                    writeln!(out, "{}", serde_json::to_string_pretty(&resp)?)?;
                } else if let Response::Capsules { ref capsules, has_more } = resp {
                    if capsules.is_empty() {
                        writeln!(out, "(empty)")?;
                    } else {
                        for c in capsules {
                            write_capsule(&mut out, c)?;
                        }
                        if has_more {
                            writeln!(
                                out,
                                "(more messages available; pass --since-seq {} to paginate)",
                                capsules.last().map(|c| c.seq).unwrap_or(0)
                            )?;
                        }
                    }
                }
                out.flush()?;
            }
            if !no_mark_read
                && let Response::Capsules { ref capsules, .. } = resp
                    && !capsules.is_empty() {
                        let ids: Vec<String> = capsules.iter().map(|c| c.id.clone()).collect();
                        client
                            .call(&Request::MarkRead {
                                agent,
                                capsule_ids: ids,
                            })
                            .await?;
                    }
            Ok(())
        }
        Commands::Wait {
            agent,
            channel,
            reply_to,
            since_id,
            since_seq,
            timeout,
        } => {
            let mut client = Client::connect(&paths, autostart).await?;
            let timeout_ms = timeout_sec_to_ms(timeout)?;
            let resp = client
                .call(&Request::Wait {
                    agent: Some(agent.clone()),
                    channel,
                    reply_to,
                    since_id,
                    since_seq,
                    timeout_ms,
                })
                .await?;
            {
                let mut out = std::io::stdout().lock();
                if cli.json_out {
                    writeln!(out, "{}", serde_json::to_string_pretty(&resp)?)?;
                } else {
                    match &resp {
                        Response::Capsule { capsule } => write_capsule(&mut out, capsule)?,
                        Response::Timeout => writeln!(out, "(timeout)")?,
                        other => writeln!(out, "{other:?}")?,
                    }
                }
                out.flush()?;
            }
            if let Response::Capsule { ref capsule } = resp {
                client
                    .call(&Request::MarkRead {
                        agent,
                        capsule_ids: vec![capsule.id.clone()],
                    })
                    .await?;
            }
            Ok(())
        }
        Commands::Watch {
            agent,
            channel,
            since_seq,
        } => {
            let mut client = Client::connect(&paths, autostart).await?;
            let _ = client
                .call(&Request::Subscribe {
                    agent,
                    channel,
                    since_seq,
                })
                .await?;
            eprintln!("Watching AirTube capsules (Ctrl+C to exit)...");
            loop {
                match client.next_event().await? {
                    Some(Response::Event { capsule }) => {
                        let mut out = std::io::stdout().lock();
                        if cli.json_out {
                            writeln!(out, "{}", serde_json::to_string(&capsule)?)?;
                        } else {
                            write_capsule(&mut out, &capsule)?;
                        }
                        out.flush()?;
                    }
                    Some(Response::Error { message }) => bail!("{message}"),
                    Some(other) => bail!("unexpected subscription frame: {other:?}"),
                    None => bail!("daemon closed subscription stream"),
                }
            }
        }
        Commands::Blob { action } => {
            let mut client = Client::connect(&paths, autostart).await?;
            match action {
                BlobAction::Put { path, name } => {
                    let abs = if path.is_absolute() {
                        path
                    } else {
                        std::env::current_dir()?.join(path)
                    };
                    let resp = client
                        .call(&Request::PutBlobFile {
                            source_path: abs.to_string_lossy().to_string(),
                            name,
                        })
                        .await?;
                    println!("{}", serde_json::to_string_pretty(&resp)?);
                }
                BlobAction::Info { blob_id } => {
                    let resp = client.call(&Request::GetBlobInfo { blob_id }).await?;
                    println!("{}", serde_json::to_string_pretty(&resp)?);
                }
                BlobAction::Get {
                    blob_id,
                    out,
                    overwrite,
                } => {
                    // Fetch authoritative daemon storage roots via Status (not client-local env!)
                    let Response::Status { stats } = client.call(&Request::Status).await? else {
                        bail!("unexpected status response from daemon");
                    };
                    let mut prot_bufs = vec![PathBuf::from(&stats.data_dir)];
                    if let Some(sp) = Path::new(&stats.socket_path).parent()
                        && !sp.as_os_str().is_empty() && sp != Path::new("/tmp") {
                            let sb = sp.to_path_buf();
                            if !prot_bufs.contains(&sb) {
                                prot_bufs.push(sb);
                            }
                        }
                    let resp = client.call(&Request::GetBlobInfo { blob_id }).await?;
                    if let Response::Blob { blob } = resp {
                        let prot_refs: Vec<&Path> = prot_bufs.iter().map(PathBuf::as_path).collect();
                        let written = export_blob_safe(
                            Path::new(&blob.path),
                            &out,
                            &prot_refs,
                            None,
                            overwrite,
                        )?;
                        println!(
                            "Saved {} -> {} ({written} bytes)",
                            blob.blob_id,
                            out.display()
                        );
                    }
                }
            }
            Ok(())
        }
    }
}

fn write_capsule<W: Write>(out: &mut W, c: &Capsule) -> std::io::Result<()> {
    let reply_tag = c
        .reply_to
        .as_deref()
        .map(|r| format!(" reply_to={r}"))
        .unwrap_or_default();
    writeln!(
        out,
        "[#{} {}] {} -> {}{} ({})",
        c.seq, c.id, c.from, c.to, reply_tag, c.created_at
    )?;
    for part in &c.parts {
        match part {
            Part::Text { text } => writeln!(out, "  text: {text}")?,
            Part::Data { data, media_type } => {
                writeln!(
                    out,
                    "  data ({media_type}): {}",
                    serde_json::to_string(data).unwrap_or_default()
                )?;
            }
            Part::Blob {
                blob_id,
                name,
                mime,
                size,
                path,
                width,
                height,
            } => {
                let dims = match (width, height) {
                    (Some(w), Some(h)) => format!(" {w}x{h}"),
                    _ => String::new(),
                };
                writeln!(out, "  blob: {name} ({mime}, {size}B{dims}) id={blob_id} path={path}")?;
            }
        }
    }
    Ok(())
}
