//! App notifications must originate inside the host's sidecar environment.
use crate::paths::{AirTubePaths, effective_uid};
use anyhow::{Result, ensure};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

// Linux abstract sockets disappear on last close. Never unlink another server's file.
fn address() -> PathBuf {
    use sha2::{Digest, Sha256};
    let path = AirTubePaths::resolve().socket_path;
    let absolute = std::path::absolute(&path).unwrap_or(path);
    let digest = Sha256::digest(absolute.as_os_str().as_encoded_bytes());
    PathBuf::from(format!("\0airtube.ag.{}.{digest:x}", effective_uid()))
}

pub async fn notify(id: &str, name: &str) -> Result<()> {
    timeout(Duration::from_secs(15), async {
        let mut conn = UnixStream::connect(address()).await?;
        ensure!(
            conn.peer_cred()?.uid() == effective_uid(),
            "wrong sidecar uid"
        );
        conn.write_all(format!("{id} {name}").as_bytes()).await?;
        conn.shutdown().await?;
        ensure!(conn.read_u8().await? == 1, "agentapi rejected notification");
        Ok(())
    })
    .await?
}

async fn handle(mut conn: UnixStream) -> Result<()> {
    ensure!(
        conn.peer_cred()?.uid() == effective_uid(),
        "wrong daemon uid"
    );
    let mut msg = String::new();
    (&mut conn).take(257).read_to_string(&mut msg).await?;
    ensure!(msg.len() <= 256, "oversized notification");
    let (id, name) = msg
        .split_once(' ')
        .ok_or_else(|| anyhow::anyhow!("invalid notice"))?;
    ensure!(
        crate::delivery::conversation_uuid(id),
        "invalid conversation ID"
    );
    let name = crate::protocol::validate_agent_name(name)?;
    let text = format!(
        "[AirTube] New mail for @{name}. Use airtube_inbox(as_agent='{name}'). If not registered, first call airtube_register(name='{name}', session_ref='{id}') only if your current Conversation ID equals {id}. Reply using airtube_send(as_agent='{name}', reply_to=<capsule id>, to=<sender>) if needed."
    );
    let status = tokio::process::Command::new("agentapi")
        .args(["send-message", id, &text])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await?;
    conn.write_u8(u8::from(status.success())).await?;
    Ok(())
}

pub async fn serve() -> Result<()> {
    ensure!(
        std::env::var_os("ANTIGRAVITY_LS_ADDRESS").is_some(),
        "must run inside Antigravity"
    );
    let listener = UnixListener::bind(address())?;
    let limit = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
    loop {
        let permit = limit.clone().acquire_owned().await?;
        let (conn, _) = listener.accept().await?;
        tokio::spawn(async move {
            let _permit = permit;
            if !matches!(
                timeout(Duration::from_secs(12), handle(conn)).await,
                Ok(Ok(()))
            ) {
                eprintln!("AirTube: Antigravity notification failed");
            }
        });
    }
}
