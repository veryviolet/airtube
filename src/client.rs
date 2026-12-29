use crate::daemon::read_line_limited;
use crate::paths::{AirTubePaths, effective_uid};
use crate::protocol::{MAX_FRAME_BYTES, Request, Response};
use anyhow::{Context, Result, bail};
use std::future::Future;
use std::os::unix::process::CommandExt;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot};

pub struct Client {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl Client {
    pub async fn connect(paths: &AirTubePaths, autostart: bool) -> Result<Self> {
        match connect_verified(&paths.socket_path).await {
            Ok(stream) => Ok(Self::from_stream(stream)),
            Err(first_err) => {
                if !autostart {
                    return Err(first_err).with_context(|| {
                        format!(
                            "failed to connect to airtube daemon at {}",
                            paths.socket_path.display()
                        )
                    });
                }
                spawn_daemon(paths)?;
                for _ in 0..40 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    if let Ok(stream) = connect_verified(&paths.socket_path).await {
                        return Ok(Self::from_stream(stream));
                    }
                }
                bail!(
                    "airtube daemon failed to start at {}",
                    paths.socket_path.display()
                );
            }
        }
    }

    fn from_stream(stream: UnixStream) -> Self {
        let (r, w) = stream.into_split();
        Self {
            reader: BufReader::new(r),
            writer: w,
        }
    }

    /// Returns Ok(Response) on wire exchange, or Err(msg) if local pre-validation failed
    /// (without touching the socket) or if transport failed.
    pub async fn call_raw(&mut self, req: &Request) -> Result<Response> {
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        if line.len() > MAX_FRAME_BYTES {
            bail!(
                "serialized request exceeds wire frame limit ({} > {MAX_FRAME_BYTES} bytes)",
                line.len()
            );
        }
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.flush().await?;

        let Some(resp_line) = read_line_limited(&mut self.reader, MAX_FRAME_BYTES).await? else {
            bail!("airtube daemon closed connection");
        };
        let resp: Response = serde_json::from_str(resp_line.trim())
            .with_context(|| "failed to decode daemon response frame")?;
        Ok(resp)
    }

    /// Reads the full wire frame separately from JSON decoding so SessionClient can
    /// distinguish transport failures from recoverable decode errors (P0-2).
    pub async fn call_raw_split(&mut self, req: &Request) -> std::result::Result<Result<Response>, anyhow::Error> {
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        if line.len() > MAX_FRAME_BYTES {
            return Ok(Err(anyhow::anyhow!(
                "serialized request exceeds wire frame limit ({} > {MAX_FRAME_BYTES} bytes)",
                line.len()
            )));
        }
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.flush().await?;

        let Some(resp_line) = read_line_limited(&mut self.reader, MAX_FRAME_BYTES).await? else {
            bail!("airtube daemon closed connection");
        };
        Ok(serde_json::from_str::<Response>(resp_line.trim())
            .with_context(|| "failed to decode daemon response frame"))
    }

    pub async fn call(&mut self, req: &Request) -> Result<Response> {
        let resp = self.call_raw(req).await?;
        match resp {
            Response::Error { message } | Response::Conflict { message } => bail!("{message}"),
            other => Ok(other),
        }
    }

    pub async fn next_event(&mut self) -> Result<Option<Response>> {
        let Some(resp_line) = read_line_limited(&mut self.reader, MAX_FRAME_BYTES).await? else {
            return Ok(None);
        };
        let resp: Response = serde_json::from_str(resp_line.trim())?;
        Ok(Some(resp))
    }
}

async fn connect_verified(socket_path: &std::path::Path) -> Result<UnixStream> {
    let stream = UnixStream::connect(socket_path).await?;
    let cred = stream.peer_cred()?;
    let expected = effective_uid();
    if cred.uid() != expected {
        bail!(
            "refusing daemon at {} owned by uid {} (expected {})",
            socket_path.display(),
            cred.uid(),
            expected
        );
    }
    Ok(stream)
}

#[derive(Clone)]
pub struct SessionClient {
    tx: mpsc::Sender<(Request, oneshot::Sender<Result<Response>>)>,
}

type ReinitFn = Arc<dyn Fn(Client) -> Pin<Box<dyn Future<Output = Result<Client>> + Send>> + Send + Sync>;

fn is_safe_to_retry_after_transport_error(req: &Request) -> bool {
    matches!(
        req,
        Request::Ping
            | Request::Status
            | Request::ListAgents
            | Request::GetAgent { .. }
            | Request::GetBlobInfo { .. }
            | Request::Inbox { .. }
            | Request::GetCapsule { .. }
            | Request::Heartbeat { .. }
            | Request::MarkRead { .. }
    )
}

impl SessionClient {
    pub fn with_reconnect<F, Fut>(
        client: Client,
        paths: AirTubePaths,
        autostart: bool,
        reinit: F,
    ) -> Self
    where
        F: Fn(Client) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Client>> + Send + 'static,
    {
        let reinit_fn: ReinitFn = Arc::new(move |c| Box::pin(reinit(c)));
        Self::spawn_actor(client, Some((paths, autostart, reinit_fn)))
    }

    fn spawn_actor(
        mut client: Client,
        reconnect_cfg: Option<(AirTubePaths, bool, ReinitFn)>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<(Request, oneshot::Sender<Result<Response>>)>(128);
        tokio::spawn(async move {
            while let Some((req, reply_tx)) = rx.recv().await {
                match serde_json::to_string(&req) {
                    Ok(s) if s.len() + 1 > MAX_FRAME_BYTES => {
                        let _ = reply_tx.send(Err(anyhow::anyhow!(
                            "request exceeds wire frame limit ({} > {MAX_FRAME_BYTES} bytes)",
                            s.len() + 1
                        )));
                        continue;
                    }
                    Err(e) => {
                        let _ = reply_tx.send(Err(e.into()));
                        continue;
                    }
                    Ok(_) => {}
                }

                match client.call_raw_split(&req).await {
                    Ok(decoded_res) => {
                        let _ = reply_tx.send(decoded_res);
                    }
                    Err(transport_err) => {
                        if let Some((ref paths, autostart, ref reinit_fn)) = reconnect_cfg
                            && let Ok(new_client) = Client::connect(paths, autostart).await
                            && let Ok(reinitialized) = reinit_fn(new_client).await
                        {
                            client = reinitialized;
                            // Only replay strictly read-only / idempotent requests; NEVER replay
                            // non-idempotent mutations (Send, Register, Rename, PutBlob*) whose
                            // commit outcome before the disconnect is unknown (P0-1).
                            if is_safe_to_retry_after_transport_error(&req) {
                                match client.call_raw_split(&req).await {
                                    Ok(decoded_res) => {
                                        let _ = reply_tx.send(decoded_res);
                                        continue;
                                    }
                                    Err(retry_err) => {
                                        let _ = reply_tx.send(Err(retry_err));
                                        continue;
                                    }
                                }
                            }
                        }
                        let _ = reply_tx.send(Err(transport_err));
                        if reconnect_cfg.is_none() {
                            break;
                        }
                    }
                }
            }
        });
        Self { tx }
    }

    pub async fn call_raw(&self, req: Request) -> Result<Response> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send((req, reply_tx))
            .await
            .map_err(|_| anyhow::anyhow!("airtube session client closed"))?;
        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("airtube session client dropped response"))?
    }

    pub async fn call(&self, req: Request) -> Result<Response> {
        let resp = self.call_raw(req).await?;
        match resp {
            Response::Error { message } | Response::Conflict { message } => bail!("{message}"),
            other => Ok(other),
        }
    }
}

fn spawn_daemon(paths: &AirTubePaths) -> Result<()> {
    paths.ensure_dirs()?;
    let exe = std::env::current_exe().context("cannot determine current airtube executable")?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("daemon")
        .env("AIRTUBE_SOCKET", &paths.socket_path)
        .env("AIRTUBE_DATA_DIR", &paths.data_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // Detach into its own session so the daemon survives parent harness exit
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    cmd.spawn().context("failed to spawn airtube daemon")?;
    Ok(())
}
