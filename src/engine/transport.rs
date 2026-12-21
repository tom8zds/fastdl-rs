//! A warm process owns one HTTP client and no permanent output file.
//! Commands and events use its private pipes. Only the descriptor for the
//! current request crosses the per-process Unix socket.
use super::pool::{WorkerKind, worker_command};
use crate::wire::{Request, Response};
use anyhow::{Context, Result, bail, ensure};
use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
use std::{
    fs::{File, Permissions},
    io::IoSlice,
    mem::MaybeUninit,
    os::{fd::AsFd, unix::fs::PermissionsExt},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Interest, Lines},
    net::{UnixListener, UnixStream},
    process::{Child, ChildStdin, ChildStdout},
    time::timeout,
};
use uuid::Uuid;

pub(super) struct Transport {
    child: Child,
    stdin: Option<ChildStdin>,
    events: Lines<BufReader<ChildStdout>>,
    channel: UnixStream,
}

async fn pair(listener: UnixListener, stdin: &mut ChildStdin) -> Result<UnixStream> {
    // Authenticate the single side channel through the already private pipe.
    // No socket remains reachable by pathname after the handshake.
    let challenge = format!("{}\n", Uuid::new_v4().simple());
    stdin.write_all(challenge.as_bytes()).await?;
    let (mut stream, _) = listener.accept().await?;
    // SAFETY: geteuid has no arguments.
    ensure!(
        stream.peer_cred()?.uid() == unsafe { libc::geteuid() },
        "wrong worker identity"
    );
    let mut hello = [0; 33];
    stream.read_exact(&mut hello).await?;
    ensure!(hello == challenge.as_bytes(), "wrong worker channel");
    Ok(stream)
}

async fn send_file(channel: &UnixStream, file: &File) -> Result<()> {
    let files = [file.as_fd()];
    let mut storage = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut storage);
    ensure!(
        control.push(SendAncillaryMessage::ScmRights(&files)),
        "file control message too large"
    );
    let sent = channel
        .async_io(Interest::WRITABLE, || {
            sendmsg(
                channel,
                &[IoSlice::new(b"F")],
                &mut control,
                SendFlags::NOSIGNAL,
            )
            .map_err(Into::into)
        })
        .await?;
    ensure!(sent == 1, "worker descriptor was not delivered");
    Ok(())
}

// Successful exit confirmation is a write fence for job reassignment.
// Bound both waits even when the local client is shutting down.
async fn stop(child: &mut Child, graceful: bool) -> Result<()> {
    let mut error = None;
    if graceful {
        match timeout(Duration::from_secs(2), child.wait()).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(e)) => error = Some(e),
            Err(_) => {}
        }
    }
    let _ = child.start_kill();
    timeout(Duration::from_secs(2), child.wait())
        .await
        .context("worker stop timed out")??;
    if let Some(error) = error {
        return Err(error).context("could not confirm graceful worker exit");
    }
    Ok(())
}

impl Transport {
    pub(super) async fn spawn(name: &str, local: bool, interface: Option<&str>) -> Result<Self> {
        // Use a short, private pathname for the authenticated AF_UNIX channel.
        let dir = tempfile::Builder::new()
            .prefix("fastdl-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in("/tmp")?;
        let socket = dir.path().join("worker.sock");
        let listener = UnixListener::bind(&socket)?;
        let mut child = worker_command(name, local, interface, WorkerKind::Pool(&socket))?
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("start pool worker")?;
        let mut stdin = child.stdin.take().context("worker stdin unavailable")?;
        let stdout = child.stdout.take().context("worker stdout unavailable")?;
        let result = tokio::select! {
            result = timeout(Duration::from_secs(20), pair(listener, &mut stdin)) =>
                result.context("worker startup timed out").and_then(|v|v),
            _ = child.wait() => Err(anyhow::anyhow!("worker exited at startup")),
        };
        let channel = match result {
            Ok(channel) => channel,
            Err(error) => {
                drop(stdin);
                stop(&mut child, false).await?;
                return Err(error);
            }
        };
        Ok(Self {
            child,
            stdin: Some(stdin),
            events: BufReader::new(stdout).lines(),
            channel,
        })
    }

    /// A single actor owns this operation through completion. Any failure
    /// retires the worker, because a descriptor could already be queued.
    pub(super) async fn send(&mut self, request: &Request, output: Option<&File>) -> Result<()> {
        let stdin = self.stdin.as_mut().context("worker is closed")?;
        let mut line = serde_json::to_vec(request)?;
        line.push(b'\n');
        ensure!(line.len() <= 262144, "oversized pool command");
        timeout(Duration::from_secs(5), async {
            if request.needs_output() {
                send_file(&self.channel, output.context("missing worker output")?).await?;
            }
            stdin.write_all(&line).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("pool request timed out")?
    }

    /// Lines::next_line preserves a partially read reply when the actor's
    /// select receives a cancellation request instead.
    pub(super) async fn next(&mut self) -> Result<Response> {
        let Some(line) = self.events.next_line().await? else {
            bail!("pool worker exited");
        };
        serde_json::from_str(&line).context("malformed pool worker reply")
    }

    pub(super) async fn close(&mut self) -> Result<()> {
        self.stdin.take();
        let _ = self.channel.shutdown().await;
        stop(&mut self.child, true).await
    }
}
