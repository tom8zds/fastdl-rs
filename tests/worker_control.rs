//! A dropped coordinator must release its network worker even before a server
//! has returned any headers. The server deliberately stays silent throughout.
use anyhow::{Context, Result, ensure};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::Command,
    time::timeout,
};

#[tokio::test]
async fn closed_control_pipe_interrupts_a_stalled_request() -> Result<()> {
    let file = tempfile::NamedTempFile::new()?;
    file.as_file().set_len(64)?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_fastdl-rs"))
        .args(["worker"])
        .arg(file.path())
        .env("FASTDL_RS_LOCAL_WORKERS", "1")
        .env("FASTDL_RS_SOURCE_IP", "not-an-ip")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut pipe = child.stdin.take().context("missing worker control pipe")?;
    let request = serde_json::json!({"Range":{
        "url":format!("http://{}/stalled",server.local_addr()?),
        "start":0,"end":63,"size":64,"validator":"\"original\""
    }});
    pipe.write_all(format!("{request}\n").as_bytes()).await?;
    let mut socket = BufReader::new(timeout(Duration::from_secs(5), server.accept()).await??.0);
    timeout(Duration::from_secs(3), async {
        let mut raw = String::new();
        while !raw.ends_with("\r\n\r\n") {
            ensure!(socket.read_line(&mut raw).await? > 0, "request ended early");
        }
        assert!(raw.to_ascii_lowercase().contains("range: bytes=0-63"));
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    drop(pipe);
    let status = timeout(Duration::from_secs(3), child.wait()).await??;
    ensure!(status.success(), "worker failed to stop cleanly");
    assert_eq!(std::fs::read(file.path())?, [0u8; 64]);
    Ok(())
}

async fn request_headers(socket: &mut BufReader<tokio::net::TcpStream>) -> Result<String> {
    let mut raw = String::new();
    while !raw.ends_with("\r\n\r\n") {
        ensure!(socket.read_line(&mut raw).await? > 0, "request ended early");
    }
    Ok(raw.to_ascii_lowercase())
}

#[tokio::test]
async fn yield_stops_partial_writer_before_ack_and_worker_can_be_reused() -> Result<()> {
    timeout(Duration::from_secs(8), async {
        const BLOCK: usize = 1024 * 1024;
        let file = tempfile::NamedTempFile::new()?;
        file.as_file().set_len((BLOCK+64) as u64)?;
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let mut child = Command::new(env!("CARGO_BIN_EXE_fastdl-rs"))
            .arg("worker").arg(file.path())
            .env("FASTDL_RS_LOCAL_WORKERS","1")
            .kill_on_drop(true).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
        let mut pipe = child.stdin.take().context("missing control pipe")?;
        let mut replies = BufReader::new(child.stdout.take().context("missing responses")?).lines();
        let url = format!("http://{}/object", server.local_addr()?);
        let command = |start: usize| format!("{}\n",serde_json::json!({"Range":{
            "url":url, "start":start, "end":BLOCK+63,"size":BLOCK+64,"validator":"\"v1\""
        }}));
        pipe.write_all(command(0).as_bytes()).await?;
        let mut first = BufReader::new(server.accept().await?.0);
        request_headers(&mut first).await?;
        let headers = |start:usize| format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{}/{}\r\nETag: \"v1\"\r\n\r\n",
            BLOCK + 64 - start, BLOCK+63, BLOCK+64);
        first.get_mut().write_all(headers(0).as_bytes()).await?;
        let update = |line: Option<String>| -> Result<usize> {
            let event:serde_json::Value = serde_json::from_str(&line.context("missing progress frame")?)?;
            ensure!(event["Progress"]["bounded"] == true, "expected exact framing");
            Ok(event["Progress"]["bytes"].as_u64().context("missing byte count")? as usize)
        };
        assert_eq!(update(replies.next_line().await?)?,0);
        first.get_mut().write_all(&vec![0xab;BLOCK]).await?;
        while update(replies.next_line().await?)? < BLOCK {}
        pipe.write_all(b"\"Yield\"\n").await?;
        assert_eq!(replies.next_line().await?.as_deref(),Some("\"Yielded\""));

        // After ACK, even if the first origin can still transmit, it cannot
        // modify the suffix currently being written by the next assignment.
        pipe.write_all(command(BLOCK).as_bytes()).await?;
        let mut second = BufReader::new(server.accept().await?.0);
        assert!(request_headers(&mut second).await?.contains(&format!("range: bytes={BLOCK}-")));
        second.get_mut().write_all(headers(BLOCK).as_bytes()).await?;
        second.get_mut().write_all(&[0xcd;64]).await?;
        assert_eq!(update(replies.next_line().await?)?,0);
        let done:serde_json::Value = serde_json::from_str(&replies.next_line().await?.context("missing result")?)?;
        assert_eq!(done["Done"]["bytes"],64);
        let _ = first.get_mut().write_all(&[0xfe;64]).await;

        // A late Yield racing with a completed request has its own ACK.
        pipe.write_all(b"\"Yield\"\n").await?;
        assert_eq!(replies.next_line().await?.as_deref(),Some("\"Yielded\""));
        drop(pipe);
        ensure!(child.wait().await?.success(), "worker failed to exit");
        let result=std::fs::read(file.path())?;
        assert!(result[..BLOCK].iter().all(|&byte|byte==0xab));
        assert_eq!(&result[BLOCK..], &[0xcd;64]);
        Ok::<_,anyhow::Error>(())
    }).await?
}

#[tokio::test]
async fn requested_source_binding_fails_closed_before_worker_loop() -> Result<()> {
    let file = tempfile::NamedTempFile::new()?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_fastdl-rs"))
        .args(["worker"])
        .arg(file.path())
        .env("FASTDL_RS_SOURCE_IP", "not-an-ip")
        .kill_on_drop(true)
        .spawn()?;
    let status = timeout(Duration::from_secs(3), child.wait()).await??;
    ensure!(!status.success(), "invalid source binding was accepted");
    Ok(())
}
