//! Linux CLI and private worker entry points.

mod token;
mod worker;
use fastdl_rs::{engine, wire};

use std::{
    ffi::OsString,
    io::{self, BufRead, Write},
    path::PathBuf,
    process::ExitCode,
};

use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand};
use percent_encoding::percent_decode_str;
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;
use url::Url;

#[derive(Parser)]
#[command(
    name = "fastdl-rs",
    version,
    about,
    after_help = "Shorthand: fastdl-rs URL [OUTPUT]"
)]
struct Cli {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Download directly using the standalone engine.
    Get(Get),
    /// Queue a URL with the local daemon and print its GID. The private queue stores the URL.
    Add(Add),
    /// Print the existing WebUI and RPC access token to standard output.
    Token,
    /// List the configured workers without starting a transfer.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Measure transfer rates for the configured workers.
    Benchmark {
        #[arg(long, default_value_t = 15, value_parser = clap::value_parser!(u32).range(5..=30))]
        seconds: u32,
    },
    /// Internal NDJSON transport. No listener is created.
    #[command(hide = true)]
    Worker { file: PathBuf },
    /// Long-lived worker. Only the daemon supplies task file descriptors.
    #[command(hide = true)]
    PoolWorker { socket: PathBuf },
}

#[derive(Args)]
struct Add {
    /// HTTP(S) URL. Use --stdin-url for signed links.
    #[arg(required_unless_present = "stdin_url")]
    url: Option<String>,
    /// Read the URL from one line of standard input, keeping it out of argv.
    #[arg(long, conflicts_with = "url")]
    stdin_url: bool,
    /// Destination directory on the daemon host, absolute or beginning with ~/.
    #[arg(long, value_name = "PATH")]
    dir: Option<String>,
    /// Output filename within that directory.
    #[arg(long, value_name = "NAME")]
    out: Option<String>,
    /// Local FastDL daemon port on 127.0.0.1.
    #[arg(long, default_value_t=8788, value_parser=clap::value_parser!(u16).range(1..))]
    port: u16,
}

#[derive(Args)]
struct Get {
    /// HTTP or HTTPS URL. For signed links, prefer --stdin-url.
    #[arg(required_unless_present = "stdin_url")]
    url: Option<String>,
    /// Output file relative to this directory, or an absolute path.
    #[arg(conflicts_with_all = ["output_file","stdin_url"])]
    output: Option<PathBuf>,
    /// Read a single URL line from standard input.
    #[arg(long, conflicts_with = "url")]
    stdin_url: bool,
    /// Alternative to the positional output argument.
    #[arg(long, value_name = "PATH")]
    output_file: Option<PathBuf>,
    /// Emit structured events as newline-delimited JSON.
    #[arg(long)]
    json: bool,
}

fn normalize_args(args: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    let mut args: Vec<_> = args.into_iter().collect();
    if let Some(first) = args.get(1).and_then(|s| s.to_str())
        && ["https://", "http://"].iter().any(|p| {
            first
                .get(..p.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(p))
        })
    {
        args.insert(1, OsString::from("get"));
    }
    args
}

const URL_LIMIT: usize = 8 * 1024;
async fn stdin_url(cancel: &CancellationToken) -> Result<String> {
    // A daemon may disappear without ever writing its input line. Use a
    // dedicated reader so Tokio can still deliver shutdown signals immediately.
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("fastdl-url".to_owned())
        .spawn(move || {
            let _ = tx.send(read_url(io::stdin().lock()));
        })?;
    tokio::select! {
        result = rx => result.context("URL reader stopped")?,
        _ = cancel.cancelled() => anyhow::bail!("cancelled before receiving the URL"),
    }
}

fn read_url(input: impl BufRead) -> Result<String> {
    let mut s = String::new();
    input.take((URL_LIMIT + 2) as u64).read_line(&mut s)?;
    Ok(s.trim_end_matches(['\r', '\n']).to_owned())
}

fn download_url(raw: &str) -> Result<Url> {
    ensure!(
        !raw.is_empty() && raw.len() <= URL_LIMIT && !raw.chars().any(char::is_control),
        "expected an HTTP(S) URL (max 8 KiB)"
    );
    let url = Url::parse(raw).context("invalid URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.host_str().is_some(),
        "expected an HTTP(S) URL"
    );
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        "embedded credentials are unsupported"
    );
    Ok(url)
}

fn destination(raw: &str, output: Option<PathBuf>) -> Result<PathBuf> {
    let url = download_url(raw)?;
    if let Some(explicit) = output {
        ensure!(
            explicit.file_name().is_some(),
            "expected an output filename"
        );
        return Ok(explicit);
    }
    let tail = url
        .path()
        .rsplit('/')
        .next()
        .filter(|p| !p.is_empty())
        .unwrap_or("download");
    let name = percent_decode_str(tail)
        .decode_utf8()
        .context("expected a UTF-8 filename or --output-file")?;
    ensure!(
        !name.starts_with('.')
            && !name.contains(['/', '\\'])
            && !name.chars().any(char::is_control)
            && name.len() <= 255,
        "unsafe URL filename, specify --output-file explicitly"
    );
    Ok(PathBuf::from(name.as_ref()))
}

/// Submit exactly once. Never echo a daemon reply or URL in diagnostics.
async fn add_job(add: Add, cancel: &CancellationToken) -> Result<()> {
    use serde_json::{Value, json};
    use std::time::Duration;
    const REPLY_LIMIT: usize = 16 * 1024;
    let raw = match add.url {
        Some(raw) => raw,
        None => stdin_url(cancel).await?,
    };
    download_url(&raw)?;
    let mut options = json!({});
    if let Some(dir) = add.dir {
        ensure!(
            dir.len() < 4096
                && !dir.chars().any(char::is_control)
                && (dir.starts_with('/') || dir.starts_with("~/"))
                && !dir.split('/').any(|part| part == ".."),
            "use an absolute directory or a ~/ path"
        );
        options["dir"] = dir.into();
    }
    if let Some(name) = add.out {
        ensure!(
            !name.trim().is_empty()
                && !name.starts_with('.')
                && name.len() <= 255
                && !name.contains(['/', '\\'])
                && !name.chars().any(char::is_control),
            "use a single output filename"
        );
        options["out"] = name.into();
    }
    let token = token::read()?;
    let body = json!({
        "jsonrpc":"2.0", "id":1, "method":"aria2.addUri",
        "params":[format!("token:{token}"), [raw], options]
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(8))
        .build()
        .map_err(|_| anyhow::anyhow!("cannot initialize FastDL client"))?;
    let mut response = client
        .post(format!("http://127.0.0.1:{}/jsonrpc", add.port))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .send()
        .await
        .map_err(|_| {
            anyhow::anyhow!("cannot reach FastDL, check the daemon and queue before retrying")
        })?;
    ensure!(
        response.status() == reqwest::StatusCode::OK,
        "local FastDL RPC request failed"
    );
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow::anyhow!("incomplete FastDL reply"))?
    {
        ensure!(
            buf.len() + chunk.len() <= REPLY_LIMIT,
            "oversized FastDL reply"
        );
        buf.extend_from_slice(&chunk);
    }
    let reply: Value =
        serde_json::from_slice(&buf).map_err(|_| anyhow::anyhow!("invalid FastDL reply"))?;
    ensure!(
        reply["jsonrpc"] == "2.0" && reply["id"] == 1,
        "unexpected FastDL reply"
    );
    ensure!(
        reply.get("error").is_none(),
        "FastDL rejected the download, check the token and destination"
    );
    let gid = reply["result"]
        .as_str()
        .filter(|s| {
            s.len() == 16
                && s.bytes().all(|b| b.is_ascii_hexdigit())
                && !s.eq_ignore_ascii_case(&token)
        })
        .context("invalid FastDL GID")?;
    writeln!(io::stdout().lock(), "{gid}")?;
    Ok(())
}

async fn run(action: Action, cancel: CancellationToken) -> Result<()> {
    match action {
        Action::Worker { file } => worker::serve(file).await,
        Action::PoolWorker { socket } => worker::serve_pool(socket).await,
        Action::Add(add) => tokio::select! {
            result = add_job(add, &cancel) => result,
            _ = cancel.cancelled() => anyhow::bail!("check the queue before retrying"),
        },
        Action::Token => {
            let token = token::read()?;
            writeln!(io::stdout().lock(), "{token}")?;
            Ok(())
        }
        Action::Status { json } => {
            let workers = engine::configured_workers()?;
            if json {
                println!("{}", serde_json::json!({"workers":workers}));
            } else {
                for name in workers {
                    println!("{name} configured");
                }
            }
            Ok(())
        }
        Action::Get(get) => {
            let raw = match get.url {
                Some(url) => url,
                None => stdin_url(&cancel).await?,
            };
            let output = destination(&raw, get.output_file.or(get.output))?;
            engine::download(raw, output, get.json, cancel).await
        }
        Action::Benchmark { seconds } => engine::benchmark(seconds, cancel).await,
    }
}

async fn main_result(action: Action) -> Result<ExitCode> {
    let cancel = CancellationToken::new();
    if matches!(action, Action::Worker { .. } | Action::PoolWorker { .. }) {
        // The native worker supervisor must be able to terminate this worker directly.
        run(action, cancel).await?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let task = run(action, cancel.clone());
    tokio::pin!(task);
    let status = tokio::select! {
        result = &mut task => {
            result?;
            return Ok(ExitCode::SUCCESS);
        }
        _ = interrupt.recv() => 130,
        _ = terminate.recv() => 143,
    };
    // Let the download release its file lock and close any native worker children.
    cancel.cancel();
    if let Err(err) = task.await {
        eprintln!("fastdl-rs: {err:#}");
    }
    Ok(ExitCode::from(status))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    let cli = Cli::parse_from(normalize_args(std::env::args_os()));
    match main_result(cli.action).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("fastdl-rs: {err:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_arguments() -> Result<()> {
        let cli = Cli::try_parse_from([
            "fastdl-rs",
            "get",
            "--json",
            "--stdin-url",
            "--output-file",
            "/tmp/test name",
        ])?;
        let Action::Get(g) = cli.action else {
            anyhow::bail!("expected get")
        };
        assert!(g.json && g.stdin_url);
        assert_eq!(g.output_file, Some(PathBuf::from("/tmp/test name")));
        assert!(
            Cli::try_parse_from(["fastdl-rs", "get", "--stdin-url", "https://invalid.example"])
                .is_err()
        );
        assert_eq!(
            read_url(&b"https://invalid.example/test\r\nignored"[..])?,
            "https://invalid.example/test"
        );
        Ok(())
    }

    #[test]
    fn shorthand_and_filenames() -> Result<()> {
        let cli = Cli::try_parse_from(normalize_args(
            ["fastdl-rs", "https://invalid.example/test.bin", "x"].map(OsString::from),
        ))?;
        assert!(matches!(cli.action, Action::Get(_)));
        assert_eq!(
            destination("https://invalid.example/a%20b?q=foo#bar", None)?,
            PathBuf::from("a b")
        );
        assert_eq!(
            destination("https://invalid.example/", None)?,
            PathBuf::from("download")
        );
        for bad in [
            "file:///etc/shadow",
            "https://invalid.example/.test",
            "https://invalid.example/x%2F..",
            "https://invalid.example/%5C",
            "https://invalid.example/a%00",
            "https://invalid.example/a\n",
        ] {
            assert!(destination(bad, None).is_err());
        }
        Ok(())
    }

    #[test]
    fn hidden_worker_and_benchmark_bounds() {
        assert!(Cli::try_parse_from(["fastdl-rs", "worker", "/output"]).is_ok());
        assert!(Cli::try_parse_from(["fastdl-rs", "pool-worker", "/socket"]).is_ok());
        for (sec, ok) in [("4", false), ("5", true), ("30", true), ("31", false)] {
            assert_eq!(
                Cli::try_parse_from(["fastdl-rs", "benchmark", "--seconds", sec]).is_ok(),
                ok
            );
        }
    }
}
