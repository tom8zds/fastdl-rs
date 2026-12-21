//! Web and JSON-RPC daemon with one persistent worker pool shared by all active jobs.
#[path = "../discard.rs"]
mod discard;
#[path = "web/http.rs"]
mod http;
#[path = "web/progress.rs"]
mod progress;
#[path = "web/rpc.rs"]
mod rpc;
#[path = "web/runner.rs"]
mod runner;
#[path = "web/state.rs"]
mod state;
#[path = "../token.rs"]
mod token;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use state::App;
use std::net::SocketAddrV4;
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(
    version,
    about = "Run FastDL Rust with a private job queue and HTTP RPC endpoint"
)]
struct Args {
    /// Loopback address and port for the isolated preview.
    #[arg(long, default_value = "127.0.0.1:8788")]
    listen: Vec<SocketAddrV4>,
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut listeners = Vec::new();
    for addr in args.listen {
        ensure!(addr.ip().is_loopback(), "unsupported listen address");
        listeners.push(
            TcpListener::bind(addr)
                .await
                .with_context(|| format!("binding {addr}"))?,
        );
    }
    let app = App::new()?;
    let stop = CancellationToken::new();
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut tasks = JoinSet::new();
    for listener in listeners {
        let addr = listener.local_addr()?;
        let router = http::router(app.clone(), addr);
        let shutdown = stop.clone().cancelled_owned();
        eprintln!("FastDL Rust listening on http://{addr}");
        tasks.spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown)
                .await
                .context("HTTP server failed")
        });
    }
    let mut worker = tokio::spawn(runner::queue_loop(app.clone(), stop.clone()));
    let result = tokio::select! {
        _=term.recv()=>Ok(()),
        _=interrupt.recv()=>Ok(()),
        queued=&mut worker=>{
            stop.cancel();
            tasks.shutdown().await;
            queued.context("queue worker terminated unexpectedly")??;
            anyhow::bail!("queue worker exited unexpectedly");
        },
        r=tasks.join_next()=>match r {
            Some(Ok(Err(e)))=>Err(e),
            _=>Err(anyhow::anyhow!("HTTP service stopped unexpectedly"))
        }
    };
    stop.cancel();
    // Axum can still be serving a long-lived SSE subscriber. Joining the engine
    // takes priority over draining idle browser clients.
    worker.await??;
    tasks.shutdown().await;
    result
}
