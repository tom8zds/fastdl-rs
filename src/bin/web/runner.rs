//! The web service owns a single warm pool. Each admitted task gets an
//! independent cancellation token and borrows physical workers from the pool.
use super::{App, state::PoolConfig};
use anyhow::{Context, Result, bail, ensure};
use fastdl_rs::engine::{SharedPool, benchmark_shared, download_shared};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::{Id, JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

pub(super) async fn queue_loop(app: App, stop: CancellationToken) -> Result<()> {
    let mut scheduler = Scheduler {
        app,
        stop,
        pool: None,
        tasks: JoinSet::new(),
        active: HashMap::new(),
    };
    let result = scheduler.drive().await;
    // Once admitted, every transfer must release its workers and checkpoint
    // its verified progress, even when another job or the queue store fails.
    scheduler.stop.cancel();
    let mut cleanup = Ok(());
    while let Some(done) = scheduler.tasks.join_next_with_id().await {
        cleanup = cleanup.and(scheduler.finish(done));
    }
    let shutdown = scheduler.close_pool().await;
    result.and(cleanup).and(shutdown)
}

type Completion = Result<(Id, Result<String>), JoinError>;

struct Scheduler {
    app: App,
    stop: CancellationToken,
    pool: Option<SharedPool>,
    tasks: JoinSet<Result<String>>,
    active: HashMap<Id, (String, CancellationToken)>,
}

impl Scheduler {
    async fn close_pool(&mut self) -> Result<()> {
        if let Some(pool) = self.pool.take() {
            pool.shutdown()
                .await
                .context("worker pool shutdown failed")?;
        }
        Ok(())
    }

    fn finish(&mut self, completion: Completion) -> Result<()> {
        let (key, result) = match completion {
            Ok(pair) => pair,
            Err(e) => (e.id(), Err(ForcedStop.into())),
        };
        let (id, _) = self
            .active
            .remove(&key)
            .context("unknown task completion")?;
        self.app.finish(&id, result, self.stop.is_cancelled())
    }

    fn fill(&mut self, config: &PoolConfig, ready: usize) -> Result<()> {
        let pool = self.pool.as_ref().context("missing worker pool")?;
        while !self.stop.is_cancelled() && self.active.len() < ready {
            let Some(job) = self.app.begin_for(config, ready)? else {
                break;
            };
            let id = job["id"].as_str().context("missing job ID")?.to_owned();
            let cancel = self.stop.child_token();
            let task = self.tasks.spawn(run(
                self.app.clone(),
                pool.clone(),
                id.clone(),
                job,
                cancel.clone(),
            ));
            self.active.insert(task.id(), (id, cancel));
        }
        Ok(())
    }

    async fn drive(&mut self) -> Result<()> {
        let mut changes = self.app.changes();
        let mut config = self.app.pool_config();
        let mut retry_at = Instant::now();
        let mut retry_delay = 1;
        let mut degraded_since = None;
        while !self.stop.is_cancelled() {
            let desired = self.app.pool_config();
            if desired != config {
                // Worker selection and disable are idle-only. Recheck in
                // begin_for as well so a concurrent settings change wins.
                ensure!(
                    self.active.is_empty(),
                    "pool changed during active transfer"
                );
                self.close_pool().await?;
                config = desired;
                retry_at = Instant::now();
                retry_delay = 1;
                degraded_since = None;
            }
            if !config.enabled {
                self.app.pool_status(&config, "stopped", 0);
                tokio::select! {
                    _ = self.stop.cancelled() => break,
                    result = changes.changed() => result?,
                }
                continue;
            }

            if self.pool.is_none() {
                if Instant::now() < retry_at {
                    tokio::select! {
                        _ = self.stop.cancelled() => break,
                        result = changes.changed() => result?,
                        _ = tokio::time::sleep_until(retry_at.into()) => {},
                    }
                    continue;
                }
                self.app.pool_status(&config, "starting", 0);
                let names = config.ips.iter().map(ToString::to_string).collect();
                // Startup is bounded by the pool. Allow it to finish even if
                // shutdown is requested so all started workers can be reaped.
                match SharedPool::open(names).await {
                    Ok(pool) => {
                        self.pool = Some(pool);
                        degraded_since = None;
                    }
                    Err(_) => {
                        // The standalone client can hold the lock while this
                        // service starts. Retain every waiting job for retry.
                        self.app.pool_status(&config, "offline", 0);
                        retry_at = Instant::now() + Duration::from_secs(retry_delay);
                        retry_delay = (retry_delay * 2).min(30);
                    }
                }
                continue;
            }

            // The same change notification covers live edits and new jobs.
            // Apply sizing before admission, including on a freshly opened pool.
            let pool = self.pool.as_ref().context("missing worker pool")?;
            pool.set_request_mib(self.app.request_mib());
            let ready = pool.ready_count();
            let health = if ready == config.ips.len() {
                retry_delay = 1;
                degraded_since = None;
                "ready"
            } else {
                // Workers have their own bounded replacement attempts. Only
                // recycle a depleted pool after all leases have drained.
                let waiting = degraded_since.get_or_insert_with(Instant::now).elapsed();
                let grace = if ready == 0 { 5 } else { 60 };
                if self.active.is_empty() && waiting >= Duration::from_secs(grace) {
                    self.app.pool_status(&config, "offline", 0);
                    self.close_pool().await?;
                    retry_at = Instant::now() + Duration::from_secs(retry_delay);
                    retry_delay = (retry_delay * 2).min(30);
                    continue;
                }
                if ready == 0 { "offline" } else { "degraded" }
            };
            self.app.pool_status(&config, health, ready);

            for (id, token) in self.active.values() {
                if self.app.stopping(id)? {
                    token.cancel();
                }
            }
            self.fill(&config, ready)?;
            tokio::select! {
                _ = self.stop.cancelled() => break,
                Some(done) = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => self.finish(done)?,
                result = changes.changed() => result?,
                _ = tokio::time::sleep(Duration::from_secs(1)) => {},
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct ForcedStop;
impl std::fmt::Display for ForcedStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("could not confirm worker shutdown")
    }
}
impl std::error::Error for ForcedStop {}

// Never pass arbitrary errors, private URLs or system paths to RPC or logs.
fn safe_error(err: anyhow::Error) -> anyhow::Error {
    let raw = format!("{err:#}").to_ascii_lowercase();
    if raw.contains("worker release unconfirmed") {
        return ForcedStop.into();
    }
    let categories: &[(&[&str], &str)] = &[
        (
            &["validator", "etag", "content-range"],
            "range validation failed",
        ),
        (
            &["benchmark needs all workers"],
            "benchmark unavailable while workers are recovering",
        ),
        (&["already exists"], "destination already exists"),
        (&["permission denied"], "access denied"),
        (&["no space"], "insufficient disk space"),
        (&["403"], "remote HTTP 403"),
        (&["404"], "remote HTTP 404"),
        (&["timeout", "timed out"], "transfer timed out"),
        (&["busy", "locked"], "download resources are busy"),
        (&["worker"], "download worker error"),
    ];
    let message = categories
        .iter()
        .find_map(|(needles, message)| {
            needles
                .iter()
                .any(|needle| raw.contains(needle))
                .then_some(*message)
        })
        .unwrap_or("transfer failed");
    anyhow::anyhow!(message)
}

async fn run(
    app: App,
    pool: SharedPool,
    id: String,
    job: Value,
    cancel: CancellationToken,
) -> Result<String> {
    if app.stopping(&id)? || cancel.is_cancelled() {
        bail!("interrupted before launch");
    }
    if job["kind"] == "benchmark" {
        ensure!(!app.local(), "benchmarks disabled in test mode");
        ensure!(
            pool.ready_count() == app.pool_config().ips.len(),
            "benchmark unavailable while workers are recovering"
        );
        let seconds = job["seconds"].as_u64().unwrap_or(15);
        ensure!((5..=30).contains(&seconds), "invalid benchmark duration");
        return benchmark_shared(&pool, seconds as u32, cancel)
            .await
            .map_err(safe_error);
    }
    let begin = Instant::now();
    let dir = app
        .validate_directory(&job)
        .context("check the download directory and mount")?;
    let name = job["name"].as_str().context("missing file name")?;
    ensure!(
        !name.is_empty() && !name.starts_with('.') && !name.contains(['/', '\\']),
        "invalid file name"
    );
    let target = Path::new(&dir).join(name);
    ensure!(
        !target.try_exists().context("cannot inspect destination")? && !target.is_symlink(),
        "destination already exists"
    );
    let url = job["url"].as_str().context("missing URL")?.to_owned();
    drop(job);
    let progress = {
        let app = app.clone();
        let id = id.clone();
        Arc::new(move |event: Value| app.progress(&id, &event))
    };
    download_shared(&pool, &id, url, target.clone(), cancel, progress)
        .await
        .map_err(safe_error)?;

    let metadata = target
        .symlink_metadata()
        .context("finished file unavailable")?;
    ensure!(metadata.is_file(), "destination is not a regular file");
    let n = metadata.len();
    let final_job = app.job(&id)?;
    let reused = final_job["reused_bytes"].as_u64().unwrap_or(0);
    let elapsed = final_job["elapsed_ms"]
        .as_u64()
        .map(|ms| ms as f64 / 1000.)
        .unwrap_or_else(|| begin.elapsed().as_secs_f64())
        .max(0.001);
    let new_bytes = n.saturating_sub(reused);
    let average = final_job["avg_speed"]
        .as_f64()
        .unwrap_or(new_bytes as f64 / elapsed);
    let timing = final_job["finalize_ms"]
        .as_u64()
        .map(|ms| format!(" Finalized in {ms} ms."))
        .unwrap_or_default();
    Ok(format!(
        "Saved {n} bytes. Reused {reused} bytes. Downloaded {new_bytes} new bytes in {elapsed:.2} s ({:.2} Mbps).{timing}",
        average * 8.0 / 1e6
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_engine_errors_never_enter_job_history() {
        for (message, expected) in [
            ("HTTP status 403", "remote HTTP 403"),
            ("Content-Range mismatch", "range validation failed"),
            ("unknown problem", "transfer failed"),
        ] {
            let error =
                anyhow::anyhow!("https://example.invalid/private?key=secret").context(message);
            assert_eq!(safe_error(error).to_string(), expected);
        }
        let error = anyhow::anyhow!("worker release unconfirmed").context("cleanup failed");
        assert!(safe_error(error).is::<ForcedStop>());
    }
}
