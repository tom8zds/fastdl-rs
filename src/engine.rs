//! The coordinator owns scheduling and durable progress. Workers have no
//! access to the checkpoint database or the output directory.
mod native;
mod plan;
mod pool;
mod rate;
mod recovery;
mod resume;
mod shared;
mod transport;
use crate::wire::{Request, Response};
use anyhow::{Context, Result, bail, ensure};
use plan::{Assignment, Estimate, Pending};
#[doc(hidden)]
pub use plan::{block_width, split_keep};
use pool::Pool;
pub use pool::configured_workers;
use rate::{Window, average};
use recovery::{Decision, Health, Recovery};
use resume::{Checkpoint, Stage};
use serde_json::json;
pub use shared::SharedPool;
use std::{
    io::{self, Write},
    ops::Range,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

const MIB: u64 = 1 << 20;
const MAX_CHUNKS: u64 = 2_000_000;
const STALL: Duration = Duration::from_secs(95);
const RETRIES: u8 = 2;

struct Resource {
    url: String,
    size: Option<u64>,
    validator: Option<String>,
    chunk: u64,
    tiny: Option<Vec<u8>>,
}

impl Resource {
    async fn probe(pool: &mut Pool, url: String) -> Result<Self> {
        for attempt in 0..=RETRIES {
            pool.send(0, &Request::Probe { url: url.clone() }).await?;
            match timeout(STALL, pool.next())
                .await
                .context("probe timed out")??
                .1
            {
                Response::Meta {
                    size,
                    validator,
                    ranges,
                } => {
                    let validator = validator
                        .filter(|s| ranges && !s.is_empty() && size.is_some_and(|n| n > 0));
                    return Ok(Self {
                        url,
                        size,
                        validator,
                        chunk: block_width(size.unwrap_or(0)),
                        tiny: None,
                    });
                }
                Response::Tiny { hex } => {
                    ensure!(hex.len() <= 32768, "oversized probe payload");
                    let body = hex::decode(hex).context("invalid probe payload")?;
                    return Ok(Self {
                        url,
                        size: Some(body.len() as u64),
                        validator: None,
                        chunk: MIB,
                        tiny: Some(body),
                    });
                }
                Response::Error {
                    retryable: true, ..
                } if attempt < RETRIES => {
                    sleep(Duration::from_millis(250 << attempt)).await;
                }
                Response::Error { message, .. } => bail!("probe failed: {message}"),
                _ => bail!("unexpected probe response"),
            }
        }
        bail!("probe attempts exhausted")
    }
    fn request(&self, span: &Range<usize>, fresh_client: bool) -> Request {
        if let (Some(validator), Some(size)) = (&self.validator, self.size) {
            return Request::Range {
                url: self.url.clone(),
                start: span.start as u64 * self.chunk,
                end: (span.end as u64 * self.chunk).min(size) - 1,
                size,
                validator: validator.clone(),
                fresh_client,
            };
        }
        Request::Whole {
            url: self.url.clone(),
            size: self.size,
        }
    }
    fn length(&self, span: &Range<usize>) -> Option<u64> {
        if self.validator.is_some() {
            self.size.map(|size| {
                (span.end as u64 * self.chunk).min(size) - span.start as u64 * self.chunk
            })
        } else {
            self.size
        }
    }
    fn count(&self) -> Result<usize> {
        let n = match (self.size, &self.validator) {
            (Some(size), Some(_)) => size.div_ceil(self.chunk),
            _ => 1,
        };
        ensure!(n <= MAX_CHUNKS, "file exceeds maximum number of blocks");
        Ok(n as usize)
    }
}

/// A streamed GET owns its full span. Only its working window is marked
/// active in the block map. Neither part is in Pending until acknowledged.
struct Stream {
    end: usize,
    step: usize,
    extensions: u64,
    splitting: Option<Instant>,
    declined: bool,
}

impl Stream {
    fn new(span: &Range<usize>, step: usize) -> Self {
        Self {
            end: (span.start + step).min(span.end),
            step,
            extensions: 0,
            splitting: None,
            declined: false,
        }
    }

    fn extend(&mut self, run: &Assignment, now: Instant, width: u64, states: &mut [u8]) {
        // Advance a block before the current limit. A fast body can grow
        // without another request. Large progress events may cross windows.
        let elapsed = now
            .saturating_duration_since(run.sent)
            .as_secs_f64()
            .max(0.001);
        let measured = (6. * run.received as f64 / elapsed / width as f64).round() as usize;
        let floor = (4 * MIB / width).max(1) as usize;
        let ceiling = (32 * MIB / width).max(1) as usize;
        let cursor = run.span.start + (run.received / width) as usize;
        while self.end < run.span.end && cursor + 1 >= self.end {
            self.step = measured.clamp(floor, (self.step * 2).max(floor).min(ceiling));
            let next = (self.end + self.step).min(run.span.end);
            states[self.end..next].fill(b'1');
            self.end = next;
            self.extensions += 1;
        }
    }
}

#[derive(Default)]
struct Lane {
    done: u64,
    current: Option<Assignment>,
    stream: Option<Stream>,
    estimate: Estimate,
    display: Option<Window>,
    retry_at: Option<Instant>,
    yielding: Option<Instant>,
    returning: bool,
    racing_terminal: Option<Response>,
    health: Health,
    recovering: Option<Decision>,
    replacement: Option<(Range<usize>, Decision, u64)>,
}

impl Lane {
    fn splitting(&self) -> Option<Instant> {
        self.stream.as_ref()?.splitting
    }
    fn idle(&self, now: Instant) -> bool {
        self.current.is_none() && self.yielding.is_none() && self.retry_at.is_none_or(|t| t <= now)
    }
    fn bytes(&self) -> u64 {
        self.done + self.current.as_ref().map_or(0, |r| r.received)
    }
}

#[derive(Default)]
struct Timing {
    finalize_ms: u128,
    checkpoint_ms: u128,
    cleanup_ms: u128,
    publish_ms: u128,
}
/// Called in order by one transfer, without sharing stdout or process state
/// with concurrent jobs. The receiver should only update in-memory progress.
pub type Progress = Arc<dyn Fn(serde_json::Value) + Send + Sync>;

enum Output {
    Text,
    Json,
    Web(Progress),
}

impl Output {
    fn structured(&self) -> bool {
        !matches!(self, Self::Text)
    }
}

struct Transfer {
    timing: Timing,
    finalizing: Option<Instant>,
    phase: &'static str,
    object: Resource,
    states: Vec<u8>,
    lanes: Vec<Lane>,
    pending: Pending,
    retries: Vec<u8>,
    rescued: Vec<bool>,
    moves: usize,
    recovery: Recovery,
    checkpoint: Option<Checkpoint>,
    reused: u64,
    dirty_bytes: u64,
    flushing: Option<tokio::task::JoinHandle<Result<Checkpoint>>>,
    last_flush: Instant,
    started: Instant,
    last_tick: Instant,
    previous: u64,
    throughput: Window,
    requests: u64,
    output: Output,
    contended_since: Option<Instant>,
    grants: u32,
}

impl Transfer {
    fn new(
        mut object: Resource,
        stage: &Stage,
        workers: usize,
        output: Output,
        started: Instant,
    ) -> Result<Self> {
        let count = object.count()?;
        let (checkpoint, mut states) = stage.prepare(
            &object.url,
            object.validator.as_deref(),
            object.size,
            object.chunk,
            count,
        )?;
        let mut reused = 0;
        for (i, &s) in states.iter().enumerate() {
            if s == b'2' {
                reused += object
                    .length(&(i..i + 1))
                    .context("invalid resumed length")?;
            }
        }
        let mut pending = Pending::new(&states, object.size, object.chunk);
        let mut lanes: Vec<_> = (0..pending.useful_workers(workers))
            .map(|_| Lane::default())
            .collect();
        // Invalidate any previous generation before writing the probe body.
        if let Some(body) = object.tiny.take() {
            stage.write_tiny(&body)?;
            states[0] = b'2';
            lanes.first_mut().context("missing probe worker")?.done = body.len() as u64;
            pending = Pending::default();
        }
        Ok(Self {
            object,
            states,
            lanes,
            pending,
            timing: Timing::default(),
            finalizing: None,
            phase: "downloading",
            retries: vec![0; count],
            rescued: vec![false; count],
            moves: 0,
            recovery: Recovery::default(),
            checkpoint: Some(checkpoint),
            reused,
            dirty_bytes: 0,
            flushing: None,
            last_flush: started,
            started,
            last_tick: started,
            previous: 0,
            throughput: Window::new(started, 0),
            requests: 0,
            output,
            contended_since: None,
            grants: 0,
        })
    }

    fn bytes(&self) -> u64 {
        self.lanes.iter().map(Lane::bytes).sum()
    }

    fn worker_rows(&self, pool: &Pool, now: Instant) -> Vec<serde_json::Value> {
        self.lanes
            .iter()
            .zip(&pool.names)
            .enumerate()
            .filter(|(wi, _)| {
                !matches!(self.output, Output::Web(_))
                    || (self.phase == "downloading" && pool.held(*wi))
            })
            .map(|(_, (w, ip))| {
                let current = w.current.as_ref().map(|run| {
                    let end = w.stream.as_ref().map_or(run.span.end, |s| s.end);
                    json!({
                        "index":run.span.start,"start":run.span.start as u64*self.object.chunk,
                        "setup_ms":run.headers.map(|t| t.saturating_duration_since(run.sent).as_millis()),
                        "bytes":run.received,"total":self.object.length(&(run.span.start..end)),
                        "reserved_bytes":self.object.length(&run.span),
                        "extensions":w.stream.as_ref().map_or(0,|s|s.extensions)
                    })
                });
                let speed = w.display.as_ref().map_or_else(
                    || w.current.as_ref().map_or(0., |r| r.rate(now)),
                    |meter| meter.speed,
                );
                json!({"ip":ip,"bytes":w.bytes(),"speed":speed,"total":null,"current":current})
            })
            .collect()
    }

    fn report(&mut self, pool: &Pool, finished: bool) -> Result<()> {
        let new_bytes = self.bytes();
        let now = Instant::now();
        let elapsed = now.duration_since(self.started);
        let avg_speed = average(new_bytes, elapsed);
        let web = matches!(self.output, Output::Web(_));
        let speed = if web && (finished || self.phase == "interrupted") {
            0.
        } else if finished {
            avg_speed
        } else if web {
            for lane in &mut self.lanes {
                let bytes = lane.bytes();
                if let Some(meter) = &mut lane.display {
                    meter.sample(now, bytes);
                }
            }
            self.throughput.sample(now, new_bytes)
        } else {
            average(
                new_bytes.saturating_sub(self.previous),
                now.duration_since(self.last_tick),
            )
        };
        self.previous = new_bytes;
        self.last_tick = now;
        let bytes = self.reused + new_bytes;
        let total = self.object.size.or(finished.then_some(bytes));
        if self.output.structured() {
            let progress = self.worker_rows(pool, self.last_tick);
            let chunks = if self.object.validator.is_some() {
                Some(
                    json!({"chunk_bytes":self.object.chunk,"count":self.states.len(),"size":total,
                    "states":std::str::from_utf8(&self.states)?}),
                )
            } else {
                None
            };
            let line = json!({"event":"progress","bytes":bytes,"total":total,"speed":speed,
                "avg_speed":avg_speed,"requests":self.requests,
                "restarts":self.recovery.restarts,"peer_restarts":self.recovery.peer_restarts,
                "replayed_bytes":self.recovery.replayed_bytes,"handoffs":self.recovery.handoffs,
                "phase":self.phase,"finalize_ms":self.timing.finalize_ms,"checkpoint_ms":self.timing.checkpoint_ms,
                "cleanup_ms":self.timing.cleanup_ms,"publish_ms":self.timing.publish_ms,
                "reused_bytes":self.reused,"new_bytes":new_bytes,"worker_progress":progress,"chunks":chunks,
                "elapsed_ms":elapsed.as_millis(),"finished":finished});
            if let Output::Web(progress) = &self.output {
                progress(line);
            } else {
                writeln!(io::stdout().lock(), "{line}")?;
            }
        } else if finished {
            eprintln!(
                "Saved {bytes} bytes ({new_bytes} new, {} reused) at {:.2} Mbps",
                self.reused,
                speed * 8. / 1e6
            );
        } else {
            eprintln!(
                "Received {bytes} / {} bytes, {:.2} Mbps",
                total
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "?".to_owned()),
                speed * 8. / 1e6
            );
        }
        Ok(())
    }

    // Only one task may own the SQLite connection. Later completions stay
    // in the live bitmap and are coalesced into the next immutable snapshot.
    async fn drain(&mut self) -> Result<()> {
        if let Some(flushing) = self.flushing.as_mut() {
            // Poll by reference. Cancelling schedule() leaves the handle in
            // the transfer so the stop path can still wait for this write.
            let completed = flushing.await;
            self.flushing = None;
            self.checkpoint = Some(completed.context("checkpoint task stopped")??);
        }
        Ok(())
    }

    async fn checkpoint_if_due(&mut self) -> Result<()> {
        if self.flushing.as_ref().is_some_and(|j| !j.is_finished()) {
            return Ok(());
        }
        self.drain().await?;
        if self.dirty_bytes == 0
            || (self.dirty_bytes < 32 * MIB
                && self.last_flush.elapsed() < Duration::from_millis(750))
        {
            return Ok(());
        }
        let checkpoint = self.checkpoint.take().context("resume state unavailable")?;
        let snapshot = self.states.clone();
        self.flushing = Some(tokio::task::spawn_blocking(move || {
            checkpoint.flush(&snapshot)?;
            Ok(checkpoint)
        }));
        self.dirty_bytes = 0;
        self.last_flush = Instant::now();
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.dirty_bytes > 0 {
            self.checkpoint
                .as_ref()
                .context("resume state unavailable")?
                .flush(&self.states)?;
            self.last_flush = Instant::now();
            self.dirty_bytes = 0;
        }
        Ok(())
    }

    fn shared_slowdown(&self, now: Instant) -> bool {
        let mut observed = 0;
        let mut slow = 0;
        for lane in &self.lanes {
            if let Some(impaired) = lane.health.impaired(now) {
                observed += 1;
                slow += usize::from(impaired);
            }
        }
        slow >= 2 && slow * 2 >= observed
    }

    fn recovery_allowed(&self, now: Instant) -> bool {
        self.object.validator.is_some()
            && self
                .object
                .size
                .is_some_and(|n| self.recovery.allowed(now, n))
            && !self
                .lanes
                .iter()
                .any(|l| l.yielding.is_some() || l.splitting().is_some())
            && !self.shared_slowdown(now)
    }

    fn recovery_decision(
        &self,
        wi: usize,
        now: Instant,
        remaining: u64,
        replay: u64,
    ) -> Option<Decision> {
        let health = &self.lanes[wi].health;
        match self.output {
            Output::Web(_) => health.pooled_decision(now, remaining, replay),
            _ => health.decision(now, remaining, replay),
        }
    }

    // Same transfer, active validated bodies only. A lower median including
    // the candidate requires a strict majority of measured lanes to be fast.
    // Never compete with an idle peer that can rescue the tail directly.
    fn peer_reference(&self, now: Instant) -> Option<f64> {
        let count = self.grants.count_ones() as usize;
        if !matches!(self.output, Output::Web(_)) || count < 4 {
            return None;
        }
        let mut rates = Vec::with_capacity(count);
        for (wi, lane) in self.lanes.iter().enumerate() {
            if self.grants & (1 << wi) == 0 {
                continue;
            }
            if lane.current.is_none() && self.pending.is_empty() {
                return None;
            }
            if lane.current.as_ref().is_none_or(|run| run.bounded)
                && let Some(rate) = lane.health.comparison_rate(now)
            {
                rates.push(rate);
            }
        }
        if rates.len() < 4 || rates.len() * 2 <= count {
            return None;
        }
        rates.sort_unstable_by(f64::total_cmp);
        let median = rates[(rates.len() - 1) / 2];
        (median > 0.).then_some(median)
    }

    fn restart_candidate(&self, now: Instant) -> Option<(usize, Decision)> {
        if !self.recovery_allowed(now) {
            return None;
        }
        let peer = self.peer_reference(now);
        let width = self.object.chunk;
        self.lanes
            .iter()
            .enumerate()
            .filter_map(|(wi, lane)| {
                let run = lane.current.as_ref()?;
                if run.headers.is_none()
                    || !run.bounded
                    || self.rescued[run.unconfirmed()].contains(&true)
                    || self.retries[run.unconfirmed()].iter().any(|n| *n > 0)
                {
                    return None;
                }
                let remaining = self.object.length(&run.span)?.checked_sub(run.received)?;
                let replay = run.received - run.confirmed as u64 * width;
                self.recovery_decision(wi, now, remaining, replay)
                    .or_else(|| lane.health.peer_decision(now, remaining, replay, peer?))
                    .map(|d| (wi, d))
            })
            .max_by(|(_, a), (_, b)| a.savings.total_cmp(&b.savings))
    }

    fn at_boundary(&self, wi: usize, span: &Range<usize>, now: Instant) -> Option<Decision> {
        if !self.recovery_allowed(now)
            || self.rescued[span.clone()].contains(&true)
            || self.retries[span.clone()].iter().any(|n| *n > 0)
        {
            return None;
        }
        let remaining = self.object.length(span)?;
        self.recovery_decision(wi, now, remaining, 0).or_else(|| {
            // At a fresh boundary there is no replay. Still pay the full
            // setup cost, and leave the last wave on existing connections.
            if self.pending.is_empty() || !matches!(self.output, Output::Web(_)) {
                return None;
            }
            self.lanes[wi]
                .health
                .peer_decision(now, remaining, 0, self.peer_reference(now)?)
        })
    }

    fn stream_mode(&self, setting: Option<u64>) -> bool {
        matches!(self.output, Output::Web(_))
            && setting == Some(0)
            && self.object.validator.is_some()
            && self.object.size.is_some_and(|n| n >= 64 * MIB)
    }

    fn reserve(&mut self, wi: usize, span: Range<usize>, window: Option<usize>) -> Result<()> {
        // The unexposed part of a GET is intentionally blank in the public
        // map, so check the full private reservations for overlap as well.
        ensure!(
            !span.is_empty()
                && span.end <= self.states.len()
                && self.lanes[wi].current.is_none()
                && self.states[span.clone()].iter().all(|&s| s == b'0')
                && !self
                    .lanes
                    .iter()
                    .filter_map(|lane| lane.current.as_ref())
                    .any(|run| span.start < run.span.end && run.span.start < span.end),
            "overlapping assignment"
        );
        let lane = &mut self.lanes[wi];
        lane.stream = window.map(|step| Stream::new(&span, step));
        let end = lane.stream.as_ref().map_or(span.end, |s| s.end);
        self.states[span.start..end].fill(b'1');
        lane.current = Some(Assignment::new(span));
        Ok(())
    }

    async fn launch(
        &mut self,
        pool: &mut Pool,
        wi: usize,
        span: Range<usize>,
        window: Option<usize>,
        fresh: Option<(Decision, u64)>,
    ) -> Result<()> {
        let request = self.object.request(&span, fresh.is_some());
        self.reserve(wi, span, window)?;
        pool.send(wi, &request).await?;
        self.requests += 1;
        if let Some((decision, replay)) = fresh {
            let now = Instant::now();
            self.lanes[wi].health.restarted(now, decision, replay);
            self.recovery.record(now, replay, decision.peer);
        }
        Ok(())
    }

    fn refresh(&mut self, pool: &mut Pool) -> Result<usize> {
        if !pool.is_shared() {
            return Ok(self.lanes.len());
        }
        let busy = self.lanes.iter().filter(|l| l.current.is_some()).count();
        let mut wanted = busy + self.pending.useful_workers(self.lanes.len() - busy);
        if busy < self.lanes.len() && self.pending.is_empty() && pool.request_mib() == 0 {
            // Each busy donor may support one extra helper. Keep demand
            // through the split response; all grants still go through Book.
            wanted += (0..self.lanes.len())
                .filter(|&wi| self.lanes[wi].splitting().is_some() || self.split_gap(wi).is_some())
                .take(self.lanes.len() - busy)
                .count();
        }
        pool.refresh(wanted)?;
        self.grants = 0;
        for (index, lane) in self.lanes.iter_mut().enumerate() {
            if pool.held(index) {
                self.grants |= 1 << index;
                if lane.display.is_none() {
                    lane.display = Some(Window::new(Instant::now(), lane.bytes()));
                }
            } else {
                lane.display = None;
                // A process can be retired after a supervisor closes it but
                // before the terminal event is read. Its range remains owned
                // until that event. Never assign or yield it in this interval.
                // The worker might return later with a new HTTP session.
                // Preserve the job's byte credit and retry/cooldown state.
                lane.health.failed();
                lane.estimate = Estimate::default();
            }
        }
        let held = self.grants.count_ones() as usize;
        self.phase = if wanted > 0 && held == 0 {
            "waiting"
        } else {
            "downloading"
        };
        Ok(held.min(wanted))
    }

    fn scheduling_rate(&self, estimate: &Estimate) -> f64 {
        match self.output {
            Output::Web(_) => estimate.useful_rate(),
            _ => estimate.rate,
        }
    }

    async fn assign(&mut self, pool: &mut Pool) -> Result<()> {
        // A yielded suffix never enters the shared queue. Its previous writer
        // has already acknowledged release; the same worker now owns it again.
        let setting = pool.is_shared().then(|| pool.request_mib());
        let streaming = self.stream_mode(setting);
        for wi in 0..self.lanes.len() {
            if let Some((span, decision, replay)) = self.lanes[wi].replacement.take() {
                if pool.held(wi) {
                    let window = streaming.then(|| {
                        self.lanes[wi]
                            .estimate
                            .pooled_target(self.object.chunk, 0, None)
                    });
                    self.launch(pool, wi, span, window, Some((decision, replay)))
                        .await?;
                } else {
                    // The previous writer acknowledged release just before its
                    // process died. Another ready worker can take the suffix.
                    self.pending.put_back(span);
                }
            }
        }
        // Refresh only at safe points. Replacements still own their old slot
        // and above we launched them before any idle slot could be reclaimed.
        let capacity = self.refresh(pool)?;
        if self.pending.is_empty() || capacity == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let mut free: Vec<_> = self
            .lanes
            .iter()
            .enumerate()
            .filter_map(|(i, l)| (l.idle(now) && pool.held(i)).then_some(i))
            .collect();
        free.sort_by(|&i, &j| {
            self.scheduling_rate(&self.lanes[j].estimate)
                .total_cmp(&self.scheduling_rate(&self.lanes[i].estimate))
        });
        if pool.is_shared() {
            let busy = self.lanes.iter().filter(|l| l.current.is_some()).count();
            free.truncate(capacity.saturating_sub(busy));
        }
        if free.is_empty() {
            return Ok(());
        }
        let mut in_flight: usize = self
            .lanes
            .iter()
            .filter_map(|l| l.current.as_ref())
            .map(|a| {
                // Report granularity is one MiB. Count the last block of an
                // already flowing request as about to finish: siblings often
                // complete within a single scheduler tick.
                let left = a
                    .span
                    .len()
                    .saturating_sub((a.received / self.object.chunk) as usize);
                if left == 1 && a.received > 0 { 0 } else { left }
            })
            .sum();
        // A live setting change applies to new requests only. Existing
        // ranges and the storage block map keep their original boundaries.
        let exclusive = self.grants.count_ones() as usize == self.lanes.len();
        let mut spreading = streaming && self.pending.spread_ready(self.object.chunk, free.len());
        let max_blocks = (if exclusive { 128 } else { 32 }) * MIB / self.object.chunk;
        for (n, &wi) in free.iter().enumerate() {
            let estimate = &self.lanes[wi].estimate;
            let desired = match setting {
                Some(mib) => estimate.pooled_target(
                    self.object.chunk,
                    mib,
                    exclusive.then(|| self.pending.fair_share(capacity, in_flight)),
                ),
                None => estimate.target(self.object.chunk),
            };
            let slots = free.len() - n;
            let broad = if spreading {
                self.pending.claim_spread(max_blocks as usize, slots)
            } else {
                None
            };
            spreading = broad.is_some();
            let Some(span) =
                broad.or_else(|| self.pending.claim(desired, capacity, slots, in_flight))
            else {
                break;
            };
            in_flight += span.len();
            let fresh = self.at_boundary(wi, &span, now).map(|d| (d, 0));
            self.launch(pool, wi, span, spreading.then_some(desired), fresh)
                .await?;
        }
        Ok(())
    }

    // A range's last block always waits for a successful terminal response.
    // Chunked HTTP bodies without a verified Content-Length cannot be partially
    // committed: a malformed or oversized response can fail at the final byte.
    fn progress(&mut self, wi: usize, bytes: u64, bounded: bool) -> Result<()> {
        let lane = &mut self.lanes[wi];
        let run = lane
            .current
            .as_mut()
            .context("progress without assignment")?;
        let expected = self.object.length(&run.span);
        ensure!(
            bytes >= run.received && expected.is_none_or(|n| bytes <= n),
            "invalid worker progress"
        );
        let now = Instant::now();
        if run.headers.is_none() && bytes == 0 {
            run.headers = Some(now);
            run.bounded = bounded;
            run.last = now;
            if bounded && self.object.validator.is_some() {
                lane.health.begin(now, now.duration_since(run.sent));
            } else {
                lane.health.failed();
            }
        }
        if bytes > run.received {
            if bounded {
                lane.health.add(now, bytes - run.received);
            } else {
                lane.health.failed();
            }
            run.received = bytes;
            run.last = now;
        }
        if !bounded {
            if let Some(stream) = lane.stream.take() {
                ensure!(stream.splitting.is_none(), "split of unbounded response");
                self.states[stream.end..run.span.end].fill(b'1');
            }
        } else if bytes > 0
            && let Some(stream) = &mut lane.stream
        {
            stream.extend(run, now, self.object.chunk, &mut self.states);
        }
        if bounded && self.object.validator.is_some() {
            let full = ((bytes / self.object.chunk) as usize).min(run.span.len() - 1);
            if full > run.confirmed {
                self.states[run.span.start + run.confirmed..run.span.start + full].fill(b'2');
                self.dirty_bytes += (full - run.confirmed) as u64 * self.object.chunk;
                run.confirmed = full;
            }
        }
        Ok(())
    }

    // Remove all transient bytes from accounting. Validated blocks have their
    // own stable indices, independent of the HTTP request that produced them.
    fn release(&mut self, wi: usize) -> Result<Range<usize>> {
        let lane = &mut self.lanes[wi];
        let run = lane.current.take().context("missing active assignment")?;
        lane.stream = None;
        if matches!(self.output, Output::Web(_)) {
            lane.estimate
                .interrupted(&run, Instant::now(), self.object.chunk);
        }
        let left = run.unconfirmed();
        lane.done += run.confirmed as u64 * self.object.chunk;
        self.states[left.clone()].fill(b'0');
        Ok(left)
    }

    // The writer may already have advanced past its most recent sample.
    // Only its ACK, never the proposed midpoint, creates new pending work.
    fn split_ack(&mut self, wi: usize, keep: u64) -> Result<()> {
        let lane = &mut self.lanes[wi];
        let stream = lane.stream.as_mut().context("unexpected split response")?;
        ensure!(
            stream.splitting.take().is_some(),
            "unsolicited split response"
        );
        if keep == 0 {
            stream.declined = true;
            return Ok(());
        }
        let run = lane.current.as_mut().context("split without assignment")?;
        let width = self.object.chunk;
        let length = self
            .object
            .length(&run.span)
            .context("split without length")?;
        ensure!(
            run.bounded
                && self.object.validator.is_some()
                && keep.is_multiple_of(width)
                && keep.saturating_sub(run.received) >= 4 * MIB
                && length.saturating_sub(keep) >= 4 * MIB,
            "unsafe split boundary"
        );
        let end = run.span.start + (keep / width) as usize;
        let released = end..run.span.end;
        ensure!(
            !self.states[released.clone()].contains(&b'2'),
            "split includes completed blocks"
        );
        run.span.end = end;
        stream.end = stream.end.min(end);
        self.states[released.clone()].fill(b'0');
        self.pending.put_back(released);
        Ok(())
    }

    fn event(&mut self, wi: usize, response: Response) -> Result<()> {
        let lane = self.lanes.get_mut(wi).context("unknown worker")?;
        if lane.yielding.is_some()
            && matches!(response, Response::Done { .. } | Response::Error { .. })
        {
            // A terminal message can already be in the pipe. Don't reuse
            // the lane or release its range until the yield is acknowledged.
            ensure!(
                lane.racing_terminal.is_none(),
                "duplicate terminal response"
            );
            lane.racing_terminal = Some(response);
            return Ok(());
        }
        match response {
            Response::Progress { bytes, bounded } => self.progress(wi, bytes, bounded)?,
            Response::Split { keep } => self.split_ack(wi, keep)?,
            Response::Done { bytes } => {
                let run = lane
                    .current
                    .as_mut()
                    .context("completion without assignment")?;
                ensure!(
                    bytes >= run.received
                        && self.object.length(&run.span).is_none_or(|n| n == bytes),
                    "incomplete range"
                );
                let now = Instant::now();
                lane.health.add(now, bytes - run.received);
                lane.health.finish(now);
                run.received = bytes;
                lane.estimate.observe(run, now);
                self.states[run.span.clone()].fill(b'2');
                if self.object.validator.is_some() {
                    self.dirty_bytes += bytes - run.confirmed as u64 * self.object.chunk;
                }
                lane.done += bytes;
                lane.current = None;
                lane.stream = None;
            }
            Response::Yielded => {
                ensure!(lane.yielding.take().is_some(), "unsolicited yield");
                let recovery = lane.recovering.take();
                let returning = std::mem::take(&mut lane.returning);
                if let Some(terminal) = lane.racing_terminal.take() {
                    return self.event(wi, terminal);
                }
                if let Some(decision) = recovery {
                    let run = lane
                        .current
                        .as_ref()
                        .context("missing yielded assignment")?;
                    let replay = run.received - run.confirmed as u64 * self.object.chunk;
                    let left = self.release(wi)?;
                    self.lanes[wi].replacement = Some((left, decision, replay));
                    return Ok(());
                }
                self.recovery.handoffs += 1;
                lane.health.failed();
                // Lending a healthy slot does not make it a straggler.
                if !returning {
                    lane.retry_at = Some(Instant::now() + Duration::from_secs(2));
                    lane.estimate.penalize();
                }
                let left = self.release(wi)?;
                self.rescued[left.clone()].fill(true);
                self.pending.put_back(left);
            }
            Response::Error { message, retryable } => {
                lane.health.failed();
                let left = self.release(wi)?;
                let attempts = &mut self.retries[left.clone()];
                if !retryable || attempts.iter().any(|&n| n >= RETRIES) {
                    bail!("block {}: {message}", left.start);
                }
                for attempt in attempts.iter_mut() {
                    *attempt += 1;
                }
                let count = attempts.iter().copied().max().context("empty retry")?;
                self.lanes[wi].estimate.penalize();
                self.lanes[wi].retry_at =
                    Some(Instant::now() + Duration::from_millis(250 << (count - 1)));
                if !matches!(self.output, Output::Web(_)) {
                    eprintln!("retrying from block {} (attempt {})", left.start, count + 1);
                }
                self.pending.put_back(left);
            }
            _ => bail!("unexpected worker message"),
        }
        Ok(())
    }

    // Most leases end at a normal range boundary. If a late task is still
    // waiting for its first slot, surrender one surplus request after a
    // grace period. Prefer the smallest replay. Never interrupt a whole-body
    // transfer, the last worker, a previously rescued block or a retry.
    fn surrender(&mut self, now: Instant, contended: bool) -> Option<usize> {
        if !contended || self.object.validator.is_none() {
            self.contended_since = None;
            return None;
        }
        let since = *self.contended_since.get_or_insert(now);
        let waited = now.saturating_duration_since(since);
        if waited < Duration::from_secs(2)
            || self.lanes.iter().filter(|l| l.current.is_some()).count() <= 1
        {
            return None;
        }
        let selected = self
            .lanes
            .iter()
            .enumerate()
            .filter_map(|(wi, lane)| {
                let run = lane.current.as_ref()?;
                if lane.yielding.is_some()
                    || self.rescued[run.unconfirmed()].contains(&true)
                    || self.retries[run.unconfirmed()].iter().any(|n| *n > 0)
                    || (run.received != 0 && !run.bounded)
                {
                    return None;
                }
                let remaining = self.object.length(&run.span)?.checked_sub(run.received)?;
                let replay = run.received - run.confirmed as u64 * self.object.chunk;
                // A header-only or stalled request can be released immediately.
                // Let a flowing request finish if it is close to its last byte.
                let flowing = now.saturating_duration_since(run.last) < Duration::from_secs(1);
                if remaining == 0
                    || (flowing
                        && waited < Duration::from_secs(4)
                        && (remaining as f64 <= run.rate(now) || replay > self.object.chunk / 4))
                {
                    return None;
                }
                Some((replay, wi))
            })
            .min()
            .map(|(_, wi)| wi);
        if selected.is_some() {
            self.contended_since = None;
        }
        selected
    }

    fn split_gap(&self, wi: usize) -> Option<(u64, u64)> {
        let lane = &self.lanes[wi];
        let stream = lane.stream.as_ref()?;
        let run = lane.current.as_ref()?;
        if stream.declined
            || stream.splitting.is_some()
            || lane.yielding.is_some()
            || !run.bounded
            || run.headers.is_none()
            || self.rescued[run.unconfirmed()].contains(&true)
            || self.retries[run.unconfirmed()].iter().any(|&n| n > 0)
        {
            return None;
        }
        let length = self.object.length(&run.span)?;
        let keep = split_keep(run.received, length, self.object.chunk)?;
        Some((length - run.received, length - keep))
    }

    fn split_donor(&self, now: Instant) -> Option<usize> {
        if !self.pending.is_empty() {
            return None;
        }
        let helper = self
            .lanes
            .iter()
            .enumerate()
            .filter(|(wi, l)| l.idle(now) && self.grants & (1 << wi) != 0)
            .map(|(_, l)| l.estimate.useful_rate())
            .max_by(f64::total_cmp)?;
        self.lanes
            .iter()
            .enumerate()
            .filter_map(|(wi, lane)| {
                let (gap, suffix) = self.split_gap(wi)?;
                let run = lane.current.as_ref()?;
                let headers = run.headers?;
                let rate = run.rate(now);
                // Don't make a healthy writer wait for a much slower helper.
                if rate > 0. && now.saturating_duration_since(headers) >= Duration::from_millis(750)
                {
                    let setup = headers.saturating_duration_since(run.sent).as_secs_f64();
                    let helper_rate = if helper > 0. { helper } else { rate };
                    if setup + suffix as f64 / helper_rate + 0.25 >= gap as f64 / rate {
                        return None;
                    }
                }
                Some((gap, wi))
            })
            .max_by_key(|&(gap, _)| gap)
            .map(|(_, wi)| wi)
    }

    async fn rebalance(&mut self, pool: &mut Pool) -> Result<()> {
        if self.object.validator.is_none()
            || self.lanes.iter().enumerate().any(|(wi, l)| {
                l.yielding.is_some()
                    || l.splitting().is_some()
                    || (l.current.is_some() && !pool.held(wi))
            })
        {
            return Ok(());
        }
        let now = Instant::now();
        // A long GET should not delay a late job's fair share for minutes.
        // Keep the same grace, cooldown and one-writer release protocol.
        let contended = pool.is_shared()
            && (pool.contended()
                || (self.lanes.iter().any(|l| l.stream.is_some()) && pool.imbalanced()));
        if pool.is_shared()
            && let Some(wi) = self.surrender(now, contended)
        {
            self.lanes[wi].yielding = Some(now);
            self.lanes[wi].returning = true;
            pool.send(wi, &Request::Yield).await?;
            return Ok(());
        }
        if pool.is_shared()
            && !contended
            && pool.request_mib() == 0
            && let Some(wi) = self.split_donor(now)
        {
            self.lanes[wi]
                .stream
                .as_mut()
                .context("missing split donor")?
                .splitting = Some(now);
            pool.send(wi, &Request::Split).await?;
            return Ok(());
        }
        // A proven idle peer remains preferable to reopening a connection.
        if self.pending.is_empty()
            && self.moves < self.lanes.len()
            && let Some(fastest) = self
                .lanes
                .iter()
                .enumerate()
                .filter(|(wi, l)| l.idle(now) && pool.held(*wi) && l.estimate.rate > 0.)
                .map(|(_, l)| l.estimate)
                .max_by(|a, b| self.scheduling_rate(a).total_cmp(&self.scheduling_rate(b)))
        {
            for (wi, lane) in self.lanes.iter_mut().enumerate() {
                let Some(run) = lane.current.as_ref() else {
                    continue;
                };
                if self.rescued[run.unconfirmed()].contains(&true) {
                    continue;
                }
                let expected = self
                    .object
                    .length(&run.span)
                    .context("missing range length")?;
                if run.should_yield(now, expected, self.object.chunk, &fastest) {
                    lane.yielding = Some(now);
                    self.moves += 1;
                    pool.send(wi, &Request::Yield).await?;
                    return Ok(());
                }
            }
        }
        if let Some((wi, decision)) = self.restart_candidate(now) {
            self.lanes[wi].yielding = Some(now);
            self.lanes[wi].recovering = Some(decision);
            pool.send(wi, &Request::Yield).await?;
        }
        Ok(())
    }

    async fn schedule(&mut self, pool: &mut Pool) -> Result<()> {
        self.report(pool, false)?;
        let mut timer = tokio::time::interval(Duration::from_millis(125));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            self.checkpoint_if_due().await?;
            let previous_grants = self.grants;
            self.assign(pool).await?;
            if self.pending.is_empty() && self.lanes.iter().all(|w| w.current.is_none()) {
                break;
            }
            if previous_grants != self.grants
                && let Output::Web(progress) = &self.output
            {
                // Announce transfers of ownership promptly. Preserve the speed
                // sampling interval when all that changed was a lease.
                progress(
                    json!({"phase":self.phase, "worker_progress":self.worker_rows(pool, Instant::now())}),
                );
            }
            tokio::select! {
                event=pool.next()=>{
                    let (wi,response)=event?;
                    self.event(wi,response)?;
                }
                _=timer.tick()=>{
                    ensure!(!self.lanes.iter().any(|w|w.current.as_ref().is_some_and(|r|r.last.elapsed()>STALL)),"worker stopped making progress");
                    ensure!(!self.lanes.iter().any(|w|w.yielding.is_some_and(|t|t.elapsed()>Duration::from_secs(10))),"worker did not acknowledge yield");
                    ensure!(!self.lanes.iter().any(|w|w.splitting().is_some_and(|t|t.elapsed()>Duration::from_secs(10))),"worker did not acknowledge split");
                    self.rebalance(pool).await?;

                    if self.last_tick.elapsed()>=Duration::from_millis(if self.output.structured() {250}else{1500}){self.report(pool,false)?;}
                }
            }
        }
        ensure!(
            self.states.iter().all(|s| *s == b'2'),
            "missing blocks at end of transfer"
        );
        Ok(())
    }
}

async fn transfer(
    pool: &mut Pool,
    url: String,
    stage: Stage,
    output: Output,
    started: Instant,
    cancel: &CancellationToken,
) -> Result<(Stage, Transfer, Result<()>)> {
    if pool.is_shared() {
        pool.attach(&stage.file, &stage.lock)?;
    }
    pool.start(1, &stage.path)?;
    let object = tokio::select! {
        biased;
        _=cancel.cancelled()=>bail!("download cancelled"),
        result=Resource::probe(pool,url)=>result?,
    };
    // SQLite and data-file synchronization can block. Keep them off the
    // async runtime that also services the WebUI and other transfers.
    let count = pool.names.len();
    let (stage, mut tx) = tokio::task::spawn_blocking(move || {
        let tx = Transfer::new(object, &stage, count, output, started)?;
        Ok::<_, anyhow::Error>((stage, tx))
    })
    .await
    .context("preparing transfer stopped")??;
    if pool.is_shared() {
        // An index permanently identifies one physical worker for this job,
        // even when the grant temporarily shrinks to a sparse subset.
        tx.lanes.resize_with(count, Lane::default);
    }
    pool.start(tx.lanes.len(), &stage.path)?;
    let result = tokio::select! {
        biased;
        _=cancel.cancelled()=>Err(anyhow::anyhow!("download cancelled")),
        result=tx.schedule(pool)=>result,
    };
    tx.finalizing = Some(Instant::now());
    let result = result.and_then(|()| {
        tx.phase = "finalizing";
        if tx.output.structured() {
            tx.report(pool, false)?;
        }
        Ok(())
    });
    Ok((stage, tx, result))
}

pub async fn download(
    url: String,
    output: PathBuf,
    json: bool,
    cancel: CancellationToken,
) -> Result<()> {
    let started = Instant::now();
    let pool = Pool::acquire(&url).await?;
    let stage = Stage::open(&output)?;
    let sink = if json { Output::Json } else { Output::Text };
    download_in(pool, url, stage, sink, started, cancel).await
}

/// One independently cancellable transfer on the daemon's persistent pool.
pub async fn download_shared(
    pool: &SharedPool,
    job_id: &str,
    url: String,
    output: PathBuf,
    cancel: CancellationToken,
    progress: Progress,
) -> Result<()> {
    ensure!(!job_id.is_empty(), "missing job ID");
    let started = Instant::now();
    progress(json!({"phase":"waiting","speed":0,"avg_speed":0,"requests":0,"worker_progress":[]}));
    let mut lease = tokio::select! {
        biased;
        _ = cancel.cancelled() => bail!("download cancelled"),
        result = Pool::lease(pool, &url) => result?,
    };
    progress(json!({"phase":"probing","speed":0,"worker_progress":[{
        "ip":lease.names.first(),"bytes":0,"speed":0,"current":null
    }]}));
    let owner = job_id.to_owned();
    let stage = tokio::task::spawn_blocking(move || Stage::for_job(&output, &owner))
        .await
        .context("opening download stopped")
        .and_then(|r| r);
    let stage = match stage {
        Ok(stage) => stage,
        Err(error) => {
            lease.close(true).await?;
            return Err(error);
        }
    };
    download_in(lease, url, stage, Output::Web(progress), started, cancel).await
}

async fn download_in(
    mut pool: Pool,
    url: String,
    stage: Stage,
    output: Output,
    started: Instant,
    cancel: CancellationToken,
) -> Result<()> {
    let (stage, mut tx, result) =
        match transfer(&mut pool, url, stage, output, started, &cancel).await {
            Ok(tx) => tx,
            Err(error) => {
                pool.close(true).await?;
                return Err(error);
            }
        };
    let abort = result.is_err();
    // On success all writers have acknowledged Done. On interruption only
    // fully verified blocks can enter the final snapshot. Both paths drain
    // background writes and worker cleanup before releasing the stage lock.
    let sync = async move {
        let wait = Instant::now();
        tx.drain().await?;
        tokio::task::spawn_blocking(move || -> Result<Transfer> {
            if abort {
                for wi in 0..tx.lanes.len() {
                    if tx.lanes[wi].current.is_some() {
                        tx.release(wi)?;
                    }
                }
                tx.phase = "interrupted";
            }
            tx.flush()?;
            drop(tx.checkpoint.take());
            tx.timing.checkpoint_ms = wait.elapsed().as_millis();
            Ok(tx)
        })
        .await
        .context("final checkpoint worker stopped")?
    };
    let cleanup = async {
        let start = Instant::now();
        pool.close(abort).await?;
        Ok::<_, anyhow::Error>(start.elapsed().as_millis())
    };
    let (synced, cleaned) = tokio::join!(sync, cleanup);
    let mut tx = synced?;
    tx.timing.cleanup_ms = cleaned?;
    if let Err(error) = result {
        if tx.output.structured() {
            let _ = tx.report(&pool, false);
        }
        return Err(error);
    }
    ensure!(!cancel.is_cancelled(), "download cancelled");
    let publish = Instant::now();
    let total = tx.reused + tx.bytes();
    tokio::task::spawn_blocking(move || stage.publish(total))
        .await
        .context("publishing download stopped")??;
    tx.timing.publish_ms = publish.elapsed().as_millis();
    tx.timing.finalize_ms = tx
        .finalizing
        .context("missing finalization start")?
        .elapsed()
        .as_millis();
    tx.phase = "complete";
    tx.report(&pool, true)
}

async fn measure(
    pool: &mut Pool,
    seconds: u32,
    url: String,
    path: &std::path::Path,
) -> Result<String> {
    if pool.is_shared() {
        let count = pool.names.len();
        pool.refresh(count)?;
        ensure!(
            (0..count).all(|wi| pool.held(wi)),
            "benchmark needs all workers"
        );
    }
    let mut summary = String::new();
    let started = Instant::now();
    let mut rates = vec![None; pool.names.len()];
    pool.start(rates.len(), path)?;
    let request = Request::Benchmark { url, seconds };
    for i in 0..rates.len() {
        pool.send(i, &request).await?;
    }
    while rates.iter().any(Option::is_none) {
        let (wi, msg) = pool.next().await?;
        match msg {
            Response::Done { bytes } => {
                let speed = bytes as f64 * 8. / 1e6 / started.elapsed().as_secs_f64();
                let line = format!("{}: {speed:.2} Mbps ({bytes} bytes)", pool.names[wi]);
                if pool.is_shared() {
                    summary.push_str(&line);
                    summary.push('\n');
                } else {
                    writeln!(io::stdout().lock(), "{line}")?;
                }
                rates[wi] = Some(bytes);
            }
            Response::Progress { .. } => {}
            Response::Error { message, .. } => {
                if !pool.is_shared() {
                    eprintln!("{}: {message}", pool.names[wi]);
                }
                rates[wi] = Some(0);
            }
            _ => bail!("unexpected benchmark response"),
        }
    }
    let sum: u64 = rates.iter().flatten().sum();
    let failed = rates.iter().filter(|r| **r == Some(0)).count();
    ensure!(
        sum > 0,
        "no successful benchmark transfers ({failed} workers failed). If the endpoint rejected requests, set FASTDL_RS_BENCHMARK_URL to a supported test file URL"
    );
    let warning = if failed == 0 {
        String::new()
    } else {
        format!(", {failed} of {} workers failed", rates.len())
    };
    let dt = started.elapsed().as_secs_f64();
    let aggregate = format!(
        "Aggregate actual throughput: {:.2} Mbps ({dt:.2}s wall time, including startup){warning}",
        sum as f64 * 8. / 1e6 / dt
    );
    if pool.is_shared() {
        summary.push_str(&aggregate);
    } else {
        writeln!(io::stdout().lock(), "{aggregate}")?;
    }
    Ok(summary)
}

fn benchmark_url() -> String {
    std::env::var("FASTDL_RS_BENCHMARK_URL")
        .unwrap_or_else(|_| "https://speed.cloudflare.com/__down?bytes=25000000".to_owned())
}

pub async fn benchmark(seconds: u32, cancel: CancellationToken) -> Result<()> {
    let url = benchmark_url();
    let pool = Pool::acquire(&url).await?;
    benchmark_in(pool, seconds, url, cancel).await.map(|_| ())
}

/// Benchmarks run alone, drawing from the existing shared workers.
pub async fn benchmark_shared(
    pool: &SharedPool,
    seconds: u32,
    cancel: CancellationToken,
) -> Result<String> {
    ensure!((5..=30).contains(&seconds), "invalid benchmark duration");
    let url = benchmark_url();
    let lease = tokio::select! {
        biased;
        _ = cancel.cancelled() => bail!("benchmark cancelled"),
        result = Pool::lease(pool, &url) => result?,
    };
    benchmark_in(lease, seconds, url, cancel).await
}

async fn benchmark_in(
    mut pool: Pool,
    seconds: u32,
    url: String,
    cancel: CancellationToken,
) -> Result<String> {
    let scratch = if pool.is_shared() {
        None
    } else {
        Some(tempfile::NamedTempFile::new()?)
    };
    let path = scratch
        .as_ref()
        .map_or(std::path::Path::new(""), |f| f.path());
    let result = tokio::select! {
        biased;
        _=cancel.cancelled()=>Err(anyhow::anyhow!("benchmark cancelled")),
        result=timeout(STALL,measure(&mut pool,seconds,url,path))=>result.context("benchmark timed out").and_then(|r|r)
    };
    pool.close(result.is_err()).await?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn streamed(stage: &Stage) -> Result<Transfer> {
        let object = Resource {
            url: "fixture".into(),
            size: Some(128 * MIB),
            validator: Some("v1".into()),
            chunk: MIB,
            tiny: None,
        };
        let mut tx = Transfer::new(
            object,
            stage,
            3,
            Output::Web(Arc::new(|_| {})),
            Instant::now(),
        )?;
        tx.grants = 0b111;
        assert!(tx.pending.spread_ready(MIB, 2));
        for wi in 0..2 {
            let span = tx
                .pending
                .claim_spread(128, 2 - wi)
                .context("missing range")?;
            let start = wi * 64;
            assert_eq!(span, start..start + 64);
            tx.reserve(wi, span, Some(4))?;
        }
        assert!(tx.pending.is_empty());
        Ok(tx)
    }

    #[test]
    fn stream_grows_on_one_assignment_without_advertising_unwritten_reservations() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("window.bin"))?;
        let mut tx = streamed(&stage)?;
        assert!(tx.stream_mode(Some(0)));
        assert!(!tx.stream_mode(Some(16)));
        assert!(!tx.stream_mode(None));
        assert_eq!(&tx.states[..8], b"11110000");
        assert!(tx.reserve(2, 20..24, None).is_err());
        tx.progress(0, 0, true)?;
        tx.progress(0, 3 * MIB, true)?;
        let s = tx.lanes[0].stream.as_ref().context("missing window")?;
        assert_eq!(s.extensions, 1);
        assert!((8..=12).contains(&s.end));
        tx.progress(0, 42 * MIB + 137, true)?;
        let s = tx.lanes[0].stream.as_ref().context("missing window")?;
        assert!((43..=64).contains(&s.end));
        assert!(s.extensions >= 2 && s.step <= 32);
        assert!(tx.states[..42].iter().all(|&v| v == b'2'));
        assert!(tx.states[42..s.end].iter().all(|&v| v == b'1'));
        assert!(tx.states[s.end..64].iter().all(|&v| v == b'0'));
        assert_eq!(tx.release(0)?, 42..64);
        assert_eq!(tx.bytes(), 42 * MIB);
        assert!(tx.states[42..64].iter().all(|&v| v == b'0'));
        tx.object.size = Some(64 * MIB - 1);
        assert!(!tx.stream_mode(Some(0)));
        tx.object.size = Some(128 * MIB);
        tx.object.validator = None;
        assert!(!tx.stream_mode(Some(0)));
        Ok(())
    }

    #[test]
    fn only_an_ack_releases_the_actual_suffix_of_the_largest_live_gap() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("midpoint.bin"))?;
        let mut tx = streamed(&stage)?;
        for (wi, size) in [20, 4].into_iter().enumerate() {
            tx.progress(wi, 0, true)?;
            tx.progress(wi, size * MIB, true)?;
        }
        let now = Instant::now();
        assert_eq!(tx.split_donor(now), Some(1));
        tx.retries[75] = 1;
        assert_eq!(tx.split_donor(now), Some(0));
        tx.retries[75] = 0;
        tx.lanes[1].stream.as_mut().context("no stream")?.splitting = Some(now);
        assert!(!tx.recovery_allowed(now));
        assert!(tx.pending.is_empty());
        assert!(tx.reserve(2, 100..128, Some(4)).is_err());
        // The writer actually reached 8 MiB since its last 4 MiB sample.
        tx.event(1, Response::Split { keep: 36 * MIB })?;
        assert_eq!(tx.lanes[1].current.as_ref().context("owner")?.span, 64..100);
        assert!(tx.split_donor(now).is_none()); // Work already available.
        assert!(tx.pending.spread_ready(MIB, 1));
        let suffix = tx.pending.claim_spread(128, 1).context("free suffix")?;
        assert_eq!(suffix, 100..128);
        tx.reserve(2, suffix, Some(4))?;
        assert!(tx.progress(1, 36 * MIB + 1, true).is_err());
        tx.event(1, Response::Done { bytes: 36 * MIB })?;
        tx.event(2, Response::Done { bytes: 28 * MIB })?;
        tx.event(0, Response::Done { bytes: 64 * MIB })?;
        assert_eq!(tx.bytes(), 128 * MIB);
        assert!(tx.states.iter().all(|&v| v == b'2'));
        assert_eq!((tx.recovery.restarts, tx.recovery.handoffs), (0, 0));
        Ok(())
    }

    #[test]
    fn unsafe_or_declined_split_and_racing_terminal_keep_exclusive_ownership() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("split.bin"))?;
        let mut tx = streamed(&stage)?;
        tx.progress(0, 0, false)?;
        assert!(tx.lanes[0].stream.is_none());
        assert!(tx.split_gap(0).is_none());
        tx.progress(1, 0, true)?;
        tx.progress(1, 6 * MIB, true)?;
        assert!(tx.event(1, Response::Split { keep: 32 * MIB }).is_err());
        for keep in [2 * MIB, 8 * MIB, 36 * MIB + 1, 61 * MIB, u64::MAX] {
            tx.lanes[1].stream.as_mut().context("stream")?.splitting = Some(Instant::now());
            assert!(tx.event(1, Response::Split { keep }).is_err());
            assert!(tx.pending.is_empty());
        }
        tx.lanes[1].stream.as_mut().context("stream")?.splitting = Some(Instant::now());
        tx.event(1, Response::Split { keep: 0 })?;
        assert!(tx.split_gap(1).is_none());
        assert!(tx.pending.is_empty());
        tx.event(1, Response::Done { bytes: 64 * MIB })?;
        assert_eq!(tx.bytes(), 64 * MIB);
        Ok(())
    }

    #[test]
    fn a_terminal_cancels_inflight_split_without_double_release() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("races.bin"))?;
        let mut tx = streamed(&stage)?;
        for wi in 0..2 {
            tx.progress(wi, 0, true)?;
            tx.progress(wi, 5 * MIB + 137, true)?;
            tx.lanes[wi].stream.as_mut().context("stream")?.splitting = Some(Instant::now());
            if wi == 0 {
                tx.event(wi, Response::Done { bytes: 64 * MIB })?;
                assert!(tx.pending.is_empty());
            } else {
                tx.event(
                    wi,
                    Response::Error {
                        message: "closed".into(),
                        retryable: true,
                    },
                )?;
                assert_eq!(tx.pending.claim(128, 1, 1, 0), Some(69..128));
            }
            assert!(tx.lanes[wi].splitting().is_none());
            assert!(tx.event(wi, Response::Split { keep: 32 * MIB }).is_err());
            assert!(tx.pending.is_empty());
        }
        assert_eq!(tx.bytes(), 69 * MIB);
        Ok(())
    }

    fn assigned(stage: &Stage) -> Result<Transfer> {
        let resource = Resource {
            url: "fixture".into(),
            size: Some(4 * MIB),
            validator: Some("v1".into()),
            chunk: MIB,
            tiny: None,
        };
        let mut tx = Transfer::new(resource, stage, 1, Output::Json, Instant::now())?;
        let span = tx.pending.claim(4, 1, 1, 0).context("expected a range")?;
        tx.states[span.clone()].fill(b'1');
        tx.lanes[0].current = Some(Assignment::new(span));
        tx.lanes[0].yielding = Some(Instant::now());
        Ok(tx)
    }

    fn contested(stage: &Stage) -> Result<Transfer> {
        let mut tx = assigned(stage)?;
        let first = &mut tx.lanes[0];
        first.current = Some(Assignment::new(0..2));
        first.yielding = None;
        tx.lanes.push(Lane {
            current: Some(Assignment::new(2..4)),
            ..Lane::default()
        });
        for i in 0..2 {
            tx.progress(i, 0, true)?;
            tx.progress(i, MIB + (i as u64 + 1) * 1024, true)?;
        }
        Ok(tx)
    }

    #[test]
    fn delayed_peer_gets_a_surplus_lane_after_ack_with_no_lost_blocks() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = contested(&stage)?;
        let now = Instant::now();
        assert_eq!(tx.surrender(now, true), None);
        let early = now + Duration::from_millis(1900);
        assert_eq!(tx.surrender(early, true), None);
        let after_grace = now + Duration::from_secs(2);
        let wi = tx.surrender(after_grace, true).context("no fair handoff")?;
        assert_eq!(wi, 0);
        assert_eq!(tx.states, b"2121");
        assert_eq!(tx.surrender(after_grace, true), None);
        tx.lanes[wi].yielding = Some(now);
        tx.lanes[wi].returning = true;
        tx.event(wi, Response::Yielded)?;
        assert!(tx.lanes[wi].idle(Instant::now()));
        assert_eq!(tx.states, b"2021");
        assert_eq!(tx.bytes(), 2 * MIB + 2048);
        assert_eq!(tx.pending.claim(4, 1, 1, 0), Some(1..2));
        assert!(tx.rescued[1]);
        assert_eq!(tx.surrender(now + Duration::from_secs(10), true), None);
        Ok(())
    }

    #[test]
    fn contention_must_persist_and_unsafe_or_repeated_work_is_skipped() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = contested(&stage)?;
        let now = Instant::now();
        assert_eq!(tx.surrender(now, true), None);
        assert_eq!(tx.surrender(now + Duration::from_secs(1), false), None);
        assert_eq!(tx.surrender(now + Duration::from_secs(2), true), None);
        tx.rescued[1] = true;
        tx.retries[3] = 1;
        let later = now + Duration::from_secs(5);
        assert_eq!(tx.surrender(later, true), None);
        tx.retries[3] = 0;
        tx.lanes[1]
            .current
            .as_mut()
            .context("missing slot")?
            .bounded = false;
        assert_eq!(tx.surrender(later, true), None);
        tx.lanes[1]
            .current
            .as_mut()
            .context("missing slot")?
            .bounded = true;
        tx.object.validator = None;
        assert_eq!(tx.surrender(later, true), None);
        Ok(())
    }

    fn degraded(now: Instant) -> Health {
        let t = now - Duration::from_secs(2);
        let mut h = Health::default();
        h.begin(t, Duration::from_millis(35));
        h.add(t + Duration::from_millis(250), MIB);
        h.add(t + Duration::from_millis(500), MIB);
        h.finish(t + Duration::from_millis(500));
        // A subsequent response on this already warm worker slows down.
        h.begin(t + Duration::from_millis(550), Duration::from_millis(50));
        h.add(now, MIB / 4);
        h
    }

    fn active_decay(stage: &Stage) -> Result<Transfer> {
        let mut tx = assigned(stage)?;
        tx.lanes[0].yielding = None;
        tx.progress(0, 0, true)?;
        tx.progress(0, 2 * MIB + 137, true)?;
        let now = Instant::now();
        tx.lanes[0].health = degraded(now);
        Ok(tx)
    }

    fn peer_fixture(stage: &Stage, boundary: bool) -> Result<(Transfer, Instant)> {
        let now = Instant::now();
        let headers = now - Duration::from_secs(4);
        let setup = Duration::from_millis(if boundary { 1250 } else { 200 });
        let object = Resource {
            url: "fixture".into(),
            size: Some(64 * MIB),
            validator: Some("v1".into()),
            chunk: MIB,
            tiny: None,
        };
        let mut tx = Transfer::new(
            object,
            stage,
            4,
            Output::Web(Arc::new(|_| {})),
            headers - setup,
        )?;
        tx.grants = 0b1111;
        for (i, lane) in tx.lanes.iter_mut().enumerate() {
            let len = if i == 0 && boundary { 2 } else { 14 };
            let span = tx.pending.claim(len, 1, 1, 0).context("test range")?;
            let mut run = Assignment::new(span.clone());
            run.sent = headers - setup;
            run.headers = Some(headers);
            run.bounded = true;
            run.last = now;
            lane.health.begin(headers, setup);
            for n in 1..=16 {
                let bytes = if i != 0 {
                    3 * MIB / 4
                } else if boundary {
                    MIB / 8
                } else {
                    5 * MIB / 64
                };
                lane.health
                    .add(headers + Duration::from_millis(n * 250), bytes);
                run.received += bytes;
            }
            run.confirmed = (run.received / MIB).min(len as u64 - 1) as usize;
            tx.states[span.clone()].fill(b'1');
            tx.states[span.start..span.start + run.confirmed].fill(b'2');
            lane.current = Some(run);
        }
        Ok((tx, now))
    }

    #[test]
    fn peer_outlier_is_web_only_and_waits_for_the_same_writer_to_yield() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("peers.bin"))?;
        let (mut tx, now) = peer_fixture(&stage, false)?;
        let web = std::mem::replace(&mut tx.output, Output::Json);
        assert!(tx.restart_candidate(now).is_none());
        tx.output = web;
        tx.grants = 0b0111;
        assert!(tx.restart_candidate(now).is_none());
        tx.grants = 0b1111;
        assert!(tx.restart_candidate(now + Duration::from_secs(1)).is_none());
        tx.retries[1] = 1;
        assert!(tx.restart_candidate(now).is_none());
        tx.retries[1] = 0;
        tx.rescued[1] = true;
        assert!(tx.restart_candidate(now).is_none());
        tx.rescued[1] = false;
        let (wi, decision) = tx.restart_candidate(now).context("cold outlier")?;
        assert_eq!(wi, 0);
        assert!(decision.peer);
        tx.lanes[wi].yielding = Some(now);
        tx.lanes[wi].recovering = Some(decision);
        assert!(tx.lanes[wi].replacement.is_none());
        tx.event(wi, Response::Yielded)?;
        let (suffix, _, replay) = tx.lanes[wi].replacement.as_ref().context("replacement")?;
        assert_eq!(*suffix, 1..14);
        assert_eq!(*replay, MIB / 4);
        assert_eq!(tx.lanes[wi].done, MIB);
        assert_eq!(tx.recovery.peer_restarts, 0);
        assert_eq!(tx.recovery.restarts, 0);
        Ok(())
    }

    #[test]
    fn fresh_peer_boundary_avoids_replay_and_excludes_stale_or_last_wave() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("boundary.bin"))?;
        let (mut tx, now) = peer_fixture(&stage, true)?;
        tx.lanes[0].health.finish(now);
        tx.lanes[0].current = None;
        let span = tx.pending.claim(4, 1, 1, 0).context("next span")?;
        assert!(tx.at_boundary(0, &span, now).is_some_and(|d| d.peer));
        assert!(
            tx.at_boundary(0, &span, now + Duration::from_millis(501))
                .is_none()
        );
        tx.retries[span.start] = 1;
        assert!(tx.at_boundary(0, &span, now).is_none());
        tx.retries[span.start] = 0;
        tx.pending = Pending::default();
        assert!(tx.at_boundary(0, &span, now).is_none());
        Ok(())
    }

    #[test]
    fn recovery_waits_for_ack_and_restarts_only_unconfirmed_suffix() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = active_decay(&stage)?;
        let now = Instant::now();
        let (wi, decision) = tx.restart_candidate(now).context("missing recovery")?;
        tx.lanes[wi].yielding = Some(now);
        tx.lanes[wi].recovering = Some(decision);
        assert!(tx.lanes[wi].replacement.is_none() && tx.pending.is_empty());
        assert_eq!(tx.states, b"2211");
        tx.event(wi, Response::Yielded)?;
        assert_eq!(tx.states, b"2200");
        assert_eq!(tx.bytes(), 2 * MIB);
        assert!(tx.pending.is_empty());
        let (span, _, replay) = tx.lanes[wi]
            .replacement
            .as_ref()
            .context("missing reserved suffix")?;
        assert_eq!(*span, 2..4);
        assert_eq!(*replay, 137);
        // Counters are charged on actual fresh dispatch, never on Yield.
        assert_eq!(tx.recovery.restarts, 0);
        assert_eq!(tx.recovery.handoffs, 0);
        match tx.object.request(span, true) {
            Request::Range {
                start,
                end,
                fresh_client,
                ..
            } => {
                assert!(fresh_client);
                assert_eq!((start, end), (2 * MIB, 4 * MIB - 1));
            }
            _ => bail!("expected range"),
        }
        Ok(())
    }

    #[test]
    fn racing_terminal_beats_reconnect_including_rejection() -> Result<()> {
        for (reply, failure) in [
            (Response::Done { bytes: 4 * MIB }, false),
            (
                Response::Error {
                    message: "HTTP 403".into(),
                    retryable: false,
                },
                true,
            ),
            (
                Response::Error {
                    message: "HTTP 503".into(),
                    retryable: true,
                },
                false,
            ),
        ] {
            let temp = tempfile::tempdir()?;
            let stage = Stage::open(&temp.path().join("test.bin"))?;
            let mut tx = active_decay(&stage)?;
            let now = Instant::now();
            let (wi, d) = tx.restart_candidate(now).context("missing recovery")?;
            tx.lanes[wi].yielding = Some(now);
            tx.lanes[wi].recovering = Some(d);
            let terminal_error = matches!(reply, Response::Error { .. });
            tx.event(wi, reply)?;
            assert!(tx.pending.is_empty());
            assert_eq!(tx.event(wi, Response::Yielded).is_err(), failure);
            assert!(tx.lanes[wi].replacement.is_none());
            assert_eq!(tx.recovery.restarts, 0);
            assert_eq!(tx.recovery.handoffs, 0);
            if !terminal_error {
                assert_eq!(tx.bytes(), 4 * MIB);
                assert_eq!(tx.states, b"2222");
            } else if !failure {
                assert_eq!(tx.pending.claim(4, 1, 1, 0), Some(2..4));
                assert!(tx.lanes[wi].retry_at.is_some());
            }
        }
        Ok(())
    }

    #[test]
    fn shared_slump_blocks_active_and_boundary_restart() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = active_decay(&stage)?;
        let now = Instant::now();
        assert!(tx.restart_candidate(now).is_some());
        tx.lanes.push(Lane {
            health: degraded(now),
            ..Lane::default()
        });
        assert!(tx.shared_slowdown(now));
        assert!(tx.restart_candidate(now).is_none());
        tx.lanes[0].health.finish(now);
        tx.lanes[1].health.finish(now);
        assert!(tx.at_boundary(0, &(2..4), now).is_none());
        Ok(())
    }

    #[test]
    fn wait_for_natural_boundary_if_response_almost_complete() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = assigned(&stage)?;
        tx.lanes[0].yielding = None;
        tx.progress(0, 0, true)?;
        tx.progress(0, 4 * MIB - 1024, true)?;
        let now = Instant::now();
        tx.lanes[0].health = degraded(now);
        assert!(tx.restart_candidate(now).is_none());
        tx.event(0, Response::Done { bytes: 4 * MIB })?;
        let next = Instant::now();
        assert!(tx.at_boundary(0, &(0..1), next).is_some());
        tx.retries[0] = 1;
        assert!(tx.at_boundary(0, &(0..1), next).is_none());
        Ok(())
    }

    #[test]
    fn unsupported_bodies_and_retry_ranges_never_refresh() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = active_decay(&stage)?;
        tx.retries[2] = 1;
        assert!(tx.restart_candidate(Instant::now()).is_none());
        tx.retries[2] = 0;
        tx.progress(0, 2 * MIB + 300, false)?;
        assert!(tx.restart_candidate(Instant::now()).is_none());
        tx.lanes[0].health = degraded(Instant::now());
        tx.object.validator = None;
        assert!(tx.restart_candidate(Instant::now()).is_none());
        Ok(())
    }
    #[test]
    fn racing_completion_waits_for_ack_and_counts_only_once() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = assigned(&stage)?;
        tx.event(
            0,
            Response::Progress {
                bytes: 4 * MIB,
                bounded: true,
            },
        )?;
        assert_eq!(tx.states, b"2221");
        tx.event(0, Response::Done { bytes: 4 * MIB })?;
        assert!(tx.pending.is_empty());
        assert!(!tx.lanes[0].idle(Instant::now()));
        assert_eq!(tx.states, b"2221");
        tx.event(0, Response::Yielded)?;
        assert!(tx.pending.is_empty());
        assert!(tx.lanes[0].idle(Instant::now()));
        assert_eq!(tx.states, b"2222");
        assert_eq!(tx.bytes(), 4 * MIB);
        assert!(tx.event(0, Response::Yielded).is_err());
        Ok(())
    }

    #[test]
    fn racing_failure_keeps_unfinished_work_exclusive_until_ack() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = assigned(&stage)?;
        tx.event(
            0,
            Response::Progress {
                bytes: MIB + 137,
                bounded: true,
            },
        )?;
        tx.event(
            0,
            Response::Error {
                retryable: true,
                message: "disconnect".into(),
            },
        )?;
        assert!(tx.pending.is_empty());
        assert!(!tx.lanes[0].idle(Instant::now()));
        tx.event(0, Response::Yielded)?;
        assert_eq!(tx.states, b"2000");
        assert_eq!(tx.bytes(), MIB);
        assert_eq!(tx.pending.claim(4, 1, 1, 0), Some(1..4));
        assert_eq!(tx.retries, vec![0, 1, 1, 1]);
        Ok(())
    }

    #[test]
    fn yielded_body_keeps_only_verified_whole_prefix_blocks() -> Result<()> {
        for bounded in [true, false] {
            let temp = tempfile::tempdir()?;
            let stage = Stage::open(&temp.path().join("test.bin"))?;
            let mut tx = assigned(&stage)?;
            tx.event(
                0,
                Response::Progress {
                    bytes: 2 * MIB + 137,
                    bounded,
                },
            )?;
            assert_eq!(tx.bytes(), 2 * MIB + 137);
            assert!(tx.pending.is_empty());
            tx.event(0, Response::Yielded)?;
            let confirmed = if bounded { 2 } else { 0 };
            assert_eq!(tx.bytes(), confirmed as u64 * MIB);
            assert_eq!(tx.pending.claim(4, 1, 1, 0), Some(confirmed..4));
            assert!(tx.rescued[confirmed..].iter().all(|v| *v));
            assert!(tx.retries.iter().all(|v| *v == 0));
            tx.flush()?;
            drop(tx);
            drop(stage);
            let stage = Stage::open(&temp.path().join("test.bin"))?;
            let (_, bits) = stage.prepare("fixture", Some("v1"), Some(4 * MIB), MIB, 4)?;
            assert_eq!(bits, if bounded { b"2200" } else { b"0000" });
        }
        Ok(())
    }

    #[tokio::test]
    async fn background_checkpoint_orders_frozen_snapshot_before_interruption() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let stage = Stage::open(&temp.path().join("test.bin"))?;
        let mut tx = assigned(&stage)?;
        tx.progress(0, MIB + 12, true)?;
        tx.last_flush = Instant::now() - Duration::from_secs(1);
        tx.checkpoint_if_due().await?;
        assert!(tx.flushing.is_some() && tx.checkpoint.is_none());
        // Received progress after launching a checkpoint must stay dirty,
        // even if it arrives before the background transaction starts.
        tx.progress(0, 2 * MIB + 24, true)?;
        assert_eq!(tx.dirty_bytes, MIB);
        tx.drain().await?;
        let mask = || -> Result<Vec<u8>> {
            let conn = rusqlite::Connection::open_with_flags(
                stage.path.with_file_name("resume.db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            Ok(
                conn.query_row("SELECT complete FROM object WHERE slot=1", [], |row| {
                    row.get(0)
                })?,
            )
        };
        assert_eq!(mask()?, vec![1u8]);
        tx.release(0)?;
        tx.flush()?;
        assert_eq!(mask()?, vec![3u8]);
        assert_eq!(tx.bytes(), 2 * MIB);
        Ok(())
    }
}
