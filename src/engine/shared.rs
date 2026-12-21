//! A daemon owns physical workers, a transfer leases a subset of them.
//! The short allocator lock never spans an await. Only each worker's actor
//! touches its transport, including all cancellation and recovery commands.
use super::{
    native::{NativeNetwork, provision},
    pool::{acquire_allocation, configured_workers},
    transport::Transport,
};
use crate::wire::{Request, Response};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::VecDeque,
    env,
    fs::{File, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

type Id = u64;
type Replies = mpsc::Sender<(usize, Result<Response>)>;

const SPARE_DWELL: Duration = Duration::from_secs(8);
const PROBE_GRACE: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Slot {
    ready: bool,
    retrying: bool,
    owner: Option<Id>,
}

struct Customer {
    id: Id,
    wanted: usize,
    unsafe_release: bool,
    demand_since: Option<Instant>,
    share_since: Instant,
}

struct Book {
    serial: Id,
    slots: Vec<Slot>,
    clients: VecDeque<Customer>,
}

impl Book {
    fn new(n: usize) -> Self {
        Self {
            serial: 0,
            slots: (0..n).map(|_| Slot::default()).collect(),
            clients: VecDeque::new(),
        }
    }
    fn register(&mut self) -> Id {
        self.serial += 1;
        let id = self.serial;
        let now = Instant::now();
        self.clients.push_back(Customer {
            id,
            wanted: 1,
            unsafe_release: false,
            demand_since: None,
            share_since: now,
        });
        self.fill(now);
        id
    }
    fn remove(&mut self, id: Id) {
        self.clients.retain(|j| j.id != id);
        for slot in &mut self.slots {
            if slot.owner == Some(id) {
                slot.owner = None;
            }
        }
        self.fill(Instant::now());
    }
    fn count(&self, id: Id) -> usize {
        self.slots.iter().filter(|s| s.owner == Some(id)).count()
    }
    // Priority by smallest live share first. Moving a recipient to the
    // back of the queue rotates a spare worker among equally hungry jobs.
    fn waiter(&self, eligible: impl Fn(&Customer, usize) -> bool) -> Option<(usize, usize)> {
        self.clients
            .iter()
            .enumerate()
            .filter_map(|(index, j)| {
                let n = self.count(j.id);
                (n < j.wanted && eligible(j, n)).then_some((index, n))
            })
            .min_by_key(|&(_, n)| n)
    }
    fn grant(&mut self, slot: usize, recipient: usize, now: Instant) {
        if let Some(mut job) = self.clients.remove(recipient) {
            if let Some(old) = self.slots[slot].owner.replace(job.id)
                && let Some(previous) = self.clients.iter_mut().find(|j| j.id == old)
            {
                previous.share_since = now;
            }
            job.share_since = now;
            self.clients.push_back(job);
        }
    }
    fn fill(&mut self, now: Instant) {
        let available = |s: &Slot| s.ready && s.owner.is_none();
        let mut free = self.slots.iter().filter(|s| available(s)).count();
        if free == 0 {
            return;
        }
        let probing = self
            .clients
            .iter()
            .filter(|j| j.demand_since.is_none())
            .count();
        for i in 0..self.slots.len() {
            if available(&self.slots[i]) {
                // The first probe to finish can launch its share immediately.
                // For less than one scheduler tick, leave room for the others
                // to expand from their single probe slot. Keep full demand so
                // a small or cancelled peer frees the rest in this same fill.
                let Some((recipient, _)) = self.waiter(|job, held| {
                    probing == 0
                        || job
                            .demand_since
                            .is_none_or(|t| now.saturating_duration_since(t) >= PROBE_GRACE)
                        || held < (free + held + probing).div_ceil(1 + probing)
                }) else {
                    break;
                };
                self.grant(i, recipient, now);
                free -= 1;
            }
        }
    }
    // When the shares differ by one, rotate only after both have settled.
    // Pick the oldest grant first so the fastest job doesn't always donate.
    fn spare_due(&self, id: Id, mine: usize, recipient: usize, now: Instant) -> bool {
        let settled = |j: &Customer| now.saturating_duration_since(j.share_since) >= SPARE_DWELL;
        settled(&self.clients[recipient])
            && self
                .clients
                .iter()
                .find(|j| self.count(j.id) == mine)
                .is_some_and(|j| j.id == id && settled(j))
    }
    // An active writer cannot be revoked. New arrivals are reserved a
    // worker at an idle boundary before the previous owner can reuse it.
    fn refresh(
        &mut self,
        id: Id,
        wanted: usize,
        idle: impl Iterator<Item = (usize, bool)>,
    ) -> Result<()> {
        self.refresh_at(id, wanted, idle, Instant::now())
    }
    fn refresh_at(
        &mut self,
        id: Id,
        wanted: usize,
        idle: impl Iterator<Item = (usize, bool)>,
        now: Instant,
    ) -> Result<()> {
        let job = self
            .clients
            .iter_mut()
            .find(|j| j.id == id)
            .context("closed worker lease")?;
        job.wanted = wanted;
        job.demand_since.get_or_insert(now);
        self.fill(now);
        for (i, completed) in idle {
            if self.slots[i].owner != Some(id) {
                continue;
            }
            if wanted == 0 {
                self.slots[i].owner = None;
                continue;
            }
            let Some((recipient, other)) = self.waiter(|j, _| j.id != id) else {
                break;
            };
            let mine = self.count(id);
            // Never delay usable capacity, a new job's first worker or
            // rebalancing when one job has at least two more than another.
            if mine > wanted
                || mine > other + 1
                || (completed
                    && mine > other
                    && (other == 0 || self.spare_due(id, mine, recipient, now)))
            {
                self.grant(i, recipient, now);
            }
        }
        self.fill(now);
        Ok(())
    }
    // Pick one donor at a time. A job that already has its requested
    // share (e.g. a single-stream body) is never a reason to interrupt work.
    fn recipient_share(&self, id: Id) -> Option<usize> {
        let (_, other) = self.waiter(|j, _| j.id != id)?;
        if self.count(id) <= other + 1 {
            return None;
        }
        let donor = self.clients.iter().max_by_key(|j| self.count(j.id))?;
        (donor.id == id).then_some(other)
    }
    fn contended(&self, id: Id) -> bool {
        self.recipient_share(id) == Some(0)
    }
    fn imbalanced(&self, id: Id) -> bool {
        self.recipient_share(id).is_some_and(|share| share > 0)
    }
}

struct State {
    book: Mutex<Book>,
    changed: Notify,
    stop: CancellationToken,
}
impl State {
    fn lock(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn online(&self, i: usize) {
        let mut b = self.lock();
        b.slots[i].ready = true;
        b.slots[i].retrying = false;
        b.fill(Instant::now());
        self.changed.notify_waiters();
    }
    fn offline(&self, i: usize, safe: bool) {
        let mut b = self.lock();
        let now = Instant::now();
        let old = std::mem::take(&mut b.slots[i]);
        b.slots[i].retrying = safe && !self.stop.is_cancelled();
        if let Some(c) = b.clients.iter_mut().find(|c| Some(c.id) == old.owner) {
            c.unsafe_release |= !safe;
            c.share_since = now;
        }
        b.fill(now);
        self.changed.notify_waiters();
    }
}

struct Inner {
    names: Vec<String>,
    local: bool,
    request_mib: AtomicU64,
    network: Option<Arc<AsyncMutex<NativeNetwork>>>,
    state: Arc<State>,
    commands: Vec<mpsc::UnboundedSender<Command>>,
    actors: tokio::sync::Mutex<Vec<JoinHandle<Result<()>>>>,
}
impl Drop for Inner {
    fn drop(&mut self) {
        self.state.stop.cancel();
    }
}

#[derive(Clone)]
pub struct SharedPool(Arc<Inner>);

impl SharedPool {
    pub async fn open(names: Vec<String>) -> Result<Self> {
        let local = env::var_os("FASTDL_RS_LOCAL_WORKERS").is_some();
        let allowed = configured_workers()?;
        ensure!(
            (1..=allowed.len()).contains(&names.len()),
            "invalid pool size"
        );
        for (i, name) in names.iter().enumerate() {
            let valid = allowed.contains(name)
                || (local && (1..=allowed.len()).any(|n| name == &format!("127.0.0.{n}")));
            ensure!(
                valid && !names[..i].contains(name),
                "worker outside configured pool"
            );
        }
        let lock = acquire_allocation(&names, local).await?.map(Arc::new);
        let network = if local {
            None
        } else {
            Some(Arc::new(AsyncMutex::new(provision(&names).await?)))
        };
        let state = Arc::new(State {
            book: Mutex::new(Book::new(names.len())),
            changed: Notify::new(),
            stop: CancellationToken::new(),
        });
        let mut commands = Vec::new();
        let mut actors = Vec::new();
        let mut startup = Vec::new();
        for (i, name) in names.iter().enumerate() {
            let (tx, rx) = mpsc::unbounded_channel();
            let (ready, wait) = oneshot::channel();
            commands.push(tx);
            startup.push(wait);
            let actor_state = state.clone();
            let actor_network = network.clone();
            let name = name.clone();
            let permit = lock.clone();
            actors.push(tokio::spawn(async move {
                // Retain the process-wide allocation lock even if a startup
                // or shutdown caller is cancelled, through transport cleanup.
                let result = supervise(actor_state, i, name, local, actor_network, rx, ready).await;
                drop(permit);
                result
            }));
        }
        let pool = Self(Arc::new(Inner {
            names,
            local,
            request_mib: AtomicU64::new(0),
            network,
            state,
            commands,
            actors: tokio::sync::Mutex::new(actors),
        }));
        for ready in startup {
            if !matches!(ready.await, Ok(true)) {
                pool.shutdown().await?;
                bail!("worker pool startup failed");
            }
        }
        Ok(pool)
    }

    pub fn ready_count(&self) -> usize {
        self.0.state.lock().slots.iter().filter(|s| s.ready).count()
    }
    /// Zero selects adaptive sizing. New requests sample this independent
    /// setting without replacing leases or interrupting a response body.
    pub fn set_request_mib(&self, value: u64) {
        self.0.request_mib.store(value, Ordering::Relaxed);
    }
    pub(super) fn local(&self) -> bool {
        self.0.local
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.0.state.stop.cancel();
        let mut handles = self.0.actors.lock().await;
        let mut failed = false;
        while let Some(handle) = handles.pop() {
            failed |= !matches!(handle.await, Ok(Ok(())));
        }
        drop(handles);
        let cleanup = if let Some(network) = &self.0.network {
            network.lock().await.cleanup().await
        } else {
            Ok(())
        };
        ensure!(!failed, "worker cleanup failed");
        cleanup
    }

    pub(super) async fn lease(&self) -> Result<Lease> {
        let n = self.0.names.len();
        let s = &self.0.state;
        let id = s.lock().register();
        let mut lease = Lease {
            pool: self.clone(),
            id,
            lanes: (0..n).collect(),
            phase: vec![Phase::Idle; n],
            late_ack: None,
            output: None,
            guard: None,
        };
        lease.reserve_probe().await?;
        Ok(lease)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Idle,
    Busy,
    Yielding,
    LostDuringYield,
    Completed,
}

pub(super) struct Lease {
    pool: SharedPool,
    id: Id,
    lanes: Vec<usize>,
    phase: Vec<Phase>,
    late_ack: Option<usize>,
    output: Option<Arc<File>>,
    guard: Option<Arc<File>>,
}

impl Lease {
    // Before the first data assignment only, lane zero follows the
    // reservation for the probe. This also covers a worker dying mid-probe.
    pub(super) async fn reserve_probe(&mut self) -> Result<()> {
        let s = &self.pool.0.state;
        loop {
            let notified = s.changed.notified();
            ensure!(!s.stop.is_cancelled(), "worker pool stopped");
            {
                let b = s.lock();
                if let Some(i) = b.slots.iter().position(|slot| slot.owner == Some(self.id)) {
                    let logical = self
                        .lanes
                        .iter()
                        .position(|&slot| slot == i)
                        .context("missing probe lane")?;
                    self.lanes.swap(0, logical);
                    return Ok(());
                }
                ensure!(
                    b.slots.iter().any(|slot| slot.ready || slot.retrying),
                    "worker pool unavailable"
                );
            }
            tokio::select! {
                _=s.stop.cancelled()=>bail!("worker pool stopped"),
                _=notified=>{},
            }
        }
    }
    pub(super) fn take_late_ack(&mut self) -> Option<usize> {
        self.late_ack.take()
    }

    pub(super) fn names(&self) -> Vec<String> {
        self.lanes
            .iter()
            .map(|&i| self.pool.0.names[i].clone())
            .collect()
    }
    pub(super) fn attach(&mut self, file: &File, guard: &File) -> Result<()> {
        ensure!(self.output.is_none(), "output already attached");
        let original = file.metadata()?;
        let fd = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
        let m = fd.metadata()?;
        ensure!(
            m.is_file() && m.nlink() == 1 && (m.dev(), m.ino()) == (original.dev(), original.ino()),
            "invalid shared output"
        );
        self.output = Some(Arc::new(fd));
        self.guard = Some(Arc::new(guard.try_clone()?));
        Ok(())
    }
    pub(super) fn held(&self, wi: usize) -> bool {
        self.pool.0.state.lock().slots[self.lanes[wi]].owner == Some(self.id)
    }
    pub(super) fn request_mib(&self) -> u64 {
        self.pool.0.request_mib.load(Ordering::Relaxed)
    }
    pub(super) fn contended(&self) -> bool {
        self.pool.0.state.lock().contended(self.id)
    }
    pub(super) fn imbalanced(&self) -> bool {
        self.pool.0.state.lock().imbalanced(self.id)
    }
    pub(super) fn refresh(&mut self, wanted: usize) -> Result<()> {
        let s = &self.pool.0.state;
        ensure!(!s.stop.is_cancelled(), "worker pool stopped");
        let mut b = s.lock();
        ensure!(wanted <= self.lanes.len(), "invalid worker demand");
        ensure!(
            wanted == 0 || b.slots.iter().any(|slot| slot.ready || slot.retrying),
            "worker pool unavailable"
        );
        let idle = self
            .lanes
            .iter()
            .zip(&self.phase)
            .filter_map(|(&i, &p)| match p {
                Phase::Idle => Some((i, false)),
                Phase::Completed => Some((i, true)),
                _ => None,
            });
        b.refresh(self.id, wanted, idle)?;
        for p in &mut self.phase {
            if *p == Phase::Completed {
                *p = Phase::Idle;
            }
        }
        s.changed.notify_waiters();
        Ok(())
    }
    pub(super) fn send(&mut self, wi: usize, request: &Request, tx: Replies) -> Result<()> {
        let yielding = matches!(request, Request::Yield);
        let splitting = matches!(request, Request::Split);
        let slot = *self.lanes.get(wi).context("unknown pool worker")?;
        let p = &mut self.phase[wi];
        ensure!(
            if yielding || splitting {
                *p == Phase::Busy
            } else {
                matches!(p, Phase::Idle | Phase::Completed)
            },
            "worker already has a request"
        );
        let output = if request.needs_output() {
            Some(self.output.clone().context("no attached output")?)
        } else {
            None
        };
        let state = &self.pool.0.state;
        let b = state.lock();
        ensure!(!state.stop.is_cancelled(), "worker pool stopped");
        // The worker may have died since the scheduler checked held().
        // Only confirmed process closure is safe to turn into a retry.
        ensure!(
            !b.clients
                .iter()
                .any(|j| j.id == self.id && j.unsafe_release),
            "worker release unconfirmed"
        );
        if splitting {
            // This is a control for the existing writer, never a second
            // request. Its terminal also cancels any unanswered split.
            if b.slots[slot].owner == Some(self.id) {
                self.pool.0.commands[slot]
                    .send(Command::Split { id: self.id, wi })
                    .map_err(|_| anyhow::anyhow!("worker unavailable"))?;
            }
            return Ok(());
        }
        if b.slots[slot].owner != Some(self.id) {
            if yielding {
                // The terminal is already on its way, possibly queued behind
                // progress. Return the release only after that terminal.
                *p = Phase::LostDuringYield;
            } else {
                tx.try_send((wi, Ok(interrupted())))
                    .map_err(|_| anyhow::anyhow!("worker queue full"))?;
                *p = Phase::Busy;
            }
            return Ok(());
        }
        let reply = Target {
            id: self.id,
            wi,
            tx,
            split_pending: false,
        };
        self.pool.0.commands[slot]
            .send(Command::Issue {
                request: request.clone(),
                output,
                reply,
            })
            .map_err(|_| anyhow::anyhow!("worker unavailable"))?;
        *p = if yielding {
            Phase::Yielding
        } else {
            Phase::Busy
        };
        Ok(())
    }
    pub(super) fn received(&mut self, wi: usize, response: &Response) -> Result<()> {
        let p = self.phase.get_mut(wi).context("unknown reply worker")?;
        ensure!(
            matches!(p, Phase::Busy | Phase::Yielding | Phase::LostDuringYield),
            "late worker reply"
        );
        match response {
            Response::Progress { .. } | Response::Split { .. } => {}
            Response::Yielded => {
                ensure!(*p == Phase::Yielding, "unexpected worker yield");
                *p = Phase::Completed;
            }
            _ if *p == Phase::LostDuringYield => {
                *p = Phase::Yielding;
                self.late_ack = Some(wi);
            }
            _ if *p == Phase::Yielding => {} // terminal raced with Yield
            _ => *p = Phase::Completed,
        }
        Ok(())
    }

    // Enqueue a barrier before giving up a slot, even if the caller unwinds.
    // The actor drains through Yielded or closes the worker before taking
    // another command. The directory lock stays on the host until then.
    fn drain(&mut self) -> Vec<oneshot::Receiver<bool>> {
        let mut barriers = Vec::new();
        let b = self.pool.0.state.lock();
        for (&slot, phase) in self.lanes.iter().zip(&mut self.phase) {
            if !matches!(phase, Phase::Busy | Phase::Yielding) {
                continue;
            }
            *phase = Phase::Idle;
            if b.slots[slot].owner != Some(self.id) {
                continue;
            }
            let (done, ack) = oneshot::channel();
            let _ = self.pool.0.commands[slot].send(Command::Drain {
                id: self.id,
                done,
                _guard: self.guard.clone(),
            });
            barriers.push(ack);
        }
        barriers
    }
    pub(super) async fn close(mut self) -> Result<()> {
        let mut safe = true;
        for ack in self.drain() {
            safe &= matches!(ack.await, Ok(true));
        }
        safe &= !self
            .pool
            .0
            .state
            .lock()
            .clients
            .iter()
            .any(|j| j.id == self.id && j.unsafe_release);
        ensure!(safe, "worker release unconfirmed");
        Ok(())
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.drain();
        let s = &self.pool.0.state;
        s.lock().remove(self.id);
        s.changed.notify_waiters();
    }
}

struct Target {
    id: Id,
    wi: usize,
    tx: Replies,
    split_pending: bool,
}
fn interrupted() -> Response {
    Response::Error {
        message: "worker process interrupted".to_owned(),
        retryable: true,
    }
}

impl Target {
    // This actor processes one FIFO stream per physical worker. A stale
    // control must never acquire a writer or change its reply channel.
    fn begin_split(&mut self, id: Id, wi: usize) -> bool {
        if self.id != id || self.wi != wi || self.split_pending {
            return false;
        }
        self.split_pending = true;
        true
    }
    fn accept(&mut self, response: &Response) -> bool {
        match response {
            Response::Split { .. } => std::mem::take(&mut self.split_pending),
            Response::Progress { .. } => true,
            _ => {
                self.split_pending = false;
                true
            }
        }
    }
    // A confirmed process exit is a stronger fence than a Yield ACK.
    // Deliver at most one terminal and preserve the original ACK order.
    async fn lost(&self, safe: bool, needs_terminal: bool, needs_ack: bool) {
        if !safe {
            let _ = self
                .tx
                .send((self.wi, Err(anyhow::anyhow!("worker release unconfirmed"))))
                .await;
            return;
        }
        if needs_terminal {
            let _ = self.tx.send((self.wi, Ok(interrupted()))).await;
        }
        if needs_ack {
            let _ = self.tx.send((self.wi, Ok(Response::Yielded))).await;
        }
    }
}
enum Command {
    Split {
        id: Id,
        wi: usize,
    },
    Issue {
        request: Request,
        output: Option<Arc<File>>,
        reply: Target,
    },
    Drain {
        id: Id,
        done: oneshot::Sender<bool>,
        _guard: Option<Arc<File>>,
    },
}

async fn drain(transport: &mut Transport, yielding: bool) -> Result<()> {
    if !yielding {
        transport.send(&Request::Yield, None).await?;
    }
    timeout(Duration::from_secs(5), async {
        while !matches!(transport.next().await?, Response::Yielded) {}
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("worker release timed out")?
}

// There is one actor per physical process, never per job. A command is
// consumed in full before reading the next command, even across cancellation.
async fn supervise(
    state: Arc<State>,
    i: usize,
    name: String,
    local: bool,
    network: Option<Arc<AsyncMutex<NativeNetwork>>>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    ready: oneshot::Sender<bool>,
) -> Result<()> {
    let mut ready = Some(ready);
    let mut failures = 0;
    while !state.stop.is_cancelled() {
        if failures > 0 {
            if failures > 3 {
                break;
            }
            tokio::select! {
                _=state.stop.cancelled()=>break,
                _=sleep(Duration::from_millis(150 << (failures-1)))=>{},
            }
        }
        let interface = if local {
            None
        } else {
            let Some(network) = network.as_ref() else {
                if let Some(signal) = ready.take() {
                    let _ = signal.send(false);
                    break;
                }
                failures += 1;
                continue;
            };
            let network = network.lock().await;
            let Some(interface) = network.interface_for(&name) else {
                if let Some(signal) = ready.take() {
                    let _ = signal.send(false);
                    break;
                }
                failures += 1;
                continue;
            };
            Some(interface.to_owned())
        };
        let mut worker = match Transport::spawn(&name, local, interface.as_deref()).await {
            Ok(transport) => transport,
            Err(_) => {
                if let Some(signal) = ready.take() {
                    let _ = signal.send(false);
                    break;
                }
                failures += 1;
                continue;
            }
        };
        let started = Instant::now();
        state.online(i);
        if let Some(signal) = ready.take() {
            let _ = signal.send(true);
        }
        let mut target: Option<Target> = None;
        let mut yielding = false;
        let mut sent_terminal = false;
        let mut pending = None;
        loop {
            tokio::select! {
                biased;
                _=state.stop.cancelled()=>break,
                cmd=commands.recv()=>match cmd {
                    None=>break,
                    Some(Command::Split{id,wi})=>{
                        if !yielding && target.as_mut().is_some_and(|t| t.begin_split(id,wi))
                            && worker.send(&Request::Split,None).await.is_err(){break;}
                    }
                    Some(Command::Issue{request,output,reply})=>{
                        let is_yield=matches!(request,Request::Yield);
                        if target.as_ref().is_some_and(|t| !is_yield || t.id!=reply.id || t.wi!=reply.wi || yielding){
                            pending=Some(Command::Issue{request,output,reply});
                            break;
                        }
                        sent_terminal=is_yield && target.is_none();
                        // Yield may race with a split reply from the same writer.
                        target.get_or_insert(reply);
                        yielding=is_yield;
                        if worker.send(&request,output.as_deref()).await.is_err(){break;}
                    }
                    Some(Command::Drain{id,done,_guard})=>{
                        if target.as_ref().is_some_and(|t| t.id==id){
                            if drain(&mut worker,yielding).await.is_err(){
                                pending=Some(Command::Drain{id,done,_guard});
                                break;
                            }
                            target=None;
                            yielding=false;
                        }
                        drop(_guard);
                        let _=done.send(true);
                    }
                },
                next=worker.next()=>{
                    let Ok(response)=next else {break;};
                    let Some(to)=target.as_mut() else {
                        if matches!(response,Response::Split{..}) {continue;}
                        break;
                    };
                    if !to.accept(&response) {continue;}
                    let finished=match response {
                        Response::Progress{..}|Response::Split{..}=>false,
                        Response::Yielded=>true,
                        _=>{sent_terminal=true;!yielding},
                    };
                    tokio::select!{
                        _=state.stop.cancelled()=>break,
                        _=to.tx.send((to.wi,Ok(response)))=>{},
                    }
                    if finished {target=None;yielding=false;}
                }
            }
        }
        // Close before any error escapes to a scheduler. No old worker
        // retains an FD when a new task can acquire a replacement.
        let closed = worker.close().await;
        state.offline(i, closed.is_ok());
        if let Some(t) = target {
            t.lost(closed.is_ok(), !sent_terminal, yielding).await;
        }
        while let Some(cmd) = pending.take().or_else(|| commands.try_recv().ok()) {
            match cmd {
                // Target::lost above (or its queued Issue below) supplies
                // the only terminal. A split never needs its own error.
                Command::Split { .. } => {}
                Command::Issue { request, reply, .. } => {
                    let yield_only = matches!(request, Request::Yield);
                    reply.lost(closed.is_ok(), !yield_only, yield_only).await;
                }
                Command::Drain { done, _guard, .. } => {
                    drop(_guard);
                    let _ = done.send(closed.is_ok());
                }
            }
        }
        closed?;
        failures = if started.elapsed() >= Duration::from_secs(30) {
            1
        } else {
            failures + 1
        };
    }
    state.lock().slots[i].retrying = false;
    state.changed.notify_waiters();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;

    fn ready(n: usize) -> Book {
        let mut b = Book::new(n);
        for slot in &mut b.slots {
            slot.ready = true;
        }
        b
    }

    fn fixture() -> (SharedPool, mpsc::UnboundedReceiver<Command>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let pool = SharedPool(Arc::new(Inner {
            names: vec!["local-1".to_owned()],
            local: true,
            request_mib: AtomicU64::new(0),
            network: None,
            state: Arc::new(State {
                book: Mutex::new(ready(1)),
                changed: Notify::new(),
                stop: CancellationToken::new(),
            }),
            commands: vec![tx],
            actors: tokio::sync::Mutex::new(Vec::new()),
        }));
        (pool, rx)
    }

    #[test]
    fn simultaneous_probes_expand_directly_to_their_shares() -> Result<()> {
        for (workers, shares) in [
            (16, &[8, 8][..]),
            (16, &[6, 5, 5]),
            (3, &[2, 1]),
            (16, &[16]),
        ] {
            let mut pool = ready(workers);
            let ids: Vec<_> = shares.iter().map(|_| pool.register()).collect();
            let start = Instant::now();
            for (i, &id) in ids.iter().enumerate() {
                let now = start + Duration::from_millis(i as u64 * 15);
                pool.refresh_at(id, workers, [(i, true)].into_iter(), now)?;
                // Early progress reports from a fast job must not take the
                // remaining slots while its peers finish their probes.
                for (k, &peer) in ids.iter().enumerate() {
                    if k <= i {
                        pool.refresh_at(peer, workers, std::iter::empty(), now)?;
                    }
                    assert_eq!(pool.count(peer), if k <= i { shares[k] } else { 1 });
                }
            }
        }
        Ok(())
    }

    #[test]
    fn slow_or_small_probe_does_not_strand_workers() -> Result<()> {
        for slow in [false, true] {
            let mut pool = ready(16);
            let a = pool.register();
            let b = pool.register();
            let start = Instant::now();
            pool.refresh_at(a, 16, [(0, true)].into_iter(), start)?;
            assert_eq!((pool.count(a), pool.count(b)), (8, 1));
            if slow {
                pool.refresh_at(a, 16, std::iter::empty(), start + Duration::from_millis(99))?;
                assert_eq!(pool.count(a), 8);
                pool.refresh_at(
                    a,
                    16,
                    std::iter::empty(),
                    start + Duration::from_millis(125),
                )?;
            } else {
                // A whole-body request only needs one. The other download
                // gets the remaining slots as soon as this is known.
                pool.refresh_at(b, 1, [(1, true)].into_iter(), start)?;
            }
            assert_eq!((pool.count(a), pool.count(b)), (15, 1));
        }
        Ok(())
    }

    #[test]
    fn new_tasks_get_the_next_two_completions_before_the_owner_can_reclaim() -> Result<()> {
        let mut pool = ready(4);
        let a = pool.register();
        pool.refresh(a, 4, std::iter::empty())?;
        assert_eq!(pool.count(a), 4);
        let b = pool.register();
        let c = pool.register();
        assert!(pool.contended(a));
        for _ in 0..10 {
            pool.refresh(a, 4, std::iter::empty())?;
        }
        assert_eq!(pool.count(a), 4);
        pool.refresh(a, 4, [(2, true)].into_iter())?;
        assert_eq!(pool.slots[2].owner, Some(b));
        pool.refresh(b, 4, std::iter::empty())?;
        pool.refresh(a, 4, [(3, true)].into_iter())?;
        assert_eq!(pool.slots[3].owner, Some(c));
        assert!(!pool.contended(a));
        assert_eq!((pool.count(a), pool.count(b), pool.count(c)), (2, 1, 1));
        pool.remove(b);
        pool.remove(c);
        assert_eq!(pool.count(a), 4);
        pool.refresh(a, 0, (0..4).map(|i| (i, true)))?;
        assert_eq!(pool.count(a), 0);
        Ok(())
    }

    #[test]
    fn long_requests_signal_only_one_donor_until_the_peer_catches_up() -> Result<()> {
        let mut pool = ready(16);
        let a = pool.register();
        pool.refresh(a, 16, std::iter::empty())?;
        let b = pool.register();
        assert!(pool.contended(a));
        assert!(!pool.imbalanced(a));
        pool.refresh(a, 16, [(0, false)].into_iter())?;
        assert_eq!((pool.count(a), pool.count(b)), (15, 1));
        // A probe or a whole-body transfer wants only one worker.
        assert!(!pool.contended(a) && !pool.imbalanced(a));
        pool.refresh(b, 16, std::iter::empty())?;
        for i in 1..8 {
            assert!(pool.imbalanced(a));
            assert!(!pool.contended(a) && !pool.imbalanced(b));
            pool.refresh(a, 16, [(i, false)].into_iter())?;
        }
        assert_eq!((pool.count(a), pool.count(b)), (8, 8));
        assert!(!pool.imbalanced(a) && !pool.imbalanced(b));

        let c = pool.register();
        pool.refresh(a, 16, [(8, false)].into_iter())?;
        pool.refresh(c, 16, std::iter::empty())?;
        pool.refresh(b, 16, [(0, false)].into_iter())?;
        assert_eq!((pool.count(a), pool.count(b), pool.count(c)), (7, 7, 2));
        assert_ne!(pool.imbalanced(a), pool.imbalanced(b));
        assert!(!pool.imbalanced(c));
        pool.refresh(c, 2, std::iter::empty())?;
        assert!(!pool.imbalanced(a) && !pool.imbalanced(b));
        Ok(())
    }

    #[test]
    fn spare_workers_stay_through_short_requests_and_rotate_evenly() -> Result<()> {
        // Every worker finishes one request each 100 ms. Exercise both
        // single and multiple spare workers, with more and fewer waiters.
        for (workers, jobs) in [(3, 2), (4, 3), (16, 3), (7, 4), (16, 6), (16, 13)] {
            let mut pool = Book::new(workers);
            let clients: Vec<_> = (0..jobs).map(|_| pool.register()).collect();
            let start = Instant::now();
            for &id in &clients {
                pool.refresh_at(id, workers, std::iter::empty(), start)?;
            }
            for slot in &mut pool.slots {
                slot.ready = true;
            }
            pool.fill(start);
            let mut turns = vec![0; jobs];
            let mut moves = 0;
            let extra = workers % jobs;
            for tick in 1..=80 * jobs {
                let now = start + Duration::from_millis(tick as u64 * 100);
                for (i, &id) in clients.iter().enumerate() {
                    let share = pool.count(id);
                    assert!((workers / jobs..=workers.div_ceil(jobs)).contains(&share));
                    turns[i] += share - workers / jobs;
                }
                for i in 0..workers {
                    let donor = pool.slots[i].owner.context("unassigned worker")?;
                    pool.refresh_at(donor, workers, [(i, true)].into_iter(), now)?;
                    moves += usize::from(pool.slots[i].owner != Some(donor));
                }
                assert_eq!(moves, tick / 80 * extra.min(jobs - extra));
            }
            assert_eq!(turns, vec![80 * extra; jobs]);
        }
        Ok(())
    }

    #[test]
    fn brief_worker_loss_does_not_shuffle_healthy_workers() -> Result<()> {
        let mut pool = ready(4);
        let a = pool.register();
        let b = pool.register();
        let start = Instant::now();
        for id in [a, b] {
            pool.refresh_at(id, 4, std::iter::empty(), start - SPARE_DWELL)?;
        }
        pool.refresh_at(a, 4, [(3, true)].into_iter(), start - SPARE_DWELL)?;
        assert_eq!((pool.count(a), pool.count(b)), (2, 2));
        let state = State {
            book: Mutex::new(pool),
            changed: Notify::new(),
            stop: CancellationToken::new(),
        };
        state.offline(1, true);
        state
            .lock()
            .refresh_at(a, 4, [(0, true)].into_iter(), start)?;
        assert_eq!(state.lock().count(a), 2);
        state.online(1);
        assert_eq!(state.lock().slots[1].owner, Some(b));
        Ok(())
    }

    #[test]
    fn last_worker_rotates_on_completion_when_peers_have_none() -> Result<()> {
        // A degraded pool can temporarily have fewer workers than active jobs.
        let mut pool = Book::new(1);
        let clients = [pool.register(), pool.register(), pool.register()];
        let now = Instant::now();
        pool.slots[0].ready = true;
        pool.fill(now);
        for owner in clients.into_iter().cycle().take(90) {
            pool.refresh_at(owner, 1, [(0, false)].into_iter(), now)?;
            assert_eq!(pool.slots[0].owner, Some(owner));
            pool.refresh_at(owner, 1, [(0, true)].into_iter(), now)?;
            assert_ne!(pool.slots[0].owner, Some(owner));
        }
        Ok(())
    }

    #[tokio::test]
    async fn request_size_changes_reach_live_and_future_leases() -> Result<()> {
        use super::super::pool::Pool;
        let (shared, _commands) = fixture();
        let url = "http://127.0.0.1/fixture";
        let mut pool = Pool::lease(&shared, url).await?;
        assert_eq!(pool.request_mib(), 0);
        shared.set_request_mib(16);
        assert_eq!(pool.request_mib(), 16);
        assert!(pool.held(0));
        pool.close(false).await?;
        let mut next = Pool::lease(&shared, url).await?;
        assert_eq!(next.request_mib(), 16);
        shared.set_request_mib(0);
        assert_eq!(next.request_mib(), 0);
        next.close(false).await?;
        Ok(())
    }

    #[test]
    fn returning_unused_capacity_respects_small_download_demand() -> Result<()> {
        let mut pool = ready(8);
        let first = pool.register();
        pool.refresh(first, 8, std::iter::empty())?;
        let second = pool.register();
        pool.refresh(first, 1, (1..8).map(|i| (i, false)))?;
        assert_eq!((pool.count(first), pool.count(second)), (7, 1));
        pool.refresh(second, 8, std::iter::empty())?;
        pool.refresh(first, 1, (1..8).map(|i| (i, false)))?;
        assert_eq!((pool.count(first), pool.count(second)), (1, 7));
        assert_eq!(pool.slots[0].owner, Some(first));
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_removes_waiter_and_drop_queues_a_fenced_release() -> Result<()> {
        let (pool, mut commands) = fixture();
        let mut first = pool.lease().await?;
        let mut waiting = Box::pin(pool.lease());
        tokio::select! {
            biased;
            _=&mut waiting=>bail!("overbooked the worker"),
            _=std::future::ready(())=>{}
        }
        assert_eq!(pool.0.state.lock().clients.len(), 2);
        drop(waiting);
        assert_eq!(pool.0.state.lock().clients.len(), 1);

        let temp = tempfile::tempdir()?;
        let lock = File::open(temp.path())?;
        lock.try_lock()?;
        let other = File::open(temp.path())?;
        let output = tempfile::NamedTempFile::new_in(temp.path())?;
        first.attach(output.as_file(), &lock)?;
        drop(lock);
        let (events, _) = mpsc::channel(8);
        first.send(
            0,
            &Request::Whole {
                url: "http://127.0.0.1/a".to_owned(),
                size: None,
            },
            events.clone(),
        )?;
        let Command::Issue {
            output: Some(fd), ..
        } = commands.try_recv()?
        else {
            bail!("missing output")
        };
        fd.write_all_at(b"a", 0)?;
        assert!(fd.read_at(&mut [0], 0).is_err());
        drop(fd);
        first.send(0, &Request::Yield, events.clone())?;
        assert!(matches!(
            commands.try_recv()?,
            Command::Issue {
                request: Request::Yield,
                ..
            }
        ));
        drop(first);

        let mut second = pool.lease().await?;
        second.send(
            0,
            &Request::Probe {
                url: "http://127.0.0.1/b".to_owned(),
            },
            events,
        )?;
        assert!(other.try_lock().is_err());
        let Command::Drain { _guard, .. } = commands.try_recv()? else {
            bail!("unfenced reuse")
        };
        drop(_guard);
        other.try_lock()?;
        assert!(matches!(
            commands.try_recv()?,
            Command::Issue {
                request: Request::Probe { .. },
                output: None,
                ..
            }
        ));
        second.received(0, &Response::Tiny { hex: "00".into() })?;
        second.close().await?;
        assert_eq!(pool.0.state.lock().clients.len(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn split_stays_with_its_active_writer_and_ends_at_the_terminal() -> Result<()> {
        let (pool, mut commands) = fixture();
        let mut lease = pool.lease().await?;
        let (tx, _) = mpsc::channel(8);
        let output = tempfile::NamedTempFile::new()?;
        lease.attach(output.as_file(), &tempfile::tempfile()?)?;
        assert!(lease.send(0, &Request::Split, tx.clone()).is_err());
        assert!(!Request::Split.needs_output());
        let size = 16 << 20;
        let range = Request::Range {
            url: "http://127.0.0.1/a".into(),
            start: 0,
            end: size - 1,
            size,
            validator: "test".into(),
            fresh_client: false,
        };
        lease.send(0, &range, tx.clone())?;
        let Command::Issue {
            mut reply,
            output: Some(_),
            ..
        } = commands.try_recv()?
        else {
            bail!("missing original writer")
        };
        for keep in [0, size / 2] {
            lease.send(0, &Request::Split, tx.clone())?;
            let Command::Split { id, wi } = commands.try_recv()? else {
                bail!("split started another request")
            };
            assert!(!reply.begin_split(id + 1, wi));
            assert!(!reply.begin_split(id, wi + 1));
            assert!(reply.begin_split(id, wi));
            assert!(!reply.begin_split(id, wi));
            assert!(reply.accept(&Response::Progress {
                bytes: 1,
                bounded: true
            }));
            let ack = Response::Split { keep };
            assert!(reply.accept(&ack));
            assert!(!reply.accept(&ack));
            lease.received(0, &ack)?;
            assert!(lease.phase[0] == Phase::Busy);
            assert!(lease.send(0, &range, tx.clone()).is_err());
        }
        // A racing Done consumes the outstanding split. Yield still has
        // its own terminal barrier before a new lease may reuse the slot.
        assert!(reply.begin_split(lease.id, 0));
        lease.send(0, &Request::Yield, tx.clone())?;
        assert!(lease.send(0, &Request::Split, tx.clone()).is_err());
        let done = Response::Done { bytes: size / 2 };
        assert!(reply.accept(&done));
        assert!(!reply.accept(&Response::Split { keep: 0 }));
        lease.received(0, &done)?;
        assert!(lease.phase[0] == Phase::Yielding);
        lease.received(0, &Response::Yielded)?;
        assert!(lease.send(0, &Request::Split, tx).is_err());
        lease.close().await
    }

    #[tokio::test]
    async fn loss_after_yield_preserves_a_single_terminal_before_ack() -> Result<()> {
        let (pool, mut commands) = fixture();
        for terminal in [false, true] {
            let mut task = pool.lease().await?;
            let (events, mut rx) = mpsc::channel(4);
            task.send(
                0,
                &Request::Probe {
                    url: "http://127.0.0.1/held".into(),
                },
                events.clone(),
            )?;
            task.send(0, &Request::Yield, events)?;
            let Command::Issue { reply, .. } = commands.try_recv()? else {
                bail!("missing request")
            };
            let _ = commands.try_recv()?;
            if terminal {
                task.received(0, &Response::Done { bytes: 1 })?;
            }
            pool.0.state.offline(0, true);
            reply.lost(true, !terminal, true).await;
            if !terminal {
                let message = rx.try_recv()?.1?;
                assert!(matches!(
                    message,
                    Response::Error {
                        retryable: true,
                        ..
                    }
                ));
                task.received(0, &message)?;
            }
            let ack = rx.try_recv()?.1?;
            assert!(matches!(ack, Response::Yielded));
            task.received(0, &ack)?;
            assert!(rx.try_recv().is_err());
            task.refresh(1)?;
            assert!(!task.held(0));
            pool.0.state.online(0);
            assert!(task.held(0));
            task.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn loss_before_yield_replies_only_after_terminal_and_fails_closed_if_unsafe() -> Result<()>
    {
        let (pool, mut commands) = fixture();
        let mut task = pool.lease().await?;
        let (tx, _) = mpsc::channel(8);
        task.send(
            0,
            &Request::Probe {
                url: "http://127.0.0.1/a".into(),
            },
            tx.clone(),
        )?;
        let _ = commands.try_recv()?;
        pool.0.state.offline(0, true);
        // A late split must not queue work or synthesize a second terminal.
        task.send(0, &Request::Split, tx.clone())?;
        task.send(0, &Request::Yield, tx)?;
        assert!(commands.try_recv().is_err());
        task.received(0, &Response::Split { keep: 0 })?;
        assert_eq!(task.take_late_ack(), None);
        task.received(0, &interrupted())?;
        assert_eq!(task.take_late_ack(), Some(0));
        task.received(0, &Response::Yielded)?;
        pool.0.state.online(0);
        pool.0.state.offline(0, false);
        assert!(task.close().await.is_err());
        Ok(())
    }
}
