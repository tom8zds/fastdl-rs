use crate::progress;
use anyhow::{Context, Result, bail, ensure};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File, OpenOptions},
    io::Write,
    net::Ipv4Addr,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
use uuid::Uuid;

fn default_concurrency() -> usize {
    3
}
fn valid_request_mib(n: u64) -> bool {
    matches!(n, 0 | 1 | 2 | 4 | 8 | 16 | 32 | 64)
}
fn enabled_by_default() -> bool {
    true
}

// Each slow subscriber gets the newest progress for every active job. The
// payload strings are shared and bounded by the live concurrency limit.
pub(super) type Updates = BTreeMap<String, Arc<str>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PoolConfig {
    pub enabled: bool,
    pub ips: Vec<Ipv4Addr>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Queue {
    output: String,
    ips: Vec<Ipv4Addr>,
    range: Value,
    #[serde(default = "default_concurrency")]
    max_concurrent_downloads: usize,
    // A target for future HTTP requests. Storage and worker identity are independent.
    #[serde(default)]
    request_mib: u64,
    #[serde(default = "enabled_by_default")]
    pool_enabled: bool,
    #[serde(skip)]
    pool_runtime: (&'static str, usize),
    jobs: Vec<Value>,
}

impl Queue {
    fn matches_pool(&self, pool: &PoolConfig) -> bool {
        self.pool_enabled == pool.enabled && self.ips == pool.ips
    }

    // Lowering the limit only closes admission. Draining jobs retain their
    // slots until their exclusive writes and checkpoint work have stopped.
    fn next_job(&self, pool: &PoolConfig, ready: usize) -> Option<usize> {
        if !self.pool_enabled || !self.matches_pool(pool) {
            return None;
        }
        let mut busy = 0;
        for j in self.jobs.iter().filter(|j| running(j)) {
            if j["kind"] == "benchmark" {
                return None;
            }
            busy += 1;
        }
        if busy >= self.max_concurrent_downloads.min(ready) {
            return None;
        }
        let index = self.jobs.iter().position(|j| j["state"] == "queued")?;
        // A benchmark at the head drains current transfers before measuring
        // the full pool. Later downloads cannot jump ahead of it.
        if self.jobs[index]["kind"] == "benchmark" && busy > 0 {
            return None;
        }
        Some(index)
    }
}
struct Inner {
    state: PathBuf,
    home: PathBuf,
    token: String,
    session: String,
    allowed: Vec<Ipv4Addr>,
    local: bool,
    queue: Mutex<Queue>,
    changes: watch::Sender<u64>,
    updates: watch::Sender<Updates>,
    _lock: File,
}
#[derive(Clone)]
pub(crate) struct App(Arc<Inner>);

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
fn env_path(key: &str, default: PathBuf) -> PathBuf {
    env::var_os(key).map(PathBuf::from).unwrap_or(default)
}
fn configured(home: &Path) -> Result<(Vec<Ipv4Addr>, bool)> {
    if let Ok(count) = env::var("FASTDL_RS_LOCAL_WORKERS") {
        let n: u8 = count.parse()?;
        ensure!((1..=16).contains(&n), "invalid test worker count");
        return Ok(((1..=n).map(|i| Ipv4Addr::new(127, 0, 0, i)).collect(), true));
    }
    let config = env_path("FASTDL_RS_CONFIG", home.join(".config/fastdl/config.json"));
    let d: Value = serde_json::from_slice(&fs::read(config)?)?;
    let mut ips: Vec<Ipv4Addr> = if let Some(ips) = d.get("ips") {
        serde_json::from_value(ips.clone())?
    } else {
        vec![serde_json::from_value(d["ip"].clone())?]
    };
    if let Ok(subset) = env::var("FASTDL_RS_IPS") {
        let filter = subset
            .split(',')
            .map(|s| s.trim().parse::<Ipv4Addr>())
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(
            filter.iter().all(|ip| ips.contains(ip)),
            "worker outside configured allocation"
        );
        ips = filter;
    }
    ips.sort_unstable();
    ips.dedup();
    ensure!((1..=16).contains(&ips.len()), "invalid worker pool size");
    Ok((ips, false))
}
fn waiting(j: &Value) -> bool {
    j["state"] == "queued" || j["state"] == "paused"
}
fn running(j: &Value) -> bool {
    matches!(
        j["state"].as_str(),
        Some("running" | "cancelling" | "pausing")
    )
}
fn active(j: &Value) -> bool {
    waiting(j) || running(j)
}
fn position(q: &Queue, id: &str) -> Result<usize> {
    q.jobs
        .iter()
        .position(|j| j["id"] == id)
        .context("job not found")
}
fn name_for(url: &str, name: &str, local: bool) -> Result<String> {
    ensure!(
        url.len() <= 8192 && !url.chars().any(char::is_control),
        "invalid URL length or control characters"
    );
    let u = url::Url::parse(url).context("invalid HTTP URL")?;
    ensure!(
        matches!(u.scheme(), "http" | "https")
            && u.has_host()
            && u.username().is_empty()
            && u.password().is_none(),
        "enter an HTTP(S) URL without embedded credentials"
    );
    if local {
        ensure!(
            u.host_str() == Some("127.0.0.1") && u.scheme() == "http",
            "test mode requires http://127.0.0.1"
        );
    }
    let filename = if name.trim().is_empty() {
        let raw = u
            .path()
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("download");
        percent_decode_str(raw).decode_utf8()?.into_owned()
    } else {
        name.trim().to_owned()
    };
    ensure!(
        !filename.is_empty()
            && filename.len() <= 200
            && !filename.starts_with('.')
            && !filename.contains(['/', '\\'])
            && !filename.chars().any(char::is_control),
        "choose a plain filename without directories or control characters"
    );
    Ok(filename)
}
pub(super) fn directory_identity(directory: &str) -> Result<Value> {
    use std::os::unix::fs::MetadataExt;
    let m = fs::symlink_metadata(directory).context("download directory unavailable")?;
    ensure!(m.is_dir(), "download directory has changed");
    Ok(json!([m.dev(), m.ino()]))
}

fn check_destination(q: &Queue, dir: &str, name: &str, except: Option<&str>) -> Result<()> {
    let path = Path::new(dir).join(name);
    match path.symlink_metadata() {
        Ok(_) => bail!("destination already exists"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    ensure!(
        !q.jobs.iter().any(|j| j["id"].as_str() != except
            && active(j)
            && j["kind"] == "download"
            && j["directory"] == dir
            && j["name"] == name),
        "destination is already queued"
    );
    Ok(())
}
fn insert(q: &mut Queue, j: Value, pos: Option<usize>) {
    let i = pos
        .and_then(|n| {
            q.jobs
                .iter()
                .enumerate()
                .filter(|(_, v)| waiting(v) && v["kind"] == "download")
                .nth(n)
                .map(|(i, _)| i)
        })
        .unwrap_or(q.jobs.len());
    q.jobs.insert(i, j)
}

fn delete_failure(job: &mut Value, message: &str) {
    if let Some(fields) = job.as_object_mut() {
        fields.remove("delete_pending");
        fields.remove("discard_partial");
    }
    job["state"] = json!("failed");
    job["workers"] = json!([]);
    job["error"] = json!(message);
    job["log"] = json!(message);
    job["finished"] = json!(now());
    progress::stopped(job);
}

impl App {
    pub(crate) fn new() -> Result<Self> {
        let home = PathBuf::from(env::var_os("HOME").context("HOME is missing")?);
        let state = env_path("FASTDL_RS_STATE", home.join(".local/share/fastdl-rs"));
        let token = crate::token::read()?;
        let (allowed, local) = configured(&home)?;
        Self::open(home, state, token, allowed, local)
    }
    fn open(
        home: PathBuf,
        state: PathBuf,
        token: String,
        allowed: Vec<Ipv4Addr>,
        local: bool,
    ) -> Result<Self> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&state)?;
        let state = state.canonicalize()?;
        ensure!(
            state != home && state != home.join(".local/share/fastdl-web"),
            "choose a dedicated state directory"
        );
        ensure!(
            state.metadata()?.permissions().mode() & 0o077 == 0,
            "Rust state directory must be private (chmod 700)"
        );
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(state.join("daemon.lock"))?;
        lock.try_lock()
            .context("another daemon is using this state directory")?;
        let mut queue: Queue = match fs::read(state.join("queue.json")) {
            Ok(v) => serde_json::from_slice(&v)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Queue {
                output: home
                    .join("Downloads/fastdl-rs")
                    .to_string_lossy()
                    .into_owned(),
                ips: allowed.clone(),
                range: json!({"start":allowed.first(),"end":allowed.last(),"count":allowed.len()}),
                max_concurrent_downloads: default_concurrency(),
                request_mib: 0,
                pool_enabled: true,
                pool_runtime: ("starting", 0),
                jobs: vec![],
            },
            Err(e) => return Err(e.into()),
        };
        if queue.ips.is_empty() || !queue.ips.iter().all(|ip| allowed.contains(ip)) {
            queue.ips = allowed.clone();
            queue.range =
                json!({"start":allowed.first(),"end":allowed.last(),"count":allowed.len()});
        }
        queue.max_concurrent_downloads = queue.max_concurrent_downloads.clamp(1, queue.ips.len());
        if !valid_request_mib(queue.request_mib) {
            queue.request_mib = 0;
        }
        queue.pool_runtime = (
            if queue.pool_enabled {
                "starting"
            } else {
                "stopped"
            },
            0,
        );
        for job in &mut queue.jobs {
            if job["delete_pending"] == true {
                // Never replay destructive actions after a crash. The job
                // may have published its output while our daemon was down.
                delete_failure(
                    job,
                    "Deletion interrupted by restart. Check the files and try again.",
                );
            } else if running(job) {
                job["workers"] = json!([]);
                job["state"] = json!(if job["state"] == "cancelling" {
                    "cancelled"
                } else {
                    "paused"
                });
                job["log"] =
                    json!("Interrupted during daemon restart. Verified blocks are retained.");
            }
            if job["state"] != "completed" {
                progress::stopped(job);
            }
        }
        let app = Self(Arc::new(Inner {
            state,
            home,
            token,
            allowed,
            local,
            queue: Mutex::new(queue),
            session: hex::encode(rand::random::<[u8; 32]>()),
            changes: watch::channel(0).0,
            updates: watch::channel(Updates::new()).0,
            _lock: lock,
        }));
        app.persist(&app.lock())?;
        Ok(app)
    }
    fn persist(&self, q: &Queue) -> Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(&self.0.state)?;
        serde_json::to_writer(&mut tmp, q)?;
        tmp.flush()?;
        tmp.as_file().sync_all()?;
        tmp.persist(self.0.state.join("queue.json"))?;
        File::open(&self.0.state)?.sync_all()?;
        Ok(())
    }
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.0.queue.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn changed(&self) {
        self.0.changes.send_modify(|v| *v = v.wrapping_add(1));
    }
    fn edit<T>(&self, f: impl FnOnce(&mut Queue) -> Result<T>) -> Result<T> {
        let mut q = self.lock();
        let mut next = q.clone();
        let result = f(&mut next)?;
        self.persist(&next)?;
        *q = next;
        drop(q);
        self.changed();
        Ok(result)
    }
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.0.changes.subscribe()
    }
    pub fn updates(&self) -> watch::Receiver<Updates> {
        self.0.updates.subscribe()
    }
    pub fn public_jobs(&self, compact: bool) -> Vec<Value> {
        let q = self.lock();
        // Reserve a place for every unfinished job, even if a long-paused
        // one has fallen behind hundreds of completed downloads.
        let mut history = 250usize.saturating_sub(q.jobs.iter().filter(|j| active(j)).count());
        q.jobs
            .iter()
            .rev()
            .filter_map(|j| {
                if !active(j) {
                    history = history.checked_sub(1)?;
                }
                Some(progress::public_job(j, compact))
            })
            .collect()
    }
    pub fn token(&self) -> &str {
        &self.0.token
    }
    pub fn session(&self) -> &str {
        &self.0.session
    }
    pub fn local(&self) -> bool {
        self.0.local
    }
    pub fn jobs(&self) -> Vec<Value> {
        self.lock().jobs.clone()
    }
    pub fn settings(&self) -> Value {
        let q = self.lock();
        json!({"ips":q.ips,"range":q.range,"output":q.output,"host_ip":null,
            "max_workers":self.0.allowed.len(),"local":self.0.local,
            "max_concurrent_downloads":q.max_concurrent_downloads, "request_mib":q.request_mib,
            "pool_enabled":q.pool_enabled, "pool_status":q.pool_runtime.0,"pool_ready":q.pool_runtime.1})
    }
    pub fn request_mib(&self) -> u64 {
        self.lock().request_mib
    }
    pub fn set_request_mib(&self, value: u64) -> Result<()> {
        ensure!(
            valid_request_mib(value),
            "choose automatic (0) or a request size of 1, 2, 4, 8, 16, 32 or 64 MiB"
        );
        self.edit(|q| {
            q.request_mib = value;
            Ok(())
        })
    }
    pub fn pool_config(&self) -> PoolConfig {
        let q = self.lock();
        PoolConfig {
            enabled: q.pool_enabled,
            ips: q.ips.clone(),
        }
    }
    pub fn pool_status(&self, pool: &PoolConfig, status: &'static str, ready: usize) {
        let mut q = self.lock();
        if q.matches_pool(pool) && q.pool_runtime != (status, ready) {
            q.pool_runtime = (status, ready);
            drop(q);
            self.changed();
        }
    }
    pub fn set_pool_enabled(&self, enabled: bool) -> Result<()> {
        self.edit(|q| {
            if q.pool_enabled != enabled {
                ensure!(
                    !q.jobs.iter().any(running),
                    "wait until active transfers have stopped"
                );
                q.pool_enabled = enabled;
                q.pool_runtime = (if enabled { "starting" } else { "stopping" }, 0);
            }
            Ok(())
        })
    }
    pub fn default_dir(&self) -> String {
        self.lock().output.clone()
    }
    pub fn set_default_dir(&self, dir: &str) -> Result<String> {
        self.set_global_options(Some(dir), None)
    }
    pub fn set_global_options(&self, dir: Option<&str>, limit: Option<usize>) -> Result<String> {
        self.edit(|q| {
            if let Some(n) = limit {
                ensure!(
                    (1..=q.ips.len()).contains(&n),
                    "choose between 1 and {} simultaneous downloads",
                    q.ips.len()
                );
                q.max_concurrent_downloads = n;
            }
            if let Some(d) = dir {
                q.output = self.directory(d)?;
            }
            Ok(q.output.clone())
        })
    }
    pub fn directory(&self, dir: &str) -> Result<String> {
        let input = dir.trim();
        ensure!(
            !input.is_empty() && input.len() < 4096 && !input.chars().any(char::is_control),
            "enter an absolute directory or ~/ path"
        );
        let p = if let Some(rest) = input.strip_prefix("~/") {
            self.0.home.join(rest)
        } else {
            PathBuf::from(input)
        };
        ensure!(
            p.is_absolute()
                && !p
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir)),
            "enter an absolute directory without '..'"
        );
        let check = |path: &Path| -> Result<()> {
            ensure!(
                !path.starts_with(&self.0.state) && path != self.0.home && path != Path::new("/"),
                "choose a download directory"
            );
            ensure!(
                !path.iter().any(|s| s.as_encoded_bytes().starts_with(b".")),
                "hidden configuration directories cannot be used"
            );
            for base in [
                "/dev",
                "/sys",
                "/proc",
                "/etc",
                "/boot",
                "/usr",
                "/root",
                "/bin",
                "/sbin",
                "/lib",
                "/lib64",
                "/var/lib",
                "/run/user",
            ] {
                ensure!(!path.starts_with(base), "system directories cannot be used");
            }
            ensure!(
                !path.starts_with(self.0.home.join("bin"))
                    && !path.starts_with(self.0.home.join("snap")),
                "application directories cannot be used"
            );
            Ok(())
        };
        check(&p)?;
        // Check existing ancestors before creating any missing subdirectories.
        let mut ancestor = p.as_path();
        while !ancestor.try_exists()? {
            ancestor = ancestor.parent().context("directory unavailable")?;
        }
        let candidate = ancestor.canonicalize()?.join(p.strip_prefix(ancestor)?);
        check(&candidate)?;
        fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&candidate)?;
        let resolved = candidate.canonicalize()?;
        check(&resolved)?;
        ensure!(resolved.is_dir(), "destination is not a directory");
        tempfile::NamedTempFile::new_in(&resolved).context("directory is not writable")?;
        Ok(resolved
            .to_str()
            .context("directory is not UTF-8")?
            .to_string())
    }
    pub fn validate_directory(&self, j: &Value) -> Result<String> {
        let dir = j["directory"].as_str().context("missing directory")?;
        ensure!(
            directory_identity(dir)? == j["destination_identity"]
                && Path::new(dir).canonicalize()? == Path::new(dir)
                && self.directory(dir)? == dir,
            "destination changed while queued; verify the mount and select it again"
        );
        Ok(dir.to_owned())
    }
    pub fn set_pool(&self, start: Ipv4Addr, end: Ipv4Addr, count: usize) -> Result<()> {
        ensure!(
            start <= end && count > 0 && count <= self.0.allowed.len(),
            "choose a valid worker range and count"
        );
        let pool: Vec<_> = self
            .0
            .allowed
            .iter()
            .copied()
            .filter(|ip| (start..=end).contains(ip))
            .take(count)
            .collect();
        ensure!(
            pool.len() == count,
            "insufficient configured workers in that range"
        );
        self.edit(|q| {
            ensure!(
                !q.jobs.iter().any(running),
                "wait until the active transfer has stopped"
            );
            if q.pool_enabled && q.ips != pool {
                q.pool_runtime = ("starting", 0);
            }
            q.max_concurrent_downloads = q.max_concurrent_downloads.min(pool.len());
            q.ips = pool;
            q.range = json!({"start":start,"end":end,"count":count});
            Ok(())
        })
    }
    pub fn enqueue(
        &self,
        url: &str,
        name: &str,
        directory: &str,
        paused: bool,
        pos: Option<usize>,
    ) -> Result<String> {
        let name = name_for(url, name, self.local())?;
        let dir = self.directory(&if directory.is_empty() {
            self.default_dir()
        } else {
            directory.to_string()
        })?;
        self.add(
            json!({"name":name,"url":url,"kind":"download","directory":dir,"destination_identity":directory_identity(&dir)?}),
            paused,
            pos,
        )
    }
    pub fn benchmark(&self, seconds: u64) -> Result<String> {
        ensure!((5..=30).contains(&seconds), "duration must be 5–30 seconds");
        ensure!(
            !self.local(),
            "external benchmark disabled in loopback test mode"
        );
        self.add(
            json!({"name":"Pool benchmark","kind":"benchmark","url":"","seconds":seconds}),
            false,
            None,
        )
    }
    fn add(&self, mut j: Value, paused: bool, pos: Option<usize>) -> Result<String> {
        self.edit(|q| {
            ensure!(
                q.jobs.iter().filter(|j| active(j)).count() < 50,
                "queue is full"
            );
            if j["kind"] == "download" {
                check_destination(
                    q,
                    j["directory"].as_str().context("missing directory")?,
                    j["name"].as_str().context("missing name")?,
                    None,
                )?;
            }
            let id = Uuid::new_v4().simple().to_string();
            let fields = json!({
                "id": id, "created": now(), "started": null, "finished": null, "workers": [],
                "error": "", "bytes": 0, "speed": 0, "total": null,
                "state": if paused {"paused"} else {"queued"}
            });
            j.as_object_mut()
                .context("invalid job")?
                .extend(fields.as_object().context("invalid fields")?.clone());
            insert(q, j, pos);
            Ok(id)
        })
    }
    pub fn control(&self, id: &str, action: &str) -> Result<()> {
        self.edit(|q| {
            let i = position(q, id)?;
            let j = &mut q.jobs[i];
            let next = match (action, j["state"].as_str().unwrap_or("")) {
                ("pause", "queued") => "paused",
                ("pause", "running" | "pausing") => "pausing",
                ("pause", "paused") => "paused",
                ("unpause", "paused") => "queued",
                ("cancel", "queued" | "paused") => {
                    j["finished"] = json!(now());
                    "cancelled"
                }
                ("cancel", "running" | "pausing" | "cancelling") => "cancelling",
                ("removeResult", _) if !active(j) => {
                    q.jobs.remove(i);
                    return Ok(());
                }
                _ => bail!("operation unavailable for this job state"),
            };
            j["state"] = json!(next);
            Ok(())
        })
    }
    // Bulk RPC commands are single queue transactions. No queued job can
    // slip into a newly available slot midway through pauseAll.
    pub fn pause_all(&self, pause: bool) -> Result<()> {
        self.edit(|q| {
            for j in q.jobs.iter_mut().filter(|j| j["kind"] == "download") {
                j["state"] = match (pause, j["state"].as_str()) {
                    (true, Some("running")) => json!("pausing"),
                    (true, Some("queued")) => json!("paused"),
                    (false, Some("paused")) => json!("queued"),
                    _ => continue,
                };
            }
            Ok(())
        })
    }
    pub fn purge_results(&self) -> Result<()> {
        self.edit(|q| {
            q.jobs.retain(|j| j["kind"] != "download" || active(j));
            Ok(())
        })
    }
    fn discard(&self, q: &Queue, job: &Value) -> Result<()> {
        ensure!(
            job["kind"] == "download" && job["state"] != "completed",
            "only unfinished downloads have disposable partial data"
        );
        let dir = self
            .validate_directory(job)
            .context("could not verify the download folder. Check the mount and try again.")?;
        let id = job["id"].as_str().context("missing job ID")?;
        let name = job["name"].as_str().context("missing file name")?;
        ensure!(
            !name.is_empty() && !name.starts_with('.') && !name.contains(['/', '\\']),
            "invalid download name"
        );
        check_destination(q, &dir, name, Some(id))?;
        crate::discard::remove(Path::new(&dir), name, id)
            .context("could not safely discard this task's partial data. You can delete the task and keep its files.")
    }

    /// Return true while an active transfer is stopping. It owns the staging
    /// lock and must acknowledge shutdown before cleanup.
    pub fn delete(&self, id: &str, discard_partial: bool) -> Result<bool> {
        self.edit(|q| {
            let i = position(q, id)?;
            let j = &mut q.jobs[i];
            ensure!(
                j["delete_pending"] != true,
                "task deletion is already pending"
            );
            ensure!(
                !discard_partial || (j["kind"] == "download" && j["state"] != "completed"),
                "only unfinished downloads have disposable partial data"
            );
            if running(j) {
                j["delete_pending"] = json!(true);
                j["discard_partial"] = json!(discard_partial);
                j["state"] = json!("cancelling");
                return Ok(true);
            }
            if discard_partial {
                self.discard(q, &q.jobs[i])?;
            }
            q.jobs.remove(i);
            Ok(false)
        })
    }

    pub fn retry(&self, id: &str) -> Result<String> {
        let j = self.job(id)?;
        ensure!(
            matches!(j["state"].as_str(), Some("failed" | "cancelled")),
            "only cancelled or failed jobs can be retried"
        );
        if j["kind"] == "benchmark" {
            return self.benchmark(j["seconds"].as_u64().unwrap_or(15));
        }
        self.validate_directory(&j)?;
        self.enqueue(
            j["url"].as_str().context("missing URL")?,
            j["name"].as_str().context("missing filename")?,
            j["directory"].as_str().context("missing destination")?,
            false,
            None,
        )
    }
    pub fn move_job(&self, id: &str, target: usize) -> Result<usize> {
        self.edit(|q| {
            let j = q.jobs.remove(position(q, id)?);
            ensure!(
                waiting(&j) && j["kind"] == "download",
                "only waiting downloads can move"
            );
            let pos = target.min(
                q.jobs
                    .iter()
                    .filter(|j| waiting(j) && j["kind"] == "download")
                    .count(),
            );
            insert(q, j, Some(pos));
            Ok(pos)
        })
    }
    pub fn update_target(&self, id: &str, name: Option<&str>, dir: Option<&str>) -> Result<()> {
        self.edit(|q| {
            let i = position(q, id)?;
            let j = &q.jobs[i];
            ensure!(
                waiting(j) && j["kind"] == "download",
                "only waiting downloads can change destination"
            );
            let target = self
                .directory(dir.unwrap_or(j["directory"].as_str().context("missing directory")?))?;
            let filename = name_for(
                j["url"].as_str().context("missing URL")?,
                name.unwrap_or(j["name"].as_str().context("missing name")?),
                self.local(),
            )?;
            check_destination(q, &target, &filename, Some(id))?;
            let identity = directory_identity(&target)?;
            if j["directory"] != target
                || j["name"] != filename
                || j["destination_identity"] != identity
            {
                // The previous checkpoint belongs to another destination.
                q.jobs[i]["chunks"] = Value::Null;
                progress::stopped(&mut q.jobs[i]);
            }
            q.jobs[i]["destination_identity"] = identity;
            q.jobs[i]["directory"] = json!(target);
            q.jobs[i]["name"] = json!(filename);
            Ok(())
        })
    }
    pub fn stopping(&self, id: &str) -> Result<bool> {
        let q = self.lock();
        let j = &q.jobs[position(&q, id)?];
        Ok(j["state"] == "pausing" || j["state"] == "cancelling")
    }
    pub fn job(&self, id: &str) -> Result<Value> {
        let q = self.lock();
        Ok(q.jobs[position(&q, id)?].clone())
    }
    #[cfg(test)]
    fn begin(&self) -> Result<Option<Value>> {
        let pool = self.pool_config();
        self.begin_for(&pool, pool.ips.len())
    }
    pub fn begin_for(&self, pool: &PoolConfig, ready: usize) -> Result<Option<Value>> {
        if self.lock().next_job(pool, ready).is_none() {
            return Ok(None);
        }
        self.edit(|q| {
            let Some(index) = q.next_job(pool, ready) else {
                return Ok(None);
            };
            let j = &mut q.jobs[index];
            j["state"] = json!("running");
            j["started"] = json!(now());
            j["finished"] = Value::Null;
            j["workers"] = json!([]);
            j["worker_progress"] = json!([]);
            j["error"] = json!("");
            j["log"] = json!("Starting FastDL Rust");
            j["phase"] = json!("starting");
            j["speed"] = json!(0);
            if j["kind"] == "download" {
                // Probe will replace this provisional credit with verified bytes.
                // Pausing before the probe returns cannot count old data as new.
                j["reused_bytes"] = j["bytes"].clone();
                j["new_bytes"] = json!(0);
                j["avg_speed"] = json!(0);
                for key in progress::counters() {
                    j[key] = json!(0);
                }
            }
            Ok(Some(j.clone()))
        })
    }
    pub fn progress(&self, id: &str, ev: &Value) {
        let mut q = self.lock();
        let Some(j) = q.jobs.iter_mut().find(|j| j["id"] == id && running(j)) else {
            return;
        };
        for key in progress::FIELDS {
            if let Some(v) = ev.get(key) {
                j[key] = v.clone();
            }
        }
        if let Some(rate) = ev["avg_speed"].as_f64().filter(|&n| n >= 0.) {
            j["avg_speed"] = rate.into();
        }
        // Sparse events retain previous counters. Reject an inconsistent pair
        // without losing unrelated progress from the same event.
        let reported = |key: &str| {
            ev[key]
                .as_u64()
                .or_else(|| j[key].as_u64())
                .unwrap_or_default()
        };
        let valid_restarts = reported("peer_restarts") <= reported("restarts");
        for key in progress::counters() {
            if !valid_restarts && matches!(key, "restarts" | "peer_restarts") {
                continue;
            }
            if let Some(n) = ev[key].as_u64() {
                j[key] = n.into();
            }
        }
        if let Some(workers) = ev["worker_progress"].as_array() {
            j["workers"] = Value::Array(
                workers
                    .iter()
                    .filter_map(|w| w["ip"].as_str().map(Value::from))
                    .collect(),
            );
        }
        if self.0.updates.receiver_count() > 0 {
            let event = Arc::from(progress::patch(j).to_string());
            self.0.updates.send_modify(|updates| {
                updates.insert(id.to_string(), event);
            });
        }
    }
    pub fn finish(&self, id: &str, result: Result<String>, shutdown: bool) -> Result<()> {
        // Remove only this task's sample. A concurrent task may have a live
        // update in the same watch snapshot.
        self.0
            .updates
            .send_if_modified(|updates| updates.remove(id).is_some());
        self.edit(|q| {
            let i = position(q, id)?;
            if q.jobs[i]["delete_pending"] == true {
                // A completed transfer wins the race with cancellation. Its
                // published file is always retained. No cleanup on a forced kill.
                if result
                    .as_ref()
                    .is_err_and(|e| e.is::<crate::runner::ForcedStop>())
                {
                    delete_failure(
                        &mut q.jobs[i],
                        "Could not confirm worker shutdown. Check the files and try again.",
                    );
                } else if result.is_err()
                    && q.jobs[i]["discard_partial"] == true
                    && let Err(e) = self.discard(q, &q.jobs[i])
                {
                    delete_failure(&mut q.jobs[i], &e.to_string());
                } else {
                    q.jobs.remove(i);
                }
                return Ok(());
            }
            let j = &mut q.jobs[i];
            j["speed"] = json!(0);
            j["workers"] = json!([]);
            j["worker_progress"] = json!([]);
            let (state, mut log) = match result {
                Ok(summary) => ("completed", summary),
                Err(_) if j["state"] == "cancelling" => (
                    "cancelled",
                    "Cancelled. Completed blocks retained.".to_owned(),
                ),
                Err(_) if j["state"] == "pausing" || shutdown => {
                    ("paused", "Paused. Completed blocks retained.".to_owned())
                }
                Err(e) => {
                    j["error"] = json!(e.to_string());
                    ("failed", e.to_string())
                }
            };
            j["state"] = json!(state);
            progress::append_recovery(j, &mut log);
            j["log"] = json!(log);
            if state != "paused" {
                j["finished"] = json!(now());
            }
            if state == "completed" && j["kind"] == "download" {
                j["total"] = j["bytes"].clone();
            } else {
                progress::stopped(j);
            }
            Ok(())
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;
    use tokio::net::TcpListener;

    fn test_app(base: &Path) -> Result<App> {
        App::open(
            base.to_owned(),
            base.join("state"),
            hex::encode(rand::random::<[u8; 32]>()),
            vec![Ipv4Addr::LOCALHOST, Ipv4Addr::new(127, 0, 0, 2)],
            true,
        )
    }

    #[test]
    fn fifo_limits_respond_live_and_draining_still_occupies_a_slot() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        assert_eq!(app.settings()["max_concurrent_downloads"], 2);
        let pool = app.pool_config();
        let make = |name| app.enqueue("http://127.0.0.1/file", name, "", false, None);
        let a = make("a.bin")?;
        let b = make("b.bin")?;
        let c = make("c.bin")?;
        app.set_global_options(None, Some(1))?;
        assert!(app.begin_for(&pool, 0)?.is_none());
        assert_eq!(app.begin()?.context("missing first task")?["id"], a);
        assert!(app.begin()?.is_none());
        app.set_global_options(None, Some(2))?;
        assert!(app.begin_for(&pool, 1)?.is_none());
        let second = app.begin()?.context("missing second task")?;
        assert_eq!(second["id"], b);
        assert_eq!(second["workers"], json!([]));
        assert!(app.set_pool_enabled(false).is_err());
        assert!(app.begin()?.is_none());
        app.set_global_options(None, Some(1))?;
        assert_eq!(app.job(&a)?["state"], "running");
        assert_eq!(app.job(&b)?["state"], "running");
        app.finish(&a, Ok("saved".into()), false)?;
        assert!(app.begin()?.is_none());
        app.control(&b, "pause")?;
        assert!(app.begin()?.is_none());
        app.finish(&b, Err(anyhow::anyhow!("stopped")), false)?;
        assert_eq!(app.begin()?.context("missing next job")?["id"], c);
        assert_eq!(app.job(&b)?["state"], "paused");
        Ok(())
    }

    #[test]
    fn worker_selection_is_rechecked_and_pool_settings_survive_restart() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let pool = app.pool_config();
        app.pool_status(&pool, "ready", 2);
        assert_eq!(app.settings()["pool_ready"], 2);
        let original_dir = app.default_dir();
        for n in [0, 3, usize::MAX] {
            assert!(app.set_global_options(Some("~/ignored"), Some(n)).is_err());
            assert_eq!(app.default_dir(), original_dir);
        }
        let pending = app.enqueue("http://127.0.0.1/file", "a.bin", "", false, None)?;
        app.set_pool("127.0.0.1".parse()?, "127.0.0.1".parse()?, 1)?;
        assert_eq!(app.settings()["max_concurrent_downloads"], 1);
        assert!(app.begin_for(&pool, 2)?.is_none());
        app.pool_status(&pool, "ready", 2);
        assert_eq!(app.settings()["pool_ready"], 0);
        app.set_pool_enabled(false)?;
        assert!(app.begin()?.is_none());
        drop(app);
        let app = test_app(home.path())?;
        assert_eq!(app.settings()["pool_enabled"], false);
        assert_eq!(app.settings()["pool_status"], "stopped");
        assert_eq!(app.settings()["max_concurrent_downloads"], 1);
        assert_eq!(app.job(&pending)?["state"], "queued");
        app.set_pool_enabled(true)?;
        assert_eq!(app.begin()?.context("missing waiting task")?["id"], pending);
        Ok(())
    }

    #[test]
    fn request_size_can_change_mid_transfer_without_replacing_workers() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let pool = app.pool_config();
        app.pool_status(&pool, "ready", 2);
        let id = app.enqueue("http://127.0.0.1/file", "a.bin", "", false, None)?;
        app.begin()?;
        let mut changes = app.changes();
        for mib in [1, 2, 4, 8, 16, 32, 0, 64] {
            app.set_request_mib(mib)?;
            assert!(changes.has_changed()?);
            changes.mark_unchanged();
            assert_eq!(app.settings()["request_mib"], mib);
            assert_eq!(app.request_mib(), mib);
            assert_eq!(app.pool_config(), pool);
            assert_eq!(app.settings()["pool_ready"], 2);
            assert_eq!(app.job(&id)?["state"], "running");
        }
        for bad in [3, 10, 63, 65, u64::MAX] {
            assert!(app.set_request_mib(bad).is_err());
            assert!(!changes.has_changed()?);
        }
        app.finish(&id, Ok("saved".into()), false)?;
        drop(app);
        let app = test_app(home.path())?;
        assert_eq!(app.request_mib(), 64);
        let path = home.path().join("state/queue.json");
        drop(app);
        let mut raw: Value = serde_json::from_slice(&fs::read(&path)?)?;
        raw["request_mib"] = json!(1024);
        fs::write(path, serde_json::to_vec(&raw)?)?;
        assert_eq!(test_app(home.path())?.request_mib(), 0);
        Ok(())
    }

    #[test]
    fn opens_legacy_queue_without_stale_runtime_status() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let id = app.enqueue("http://127.0.0.1/file", "a.bin", "", true, None)?;
        let path = home.path().join("state/queue.json");
        drop(app);
        let mut raw: Value = serde_json::from_slice(&fs::read(&path)?)?;
        let obj = raw.as_object_mut().context("bad fixture")?;
        assert!(obj.remove("max_concurrent_downloads").is_some());
        assert!(obj.remove("request_mib").is_some());
        assert!(obj.remove("pool_enabled").is_some());
        assert!(obj.get("pool_runtime").is_none());
        fs::write(path, serde_json::to_vec(&raw)?)?;
        let app = test_app(home.path())?;
        let settings = app.settings();
        assert_eq!(settings["pool_enabled"], true);
        assert_eq!(settings["pool_status"], "starting");
        assert_eq!(settings["pool_ready"], 0);
        assert_eq!(settings["max_concurrent_downloads"], 2);
        assert_eq!(settings["request_mib"], 0);
        assert_eq!(app.job(&id)?["state"], "paused");
        Ok(())
    }

    #[test]
    fn benchmark_is_an_exclusive_fifo_barrier() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let a = app.enqueue("http://127.0.0.1/file", "a.bin", "", false, None)?;
        let benchmark = app.add(json!({"kind":"benchmark"}), false, None)?;
        let b = app.enqueue("http://127.0.0.1/file", "b.bin", "", false, None)?;
        assert_eq!(app.begin()?.context("missing first task")?["id"], a);
        assert!(app.begin()?.is_none());
        app.finish(&a, Ok("saved".into()), false)?;
        // A degraded pool must still let the benchmark report its failure,
        // so it cannot block subsequent downloads indefinitely.
        assert_eq!(
            app.begin_for(&app.pool_config(), 1)?
                .context("missing benchmark")?["id"],
            benchmark
        );
        assert!(app.begin()?.is_none());
        app.pause_all(true)?;
        assert_eq!(app.job(&benchmark)?["state"], "running");
        app.finish(&benchmark, Ok("measured".into()), false)?;
        app.pause_all(false)?;
        assert_eq!(app.begin()?.context("missing final task")?["id"], b);
        Ok(())
    }

    #[test]
    fn concurrent_progress_survives_coalescing_and_one_job_stopping() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let a = app.enqueue("http://127.0.0.1/file", "a.bin", "", false, None)?;
        let b = app.enqueue("http://127.0.0.1/file", "b.bin", "", false, None)?;
        app.begin()?;
        app.begin()?;
        let mut updates = app.updates();
        app.progress(&a, &json!({"bytes":3,"worker_progress":[{"ip":"local-1"}]}));
        app.progress(&b, &json!({"bytes":6,"worker_progress":[{"ip":"local-2"}]}));
        app.progress(&a, &json!({"bytes":4}));
        let seen = updates.borrow_and_update().clone();
        assert_eq!(seen.len(), 2);
        assert_eq!(serde_json::from_str::<Value>(&seen[&a])?["bytes"], 4);
        assert_eq!(serde_json::from_str::<Value>(&seen[&b])?["bytes"], 6);
        assert_eq!(app.job(&a)?["workers"], json!(["local-1"]));
        assert_eq!(app.job(&b)?["workers"], json!(["local-2"]));
        app.control(&a, "cancel")?;
        app.finish(&a, Err(anyhow::anyhow!("stopped")), false)?;
        assert_eq!(app.job(&a)?["workers"], json!([]));
        assert_eq!(app.job(&a)?["worker_progress"], json!([]));
        let remaining = updates.borrow_and_update().clone();
        assert_eq!(remaining.len(), 1);
        assert!(Arc::ptr_eq(&seen[&b], &remaining[&b]));
        assert_eq!(app.job(&b)?["state"], "running");
        Ok(())
    }

    #[test]
    fn queue_state_is_private_and_resume_survives_restart() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        assert!(test_app(home.path()).is_err());
        let dir = app.set_default_dir("~/models")?;
        let id = app.enqueue("http://127.0.0.1/data", "example.bin", "", false, None)?;
        assert_eq!(app.begin()?.context("not started")?["id"], id);
        app.progress(&id, &json!({"bytes":9,"total":12,"speed":4,"chunks":{"size":12,"chunk_bytes":4,"count":3,"states":"212"}}));
        app.control(&id, "pause")?;
        app.finish(&id, Err(anyhow::anyhow!("expected interruption")), false)?;
        assert_eq!(app.job(&id)?["bytes"], 8);
        assert_eq!(app.job(&id)?["state"], "paused");
        assert!(
            app.enqueue("http://127.0.0.1/data", "example.bin", &dir, true, None)
                .is_err()
        );
        drop(app);
        let app = test_app(home.path())?;
        assert_eq!(app.default_dir(), dir);
        assert_eq!(app.job(&id)?["state"], "paused");
        app.control(&id, "unpause")?;
        assert_eq!(app.job(&id)?["state"], "queued");
        app.control(&id, "cancel")?;
        assert_eq!(app.job(&id)?["state"], "cancelled");
        app.control(&id, "removeResult")?;
        assert!(app.jobs().is_empty());
        Ok(())
    }

    #[test]
    fn average_and_request_count_track_the_current_attempt_only() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let id = app.enqueue("http://127.0.0.1/file", "a.bin", "", false, None)?;
        app.begin()?;
        app.progress(
            &id,
            &json!({
                "bytes":13, "new_bytes":9, "reused_bytes":4,
                "avg_speed":4.5, "speed":8, "requests":3, "elapsed_ms":2000,
                "chunks":{"states":"2102","chunk_bytes":4,"size":14}
            }),
        );
        app.progress(
            &id,
            &json!({"avg_speed":-1, "requests":-1, "elapsed_ms":"hidden"}),
        );
        for compact in [true, false] {
            let live = &app.public_jobs(compact)[0];
            assert_eq!(live["avg_speed"], 4.5);
            assert_eq!(live["requests"], 3);
            assert_eq!(live["elapsed_ms"], 2000);
        }
        app.control(&id, "pause")?;
        app.finish(&id, Err(anyhow::anyhow!("paused")), false)?;
        drop(app);
        let app = test_app(home.path())?;
        let paused = app.job(&id)?;
        assert_eq!(paused["avg_speed"], 1.);
        assert_eq!(paused["speed"], 0);
        assert_eq!(paused["requests"], 3);
        assert_eq!(paused["new_bytes"], 2);
        assert_eq!(paused["elapsed_ms"], 2000);
        app.control(&id, "unpause")?;
        let resumed = app.begin()?.context("missing resumed job")?;
        for key in ["speed", "avg_speed", "elapsed_ms", "requests", "new_bytes"] {
            assert_eq!(resumed[key], 0);
        }
        assert_eq!(resumed["reused_bytes"], 6);
        app.progress(
            &id,
            &json!({"bytes":14,"new_bytes":8,"reused_bytes":6,
            "avg_speed":2.,"requests":1,"elapsed_ms":4000,"speed":6}),
        );
        app.finish(&id, Ok("saved".into()), false)?;
        drop(app);
        let app = test_app(home.path())?;
        let saved = &app.public_jobs(true)[0];
        assert_eq!(saved["avg_speed"], 2.);
        assert_eq!(saved["requests"], 1);
        assert_eq!(saved["speed"], 0);
        Ok(())
    }

    #[test]
    fn recovery_counters_are_numeric_and_reset_on_resume() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let id = app.enqueue("http://127.0.0.1/file", "example.bin", "", false, None)?;
        app.begin()?;
        app.progress(
            &id,
            &json!({"restarts":1,"replayed_bytes":4073,"handoffs":2}),
        );
        app.progress(
            &id,
            &json!({"restarts":"hidden","replayed_bytes":-1,"handoffs":false}),
        );
        app.control(&id, "pause")?;
        app.finish(&id, Err(anyhow::anyhow!("paused")), false)?;
        let paused = &app.public_jobs(true)[0];
        assert_eq!(paused["restarts"], 1);
        assert_eq!(paused["replayed_bytes"], 4073);
        assert_eq!(paused["handoffs"], 2);
        assert!(
            app.job(&id)?["log"]
                .as_str()
                .is_some_and(|s| s.ends_with("1 HTTP restart, 4073 discarded bytes, 2 handoffs."))
        );
        app.control(&id, "unpause")?;
        let resumed = app.begin()?.context("missing resumed job")?;
        for (key, _) in progress::RECOVERY {
            assert_eq!(resumed[key], 0);
        }
        app.finish(&id, Ok("Saved.".into()), false)?;
        assert_eq!(app.job(&id)?["log"], "Saved.");
        Ok(())
    }

    #[test]
    fn peer_restarts_are_a_subset_persisted_for_one_attempt() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let id = app.enqueue("http://127.0.0.1/file", "peer.bin", "", false, None)?;
        assert_eq!(app.begin()?.context("missing job")?["peer_restarts"], 0);
        app.progress(&id, &json!({"restarts":3,"peer_restarts":1}));
        app.progress(&id, &json!({"peer_restarts":"hidden"}));
        app.progress(&id, &json!({"restarts":0,"peer_restarts":2,"requests":5}));
        for compact in [false, true] {
            let row = &app.public_jobs(compact)[0];
            assert_eq!(row["restarts"], 3);
            assert_eq!(row["peer_restarts"], 1);
            assert_eq!(row["requests"], 5);
        }
        app.control(&id, "pause")?;
        app.finish(&id, Err(anyhow::anyhow!("paused")), false)?;
        drop(app);
        let app = test_app(home.path())?;
        let paused = app.job(&id)?;
        assert_eq!(paused["restarts"], 3);
        assert_eq!(paused["peer_restarts"], 1);
        assert!(
            paused["log"]
                .as_str()
                .is_some_and(|s| s.ends_with("3 HTTP restarts (1 based on peer speeds)."))
        );
        app.control(&id, "unpause")?;
        let resumed = app.begin()?.context("missing resumed job")?;
        assert_eq!(resumed["restarts"], 0);
        assert_eq!(resumed["peer_restarts"], 0);
        app.progress(&id, &json!({"restarts":1,"peer_restarts":1}));
        app.finish(&id, Ok("Saved.".into()), false)?;
        let complete = app.job(&id)?;
        assert_eq!(complete["peer_restarts"], 1);
        assert_eq!(
            complete["log"],
            "Saved.\n1 HTTP restart (1 based on peer speeds)."
        );
        Ok(())
    }

    #[test]
    fn refuses_sensitive_paths_and_unassigned_ips() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        assert!(app.directory("~/bin").is_err());
        assert!(app.directory("~/.config/autostart").is_err());
        assert!(app.directory("~/models/../bin").is_err());
        assert!(app.directory("/etc/systemd").is_err());
        assert!(app.directory("~/state").is_err());
        std::os::unix::fs::symlink(home.path().join("state"), home.path().join("symlink"))?;
        assert!(app.directory("~/symlink/target").is_err());
        assert!(!home.path().join("state/target").exists());
        let id = app.enqueue("http://127.0.0.1/file", "file.bin", "~/managed", true, None)?;
        let job = app.job(&id)?;
        app.validate_directory(&job)?;
        fs::rename(home.path().join("managed"), home.path().join("unmounted"))?;
        fs::create_dir(home.path().join("managed"))?;
        assert!(app.validate_directory(&job).is_err());
        assert!(
            app.set_pool("127.0.0.3".parse()?, "127.0.0.9".parse()?, 1)
                .is_err()
        );
        app.set_pool("127.0.0.1".parse()?, "127.0.0.2".parse()?, 1)?;
        assert_eq!(app.settings()["ips"], json!(["127.0.0.1"]));
        for url in [
            "http://127.0.0.1/%2Fetc%2Fpasswd",
            "http://127.0.0.1/.profile",
            "http://127.0.0.1/b%5Cc",
        ] {
            assert!(app.enqueue(url, "", "", false, None).is_err());
        }
        Ok(())
    }

    #[test]
    fn old_active_jobs_survive_oversized_history_and_full_fidelity_rpc() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let id = app.enqueue(
            "http://127.0.0.1/file?sig=private",
            "keep.bin",
            "",
            false,
            None,
        )?;
        app.begin()?;
        let states = "02".repeat(4500);
        app.progress(
            &id,
            &json!({"chunks":{"chunk_bytes":4,"count":9000,"size":36000,"states":states}}),
        );
        app.edit(|q| {
            for i in 0..300 {
                q.jobs
                    .push(json!({"id":i, "state":"completed", "kind":"download"}));
            }
            Ok(())
        })?;
        let rows = app.public_jobs(true);
        assert_eq!(rows.len(), 250);
        let active = rows
            .iter()
            .find(|j| j["id"] == id)
            .context("active job hidden")?;
        assert_eq!(active["url"], "http://127.0.0.1");
        assert_eq!(active["chunks"]["display_states"], "3".repeat(4500));
        assert_eq!(active["chunks"]["count"], 9000);
        assert!(active["chunks"]["states"].is_null());
        assert_eq!(app.job(&id)?["chunks"]["states"], states);
        assert_eq!(
            app.public_jobs(false).last().context("missing job")?["chunks"]["states"],
            states
        );
        Ok(())
    }

    #[test]
    fn delete_waits_for_child_and_preserves_published_output() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let target = PathBuf::from(app.set_default_dir("~/models")?).join("keep.bin");
        let add = || app.enqueue("http://127.0.0.1/file", "keep.bin", "", false, None);
        let id = add()?;
        assert!(!app.delete(&id, false)?);
        assert!(app.job(&id).is_err());
        let id = add()?;
        app.begin()?;
        app.control(&id, "pause")?;
        assert!(app.delete(&id, true)?);
        assert!(app.stopping(&id)?);
        assert!(app.delete(&id, false).is_err());
        assert!(app.job(&id)?["delete_pending"] == true);
        assert!(add().is_err());
        fs::write(&target, b"published")?;
        app.finish(&id, Ok("saved".into()), false)?;
        assert!(app.job(&id).is_err());
        assert_eq!(fs::read(&target)?, b"published");
        let completed = app.enqueue("http://127.0.0.1/download", "done.bin", "", false, None)?;
        app.begin()?;
        let done = target.with_file_name("done.bin");
        fs::write(&done, b"finished")?;
        app.finish(&completed, Ok("saved".into()), false)?;
        assert!(app.delete(&completed, true).is_err());
        assert!(!app.delete(&completed, false)?);
        assert_eq!(fs::read(&done)?, b"finished");
        Ok(())
    }

    #[test]
    fn discard_on_stale_mount_or_busy_destination_fails_closed() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let dir = PathBuf::from(app.set_default_dir("~/downloads")?);
        let add = || app.enqueue("http://127.0.0.1/file", "keep.bin", "", false, None);
        let id = add()?;
        app.control(&id, "cancel")?;
        let successor = add()?;
        assert!(app.delete(&id, true).is_err());
        assert!(app.job(&id).is_ok());
        assert!(app.job(&successor).is_ok());
        app.begin()?;
        assert!(app.delete(&successor, true)?);
        let moved = home.path().join("moved");
        fs::rename(&dir, &moved)?;
        fs::write(moved.join("keep.bin"), b"untouched")?;
        std::os::unix::fs::symlink(&moved, &dir)?;
        app.finish(&successor, Err(anyhow::anyhow!("cancelled")), false)?;
        let j = app.job(&successor)?;
        assert_eq!(j["state"], "failed");
        assert_ne!(j["delete_pending"], true);
        assert!(j["error"].as_str().is_some_and(|e| e.contains("verify")));
        assert!(app.delete(&successor, true).is_err());
        assert!(!app.delete(&successor, false)?);
        assert_eq!(fs::read(moved.join("keep.bin"))?, b"untouched");
        let next = app.enqueue("http://127.0.0.1/next", "next.bin", "~/other", false, None)?;
        assert_eq!(app.begin()?.context("queue stopped")?["id"], next);
        Ok(())
    }

    #[test]
    fn restart_never_replays_deletions_or_forced_shutdown() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let id = app.enqueue("http://127.0.0.1/item", "item.bin", "", false, None)?;
        app.begin()?;
        assert!(app.delete(&id, true)?);
        drop(app);
        let app = test_app(home.path())?;
        assert_eq!(app.job(&id)?["state"], "failed");
        assert!(app.job(&id)?["delete_pending"].is_null());
        assert!(!app.delete(&id, false)?);
        let next = app.enqueue("http://127.0.0.1/next", "next.bin", "", false, None)?;
        app.begin()?;
        assert!(app.delete(&next, true)?);
        app.finish(&next, Err(crate::runner::ForcedStop.into()), false)?;
        assert_eq!(app.job(&next)?["state"], "failed");
        assert!(!app.delete(&next, false)?);
        Ok(())
    }

    #[tokio::test]
    async fn authenticated_rest_and_sse() -> Result<()> {
        let home = tempfile::Builder::new().prefix("fastdl-test-").tempdir()?;
        let app = test_app(home.path())?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let bound = listener.local_addr()?;
        let router = crate::http::router(app.clone(), bound);
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let base = format!("http://{bound}/api");
        let c = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let state = format!("{base}/state");
        assert_eq!(
            c.get(&state).send().await?.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            c.get(&state)
                .header("Host", "example.invalid")
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        let post = |action: &str, d: Value| {
            c.post(format!("{base}/{action}"))
                .header("X-FastDL", "1")
                .header("Content-Type", "application/json")
                .body(d.to_string())
        };
        let login = post("login", json!({"token":app.token()}))
            .send()
            .await?
            .error_for_status()?;
        let cookie = login.headers()["set-cookie"]
            .to_str()?
            .split(';')
            .next()
            .context("missing cookie")?;
        assert!(cookie.starts_with("fastdl_rs_session="));
        let action = |a: &str, d: Value| post(a, d).header("Cookie", cookie);
        assert_eq!(
            action("download", json!({}))
                .header("Origin", "https://other.invalid")
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post("request-size", json!({"request_mib":16}))
                .send()
                .await?
                .status(),
            StatusCode::UNAUTHORIZED
        );
        for invalid in [
            json!(null),
            json!(-1),
            json!(5),
            json!(128),
            json!(4.5),
            json!("4"),
            json!(true),
        ] {
            assert_eq!(
                action("request-size", json!({"request_mib":invalid}))
                    .send()
                    .await?
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        let response = action("request-size", json!({"request_mib":16}))
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        assert_eq!(
            serde_json::from_slice::<Value>(&response)?["settings"]["request_mib"],
            16
        );
        for invalid in [json!(0), json!(3), json!(1.5), json!("1"), json!(true)] {
            assert_eq!(
                action("concurrency", json!({"max_concurrent_downloads":invalid}))
                    .send()
                    .await?
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(
            post("concurrency", json!({"max_concurrent_downloads":1}))
                .send()
                .await?
                .status(),
            StatusCode::UNAUTHORIZED
        );
        let response = action("concurrency", json!({"max_concurrent_downloads":1}))
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        assert_eq!(
            serde_json::from_slice::<Value>(&response)?["settings"]["max_concurrent_downloads"],
            1
        );
        assert_eq!(
            action("pool-enabled", json!({"pool_enabled":"false"}))
                .send()
                .await?
                .status(),
            StatusCode::BAD_REQUEST
        );
        let mut sse = c
            .get(format!("{base}/events"))
            .header("Cookie", cookie)
            .send()
            .await?
            .error_for_status()?;
        assert!(
            sse.headers()["content-type"]
                .to_str()?
                .starts_with("text/event-stream")
        );
        assert!(sse.chunk().await?.is_some());
        let body = json!({"url":"http://127.0.0.1/test?hidden=opaque","directory":"~/models","name":"data.bin"});
        let d: Value = serde_json::from_slice(
            &action("download", body)
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?,
        )?;
        let id = d["id"].as_str().context("missing job ID")?;
        assert_eq!(app.job(id)?["state"], "queued");
        assert!(sse.chunk().await?.is_some());
        let listing = c
            .get(&state)
            .header("Cookie", cookie)
            .send()
            .await?
            .text()
            .await?;
        assert!(!listing.contains("opaque"));
        for (op, expected) in [
            ("pause", "paused"),
            ("unpause", "queued"),
            ("cancel", "cancelled"),
        ] {
            action(op, json!({"id":id}))
                .send()
                .await?
                .error_for_status()?;
            assert_eq!(app.job(id)?["state"], expected);
        }
        assert_eq!(
            post("delete", json!({"id":id})).send().await?.status(),
            StatusCode::UNAUTHORIZED
        );
        for invalid in [
            json!({"id":id,"path":"/tmp/file"}),
            json!({"id":id,"discard_partial":"true"}),
        ] {
            assert_eq!(
                action("delete", invalid).send().await?.status(),
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(
            action("delete", json!({"id":id})).send().await?.status(),
            StatusCode::OK
        );
        assert!(app.job(id).is_err());
        let id = app.enqueue(
            "http://127.0.0.1/item?opaque=yes",
            "item.bin",
            "",
            false,
            None,
        )?;
        app.begin()?;
        let mut compact = c
            .get(format!("{base}/events?compact=1"))
            .header("Cookie", cookie)
            .send()
            .await?
            .error_for_status()?;
        assert!(compact.chunk().await?.is_some());
        // Both notifications arrive before the stream is polled. The queue
        // mutation must not consume the concurrent transfer update.
        app.changed();
        let mut slow = app.updates();
        app.progress(
            &id,
            &json!({"bytes":3,"speed":12,"total":8,"phase":"finalizing",
            "restarts":2,"peer_restarts":1,"replayed_bytes":131,"handoffs":1,
            "avg_speed":1.5,"elapsed_ms":2000,"requests":3,
            "url":"opaque","chunks":{"size":8,"count":2,"chunk_bytes":4,"states":"01"},
            "worker_progress":[{"current":{"start":4,"bytes":3,"total":4,"setup_ms":73}}]}),
        );
        let mut event = String::new();
        while !event
            .split("event: progress")
            .nth(1)
            .is_some_and(|s| s.contains("\n\n"))
        {
            let buf = compact.chunk().await?.context("missing progress patch")?;
            event.push_str(std::str::from_utf8(&buf)?);
        }
        assert!(event.contains("event: progress"));
        assert!(!event.contains("opaque"));
        let data = event
            .split("event: progress")
            .nth(1)
            .context("missing named update")?
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .context("missing data")?;
        let update: Value = serde_json::from_str(data)?;
        assert_eq!(update["id"], id);
        assert_eq!(update["phase"], "finalizing");
        assert_eq!(update["restarts"], 2);
        assert_eq!(update["peer_restarts"], 1);
        assert_eq!(update["avg_speed"], 1.5);
        assert_eq!(update["requests"], 3);
        assert_eq!(update["elapsed_ms"], 2000);
        assert_eq!(update["replayed_bytes"], 131);
        assert_eq!(update["handoffs"], 1);
        assert_eq!(update["chunks"]["states"], "01");
        assert_eq!(update["worker_progress"][0]["current"]["start"], 4);
        assert_eq!(update["worker_progress"][0]["current"]["setup_ms"], 73);
        let resp = action("delete", json!({"id":id}))
            .send()
            .await?
            .error_for_status()?;
        let result: Value = serde_json::from_slice(&resp.bytes().await?)?;
        assert_eq!(result, json!({"ok":true,"pending":true}));
        app.finish(&id, Err(anyhow::anyhow!("cancelled")), false)?;
        assert!(app.job(&id).is_err());
        assert!(slow.borrow_and_update().is_empty());
        server.abort();
        Ok(())
    }
}
