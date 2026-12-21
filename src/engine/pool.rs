//! A job leases the same address lock as FastDL and starts at most one process
//! per selected address. Workers see only the executable and one partial file.
use super::{
    native::{NativeNetwork, provision},
    shared::{Lease, SharedPool},
};
use crate::wire::{Request, Response};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
const MAX_WORKERS: usize = 16;

use std::{
    env,
    fs::{File, OpenOptions},
    io,
    net::Ipv4Addr,
    os::unix::{fs::OpenOptionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};

#[derive(Deserialize)]
struct Config {
    ip: String,
    ips: Option<Vec<String>>,
}

fn config_path() -> Result<PathBuf> {
    match env::var_os("FASTDL_RS_CONFIG") {
        Some(s) => Ok(PathBuf::from(s)),
        None => Ok(
            PathBuf::from(env::var_os("HOME").context("HOME is not set")?)
                .join(".config/fastdl/config.json"),
        ),
    }
}

fn addresses(cfg: Config, preference: Option<&str>) -> Result<Vec<String>> {
    let all = cfg.ips.unwrap_or_else(|| vec![cfg.ip]);
    let ips = match preference {
        Some(list) => list.split(',').map(|v| v.trim().to_owned()).collect(),
        None => all.clone(),
    };
    ensure!(
        (1..=MAX_WORKERS).contains(&ips.len()),
        "invalid worker count"
    );
    for (idx, s) in ips.iter().enumerate() {
        let ip = usable_worker_ip(s)?;
        let [_, _, _, d] = ip.octets();
        ensure!(d != 0, "reserved worker address");
        ensure!(
            all.contains(s) && !ips[..idx].contains(s),
            "worker must be unique and in the configured FastDL pool"
        );
    }
    Ok(ips)
}

fn usable_worker_ip(value: &str) -> Result<Ipv4Addr> {
    let ip = value
        .parse::<Ipv4Addr>()
        .context("invalid worker address")?;
    ensure!(
        !ip.is_unspecified()
            && !ip.is_loopback()
            && !ip.is_multicast()
            && ip != Ipv4Addr::BROADCAST,
        "worker address must be a usable unicast IPv4 address"
    );
    Ok(ip)
}

pub fn configured_workers() -> Result<Vec<String>> {
    if let Some(count) = env::var_os("FASTDL_RS_LOCAL_WORKERS") {
        let n = count
            .to_str()
            .context("invalid local worker count")?
            .parse::<usize>()?;
        ensure!((1..=MAX_WORKERS).contains(&n), "invalid local worker count");
        return Ok((1..=n).map(|i| format!("local-{i}")).collect());
    }
    let cfg = serde_json::from_reader(
        File::open(config_path()?).context("open FastDL pool configuration")?,
    )?;
    addresses(cfg, env::var("FASTDL_RS_IPS").ok().as_deref())
}

#[derive(Clone, Copy)]
pub(super) enum WorkerKind<'a> {
    File(&'a Path),
    Pool(&'a Path),
}

fn valid_local_name(name: &str) -> bool {
    name.strip_prefix("local-")
        .and_then(|n| n.parse::<usize>().ok())
        .is_some_and(|n| (1..=MAX_WORKERS).contains(&n))
        || name.parse::<Ipv4Addr>().ok().is_some_and(|ip| {
            let [a, b, c, d] = ip.octets();
            [a, b, c] == [127, 0, 0] && (1..=MAX_WORKERS as u8).contains(&d)
        })
}

fn source_interface(explicit: Option<&str>) -> Result<Option<String>> {
    let value = match explicit {
        Some(value) => value.to_owned(),
        None => match env::var_os("FASTDL_RS_SOURCE_IFACE") {
            Some(value) => value
                .to_str()
                .context("invalid source interface")?
                .to_owned(),
            None => return Ok(None),
        },
    };
    ensure!(
        !value.is_empty() && !value.contains(['\0', '\n', '\r']),
        "invalid source interface"
    );
    Ok(Some(value))
}

fn harden_child(command: &mut Command) -> Result<()> {
    let parent = unsafe { libc::getpid() };
    // SAFETY: pre_exec runs between fork and exec. It only calls process
    // controls and returns an errno-backed error on failure.
    unsafe {
        command.as_std_mut().pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::getppid() != parent {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "parent exited"));
            }
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(())
}

/// Build every worker process from one native, unprivileged launch path.
/// Production children receive exactly the selected source address and the
/// optional interface contract. The loopback fixture remains numeric-only.
pub(super) fn worker_command(
    name: &str,
    local: bool,
    interface: Option<&str>,
    kind: WorkerKind<'_>,
) -> Result<Command> {
    let exe = env::current_exe()?.with_file_name("fastdl-rs");
    let mut command = Command::new(exe);
    command.env_clear();
    if local {
        ensure!(valid_local_name(name), "invalid local worker name");
        command.env("FASTDL_RS_LOCAL_WORKERS", "1");
    } else {
        let ip = usable_worker_ip(name)?;
        command.env("FASTDL_RS_SOURCE_IP", ip.to_string());
        if let Some(interface) = source_interface(interface)? {
            command.env("FASTDL_RS_SOURCE_IFACE", interface);
        }
    }
    match kind {
        WorkerKind::File(path) => {
            command.arg("worker").arg(path);
        }
        WorkerKind::Pool(socket) => {
            command.arg("pool-worker").arg(socket);
        }
    }
    harden_child(&mut command)?;
    Ok(command)
}

struct Worker {
    child: Child,
    input: Option<ChildStdin>,
    reader: JoinHandle<()>,
}

pub(super) struct Pool {
    pub names: Vec<String>,
    local: bool,
    _lock: Option<File>,
    network: Option<NativeNetwork>,
    workers: Vec<Worker>,
    lease: Option<Lease>,
    sender: mpsc::Sender<(usize, Result<Response>)>,
    events: mpsc::Receiver<(usize, Result<Response>)>,
}

fn validate_url(url: &str, local: bool) -> Result<()> {
    let u = url::Url::parse(url).context("invalid download URL")?;
    ensure!(
        matches!(u.scheme(), "http" | "https")
            && u.host().is_some()
            && u.username().is_empty()
            && u.password().is_none(),
        "expected HTTP(S) URL without user credentials"
    );
    if local {
        ensure!(
            match u.host() {
                Some(url::Host::Ipv4(addr)) => addr.is_loopback(),
                Some(url::Host::Ipv6(addr)) => addr.is_loopback(),
                _ => false,
            },
            "local test workers require a numeric loopback URL"
        );
    }
    Ok(())
}

pub(super) async fn acquire_allocation(_names: &[String], local: bool) -> Result<Option<File>> {
    if local {
        return Ok(None);
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .mode(0o600)
        .open(config_path()?.with_file_name("lock"))?;
    file.try_lock().context("FastDL pool is busy. Use fastdl-rs add to queue a download on the Rust daemon, or release the pool in Settings.")?;
    Ok(Some(file))
}

impl Pool {
    pub async fn acquire(url: &str) -> Result<Self> {
        let local = env::var_os("FASTDL_RS_LOCAL_WORKERS").is_some();
        validate_url(url, local)?;
        let names = configured_workers()?;
        let job = env::var("FASTDL_JOB_ID").unwrap_or_default();
        ensure!(
            job.is_empty() || (job.len() == 32 && job.bytes().all(|b| b.is_ascii_hexdigit())),
            "invalid job id"
        );
        let lock = acquire_allocation(&names, local).await?;
        let network = if local {
            None
        } else {
            Some(provision(&names).await?)
        };
        Ok(Self::new(names, local, lock, network, None))
    }

    pub async fn lease(shared: &SharedPool, url: &str) -> Result<Self> {
        validate_url(url, shared.local())?;
        let lease = shared.lease().await?;
        Ok(Self::new(
            lease.names(),
            shared.local(),
            None,
            None,
            Some(lease),
        ))
    }

    fn new(
        names: Vec<String>,
        local: bool,
        lock: Option<File>,
        network: Option<NativeNetwork>,
        lease: Option<Lease>,
    ) -> Self {
        let (sender, events) = mpsc::channel(256);
        Self {
            names,
            local,
            _lock: lock,
            network,
            workers: vec![],
            lease,
            sender,
            events,
        }
    }

    pub fn is_shared(&self) -> bool {
        self.lease.is_some()
    }
    pub(super) fn request_mib(&self) -> u64 {
        self.lease.as_ref().map_or(0, Lease::request_mib)
    }
    pub fn attach(&mut self, file: &File, lock: &File) -> Result<()> {
        if let Some(lease) = &mut self.lease {
            lease.attach(file, lock)?;
        }
        Ok(())
    }
    pub fn refresh(&mut self, wanted: usize) -> Result<()> {
        if let Some(lease) = &mut self.lease {
            lease.refresh(wanted)?;
        }
        Ok(())
    }
    pub fn held(&self, index: usize) -> bool {
        self.lease.as_ref().is_none_or(|lease| lease.held(index))
    }
    pub fn contended(&self) -> bool {
        self.lease.as_ref().is_some_and(Lease::contended)
    }
    pub fn imbalanced(&self) -> bool {
        self.lease.as_ref().is_some_and(Lease::imbalanced)
    }
    pub fn start(&mut self, count: usize, path: &Path) -> Result<()> {
        ensure!(count <= self.names.len(), "requested too many workers");
        if self.is_shared() {
            return Ok(());
        }
        for idx in self.workers.len()..count {
            let interface = if self.local {
                None
            } else {
                Some(
                    self.network
                        .as_ref()
                        .and_then(|network| network.interface_for(&self.names[idx]))
                        .context("missing native worker interface")?,
                )
            };
            let mut child = worker_command(
                &self.names[idx],
                self.local,
                interface,
                WorkerKind::File(path),
            )?
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .context("start worker")?;
            let input = child.stdin.take().context("missing worker stdin")?;
            let mut lines =
                BufReader::new(child.stdout.take().context("missing worker stdout")?).lines();
            let tx = self.sender.clone();
            let reader = tokio::spawn(async move {
                loop {
                    let result = match lines.next_line().await {
                        Ok(Some(line)) => serde_json::from_str::<Response>(&line)
                            .context("malformed worker response"),
                        Ok(None) => Err(anyhow::anyhow!("worker stopped unexpectedly")),
                        Err(e) => Err(e.into()),
                    };
                    let failed = result.is_err();
                    if tx.send((idx, result)).await.is_err() || failed {
                        break;
                    }
                }
            });
            self.workers.push(Worker {
                child,
                input: Some(input),
                reader,
            });
        }
        Ok(())
    }

    pub async fn send(&mut self, index: usize, request: &Request) -> Result<()> {
        if let Some(lease) = &mut self.lease {
            if matches!(request, Request::Probe { .. }) && !lease.held(0) {
                lease.reserve_probe().await?;
                self.names = lease.names();
            }
            return lease.send(index, request, self.sender.clone());
        }
        ensure!(
            !matches!(request, Request::Split),
            "split requires an active pool lease"
        );
        let input = self
            .workers
            .get_mut(index)
            .and_then(|w| w.input.as_mut())
            .context("worker input unavailable")?;
        let mut line = serde_json::to_vec(request)?;
        line.push(b'\n');
        timeout(Duration::from_secs(15), input.write_all(&line))
            .await
            .context("worker input stalled")??;
        Ok(())
    }

    pub async fn next(&mut self) -> Result<(usize, Response)> {
        if let Some(lease) = &mut self.lease
            && let Some(i) = lease.take_late_ack()
        {
            lease.received(i, &Response::Yielded)?;
            return Ok((i, Response::Yielded));
        }
        let (i, response) = self.events.recv().await.context("worker channels closed")?;
        let response = response.with_context(|| format!("worker {}", self.names[i]))?;
        if let Some(lease) = &mut self.lease {
            lease.received(i, &response)?;
        }
        Ok((i, response))
    }

    pub async fn close(&mut self, abort: bool) -> Result<()> {
        if let Some(lease) = self.lease.take() {
            self.events.close();
            return lease.close().await;
        }
        if self.workers.is_empty() {
            if let Some(mut network) = self.network.take() {
                network.cleanup().await?;
            }
            return Ok(());
        }
        self.events.close();
        for worker in &mut self.workers {
            worker.input.take();
        }
        // All workers see EOF together. Bound the wait for the whole pool.
        let graceful = timeout(
            Duration::from_millis(if abort { 150 } else { 1600 }),
            async {
                for worker in &mut self.workers {
                    let _ = worker.child.wait().await;
                }
            },
        )
        .await
        .is_ok();
        if !graceful {
            for worker in &mut self.workers {
                let _ = worker.child.start_kill();
            }
        }
        for worker in &mut self.workers {
            let _ = worker.child.wait().await;
            worker.reader.abort();
        }
        if let Some(mut network) = self.network.take() {
            network.cleanup().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config(ips: &[&str]) -> Config {
        Config {
            ip: "192.0.2.200".into(),
            ips: Some(ips.iter().map(|s| s.to_string()).collect()),
        }
    }

    #[test]
    fn subset_cannot_add_workers_or_claim_reserved_addresses() -> Result<()> {
        let valid = ["192.0.2.200", "192.0.2.201"];
        assert_eq!(addresses(config(&valid), Some(valid[1]))?, vec![valid[1]]);
        assert!(addresses(config(&valid), Some("192.0.2.202")).is_err());
        assert!(addresses(config(&valid), Some("192.0.2.201,192.0.2.201")).is_err());
        for ip in [
            "0.0.0.0",
            "255.255.255.255",
            "224.0.0.1",
            "127.0.0.1",
            "bad",
        ] {
            assert!(addresses(config(&[ip]), None).is_err());
        }
        Ok(())
    }
}
