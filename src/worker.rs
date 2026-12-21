//! HTTP workers reuse their client. A pooled writer receives one file per request.
//! The coordinator owns durable completion marks and all publication decisions.
use crate::{
    engine::{block_width, split_keep},
    wire::{Request, Response},
};
use anyhow::{Context, Result, ensure};
use reqwest::{
    Client, StatusCode, Url,
    header::{self, HeaderMap, HeaderName},
    redirect::Policy,
};
use rustix::{
    fs::{OFlags, fcntl_getfl},
    net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, recvmsg},
};
use std::mem::MaybeUninit;
use std::{
    env,
    ffi::CStr,
    fs::{File, OpenOptions},
    io::IoSliceMut,
    net::{IpAddr, Ipv4Addr},
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::PathBuf,
    ptr,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::{io::Interest, net::UnixStream, sync::mpsc};

type Transfer<T> = std::result::Result<T, Response>;

fn error(message: impl Into<String>, retryable: bool) -> Response {
    Response::Error {
        message: message.into(),
        retryable,
    }
}

fn invalid(message: &'static str) -> Response {
    error(message, false)
}

// No raw URLs, redirect targets, server headers or reqwest error chains on the wire.
fn network_error(err: reqwest::Error) -> Response {
    if err.is_timeout() {
        error("HTTP read or connection timed out", true)
    } else if err.is_redirect() || err.is_builder() {
        invalid("HTTP request or redirect rejected")
    } else if err.is_connect() {
        error("Could not establish an HTTP connection", true)
    } else {
        error("HTTP transport interrupted", true)
    }
}

fn disk_error(err: std::io::Error) -> Response {
    error(format!("Partial file I/O failed ({})", err.kind()), false)
}

fn unexpected(status: StatusCode) -> Response {
    let retryable = matches!(status.as_u16(), 408 | 425 | 429 | 500 | 502 | 503 | 504);
    error(
        format!("Unexpected HTTP status {}", status.as_u16()),
        retryable,
    )
}

const SOURCE_IP_ENV: &str = "FASTDL_RS_SOURCE_IP";
const SOURCE_IFACE_ENV: &str = "FASTDL_RS_SOURCE_IFACE";

#[derive(Clone, Debug, PartialEq, Eq)]
struct SourceBinding {
    ip: Option<Ipv4Addr>,
    interface: Option<String>,
}

fn source_ip_usable(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    a != 0 && a != 127 && a < 224 && !(a == 169 && b == 254)
}

fn source_binding_from_values(
    ip: Option<&str>,
    interface: Option<&str>,
    local: bool,
) -> Result<Option<SourceBinding>> {
    // Test workers intentionally use numeric loopback URLs and do not inherit
    // host source-binding requirements.
    if local {
        return Ok(None);
    }
    let ip = match ip {
        None => None,
        Some(raw) => {
            ensure!(!raw.is_empty(), "invalid source binding");
            let parsed = raw
                .parse::<IpAddr>()
                .map_err(|_| anyhow::anyhow!("invalid source binding"))?;
            let IpAddr::V4(ip) = parsed else {
                return Err(anyhow::anyhow!("invalid source binding"));
            };
            ensure!(source_ip_usable(ip), "invalid source binding");
            Some(ip)
        }
    };
    let interface = interface
        .map(|raw| {
            ensure!(
                !raw.is_empty()
                    && raw.len() < libc::IFNAMSIZ
                    && raw.bytes().all(|byte| byte.is_ascii_graphic()),
                "invalid source binding"
            );
            Ok::<_, anyhow::Error>(raw.to_owned())
        })
        .transpose()?;
    if ip.is_none() && interface.is_none() {
        return Ok(None);
    }
    Ok(Some(SourceBinding { ip, interface }))
}

fn source_binding_available(binding: &SourceBinding) -> bool {
    let mut head = ptr::null_mut();
    // SAFETY: getifaddrs initializes a linked list owned by this function.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return false;
    }
    let mut interface_up = binding.interface.is_none();
    let mut source_up = binding.ip.is_none();
    let mut current = head;
    while !current.is_null() {
        // SAFETY: current points into the live getifaddrs list.
        let item = unsafe { &*current };
        let interface_matches = if let Some(wanted) = binding.interface.as_deref() {
            if item.ifa_name.is_null() {
                false
            } else {
                // SAFETY: ifa_name is a NUL-terminated interface name.
                unsafe { CStr::from_ptr(item.ifa_name) }.to_bytes() == wanted.as_bytes()
            }
        } else {
            true
        };
        let is_up = (item.ifa_flags & libc::IFF_UP as libc::c_uint) != 0;
        if interface_matches && is_up {
            interface_up = true;
        }
        if interface_matches
            && is_up
            && !item.ifa_addr.is_null()
            // SAFETY: ifa_addr points to a sockaddr with a valid family.
            && unsafe { (*item.ifa_addr).sa_family } == libc::AF_INET as libc::sa_family_t
        {
            // SAFETY: AF_INET guarantees a sockaddr_in layout.
            let address = unsafe { &*(item.ifa_addr as *const libc::sockaddr_in) };
            let address = Ipv4Addr::from(u32::from_be(address.sin_addr.s_addr));
            if binding.ip == Some(address) {
                source_up = true;
            }
        }
        // SAFETY: the list links are valid until freeifaddrs below.
        current = unsafe { (*current).ifa_next };
    }
    // SAFETY: head was allocated by getifaddrs and has not been freed.
    unsafe { libc::freeifaddrs(head) };
    interface_up && source_up
}

fn source_binding(local: bool) -> Result<Option<SourceBinding>> {
    if local {
        return Ok(None);
    }
    let ip = env::var_os(SOURCE_IP_ENV)
        .map(|value| {
            value
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid source binding"))
        })
        .transpose()?;
    let interface = env::var_os(SOURCE_IFACE_ENV)
        .map(|value| {
            value
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid source binding"))
        })
        .transpose()?;
    let binding = source_binding_from_values(ip.as_deref(), interface.as_deref(), false)?;
    if let Some(binding) = &binding {
        ensure!(
            source_binding_available(binding),
            "source binding unavailable"
        );
    }
    Ok(binding)
}

fn allowed(url: &Url, local: bool) -> bool {
    if url.host().is_none() || !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    if !local {
        return matches!(url.scheme(), "http" | "https");
    }
    url.scheme() == "http"
        && match url.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        }
}

fn client(local: bool) -> Result<Client> {
    let binding = source_binding(local)?;
    let policy = Policy::custom(move |attempt| {
        let downgrade = attempt
            .previous()
            .last()
            .is_some_and(|p| p.scheme() == "https" && attempt.url().scheme() == "http");
        if attempt.previous().len() > 8 || downgrade || !allowed(attempt.url(), local) {
            attempt.error("redirect rejected")
        } else {
            attempt.follow()
        }
    });
    let mut builder = Client::builder()
        .no_proxy()
        .referer(false)
        .redirect(policy)
        .user_agent(concat!("fastdl-rs/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(45))
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(1)
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd();
    if let Some(binding) = binding {
        if let Some(ip) = binding.ip {
            builder = builder.local_address(IpAddr::V4(ip));
        }
        if let Some(interface) = binding.interface {
            builder = builder.interface(&interface);
        }
    }
    builder.build().context("initialize HTTP worker")
}

fn single(headers: &HeaderMap, key: HeaderName) -> Option<&str> {
    let values = headers.get_all(key);
    let mut iter = values.iter();
    let first = iter.next()?.to_str().ok()?;
    iter.next().is_none().then_some(first)
}

fn strong_tag(tag: &str) -> bool {
    tag.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .is_some_and(|inner| inner.bytes().all(|b| matches!(b, b'!' | b'#'..=b'~')))
}

fn validator(headers: &HeaderMap) -> Option<&str> {
    if headers.contains_key(header::ETAG) {
        let tag = single(headers, header::ETAG)?;
        return strong_tag(tag).then_some(tag);
    }
    // RFC 9110 8.8.2.2 and 13.1.5. Allow a conservative clock skew
    // margin. A weak tag cannot be replaced by a date in If-Range.
    let modified = single(headers, header::LAST_MODIFIED)?;
    let date = httpdate::parse_http_date(single(headers, header::DATE)?).ok()?;
    let changed = httpdate::parse_http_date(modified).ok()?;
    let elapsed = date.duration_since(changed).ok()?;
    (elapsed >= Duration::from_secs(60)).then_some(modified)
}

fn content_range(headers: &HeaderMap) -> Transfer<(u64, u64, u64)> {
    fn parse(raw: &str) -> Option<(u64, u64, u64)> {
        fn num(s: &str) -> Option<u64> {
            if !s.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            s.parse().ok()
        }
        let (unit, spec) = raw.split_once(' ')?;
        if !unit.eq_ignore_ascii_case("bytes") {
            return None;
        }
        let (bounds, total) = spec.split_once('/')?;
        let (start, end) = bounds.split_once('-')?;
        let (start, end, total) = (num(start)?, num(end)?, num(total)?);
        (start <= end && end < total).then_some((start, end, total))
    }
    single(headers, header::CONTENT_RANGE)
        .and_then(parse)
        .ok_or_else(|| invalid("Invalid Content-Range"))
}

fn identity(headers: &HeaderMap) -> Transfer<()> {
    if headers.contains_key(header::CONTENT_ENCODING)
        && !single(headers, header::CONTENT_ENCODING)
            .is_some_and(|v| v.eq_ignore_ascii_case("identity"))
    {
        return Err(invalid("Unexpected encoded HTTP body"));
    }
    Ok(())
}

fn check_length(res: &reqwest::Response, expected: Option<u64>) -> Transfer<()> {
    identity(res.headers())?;
    if let (Some(got), Some(wanted)) = (res.content_length(), expected)
        && got != wanted
    {
        return Err(invalid("Content length changed"));
    }
    Ok(())
}

async fn emit(out: &mut (impl AsyncWrite + Unpin), response: &Response) -> Result<()> {
    let mut bytes = serde_json::to_vec(response)?;
    bytes.push(b'\n');
    out.write_all(&bytes).await?;
    out.flush().await?;
    Ok(())
}

const PROBE_BYTES: u64 = 16 * 1024;
const MIB: u64 = 1024 * 1024;

// The command loop and the HTTP future run inside one select! on the same
// task. Neither side can run during a positional write or a cap update. The
// atomics let the loop access these two counters while the future is pinned
// and holds the rest of Progress mutably. A zero limit means not armed.
#[derive(Default)]
struct SplitControl {
    width: u64,
    limit: AtomicU64,
    written: AtomicU64,
}

impl SplitControl {
    fn for_request(request: &Request) -> Option<Self> {
        let Request::Range {
            start, end, size, ..
        } = *request
        else {
            return None;
        };
        let width = block_width(size);
        if start > end
            || !start.is_multiple_of(width)
            || end >= size
            || (end + 1 != size && !(end + 1).is_multiple_of(width))
        {
            return None;
        }
        Some(Self {
            width,
            ..Self::default()
        })
    }

    fn split(&self) -> u64 {
        let length = self.limit.load(Relaxed);
        let written = self.written.load(Relaxed);
        let Some(keep) = split_keep(written, length, self.width) else {
            return 0;
        };
        self.limit.store(keep, Relaxed);
        keep
    }
}

// Do not write a control frame from inside a cancellable HTTP future. The
// owner of stdout sends complete frames after polling the transfer. Backpressure
// limits outstanding updates, even if the coordinator is busy syncing a file.
#[derive(Default)]
struct Progress<'a> {
    tx: Option<mpsc::Sender<(u64, bool)>>,
    control: Option<&'a SplitControl>,
    bounded: bool,
    written: u64,
}

impl Progress<'_> {
    // Validate the entire packet against the original HTTP framing even if
    // this writer now owns only a prefix. Return true at a shortened end.
    fn write_packet(
        &mut self,
        file: &File,
        start: u64,
        expected: Option<u64>,
        buf: &[u8],
    ) -> Transfer<bool> {
        let sent = self.written;
        let received = sent
            .checked_add(buf.len() as u64)
            .filter(|n| expected.is_none_or(|len| *n <= len) && start.checked_add(*n).is_some())
            .ok_or_else(|| invalid("HTTP body exceeds requested length"))?;
        let cap = self
            .control
            .map(|c| c.limit.load(Relaxed))
            .filter(|&n| n > 0);
        let next = cap.map_or(received, |n| n.min(received));
        let count = next
            .checked_sub(sent)
            .ok_or_else(|| invalid("Invalid write limit"))?;
        // No await between observing the cap, writing and publishing the offset.
        file.write_all_at(&buf[..count as usize], start + sent)
            .map_err(disk_error)?;
        self.written = next;
        if let Some(control) = self.control {
            control.written.store(next, Relaxed);
        }
        Ok(cap == Some(next) && Some(next) != expected)
    }

    async fn report(&self) -> Transfer<()> {
        if let Some(tx) = &self.tx {
            tx.send((self.written, self.bounded))
                .await
                .map_err(|_| invalid("Worker progress channel closed"))?;
        }
        Ok(())
    }
}

async fn pipe_body(
    mut res: reqwest::Response,
    file: &File,
    start: u64,
    expected: Option<u64>,
    progress: &mut Progress<'_>,
) -> Transfer<Response> {
    // Flush a partial sample even if the server stops sending. Only poll the
    // timer while there are new bytes, so a silent socket produces no traffic.
    const SAMPLE: Duration = Duration::from_millis(250);
    let sample = tokio::time::sleep(SAMPLE);
    tokio::pin!(sample);
    let mut reported = 0;
    loop {
        let buf = tokio::select! {
            biased;
            _ = &mut sample, if progress.written > reported && Some(progress.written) != expected => None,
            chunk = res.chunk() => match chunk.map_err(network_error)? {
                Some(buf) => Some(buf),
                None => break,
            },
        };
        if let Some(buf) = buf {
            let sent = progress.written;
            if progress.write_packet(file, start, expected, &buf)? {
                return Ok(Response::Done {
                    bytes: progress.written,
                });
            }
            let next = progress.written;
            // A fully received body is followed by Done. Only publish intermediate
            // piece boundaries while there are more bytes to receive.
            if sent / MIB == next / MIB || Some(next) == expected {
                continue;
            }
        }
        progress.report().await?;
        reported = progress.written;
        sample.as_mut().reset(tokio::time::Instant::now() + SAMPLE);
    }
    if expected.is_some_and(|n| n != progress.written) {
        return Err(error("HTTP body was incomplete", true));
    }
    Ok(Response::Done {
        bytes: progress.written,
    })
}

async fn probe_body(mut res: reqwest::Response, len: u64) -> Transfer<Vec<u8>> {
    if len > PROBE_BYTES {
        return Err(invalid("Probe exceeds requested length"));
    }
    check_length(&res, Some(len))?;
    let mut bytes = Vec::with_capacity(len as usize);
    while let Some(data) = res.chunk().await.map_err(network_error)? {
        if data.len() > len as usize - bytes.len() {
            return Err(invalid("Probe returned too many bytes"));
        }
        bytes.extend_from_slice(&data);
    }
    if bytes.len() as u64 != len {
        return Err(error("Incomplete HTTP probe", true));
    }
    Ok(bytes)
}

async fn probe(get: reqwest::RequestBuilder) -> Transfer<Response> {
    let res = get
        .header(header::RANGE, format!("bytes=0-{}", PROBE_BYTES - 1))
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(network_error)?;
    match res.status() {
        StatusCode::PARTIAL_CONTENT => {
            let (start, end, size) = content_range(res.headers())?;
            if start != 0 || end >= PROBE_BYTES {
                return Err(invalid("Probe returned a different range"));
            }
            let tag = validator(res.headers()).map(str::to_owned);
            let data = probe_body(res, end + 1).await?;
            // A complete one-response object needs no cross-request validator.
            if data.len() as u64 == size {
                return Ok(Response::Tiny {
                    hex: hex::encode(data),
                });
            }
            Ok(Response::Meta {
                size: Some(size),
                ranges: tag.is_some(),
                validator: tag,
            })
        }
        StatusCode::OK => {
            identity(res.headers())?;
            if res.headers().contains_key(header::CONTENT_RANGE) {
                return Err(invalid("Unexpected Content-Range for full response"));
            }
            if let Some(len) = res.content_length().filter(|&n| n <= PROBE_BYTES) {
                let data = probe_body(res, len).await?;
                return Ok(Response::Tiny {
                    hex: hex::encode(data),
                });
            }
            Ok(Response::Meta {
                size: res.content_length(),
                validator: None,
                ranges: false,
            })
        }
        StatusCode::RANGE_NOT_SATISFIABLE => {
            let empty = single(res.headers(), header::CONTENT_RANGE)
                .is_some_and(|v| v.eq_ignore_ascii_case("bytes */0"));
            Ok(Response::Meta {
                size: empty.then_some(0),
                validator: None,
                ranges: false,
            })
        }
        status => Err(unexpected(status)),
    }
}

async fn benchmark(
    get: reqwest::RequestBuilder,
    seconds: u32,
    progress: &mut Progress<'_>,
) -> Transfer<Response> {
    if !(1..=300).contains(&seconds) {
        return Err(invalid("Invalid benchmark duration"));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds.into());
    let mut res = tokio::time::timeout_at(deadline, get.send())
        .await
        .map_err(|_| error("Benchmark timed out before receiving data", true))?
        .map_err(network_error)?;
    if res.status() != StatusCode::OK {
        return Err(unexpected(res.status()));
    }
    identity(res.headers())?;
    let mut bytes = 0_u64;
    let mut last = Instant::now();
    while let Ok(chunk) = tokio::time::timeout_at(deadline, res.chunk()).await {
        let Some(chunk) = chunk.map_err(network_error)? else {
            break;
        };
        bytes += chunk.len() as u64;
        if last.elapsed() >= Duration::from_millis(250) {
            progress.written = bytes;
            progress.report().await?;
            last = Instant::now();
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
    }
    if bytes == 0 {
        return Err(error("Benchmark received no bytes", true));
    }
    Ok(Response::Done { bytes })
}

async fn execute(
    http: &mut Client,
    local: bool,
    file: Option<&File>,
    request: Request,
    progress: &mut Progress<'_>,
) -> Transfer<Response> {
    let url = match &request {
        Request::Yield => return Ok(Response::Yielded),
        Request::Split => return Ok(Response::Split { keep: 0 }),
        Request::Probe { url }
        | Request::Range { url, .. }
        | Request::Whole { url, .. }
        | Request::Benchmark { url, .. } => url,
    };
    let url = Url::parse(url).map_err(|_| invalid("Invalid URL"))?;
    source_binding(local).map_err(|_| invalid("Source binding unavailable"))?;
    if !allowed(&url, local) {
        return Err(invalid("URL rejected by worker policy"));
    }
    let get = |session: &Client| session.get(url).header(header::ACCEPT_ENCODING, "identity");
    match request {
        Request::Yield => Ok(Response::Yielded),
        Request::Split => Ok(Response::Split { keep: 0 }),
        Request::Probe { .. } => probe(get(http)).await,
        Request::Benchmark { seconds, .. } => benchmark(get(http), seconds, progress).await,
        Request::Range {
            start,
            end,
            size,
            validator: tag,
            fresh_client,
            ..
        } => {
            let file = file.ok_or_else(|| invalid("Missing partial file"))?;
            if start > end
                || end >= size
                || size > i64::MAX as u64
                || file.metadata().map_err(disk_error)?.len() != size
            {
                return Err(invalid("Invalid request bounds or partial file size"));
            }
            if !strong_tag(&tag) && httpdate::parse_http_date(&tag).is_err() {
                return Err(invalid("Invalid If-Range validator"));
            }
            // Recovery is explicit and applies to this range only. The new pool
            // stays with the same worker for all following normal requests.
            if fresh_client {
                *http = client(local).map_err(|_| invalid("Cannot reset HTTP client"))?;
            }
            let res = get(http)
                .header(header::RANGE, format!("bytes={start}-{end}"))
                .header(header::IF_RANGE, &tag)
                .send()
                .await
                .map_err(network_error)?;
            match res.status() {
                StatusCode::PARTIAL_CONTENT => (),
                StatusCode::OK => {
                    return Err(invalid("If-Range failed or the server ignored Range"));
                }
                status => return Err(unexpected(status)),
            }
            if content_range(res.headers())? != (start, end, size) {
                return Err(invalid("Content-Range does not match request"));
            }
            if validator(res.headers()) != Some(tag.as_str()) {
                return Err(invalid("Object validator changed or missing"));
            }
            let expected = Some(end - start + 1);
            check_length(&res, expected)?;
            progress.bounded = res.content_length() == expected
                && !res.headers().contains_key(header::TRANSFER_ENCODING)
                && single(res.headers(), header::CONTENT_LENGTH)
                    .and_then(|v| v.parse::<u64>().ok())
                    == expected;
            if progress.bounded
                && let Some(control) = progress.control
            {
                control.limit.store(end - start + 1, Relaxed);
            }
            // The scheduler can use this zero-byte sample to measure time to headers.
            progress.report().await?;
            pipe_body(res, file, start, expected, progress).await
        }
        Request::Whole { size, .. } => {
            let file = file.ok_or_else(|| invalid("Missing partial file"))?;
            let res = get(http).send().await.map_err(network_error)?;
            if res.status() != StatusCode::OK {
                return Err(unexpected(res.status()));
            }
            if res.headers().contains_key(header::CONTENT_RANGE) {
                return Err(invalid("Unexpected Content-Range for full response"));
            }
            check_length(&res, size)?;
            let expected = size.or_else(|| res.content_length());
            // A whole-file job has exactly one writer. Discard any tail left by
            // a failed previous attempt whose length was unknown.
            file.set_len(0).map_err(disk_error)?;
            pipe_body(res, file, 0, expected, progress).await
        }
    }
}

/// The standalone CLI mounts a single task file. Persistent workers never
/// receive a host path. Only a single, short-lived output descriptor crosses
/// the private socket for each validated Range or Whole command.
enum Output {
    Fixed(File),
    Pooled(UnixStream),
}

async fn receive_file(channel: &UnixStream) -> Result<File> {
    let mut storage = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut storage);
    let mut tag = [0];
    let packet = channel
        .async_io(Interest::READABLE, || {
            recvmsg(
                channel,
                &mut [IoSliceMut::new(&mut tag)],
                &mut control,
                RecvFlags::CMSG_CLOEXEC,
            )
            .map_err(Into::into)
        })
        .await?;
    ensure!(
        packet.bytes == 1
            && tag == *b"F"
            && !packet
                .flags
                .intersects(ReturnFlags::CTRUNC | ReturnFlags::TRUNC),
        "missing or truncated descriptor"
    );
    let mut received = None;
    for message in control.drain() {
        let RecvAncillaryMessage::ScmRights(mut fds) = message else {
            anyhow::bail!("unexpected ancillary message");
        };
        ensure!(received.is_none(), "unexpected ancillary data");
        received = fds.next();
        ensure!(fds.next().is_none(), "too many partial files");
    }
    let file = File::from(received.context("missing partial file descriptor")?);
    let flags = fcntl_getfl(&file)?;
    ensure!(
        file.metadata()?.is_file() && flags & (OFlags::ACCMODE | OFlags::APPEND) == OFlags::WRONLY,
        "expected one write-only, positional output file"
    );
    Ok(file)
}

pub async fn serve_pool(socket: PathBuf) -> Result<()> {
    let channel = UnixStream::connect(socket)
        .await
        .context("connect to private worker socket")?;
    // A native child can keep stdin open after the coordinator disappears. Monitor
    // half-close on the descriptor socket without reading any queued rights.
    // The blocking stdin reader would keep the Tokio runtime alive on return,
    // so this dedicated child must exit directly when its owner goes away.
    use std::os::fd::{AsFd, AsRawFd};
    let watch = channel.as_fd().try_clone_to_owned()?;
    let disconnected = async {
        let mut probe = libc::pollfd {
            fd: watch.as_raw_fd(),
            events: libc::POLLRDHUP,
            revents: 0,
        };
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            // SAFETY: one live pollfd backed by the owned socket above.
            let n = unsafe { libc::poll(&mut probe, 1, 0) };
            if n > 0
                || (n < 0
                    && std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted)
            {
                break;
            }
        }
    };
    tokio::select! {
        result = serve_commands(Output::Pooled(channel)) => result,
        _ = disconnected => std::process::exit(0),
    }
}

pub async fn serve(path: PathBuf) -> Result<()> {
    let file = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .context("open shared partial file")?;
    ensure!(
        file.metadata()?.is_file(),
        "expected a regular partial file"
    );
    serve_commands(Output::Fixed(file)).await
}

async fn serve_commands(mut destination: Output) -> Result<()> {
    let local = std::env::var_os("FASTDL_RS_LOCAL_WORKERS").is_some();
    let mut client = client(local)?;
    let mut input = BufReader::new(tokio::io::stdin());
    if let Output::Pooled(channel) = &mut destination {
        // Bind the side channel to our private command pipe before any
        // descriptor can be handed out. No secret appears in argv or a log.
        let mut hello = [0; 33];
        input.read_exact(&mut hello).await?;
        ensure!(
            hello[32] == b'\n' && hello[..32].iter().all(u8::is_ascii_hexdigit),
            "invalid handshake"
        );
        channel.write_all(&hello).await?;
    }
    let mut output = tokio::io::stdout();
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        let n = (&mut input)
            .take(262145)
            .read_until(b'\n', &mut buffer)
            .await?;
        if n == 0 {
            return Ok(());
        }
        ensure!(
            n <= 262144 && buffer.last() == Some(&b'\n'),
            "invalid worker frame"
        );
        let Ok(request) = serde_json::from_slice::<Request>(&buffer) else {
            // A corrupt command could leave an unmatched descriptor queued.
            // Retire the connection rather than risk writing to another job.
            ensure!(
                matches!(destination, Output::Fixed(_)),
                "invalid pool command"
            );
            emit(&mut output, &invalid("Malformed worker request")).await?;
            continue;
        };
        if matches!(request, Request::Yield) {
            emit(&mut output, &Response::Yielded).await?;
            continue;
        }
        // The original request completed before this control was read. Its
        // terminal response is the rejection. Never reply on the next lease.
        if matches!(request, Request::Split) {
            continue;
        }
        let control = match &destination {
            Output::Pooled(_) => SplitControl::for_request(&request),
            Output::Fixed(_) => None,
        };
        let lease = match &destination {
            Output::Pooled(channel) if request.needs_output() => Some(
                tokio::time::timeout(Duration::from_secs(5), receive_file(channel))
                    .await
                    .context("task descriptor timed out")??,
            ),
            _ => None,
        };
        let file = match &destination {
            Output::Fixed(f) => Some(f),
            Output::Pooled(_) => lease.as_ref(),
        };
        let (tx, mut updates) = mpsc::channel(1);
        let mut progress = Progress {
            tx: Some(tx),
            control: control.as_ref(),
            ..Default::default()
        };
        let mut reported = 0;
        let reply = {
            let task = execute(&mut client, local, file, request, &mut progress);
            tokio::pin!(task);
            let mut pending = false;
            loop {
                tokio::select! {
                    biased;
                    peek = input.fill_buf(), if !pending => {
                        // Yield and Split are unit variants. A subsequent ordinary
                        // request, if pipelined, must wait for the current reply.
                        let Some(first) = peek?.first() else { return Ok(()) };
                        if *first != b'"' {
                            pending = true;
                            continue;
                        }
                        buffer.clear();
                        let n = (&mut input).take(64).read_until(b'\n', &mut buffer).await?;
                        ensure!(n < 64 && buffer.last() == Some(&b'\n'),
                            "invalid worker control message");
                        match serde_json::from_slice(&buffer)? {
                            Request::Yield => break Response::Yielded,
                            Request::Split => {
                                // Serialize the last queued sample before the cap ACK.
                                // The HTTP future stays suspended throughout.
                                if let Ok((bytes, bounded)) = updates.try_recv() {
                                    emit(&mut output, &Response::Progress { bytes, bounded }).await?;
                                    reported = bytes;
                                }
                                let keep = control.as_ref().map_or(0, SplitControl::split);
                                emit(&mut output, &Response::Split { keep }).await?;
                            }
                            _ => anyhow::bail!("invalid worker control message"),
                        }
                    }
                    Some((bytes, bounded)) = updates.recv() => {
                        emit(&mut output, &Response::Progress {bytes, bounded}).await?;
                        reported = bytes;
                    }
                    result = &mut task => break match result {
                        Ok(reply) | Err(reply) => reply,
                    }
                }
            }
        };
        // No terminal event can become visible while a pooled task still
        // owns the file. This also covers errors and cancellation races.
        drop(lease);
        // The transfer is dropped before any Yielded acknowledgement. Flush
        // the last queued update, including a headers sample for a fast GET.
        if let Ok((bytes, bounded)) = updates.try_recv() {
            emit(&mut output, &Response::Progress { bytes, bounded }).await?;
            reported = bytes;
        }
        if progress.written > reported
            && matches!(
                reply,
                Response::Yielded
                    | Response::Error {
                        retryable: true,
                        ..
                    }
            )
        {
            emit(
                &mut output,
                &Response::Progress {
                    bytes: progress.written,
                    bounded: progress.bounded,
                },
            )
            .await?;
        }
        emit(&mut output, &reply).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::net::TcpListener;

    fn split_request(url: String, length: u64) -> Request {
        Request::Range {
            url,
            start: MIB,
            end: MIB + length - 1,
            size: MIB + length,
            validator: "\"v1\"".into(),
            fresh_client: false,
        }
    }

    #[test]
    fn split_reduces_current_limit_and_clips_a_crossing_packet() -> Result<()> {
        assert_eq!(serde_json::to_string(&Request::Split)?, r#""Split""#);
        assert!(!Request::Split.needs_output());
        assert!(SplitControl::for_request(&read_middle(String::new())).is_none());
        assert!(
            SplitControl::for_request(&Request::Whole {
                url: String::new(),
                size: Some(32 * MIB)
            })
            .is_none()
        );

        let length = 30 * MIB + 77;
        let file = tempfile::tempfile()?;
        file.set_len(MIB + length)?;
        let request = split_request(String::new(), length);
        let control = SplitControl::for_request(&request).context("aligned range")?;
        assert_eq!(control.split(), 0); // The response has not passed validation.
        control.limit.store(length, Relaxed);
        let mut progress = Progress {
            bounded: true,
            control: Some(&control),
            ..Default::default()
        };
        let block = vec![b'a'; (2 * MIB + 1) as usize];
        assert!(matches!(
            progress.write_packet(&file, MIB, Some(length), &block),
            Ok(false)
        ));
        // The coordinator hasn't seen this write yet. Use the actual file
        // offset and the newest limit for every subsequent midpoint.
        assert_eq!(control.split(), 16 * MIB);
        assert_eq!(control.split(), 9 * MIB);
        assert_eq!(control.split(), 0);
        let boundary = MIB + 9 * MIB;
        file.write_all_at(b"safe", boundary)?;
        let crossing = vec![b'x'; (7 * MIB + 3) as usize];
        assert!(matches!(
            progress.write_packet(&file, MIB, Some(length), &crossing),
            Ok(true)
        ));
        assert_eq!(progress.written, 9 * MIB);
        let mut edge = [0; 5];
        file.read_exact_at(&mut edge, boundary - 1)?;
        assert_eq!(&edge, b"xsafe");
        Ok(())
    }

    #[tokio::test]
    async fn only_an_exact_http_range_can_finish_early_on_the_same_get() -> Result<()> {
        for bounded in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let length = 8 * MIB;
            let size = MIB + length;
            let request =
                split_request(format!("http://{}/object", listener.local_addr()?), length);
            let control = SplitControl::for_request(&request).context("aligned range")?;
            let file = tempfile::tempfile()?;
            file.set_len(size)?;
            let (tx, mut updates) = mpsc::channel(16);
            let mut progress = Progress {
                tx: Some(tx),
                control: Some(&control),
                ..Default::default()
            };
            let mut http = client(true)?;
            let origin = async {
                let mut socket = BufReader::new(listener.accept().await?.0);
                let mut header = String::new();
                while !header.ends_with("\r\n\r\n") {
                    ensure!(socket.read_line(&mut header).await? > 0, "missing GET");
                }
                let framing = if bounded {
                    format!("Content-Length: {length}")
                } else {
                    "Transfer-Encoding: chunked".into()
                };
                let reply = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {MIB}-{}/{size}\r\nETag: \"v1\"\r\n{framing}\r\n\r\n",
                    size - 1
                );
                socket.get_mut().write_all(reply.as_bytes()).await?;
                assert_eq!(updates.recv().await, Some((0, bounded)));
                if bounded {
                    assert_eq!(control.split(), 4 * MIB);
                    socket
                        .get_mut()
                        .write_all(&vec![b'x'; (4 * MIB) as usize])
                        .await?;
                } else {
                    assert_eq!(control.split(), 0);
                    socket.get_mut().write_all(b"1\r\nx\r\n0\r\n\r\n").await?;
                }
                // Keep the connection open. The bounded GET must complete
                // without receiving the released half or waiting for EOF.
                Ok::<_, anyhow::Error>(socket)
            };
            let (socket, result) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    origin,
                    execute(&mut http, true, Some(&file), request, &mut progress)
                )
            })
            .await?;
            let _held = socket?;
            if bounded {
                assert!(matches!(result, Ok(Response::Done { bytes }) if bytes == 4 * MIB));
                while let Ok((bytes, validated)) = updates.try_recv() {
                    assert!(validated && bytes < 4 * MIB);
                }
            } else {
                assert!(matches!(result, Err(Response::Error { .. })));
            }
        }
        Ok(())
    }

    #[test]
    fn allow_only_literal_loopback_in_test_mode() -> Result<()> {
        for s in ["http://127.0.0.1", "http://[::1]"] {
            assert!(allowed(&Url::parse(s)?, true));
        }
        for s in [
            "https://127.0.0.1",
            "http://localhost",
            "http://127.0.0.1.example/",
            "http://192.0.2.1/",
            "http://user@127.0.0.1/",
            "file:///etc/hosts",
        ] {
            assert!(!allowed(&Url::parse(s)?, true));
        }
        Ok(())
    }

    #[test]
    fn source_binding_parses_ipv4_and_ignores_fixture_environment() {
        assert_eq!(
            source_binding_from_values(Some("192.0.2.200"), Some("eth0"), false)
                .expect("valid binding"),
            Some(SourceBinding {
                ip: Some(Ipv4Addr::new(192, 0, 2, 200)),
                interface: Some("eth0".into()),
            })
        );
        assert!(source_binding_from_values(Some("::1"), None, false).is_err());
        assert!(source_binding_from_values(Some("127.0.0.1"), None, false).is_err());
        assert!(source_binding_from_values(None, Some(""), false).is_err());
        assert_eq!(
            source_binding_from_values(Some("not-an-ip"), Some(""), true)
                .expect("fixture mode ignores production binding"),
            None
        );
    }

    #[test]
    fn never_replace_a_weak_tag_with_a_date() -> Result<()> {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::LAST_MODIFIED,
            "Sun, 06 Nov 1994 08:49:37 GMT".parse()?,
        );
        assert_eq!(validator(&headers), None);
        headers.insert(header::DATE, "Sun, 06 Nov 1994 08:49:38 GMT".parse()?);
        assert_eq!(validator(&headers), None);
        headers.insert(header::DATE, "Sun, 06 Nov 1994 08:51:37 GMT".parse()?);
        assert_eq!(validator(&headers), Some("Sun, 06 Nov 1994 08:49:37 GMT"));
        headers.insert(header::ETAG, "W/\"v1\"".parse()?);
        assert_eq!(validator(&headers), None);
        headers.insert(header::ETAG, "\"v1\"".parse()?);
        assert_eq!(validator(&headers), Some("\"v1\""));
        headers.append(header::ETAG, "\"v2\"".parse()?);
        assert_eq!(validator(&headers), None);
        Ok(())
    }

    #[test]
    fn content_range_is_checked_as_a_single_bounded_interval() -> Result<()> {
        let mut headers = HeaderMap::new();
        for v in [
            "bytes 1-3/*",
            "bytes 0-4/4",
            "bytes 10-1/20",
            "bytes 0-+1/3",
            "items 0-1/3",
            "bytes 1-2/4, bytes 3-4/5",
        ] {
            headers.insert(header::CONTENT_RANGE, v.parse()?);
            assert!(content_range(&headers).is_err());
        }
        headers.insert(header::CONTENT_RANGE, "Bytes 1-2/4".parse()?);
        assert!(matches!(content_range(&headers), Ok((1, 2, 4))));
        headers.append(header::CONTENT_RANGE, "bytes 1-2/4".parse()?);
        assert!(content_range(&headers).is_err());
        Ok(())
    }

    // A single accepted socket proves the probe body is drained and a subsequent
    // range can use the same connection. A new connection would never be served.
    async fn fixture(
        responses: Vec<String>,
    ) -> Result<(String, tokio::task::JoinHandle<Result<Vec<String>>>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!(
            "http://{}/object?test-signature=redact",
            listener.local_addr()?
        );
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = BufReader::new(socket);
            let mut requests = Vec::new();
            for response in responses {
                let mut raw = String::new();
                while !raw.ends_with("\r\n\r\n") {
                    ensure!(socket.read_line(&mut raw).await? > 0, "missing request");
                }
                requests.push(raw.to_lowercase());
                socket.get_mut().write_all(response.as_bytes()).await?;
            }
            Ok(requests)
        });
        Ok((url, server))
    }

    fn read_middle(url: String) -> Request {
        Request::Range {
            url,
            start: 1,
            end: 2,
            size: 4,
            validator: "\"v1\"".to_owned(),
            fresh_client: false,
        }
    }

    #[tokio::test]
    async fn pool_reuses_one_socket_and_preserves_neighbor_bytes() -> Result<()> {
        let file = tempfile::tempfile()?;
        file.write_all_at(b"....", 0)?;
        let mut client = client(true)?;
        let (url, server) = fixture(vec![
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/4\r\nETag: \"v1\"\r\nContent-Length: 1\r\n\r\na".into(),
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 1-2/4\r\nETag: \"v1\"\r\nContent-Length: 2\r\n\r\nbc".into(),
        ]).await?;
        let mut out = Progress::default();
        tokio::time::timeout(Duration::from_secs(3), async {
            let meta = execute(
                &mut client,
                true,
                Some(&file),
                Request::Probe { url: url.clone() },
                &mut out,
            )
            .await;
            assert!(matches!(
                meta,
                Ok(Response::Meta {
                    size: Some(4),
                    validator: Some(_),
                    ranges: true
                })
            ));
            let done = execute(
                &mut client,
                true,
                Some(&file),
                read_middle(url),
                &mut Progress::default(),
            )
            .await;
            assert!(matches!(done, Ok(Response::Done { bytes: 2 })));
        })
        .await?;
        let requests = server.await??;
        assert!(requests[0].contains("range: bytes=0-16383"));
        assert!(requests[1].contains("if-range: \"v1\""));
        let mut bytes = [0; 4];
        file.read_exact_at(&mut bytes, 0)?;
        assert_eq!(&bytes, b".bc.");
        Ok(())
    }

    #[tokio::test]
    async fn reject_mismatched_responses_before_writing() -> Result<()> {
        for (status, headers) in [
            ("200 OK", "ETag: \"v1\""),
            (
                "206 Partial Content",
                "Content-Range: bytes 1-2/4\r\nETag: \"v2\"",
            ),
            (
                "206 Partial Content",
                "Content-Range: bytes 0-1/4\r\nETag: \"v1\"",
            ),
            (
                "206 Partial Content",
                "Content-Range: bytes 1-2/8\r\nETag: \"v1\"",
            ),
            (
                "206 Partial Content",
                "Content-Range: bytes 1-2/4\r\nETag: \"v1\"\r\nContent-Encoding: gzip",
            ),
            ("302 Found", "Location: http://192.0.2.3/test"),
        ] {
            let file = tempfile::tempfile()?;
            file.write_all_at(b"....", 0)?;
            let response = format!("HTTP/1.1 {status}\r\n{headers}\r\nContent-Length: 2\r\n\r\nXX");
            let (url, server) = fixture(vec![response]).await?;
            let reply = execute(
                &mut client(true)?,
                true,
                Some(&file),
                read_middle(url),
                &mut Progress::default(),
            )
            .await;
            match reply {
                Err(Response::Error {
                    message,
                    retryable: false,
                }) => assert!(!message.contains("redact")),
                _ => anyhow::bail!("expected a terminal error for {status}"),
            }
            server.await??;
            let mut bytes = [0; 4];
            file.read_exact_at(&mut bytes, 0)?;
            assert_eq!(&bytes, b"....");
        }
        Ok(())
    }

    #[tokio::test]
    async fn never_accept_a_short_or_oversized_chunked_body() -> Result<()> {
        for (len, data) in [(1, "x"), (3, "xxx")] {
            let file = tempfile::tempfile()?;
            file.write_all_at(b"....", 0)?;
            let response = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 1-2/4\r\nETag: \"v1\"\r\nTransfer-Encoding: chunked\r\n\r\n{len}\r\n{data}\r\n0\r\n\r\n"
            );
            let (url, server) = fixture(vec![response]).await?;
            let reply = execute(
                &mut client(true)?,
                true,
                Some(&file),
                read_middle(url),
                &mut Progress::default(),
            )
            .await;
            assert!(matches!(reply, Err(Response::Error { .. })));
            server.await??;
            let mut bytes = [0; 4];
            file.read_exact_at(&mut bytes, 0)?;
            assert_eq!(bytes[0], b'.');
            assert_eq!(bytes[3], b'.');
        }
        Ok(())
    }

    #[tokio::test]
    async fn empty_416_and_tiny_200_do_not_write_on_probe() -> Result<()> {
        for (probe_reply, data) in [
            (
                "416 Range Not Satisfiable\r\nContent-Range: bytes */0\r\nContent-Length: 0\r\n\r\n",
                "",
            ),
            ("200 OK\r\nContent-Length: 2\r\n\r\nok", "ok"),
        ] {
            let file = tempfile::tempfile()?;
            file.write_all_at(b"stale", 0)?;
            let (url, server) = fixture(vec![format!("HTTP/1.1 {probe_reply}")]).await?;
            let size = Some(data.len() as u64);
            let meta = execute(
                &mut client(true)?,
                true,
                Some(&file),
                Request::Probe { url },
                &mut Progress::default(),
            )
            .await;
            if data.is_empty() {
                assert!(matches!(meta,Ok(Response::Meta{size:n,ranges:false,..}) if n==size));
            } else {
                assert!(matches!(meta, Ok(Response::Tiny {hex}) if hex==hex::encode(data)));
            }
            assert_eq!(file.metadata()?.len(), 5);
            server.await??;
            let (url, server) = fixture(vec![format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{data}",
                data.len()
            )])
            .await?;
            let done = execute(
                &mut client(true)?,
                true,
                Some(&file),
                Request::Whole { url, size },
                &mut Progress::default(),
            )
            .await;
            assert!(matches!(done,Ok(Response::Done{bytes}) if Some(bytes)==size));
            assert_eq!(file.metadata()?.len(), data.len() as u64);
            server.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn probe_returns_only_complete_small_objects_and_never_writes_to_staging() -> Result<()> {
        let file = tempfile::tempfile()?;
        file.write_all_at(b"keep", 0)?;
        let mut client = client(true)?;
        for (header, data, success) in [
            (
                "206 Partial Content\r\nContent-Range: bytes 0-16383/16384\r\nContent-Length: 16384",
                "x".repeat(16384),
                true,
            ),
            (
                "206 Partial Content\r\nContent-Range: bytes 0-2/3\r\nContent-Length: 3",
                "ab".into(),
                false,
            ),
            (
                "206 Partial Content\r\nContent-Range: bytes 0-16384/16385\r\nContent-Length: 16385",
                "x".repeat(16385),
                false,
            ),
            (
                "206 Partial Content\r\nContent-Range: bytes 1-2/3\r\nContent-Length: 2",
                "bc".into(),
                false,
            ),
            (
                "206 Partial Content\r\nContent-Range: bytes 0-2/3\r\nContent-Encoding: gzip\r\nContent-Length: 3",
                "abc".into(),
                false,
            ),
            (
                "206 Partial Content\r\nContent-Range: bytes 0-2/3\r\nTransfer-Encoding: chunked",
                "4\r\nabcd\r\n0\r\n\r\n".into(),
                false,
            ),
            ("200 OK\r\nContent-Length: 0", String::new(), true),
        ] {
            let (url, server) = fixture(vec![format!(
                "HTTP/1.1 {header}\r\nConnection: close\r\n\r\n{data}"
            )])
            .await?;
            let result = execute(
                &mut client,
                true,
                Some(&file),
                Request::Probe { url },
                &mut Progress::default(),
            )
            .await;
            if success {
                assert!(matches!(result, Ok(Response::Tiny{hex}) if hex==hex::encode(&data)));
            } else {
                assert!(matches!(result, Err(Response::Error { .. })));
            }
            let requests = server.await??;
            assert_eq!(requests.len(), 1);
            assert!(requests[0].contains("range: bytes=0-16383"));
            assert!(!requests[0].contains("if-range"));
            let mut bytes = [0; 4];
            file.read_exact_at(&mut bytes, 0)?;
            assert_eq!(&bytes, b"keep");
            assert_eq!(file.metadata()?.len(), 4);
        }
        Ok(())
    }

    #[tokio::test]
    async fn unknown_length_range_is_tentative_until_verified_done() -> Result<()> {
        let file = tempfile::tempfile()?;
        file.write_all_at(b"....", 0)?;
        let (url,server) = fixture(vec!["HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 1-2/4\r\nETag: \"v1\"\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nbc\r\n0\r\n\r\n".into()]).await?;
        let mut progress = Progress::default();
        let result = execute(
            &mut client(true)?,
            true,
            Some(&file),
            read_middle(url),
            &mut progress,
        )
        .await;
        assert!(matches!(result, Ok(Response::Done { bytes: 2 })));
        assert!(!progress.bounded);
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn recovery_replaces_one_connection_and_reuses_its_successor() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/object", listener.local_addr()?);
        let file = tempfile::tempfile()?;
        file.write_all_at(b"....", 0)?;
        let mut http = client(true)?;
        let origin = async {
            // Keep both sockets open on the server. It never sends Connection:
            // close and only accepts two successive requests on each socket.
            let mut sockets = Vec::new();
            for _ in 0..2 {
                let (socket, _) = listener.accept().await?;
                let mut stream = BufReader::new(socket);
                for _ in 0..2 {
                    let mut request = String::new();
                    while !request.ends_with("\r\n\r\n") {
                        ensure!(
                            stream.read_line(&mut request).await? > 0,
                            "expected keep-alive"
                        );
                    }
                    let request = request.to_ascii_lowercase();
                    assert!(request.contains("range: bytes=1-2"));
                    assert!(request.contains("if-range: \"v1\""));
                    stream.get_mut().write_all(
                        b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 1-2/4\r\nETag: \"v1\"\r\nContent-Length: 2\r\n\r\nbc"
                    ).await?;
                }
                sockets.push(stream);
            }
            assert_ne!(
                sockets[0].get_ref().peer_addr()?,
                sockets[1].get_ref().peer_addr()?
            );
            Ok::<_, anyhow::Error>(())
        };
        let transfer = async {
            for reset in [false, false, true, false] {
                // The missing field exercises the v0.2 wire default.
                let mut raw = serde_json::json!({"Range":{
                    "url":url,"start":1,"end":2,"size":4,"validator":"\"v1\""
                }});
                if reset {
                    raw["Range"]["fresh_client"] = true.into();
                }
                let request = serde_json::from_value(raw)?;
                let result = execute(
                    &mut http,
                    true,
                    Some(&file),
                    request,
                    &mut Progress::default(),
                )
                .await;
                ensure!(
                    matches!(result, Ok(Response::Done { bytes: 2 })),
                    "range failed"
                );
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::time::timeout(Duration::from_secs(4), async {
            tokio::try_join!(origin, transfer)
        })
        .await??;
        let mut data = [0; 4];
        file.read_exact_at(&mut data, 0)?;
        assert_eq!(&data, b".bc.");
        Ok(())
    }

    #[tokio::test]
    async fn partial_sample_is_sent_once_even_when_body_stalls() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/object", listener.local_addr()?);
        let file = tempfile::tempfile()?;
        file.write_all_at(b"....", 0)?;
        let mut http = client(true)?;
        let (tx, mut samples) = mpsc::channel(4);
        let mut progress = Progress {
            tx: Some(tx),
            ..Default::default()
        };
        let origin = async {
            let mut stream = BufReader::new(listener.accept().await?.0);
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                ensure!(stream.read_line(&mut request).await? > 0, "missing range");
            }
            stream.get_mut().write_all(
                b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 1-2/4\r\nETag: \"v1\"\r\nContent-Length: 2\r\n\r\nb"
            ).await?;
            assert_eq!(samples.recv().await, Some((0, true)));
            assert_eq!(samples.recv().await, Some((1, true)));
            // No further bytes during the second reporting window.
            assert!(
                tokio::time::timeout(Duration::from_millis(320), samples.recv())
                    .await
                    .is_err()
            );
            stream.get_mut().write_all(b"c").await?;
            Ok::<_, anyhow::Error>(())
        };
        let transfer = async {
            let result = execute(
                &mut http,
                true,
                Some(&file),
                read_middle(url),
                &mut progress,
            )
            .await;
            ensure!(
                matches!(result, Ok(Response::Done { bytes: 2 })),
                "range failed"
            );
            Ok::<_, anyhow::Error>(())
        };
        tokio::time::timeout(Duration::from_secs(4), async {
            tokio::try_join!(origin, transfer)
        })
        .await??;
        Ok(())
    }
}
