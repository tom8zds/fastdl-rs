# FastDL Rust 0.8 preview

FastDL Rust is a Linux download manager for an existing FastDL installation. The web daemon keeps one native Rust worker pool alive and shares a queue, authentication token and concurrency limit with the WebUI, `fastdl-rs add` and the authenticated aria2 HTTP JSON-RPC API. The standalone `fastdl-rs get` command runs one transfer in the foreground.

The preview listens on loopback at [127.0.0.1:8788](http://127.0.0.1:8788). From another computer, forward the port over SSH with `ssh -N -L 127.0.0.1:8788:127.0.0.1:8788 user@host`, substituting your SSH login. The original FastDL service on port 8787 keeps its own executable, settings, queue and downloads. Building or packaging this project does not restart or replace that service.

## Build and start

Run these commands from the repository root. The local Cargo cache and Rust 1.100 toolchain are enough to build the two binaries. The web daemon embeds its static assets at build time.

```sh
cargo build --release --locked --offline -j4 --bins
./target/release/fastdl-rs status
./target/release/fastdl-web-rs --listen 127.0.0.1:8788
```

Sign in with the existing FastDL token. For a separate preview token, set `FASTDL_RS_TOKEN_FILE` to an absolute path containing a random token of at least 16 characters without spaces. Stop the foreground daemon with Ctrl+C. A single daemon owns its state directory. An interrupted active job returns to the paused state after restart. Check for queued jobs before starting it again.

| Setting | Default | Purpose |
| --- | --- | --- |
| `FASTDL_RS_CONFIG` | `~/.config/fastdl/config.json` | Read the existing worker addresses from `ips` or `ip`. |
| `FASTDL_RS_IPS` | Configured pool | Limit this run to a comma-separated subset of the existing allocation. |
| `FASTDL_RS_STATE` | `~/.local/share/fastdl-rs` | Private daemon directory with mode 0700. It contains `queue.json` and `daemon.lock`. |
| `FASTDL_RS_TOKEN_FILE` | `~/.local/share/fastdl-web/access-token` | Existing WebUI and RPC secret. Use a separate private file to isolate preview credentials. |
| `FASTDL_RS_LOCAL_WORKERS` | Unset | Test mode only. Run one or more loopback workers with numeric loopback URLs. |
| `FASTDL_RS_MACVLAN_PARENT` | `eth0` | Parent interface for temporary native macvlan links. Set this to the host interface used by your deployment. |
| `FASTDL_RS_MACVLAN_GATEWAY` | `192.0.2.1` | Documentation-network default. Set the gateway for the selected worker subnet. |
| `FASTDL_RS_MACVLAN_PREFIX` | `24` | IPv4 prefix length shared by the gateway and worker addresses. |

Each production worker is a sibling `fastdl-rs pool-worker` process. The daemon gives that process a private Unix socket, selects one configured IPv4 address, and keeps the worker warm between requests. It creates a temporary native macvlan link for each selected address, then exports `FASTDL_RS_SOURCE_IP` and `FASTDL_RS_SOURCE_IFACE` to that child. The links and policy routes are removed when the pool stops. A one-shot `fastdl-rs worker` process serves standalone transfers. `FASTDL_RS_LOCAL_WORKERS` is reserved for loopback fixtures and must not be used for production traffic. The native pool does not invoke a container runtime or require a worker image.

Use only worker addresses already allocated for this downloader. **Settings → Worker selection** chooses a subset while the pool is idle. The native manager accepts the configured IPv4 pool, verifies that all workers and the gateway share the configured subnet, and leaves the main routing table unchanged. Set the deployment-specific parent, gateway and prefix in the private `~/.config/fastdl-rs/preview.env` file. The account running the daemon must be allowed to use NetworkManager and the `ip` command for temporary links.

## Share workers across downloads

Open **Settings → Concurrent downloads** to choose how many tasks can run at once. The default is three or the number of selected workers, whichever is smaller. The allowed range is one through the number of selected workers. Changes are saved immediately and survive a restart.

- Raising the limit starts queued downloads in queue order as workers become available. Lowering it lets active transfers continue. The next download starts when the active count falls below the new limit.
- When downloads start together, the first one to finish probing the server starts with its share of workers. For the first 100 ms, the scheduler leaves room for other probes to finish. Unused workers can join the first download on the next scheduling pass.
- The scheduler gives priority to tasks without a worker. A new job may briefly show **Waiting for worker**. If the wait persists, a transfer with several workers can release a spare one early on a validated range. Confirmed blocks stay in place.
- When two busy downloads share three workers, one download gets an extra worker. FastDL normally keeps that split for at least eight seconds, then rotates the extra worker at a request boundary. A task without workers, a larger imbalance or unused capacity can trigger an earlier change.
- **Benchmark pool** waits its turn and runs alone with all selected workers. If only part of the pool is ready when a queued benchmark starts, the benchmark reports a failure so the next downloads can proceed.

**Keep workers ready** is on by default. The daemon starts workers at launch and reuses them between tasks, including after the queue empties. Settings shows how many workers are ready. When only some workers are ready, the daemon limits new downloads to available capacity while it restores the pool. If the entire pool is unavailable, the daemon keeps queued downloads and retries startup automatically.

Use `fastdl-rs add` to submit downloads from a terminal while the pool is running. The daemon holds the same exclusive worker lock as standalone transfers and the original FastDL service on port 8787. To give either one the lock, pause active transfers or wait for them to finish, switch off **Keep workers ready**, and wait for **Pool stopped**. Queued downloads stay in the web queue. Switch the pool back on after the other downloader releases the lock. Keep the default configuration path so all clients use the same lock.

## Show the access token

Run `fastdl-rs token` in a private terminal on the server. From a source build, use `./target/release/fastdl-rs token`. The command prints the existing WebUI and RPC token followed by one newline. You can pipe the output directly to a trusted clipboard tool. Keep it out of logs and shared terminals.

The CLI reads `~/.local/share/fastdl-web/access-token` by default. If the daemon uses a custom `FASTDL_RS_TOKEN_FILE`, set the same variable in your shell. The command only reads the file. It leaves the secret and sign-in requirements unchanged.

## Download and resume

### Submit a task to the shared pool

With the daemon running, choose one of these commands. Use the second form for signed URLs to keep them out of the command's argument list.

```sh
fastdl-rs add "$FILE_URL"
printf '%s\n' "$FILE_URL" | fastdl-rs add --stdin-url --dir "$HOME/Downloads" --out archive.bin
```

The CLI calls `aria2.addUri` on `127.0.0.1:8788` with the same token file as `fastdl-rs token`. Use `--port PORT` to select another local daemon port. On acceptance, the command prints a 16-character hexadecimal task ID and exits. Monitor the transfer in the WebUI or with `aria2.tellStatus`. If the pool is switched off, the task waits in the queue.

The optional `--dir` accepts an absolute path or a path starting with `~/`. Use `--out` for the filename. The daemon's initial default directory is `~/Downloads/fastdl-rs`. Change it from the WebUI. Existing files and symlink destinations are rejected.

The daemon saves the URL in its private queue so it can resume a transfer after a restart. This applies even with `--stdin-url`. Keep the state directory out of logs, shared folders and version control.

### Run a standalone transfer

The `get` command and the URL shorthand run in the foreground and never submit the URL to the web queue. Release the daemon's worker pool first and use an existing output directory.

```sh
./target/release/fastdl-rs get "$FILE_URL" "$HOME/Downloads/archive.bin"
./target/release/fastdl-rs "$FILE_URL"
printf '%s\n' "$FILE_URL" | ./target/release/fastdl-rs get --stdin-url --json --output-file "$HOME/Downloads/archive.bin"
```

Each line above is a separate example. Prefer stdin for signed URLs.

## Read the transfer bar

Each download has a single horizontal bar. Its left edge represents byte zero. Its right edge represents the end of the file. Workers can finish ranges out of order, so completed sections can appear anywhere along the bar. The percentage counts all received bytes across those sections. Hover, tap or focus the bar and use the arrow keys to inspect a position. Home and End jump to the first and last byte.

| State | Meaning |
| --- | --- |
| Complete | A block has finished or the whole file has been saved. |
| Received | These bytes have arrived within an unfinished block or stream. |
| In flight | A worker is fetching this range. |
| Pending | These bytes still need to be fetched. |
| Mixed | A group of blocks contains both completed and missing data. This keeps maps of very large files compact. |

When a server supplies no total size, the console shows transferred bytes without estimating a percentage. The console receives live progress updates over Server-Sent Events. Open **Settings** to review the default folder, worker pool and RPC endpoint.

### Compare transfer speeds

- **5s avg** shows the recent rate of useful bytes received, using the available time during startup. A stall brings this rate to zero after a full window. The header adds the recent rates of active downloads.
- **Run avg** shows new useful bytes divided by elapsed time since this download started or resumed. It includes time spent waiting for a worker and probing the server. Earlier progress and discarded bytes earn no extra credit.

Expand the worker count to see each worker's range and file offset. An **active range** can grow while the same HTTP response is still arriving. Hover over the size to see the exact byte positions, how many bytes the worker has reserved and how often it has extended its range. The request count includes retries and excludes the initial probe. Extending a range does not add a request.

The console displays megabits per second. The web API reports `speed` and `avg_speed` in bytes per second. In `worker_progress[].current`, `total` is the current active length, `reserved_bytes` is the maximum length this worker can write from `start`, and `extensions` counts increases in the active length during this request. A split can reduce the write limit. Reserved space earns no progress until bytes arrive.

### Pause, cancel or delete

- **Pause** stops the selected transfer and returns its workers to the pool. Other downloads continue. Choose **Resume** to continue. Progress can fall slightly when incomplete blocks are dropped. **Cancel** leaves the task in history and **Retry** queues another attempt.
- **Delete task** asks for confirmation. An active task stops before it disappears. Deleting a task keeps the completed file and, by default, any partial download. Add the same URL and destination again to reuse verified blocks.
- **Discard partial download** in the confirmation dialog permanently removes an unfinished task's private staging data. This requires a confirmed ownership record from version 0.2 or later. For a task last run in version 0.1, you can remove the queue entry and keep its files. Completed files stay on disk.

## Adaptive requests and checkpoints

The scheduler starts with a validated range and can extend it while the same response is healthy. A worker that delivers useful bytes quickly keeps its current request longer. A worker that stalls or loses its connection yields at a safe boundary. New requests start in the middle of the largest empty range, while confirmed bytes remain untouched. The pool can move a worker between tasks without restarting the daemon or losing its warm HTTP client.

Checkpoints are written during a transfer and atomically published with the completed file. A resumed task verifies the URL, validator, file size and partial-file identity before it reuses bytes. Version 0.8 retains the Rust 0.2–0.7 checkpoint format. The Python downloader uses separate queue and partial-file formats.

## JSON-RPC

Use HTTP POST with host `127.0.0.1`, port `8788`, path `/jsonrpc` and the token from the preview token file. Clients that set an RPC secret usually add the `token:` prefix themselves. Raw requests must put the prefixed secret first in each aria2 method's parameters. Browser session cookies do not authorize RPC calls.

`system.listMethods` reports the supported subset. `aria2.addUri` accepts one direct HTTP(S) URL, optional `dir`, `out` and `pause` options and an optional queue position. Status, file and URI queries, pause, unpause, removal, queue ordering, default directory changes, JSON-RPC batches and `system.multicall` use the same download queue. WebSocket RPC, BitTorrent, Metalink, mirrors and arbitrary aria2 options are outside the supported subset.

## Tests and measurement

The offline release gates are safe to run without changing the installed service or host network.

```sh
cargo fmt --all -- --check
cargo check --locked --offline -j4 --all-targets
cargo test --locked --offline -j4 --all-targets
cargo clippy --locked --offline -j4 --all-targets -- -D warnings
cargo build --release --locked --offline -j4 --bins
python3 tests/engine_test.py -v
python3 -B tests/rpc.py --bin-dir target/release
python3 -B tests/pool_test.py --bin-dir target/release
python3 -B tests/add_test.py --bin-dir target/release
python3 -B tests/worker_fd.py --binary target/release/fastdl-rs
python3 -B tests/worker_fd_pool.py --bin-dir target/release
python3 tests/engine_benchmark.py
python3 tests/engine_benchmark.py --cancel-smoke
python3 tests/engine_benchmark.py --finalize-smoke
```

Use Python 3.11 or newer. The CLI, RPC and WebUI tests use temporary output, private state and a local HTTP fixture. Browser checks require Node.js, Playwright and Chromium. Set `CHROMIUM_BIN` for a custom browser path. Set `FASTDL_TEST_SCREENSHOTS=1` to capture synthetic queue examples under `target/console-*.png`.

The pool test runs a temporary daemon with loopback workers and checks process reuse, late arrivals, queue ordering, live limit and request-size changes, speed during a stall, averages across resume, isolation of job controls, worker recovery and file integrity. With `--stress` it also checks 18 downloads on 16 workers, a six-task limit, FIFO starts and SHA-256 verification.

The worker descriptor test reuses one process across files. The pool descriptor check runs the real daemon with two native workers and verifies concurrent transfers, reuse after idle, file hashes and cleanup. Both tests use loopback fixtures and do not need configured production addresses.

To compare a saved Rust release, place both binaries in separate directories and pass the baseline path accepted by the benchmark script. The loopback benchmark verifies file hashes and reports elapsed time, useful throughput, request counts and rate variation. These controlled results describe the test workload. Actual servers and network conditions can produce different results.

The engine benchmark uses a deterministic loopback HTTP fixture and does not contact the network. Run the optional live benchmark only while both download queues and the configured pool are idle.

- `./target/release/fastdl-rs benchmark --seconds 10` requests a 25 MB test object per worker from Cloudflare. An HTTP 403 means the server refused the request and yields no valid speed measurement. Use a fixed HTTPS test object you control with `FASTDL_RS_BENCHMARK_URL="$TEST_OBJECT_URL" ./target/release/fastdl-rs benchmark --seconds 10`. Give the variable a literal URL without credentials.

## Optional user service

The packaging script builds both binaries, exercises the native worker wire loop and creates `target/fastdl-rs-preview.tar.gz`. It does not install or enable a service. Confirm that the destinations below are free before a first install. The commands start a user service for this session without enabling automatic startup.

```sh
scripts/package-preview.sh
mkdir -p "$HOME/.local/lib" "$HOME/.local/bin" "$HOME/.config/systemd/user"
tar --keep-old-files -xzf target/fastdl-rs-preview.tar.gz -C "$HOME/.local/lib"
(cd "$HOME/.local/lib/fastdl-rs" && sha256sum -c SHA256SUMS)
ln -s ../lib/fastdl-rs/fastdl-rs "$HOME/.local/bin/fastdl-rs"
cp --no-clobber "$HOME/.local/lib/fastdl-rs/fastdl-web-rs.service" "$HOME/.config/systemd/user/"
systemctl --user daemon-reload
systemctl --user start fastdl-web-rs.service
```

The installed CLI is `~/.local/bin/fastdl-rs`. For optional environment overrides, use `~/.config/fastdl-rs/preview.env`. Reference token files by path. Use `systemctl --user stop fastdl-web-rs.service` to end the preview. The original service on port 8787 requires no action.
