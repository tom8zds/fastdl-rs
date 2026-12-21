# FastDL Rust

FastDL Rust is a native Linux downloader for aggregating multiple approved source IPs into one transfer. It opens independent HTTP range workers, binds each worker to a different source address, and writes all verified ranges into one destination file.

The main goal is to break through a per-source-address speed cap. If a gateway, access device, or upstream service limits each source IP separately, the aggregate rate can approach the sum of the usable limits from the selected addresses.

Use this only with IP addresses and network equipment that you own or are authorized to operate. It cannot defeat a true link-wide cap, a remote server total cap, authentication, protocol restrictions, or physical bandwidth limits.

## Highlights

- Multi-IP aggregate downloads with one final output file
- Native macvlan interfaces managed directly by Rust
- Source-policy routing for every worker address
- No Docker runtime in the download path
- Persistent worker pool that stays warm between tasks
- Adaptive HTTP ranges that grow on healthy lanes and yield safely on stalls
- Peer-aware recovery using useful bytes delivered over time
- Disjoint range ownership with verified checkpoints
- Resume support after restart or interruption
- Multiple simultaneous tasks with a configurable fairness limit
- Web console with a single full-file progress bar
- Recent speed and run-average speed indicators
- Pause, resume, cancel, retry, delete, and discard-partial controls
- Custom download directory and output filename
- aria2-compatible HTTP JSON-RPC subset
- CLI task submission and token display
- Loopback-only WebUI by default
- Private staging files and atomic publication of completed files

## How aggregation works

A download is divided into byte ranges. Each range is leased to one worker so workers do not duplicate useful work.

1. The pool reads the approved IPv4 addresses from the local configuration.
2. Rust creates one temporary macvlan link for each selected address.
3. Each link receives its own source-policy rule and route table.
4. The scheduler assigns disjoint ranges to warm workers.
5. Every worker opens its HTTP request with its assigned source address.
6. Healthy workers extend their current range without reconnecting.
7. Stalled or declining workers yield at a safe boundary.
8. New work starts in the middle of the largest verified hole.
9. Verified blocks are checkpointed and finalized into one output file.

The displayed speed is based on useful bytes committed to the file. Reserved space, retries, and discarded bytes do not inflate the rate.

~~~mermaid
flowchart TD
    A[URL and destination] --> B[Range scheduler]
    B --> C[Persistent native worker pool]
    C --> D[Worker lanes with separate source IPs]
    D --> E[One verified output file]
~~~

## Architecture

The daemon owns one worker pool and one queue.

- The scheduler decides which task receives each worker.
- The range planner keeps ownership disjoint and chooses new work from empty regions.
- The worker pool reuses processes and HTTP clients across tasks.
- The native network manager creates and removes temporary macvlan links.
- The WebUI and RPC layer use the same queue and task state.
- The CLI submits work through the local daemon instead of creating a second pool.

Up to 16 worker addresses can be selected. Several downloads can run together. A task without a worker is kept in the queue and receives capacity when a worker becomes available.

## Requirements

- Linux with IPv4 routing support
- Rust 1.100 or newer for source builds
- NetworkManager and the ip command for native macvlan provisioning
- Permission to create temporary macvlan links and source-policy rules
- A configured pool of approved IPv4 addresses
- An HTTP or HTTPS server that supports range requests for best results

The selected addresses must be routable through the configured gateway. The switch, access point, and gateway must allow the additional source addresses.

## Build

Run from the repository root.

~~~sh
cargo build --release --locked --offline -j4 --bins
./target/release/fastdl-rs --version
~~~

The release package can be created without installing a service.

~~~sh
scripts/package-preview.sh
~~~

## Network configuration

Deployment-specific values belong in a private environment file. Do not commit that file.

~~~sh
mkdir -p ~/.config/fastdl-rs
umask 077
cat > ~/.config/fastdl-rs/preview.env <<'EOF'
FASTDL_RS_MACVLAN_PARENT=eth0
FASTDL_RS_MACVLAN_GATEWAY=192.0.2.1
FASTDL_RS_MACVLAN_PREFIX=24
EOF
chmod 600 ~/.config/fastdl-rs/preview.env
~~~

The example uses documentation-only addresses. Replace them with the parent interface, gateway, and prefix from your authorized network.

The worker pool is read from the existing local JSON configuration.

~~~json
{
  "ip": "198.51.100.200",
  "ips": [
    "198.51.100.200",
    "198.51.100.201",
    "198.51.100.202",
    "198.51.100.203"
  ]
}
~~~

The addresses in this example are from a documentation network. Use the actual addresses allocated to your downloader.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| FASTDL_RS_CONFIG | ~/.config/fastdl/config.json | JSON file containing ip or ips |
| FASTDL_RS_IPS | Configured pool | Comma-separated subset for this daemon |
| FASTDL_RS_MACVLAN_PARENT | eth0 | Parent interface for temporary macvlan links |
| FASTDL_RS_MACVLAN_GATEWAY | 192.0.2.1 | Gateway used by worker route tables |
| FASTDL_RS_MACVLAN_PREFIX | 24 | IPv4 prefix shared by workers and gateway |
| FASTDL_RS_STATE | ~/.local/share/fastdl-rs | Private queue and checkpoint state |
| FASTDL_RS_TOKEN_FILE | ~/.local/share/fastdl-web/access-token | WebUI and RPC token file |
| FASTDL_RS_LOCAL_WORKERS | Unset | Loopback-only test fixture mode |
| FASTDL_RS_SOURCE_IP | Unset | Source address passed to a worker process |
| FASTDL_RS_SOURCE_IFACE | Unset | Source interface passed to a worker process |

The parent, gateway, prefix, and worker addresses are validated together. Workers must be usable unicast addresses in the configured subnet. The main routing table is checked before and after native provisioning.

## Install the user service

The package script creates a private archive under target.

~~~sh
mkdir -p ~/.local/lib ~/.local/bin ~/.config/systemd/user
tar --keep-old-files -xzf target/fastdl-rs-preview.tar.gz -C ~/.local/lib
(cd ~/.local/lib/fastdl-rs && sha256sum -c SHA256SUMS)
ln -s ../lib/fastdl-rs/fastdl-rs ~/.local/bin/fastdl-rs
cp --no-clobber ~/.local/lib/fastdl-rs/fastdl-web-rs.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user start fastdl-web-rs.service
~~~

The service listens on 127.0.0.1:8788. It does not enable automatic startup. Add the service to the user target only when that behavior is wanted.

## Access the console

Open http://127.0.0.1:8788 on the downloader machine.

For remote access, forward the loopback port over SSH.

~~~sh
ssh -N -L 127.0.0.1:8788:127.0.0.1:8788 user@host
~~~

Display the current access token from a private terminal.

~~~sh
fastdl-rs token
~~~

The token is read from FASTDL_RS_TOKEN_FILE. Keep it out of shell history, logs, screenshots, and shared terminals.

## Submit downloads

Submit a URL to the shared queue.

~~~sh
fastdl-rs add "$FILE_URL"
fastdl-rs add "$FILE_URL" --dir "$HOME/Downloads" --out archive.bin
printf '%s\n' "$FILE_URL" | fastdl-rs add --stdin-url --dir "$HOME/Downloads" --out archive.bin
~~~

The task ID is printed after the daemon accepts the request. Monitor the task in the WebUI or through JSON-RPC.

A standalone foreground transfer is also available when the shared pool is stopped.

~~~sh
fastdl-rs get "$FILE_URL" "$HOME/Downloads/archive.bin"
~~~

## Web console

The console provides the controls needed for long downloads.

- Add a URL and choose a directory and filename
- Choose the active worker addresses while the pool is idle
- Change the maximum number of concurrent tasks
- Keep the pool warm between downloads
- Pause and resume a task
- Cancel a running attempt
- Retry a failed or canceled task
- Delete a task from the queue and history
- Optionally discard its private partial staging data
- Inspect the selected source lanes and request counts
- View one progress bar from byte zero to the final byte
- View recent speed and run-average speed
- Change the default download directory

A completed range can appear anywhere on the bar because workers finish out of order. The percentage counts verified useful bytes across all completed regions.

## Scheduling and speed control

The pool is designed to avoid speed spikes caused by constantly replacing workers.

- A worker keeps a healthy HTTP response open while its range grows.
- A faster lane receives a larger future range after sustained evidence.
- A short burst does not immediately trigger reassignment.
- A stalled lane yields only at a safe request boundary.
- A new task receives capacity before an existing task can reclaim all spare workers.
- Fairness rotation prevents one task from holding every worker indefinitely.
- The scheduler accounts for setup time, useful bytes, retries, and remaining work.
- Checkpoints are written during the transfer and survive daemon restart.

For the highest aggregate rate, use enough approved source addresses, select a concurrency limit that leaves the pool busy, and keep request ranges large enough for the server and network path. More workers do not help when the gateway or remote server applies an aggregate cap.

## JSON-RPC

The HTTP RPC endpoint is:

~~~text
http://127.0.0.1:8788/jsonrpc
~~~

The implementation accepts an aria2-compatible subset for queue operations.

Supported operations include:

- aria2.addUri
- aria2.tellStatus
- aria2.tellActive
- aria2.tellWaiting
- aria2.tellStopped
- aria2.pause
- aria2.unpause
- aria2.remove
- aria2.changePosition
- aria2.getGlobalOption
- aria2.changeGlobalOption
- system.listMethods
- system.multicall

RPC requests must authenticate with the token. The WebUI cookie does not authorize raw RPC calls. WebSocket RPC, BitTorrent, Metalink, mirrors, and arbitrary aria2 options are outside the supported subset.

## Benchmarking

A live benchmark should use a fixed object that you are allowed to download.

~~~sh
FASTDL_RS_BENCHMARK_URL="$TEST_OBJECT_URL" \
  fastdl-rs benchmark --seconds 30
~~~

Compare three measurements.

1. One worker address by itself
2. A small selected pool
3. The full selected pool

Record useful bytes per second, request count, pool startup time, and the server response status. A 403 response or a server without range support is not a valid throughput result.

A useful aggregate result requires all of the following.

- Each source address can reach the server
- The server accepts multiple range requests
- The gateway applies a per-source limit rather than a link-wide limit
- The selected addresses are not all mapped to the same upstream quota
- The destination storage can sustain the combined write rate

## Security and cleanup

- The WebUI binds to loopback by default.
- The token file and queue state should use mode 600 or 700.
- Worker children receive only their selected source binding and private control socket.
- The daemon uses no-new-privileges for worker processes.
- Temporary macvlan links, route tables, and source rules are removed when the pool stops.
- The main routing table is checked for unexpected changes.
- Partial files remain private until the task is finalized.
- Use only addresses and routing resources you are authorized to use.

Stop the service with:

~~~sh
systemctl --user stop fastdl-web-rs.service
~~~

## Troubleshooting

### The pool is not ready

Check the service log and verify the parent interface, gateway, prefix, and configured addresses.

~~~sh
systemctl --user status fastdl-web-rs.service
journalctl --user -u fastdl-web-rs.service -n 100 --no-pager
fastdl-rs status
~~~

### The aggregate speed does not increase

Measure one address first. Then verify that the server accepts multiple ranges and that the gateway is not enforcing one device-wide quota. Inspect storage utilization and CPU usage before adding more workers.

### The server returns 403

The server may require authentication, a browser session, a signed URL, or a specific request header. FastDL Rust does not bypass server authorization. Use a valid URL and confirm it works with a single ordinary request.

### The pool takes time to start

Native macvlan provisioning creates a link, a route table, and a source rule for each selected address. Startup time grows with the pool size. Keep the pool enabled to reuse ready workers between tasks.

## Development checks

~~~sh
cargo fmt --all -- --check
cargo check --locked --offline -j4 --all-targets
cargo test --locked --offline -j4 --all-targets
cargo clippy --locked --offline -j4 --all-targets -- -D warnings
~~~

The Python integration tests use loopback fixtures and temporary files. They do not require production IP addresses.

## Release

The current release is 0.8.0. It uses one native Rust backend for the WebUI, CLI, RPC, scheduler, range engine, and worker pool.
