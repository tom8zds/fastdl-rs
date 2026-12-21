#!/usr/bin/env bash
# Build, exercise the native worker entry point, and stage a private preview.
# No user directory or service is installed or changed.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"
cargo build --locked --offline --release -j4 --bins

tmp=$(mktemp -d "$CARGO_TARGET_DIR/preview.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
bin="$CARGO_TARGET_DIR/release"
touch "$tmp/smoke.part"
# Invalid input validates the native worker wire loop without contacting a host.
response=$(printf '{}\n' | "$bin/fastdl-rs" worker "$tmp/smoke.part")
grep -q '"Error":' <<<"$response"
"$bin/fastdl-web-rs" --help >/dev/null

install -d -m 700 "$tmp/fastdl-rs"
install -m 700 "$bin/fastdl-rs" "$bin/fastdl-web-rs" "$tmp/fastdl-rs/"
install -m 600 packaging/fastdl-web-rs.service README.md "$tmp/fastdl-rs/"
(cd "$tmp/fastdl-rs" && sha256sum fastdl-rs fastdl-web-rs fastdl-web-rs.service README.md > SHA256SUMS)
tar -C "$tmp" -czf "$tmp/fastdl-rs-preview.tar.gz" fastdl-rs
mv "$tmp/fastdl-rs-preview.tar.gz" "$CARGO_TARGET_DIR/"
printf 'Packaged %s/fastdl-rs-preview.tar.gz\n' "$CARGO_TARGET_DIR"
