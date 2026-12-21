"""Alternate existing and adaptive Rust binaries against the same local workloads.

Use the old CLI from before the upgrade, e.g. target/baseline-0.1, and a release
build as target/release/fastdl-rs. The transport is confined to numeric loopback.
This measures scheduling under artificial bandwidth/latency constraints only.
Use --large-smoke for one unthrottled, 16-worker local transfer to target/.

Seconds run from process start to exit, excluding fixture construction and hashing.
tail_ms counts from the origin sending 95% of the final distinct payload bytes
to process exit. idle_worker_s estimates unused worker capacity from overlapping
origin request lifetimes between the first data request and CLI exit. extra_B
counts payload bytes sent twice after errors/interrupts, excluding probe traffic.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time

sys.dont_write_bytecode = True
from fixture_http import BENCH_SIZE, Fixture, Handler, MIB, payload

ROOT = Path(__file__).resolve().parents[1]
WORKERS = 4
CASES = ("equal", "slow", "latency", "interrupted")
BURST = MIB // 16


class TimedHandler(Handler):
    wbufsize = 0
    disable_nagle_algorithm = True

    def do_GET(self):
        origin = self.server
        port = self.client_address[1]
        data = bool(self.headers.get("If-Range"))
        started = time.monotonic()
        with origin.cv:
            lane = origin.clients.setdefault(port, len(origin.clients) % WORKERS)
            index = origin.sequence[lane]
            origin.sequence[lane] += 1
        # The connection that carried the probe is slow in the straggler case.
        # Other cases differ only in RTT sequence or a single interrupted range.
        self.rate = (1 if lane == 0 and origin.case == "slow" else 16) * MIB
        delay_ms = (20, 140, 50, 90)[(lane + index) % WORKERS] if origin.case == "latency" else 12
        try:
            time.sleep(delay_ms / 1000)
            super().do_GET()
        finally:
            if data:
                with origin.cv:
                    origin.busy.append((started, time.monotonic()))
                    origin.cv.notify_all()

    def write_payload(self, start, stop, chunk):
        if not chunk:
            return super().write_payload(start, stop, chunk)
        view = memoryview(self.server.data)
        epoch = time.monotonic()
        for i in range(start, stop, BURST):
            end = min(i + BURST, stop)
            deadline = epoch + (end - start) / self.rate
            if self.server.done.wait(max(0, deadline - time.monotonic())):
                return
            self.wfile.write(view[i:end])
            with self.server.cv:
                self.server.sent.append((time.monotonic(), i, end))


class Origin(Fixture):
    def __init__(self, case):
        super().__init__(size=BENCH_SIZE, handler=TimedHandler)
        self.case = case
        self.mode = "partial" if case == "interrupted" else "ranges"
        self.sequence = [0] * WORKERS
        self.clients = {}
        self.sent = []
        self.busy = []
        self.done = threading.Event()


def metrics(origin, end):
    # Walk emissions backwards so only the last copy of retried bytes counts.
    # Overlapping and adjacent intervals in covered are always merged.
    covered = []
    final_bytes = 0
    threshold = None
    for stamp, start, stop in sorted(origin.sent, reverse=True):
        keep = []
        for left, right in covered:
            if right < start or left > stop:
                keep.append((left, right))
            else:
                start, stop = min(start, left), max(stop, right)
                final_bytes -= right - left
        keep.append((start, stop))
        covered = keep
        final_bytes += stop - start
        if threshold is None and final_bytes * 20 >= origin.size:
            threshold = stamp
    if covered != [(0, origin.size)] or threshold is None:
        raise RuntimeError("Timed requests do not cover the full payload")
    elapsed = end - min(a for a, _ in origin.busy)
    busy = sum(max(0, min(end, b) - a) for a, b in origin.busy)
    return dict(tail_ms=round(max(0, end - threshold) * 1000, 1),
                idle_worker_s=round(max(0, WORKERS * elapsed - busy), 4),
                requests=len(origin.requests),
                extra_B=sum(b - a for _, a, b in origin.sent) - origin.size)


def trial(binary, case):
    with tempfile.TemporaryDirectory(prefix="fastdl-adaptive-") as folder, Origin(case) as origin:
        thread = threading.Thread(target=origin.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        path = Path(folder) / "output"
        # No credentials, existing settings or proxy environment.
        env = {"HOME": folder, "FASTDL_RS_LOCAL_WORKERS": str(WORKERS), "PATH": ""}
        start = time.monotonic()
        proc = subprocess.Popen([binary, "get", origin.url, path, "--json"], env=env,
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, start_new_session=True)
        try:
            out, err = proc.communicate(timeout=25)
            end = time.monotonic()
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=3)
            origin.done.set()
            origin.shutdown()
            thread.join(timeout=2)
        if proc.returncode:
            raise RuntimeError(f"{binary.name} failed with {proc.returncode}: {err[-400:]!r}")
        with origin.cv:
            if not origin.cv.wait_for(lambda: len(origin.busy) == len(origin.chunks()), timeout=2):
                raise RuntimeError("Active requests did not drain")
        if case == "interrupted" and not origin.partial:
            raise RuntimeError("Transfer did not exercise the planned failure")
        final = json.loads(out.splitlines()[-1])
        with path.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
        if digest != origin.digest or final["new_bytes"] != origin.size or final["reused_bytes"] != 0:
            raise RuntimeError("Invalid hash or progress total. Discard timings.")
        timing = {k: final[k] for k in ("finalize_ms", "checkpoint_ms", "cleanup_ms", "publish_ms")
                  if k in final}
        return {"seconds": round(end - start, 4), **metrics(origin, end), **timing}, digest


class StreamingHandler(Handler):
    def write_payload(self, start, stop, chunk):
        for block in self.server.blocks(start, stop):
            self.wfile.write(block)


class StreamingOrigin(Fixture):
    """Generate arbitrary offsets of the same fixture with ~1 MiB of source RAM."""

    def change_version(self, version):
        period = payload(65521, version)
        self.period = len(period)
        self.window = memoryview(period * 18)
        self.tag = f'"v{version}"'
        ref = hashlib.sha256()
        for block in self.blocks(0, self.size):
            ref.update(block)
        self.digest = ref.hexdigest()

    def blocks(self, start, stop):
        for i in range(start, stop, MIB):
            offset = i % self.period
            yield self.window[offset:offset + min(stop - i, MIB)]


def large_smoke(binary):
    # Exercise the old 500 MiB transition. The data file lives on the same
    # volume as the release binary for a realistic checkpoint + rename check.
    workers = 16
    with tempfile.TemporaryDirectory(dir=ROOT / "target") as folder, \
            StreamingOrigin(size=512 * MIB + 137, handler=StreamingHandler) as source:
        thread = threading.Thread(target=source.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        path = Path(folder) / "output"
        env = {"HOME": folder, "FASTDL_RS_LOCAL_WORKERS": str(workers), "PATH": ""}
        started = time.monotonic()
        proc = subprocess.Popen([binary, "get", source.url, path, "--json"], env=env,
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, start_new_session=True)
        try:
            with source.cv:
                if not source.cv.wait_for(lambda: source.requests, timeout=8):
                    raise RuntimeError("No probe received")
            (stage,) = Path(folder).glob(".fastdl-rs-*/data.part")
            with stage.open("rb") as partial:
                out, err = proc.communicate(timeout=45)
                seconds = time.monotonic() - started
                if proc.returncode:
                    raise RuntimeError(f"Large download failed: {err[-400:]!r}")
                if not os.path.samestat(os.fstat(partial.fileno()), path.stat()) or stage.exists():
                    raise RuntimeError("Expected direct publication of the partial file")
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=3)
            source.shutdown()
            thread.join(timeout=2)
        final = json.loads(out.splitlines()[-1])
        with path.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
        if digest != source.digest or final["new_bytes"] != source.size:
            raise RuntimeError("Large transfer failed integrity or byte-count check")
        data = source.chunks()
        timing = {k: final[k] for k in ("finalize_ms", "checkpoint_ms", "cleanup_ms", "publish_ms")}
        print(json.dumps(dict(seconds=round(seconds, 4), bytes=source.size, workers=workers,
                              connections=len({port for _, port, _ in data}), ranges=len(data),
                              pieces=final["chunks"]["count"], piece_bytes=final["chunks"]["chunk_bytes"],
                              same_inode=True, sha256=digest, **timing)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=ROOT / "target/baseline-0.1")
    parser.add_argument("--candidate", type=Path, default=ROOT / "target/release/fastdl-rs")
    parser.add_argument("--pairs", type=int, default=3)
    parser.add_argument("--case", choices=CASES, action="append")
    parser.add_argument("--large-smoke", action="store_true", help="One 512 MiB local publication check")
    args = parser.parse_args()
    if args.large_smoke:
        return large_smoke(args.candidate.resolve())
    if args.pairs < 1:
        parser.error("Choose at least one pair")
    binaries = {"old": args.baseline.resolve(), "new": args.candidate.resolve()}
    if any(not p.is_file() for p in binaries.values()) or binaries["old"].samefile(binaries["new"]):
        parser.error("Provide two separate Rust CLI binaries")
    for name, path in binaries.items():
        version = subprocess.check_output([path, "--version"], text=True).strip()
        with path.open("rb") as file:
            binary_hash = hashlib.file_digest(file, "sha256").hexdigest()
        print(json.dumps({"engine": name, "version": version, "binary_sha256": binary_hash}), flush=True)
    expected = None
    for case in args.case or CASES:
        results = {k: [] for k in binaries}
        for pair in range(args.pairs):
            order = list(binaries) if pair % 2 == 0 else list(reversed(binaries))
            for engine in order:
                row, digest = trial(binaries[engine], case)
                if expected is not None and digest != expected:
                    raise RuntimeError("Mismatched file digest")
                expected = digest
                results[engine].append(row)
                print(json.dumps(dict(case=case, pair=pair + 1, engine=engine, **row)), flush=True)
        median = {name: {k: statistics.median(r[k] for r in rows) for k in rows[0]}
                  for name, rows in results.items()}
        print(json.dumps(dict(case=case, median=median,
                              speedup=round(median["old"]["seconds"] / median["new"]["seconds"], 3),
                              bytes=BENCH_SIZE, workers=WORKERS, sha256=expected)), flush=True)


if __name__ == "__main__":
    main()
