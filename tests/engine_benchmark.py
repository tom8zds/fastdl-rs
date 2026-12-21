"""Benchmark the native Rust engine against a deterministic local HTTP fixture.

    python3 tests/engine_benchmark.py
    python3 tests/engine_benchmark.py --cancel-smoke
    python3 tests/engine_benchmark.py --finalize-smoke

All requests use a child Python server bound to 127.0.0.1. The Rust engine
runs its native worker processes in numeric loopback mode. No LAN address or
external service is used, and timings cover local HTTP, worker reuse, and
publication.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True
from fixture_http import BENCH_SIZE, MIB

HERE = Path(__file__).resolve().parent
BIN = Path(os.environ.get("FASTDL_RS_BIN", HERE.parent / "target/release/fastdl-rs")).resolve()
JOBS = Path.home() / ".local/share/fastdl-web/jobs.json"
LIMIT = 128 * MIB


def native_workers(root_pid):
    """Return worker descendants of one transfer process."""
    try:
        text = subprocess.check_output(
            ["ps", "-eo", "pid=,ppid=,args="], text=True, timeout=3
        )
    except (OSError, subprocess.SubprocessError):
        return set()
    rows = []
    for line in text.splitlines():
        fields = line.strip().split(None, 2)
        if len(fields) != 3:
            continue
        try:
            rows.append((int(fields[0]), int(fields[1]), fields[2]))
        except ValueError:
            continue
    descendants = {root_pid}
    changed = True
    while changed:
        changed = False
        for pid, parent, _ in rows:
            if parent in descendants and pid not in descendants:
                descendants.add(pid)
                changed = True
    return {
        pid for pid, parent, args in rows
        if parent in descendants and re.search(r"\b(?:worker|pool-worker)\b", args)
    }


def idle():
    for queue in (JOBS, Path.home() / ".local/share/fastdl-rs/queue.json"):
        if queue.exists():
            data = json.loads(queue.read_text())
            jobs = data if isinstance(data, list) else data.get("jobs", [])
            if any(job.get("state") in ("running", "queued", "cancelling", "pausing")
                   for job in jobs):
                raise RuntimeError("Existing FastDL web queue is busy")


@contextmanager
def origin():
    env = os.environ.copy()
    env["PYTHONPATH"] = str(HERE)
    proc = subprocess.Popen(
        [sys.executable, "-B", str(HERE / "fixture_http.py")],
        cwd=HERE,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline()
        url, size, digest = line.split()
        if int(size) != BENCH_SIZE or not url.startswith("http://127.0.0.1:"):
            raise RuntimeError("Unexpected local fixture")
        yield proc, url, digest
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()


def run_one(trial, root, env, url, expected):
    idle()
    output = root / f"rust-{trial}.bin"
    args = [str(BIN), "get", url, output, "--json"]
    start = time.monotonic()
    proc = subprocess.Popen(
        args,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        proc.wait(timeout=80)
        seconds = time.monotonic() - start
        if proc.returncode:
            log = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"rust exited {proc.returncode}: {log[-1400:]}")
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
    n = output.stat().st_size
    if n != BENCH_SIZE or n > LIMIT:
        raise RuntimeError(f"Unexpected length {n}")
    with output.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    if expected and expected != digest:
        raise ValueError("Output digest changed between native runs")
    print(json.dumps({
        "trial": trial,
        "engine": "rust",
        "seconds": round(seconds, 4),
        "workers": int(env["FASTDL_RS_LOCAL_WORKERS"]),
        "size": n,
        "sha256": digest,
        "mbps": round(n * 8 / seconds / 1e6, 2),
    }), flush=True)
    return seconds, digest


def cancel_smoke(root, env, url, workers):
    idle()
    path = root / "cancel.bin"
    progress = root / "progress"
    with progress.open("w") as output:
        proc = subprocess.Popen(
            [str(BIN), "get", url + "?hold=1", path, "--json"],
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if len(native_workers(proc.pid)) >= workers:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError("Did not observe active native workers")
            started = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            status = proc.wait(timeout=8)
            seconds = time.monotonic() - started
            if status != 143 or path.exists() or native_workers(proc.pid):
                raise RuntimeError(f"Cancellation check failed, exit {status}")
            print(json.dumps({
                "active_before": workers,
                "active_after": 0,
                "status": status,
                "cancel_seconds": round(seconds, 4),
            }), flush=True)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--finalize-smoke", action="store_true",
                      help="Time one isolated Rust publication")
    mode.add_argument("--cancel-smoke", action="store_true",
                      help="Stop a multi-worker local fixture job")
    options = ap.parse_args()
    if not BIN.is_file():
        raise RuntimeError(f"Rust binary not found: {BIN}")
    workers = int(os.environ.get("FASTDL_BENCH_WORKERS", "4"))
    if not 1 <= workers <= 16:
        raise RuntimeError("FASTDL_BENCH_WORKERS must be between 1 and 16")
    idle()
    with tempfile.TemporaryDirectory(prefix="fastdl-ab-", dir=HERE.parent / "target") as d:
        root = Path(d)
        home = root / "home"
        home.mkdir()
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
               "NO_PROXY": "*", "no_proxy": "*"}
        env.update(
            HOME=str(home),
            FASTDL_RS_LOCAL_WORKERS=str(workers),
            PYTHONPATH=str(HERE),
        )
        with origin() as (_, url, expected):
            if options.cancel_smoke:
                return cancel_smoke(root, env, url, workers)
            if options.finalize_smoke:
                _, digest = run_one(1, root, env, url, expected)
                if digest != expected:
                    raise ValueError("Rust publication failed digest verification")
                return
            timings = []
            for trial in range(1, 4):
                seconds, digest = run_one(trial, root, env, url, expected)
                if expected != digest:
                    raise ValueError("Rust publication failed digest verification")
                timings.append(seconds)
    print(json.dumps({
        "median_seconds": statistics.median(timings),
        "workers": workers,
        "trials": len(timings),
    }), flush=True)
    idle()


if __name__ == "__main__":
    main()
