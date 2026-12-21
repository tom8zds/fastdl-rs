"""Verify the native daemon, warm workers, concurrent transfers, and reuse.

    python3 -B tests/worker_fd_pool.py --bin-dir target/release

The origin and every worker are ordinary local processes. The daemon is put in
numeric loopback fixture mode with FASTDL_RS_LOCAL_WORKERS, so the test never
claims a LAN address or contacts an external service.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time

from rpc import rest_client

ROOT = Path(__file__).resolve().parent.parent
HERE = Path(__file__).resolve().parent
WORKERS = 2

ORIGIN = r"""
from fixture_http import Fixture, Handler, MIB
import threading, json, time

class Paced(Handler):
    def write_payload(self, start, stop, chunk):
        if not chunk:
            return super().write_payload(start, stop, chunk)
        block = MIB // 16
        view = memoryview(self.server.data)
        for offset in range(start, stop, block):
            time.sleep(0.012)
            self.wfile.write(view[offset:min(stop, offset + block)])

sources = []
for version in [1, 2, 3]:
    origin = Fixture(size=18 * MIB + 137, handler=Paced)
    origin.change_version(version)
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    sources.append([origin.url, origin.digest, origin.size])
print(json.dumps(sources), flush=True)
threading.Event().wait()
"""


def native_workers(root_pid):
    """Return worker descendants of one daemon without trusting process names."""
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
        if parent in descendants
        and re.search(r"\b(?:worker|pool-worker)\b", args)
    }


def wait(check, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        state = check()
        if state:
            return state
        time.sleep(0.06)
    raise TimeoutError("native worker test did not reach " + check.__name__)


def exercise(binary, home, sources):
    token = "fdpool-" + "0" * 24
    (home / "token").write_text(token)
    (home / "token").chmod(0o600)
    (home / "config.json").write_text(json.dumps({
        "ip": "127.0.0.1",
        "ips": ["127.0.0.1", "127.0.0.2"],
    }))
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
           "NO_PROXY": "*", "no_proxy": "*"}
    env.update({
        "HOME": str(home),
        "FASTDL_RS_STATE": str(home / "state"),
        "FASTDL_RS_CONFIG": str(home / "config.json"),
        "FASTDL_RS_TOKEN_FILE": str(home / "token"),
        "FASTDL_RS_LOCAL_WORKERS": str(WORKERS),
        "PYTHONPATH": str(HERE),
    })
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        addr = "127.0.0.1:" + str(probe.getsockname()[1])
    api = rest_client("http://" + addr, token)

    def login():
        if daemon.poll() is not None:
            raise AssertionError("Daemon stopped")
        try:
            return api("login", {"token": token})
        except OSError:
            return False

    def snapshot():
        data = api("state?compact=1")
        for job in data["jobs"]:
            if job["state"] == "failed":
                raise AssertionError(job["error"])
        return data

    def complete():
        return all(job["state"] == "completed" for job in snapshot()["jobs"])

    def sharing():
        jobs = snapshot()["jobs"]
        if any(job["state"] == "completed" for job in jobs):
            raise AssertionError("Expected concurrent transfer before either task completed")
        if len(jobs) != 2 or not all(
            job["state"] == "running" and job.get("bytes", 0) > 0 for job in jobs
        ):
            return False
        busy = [
            {worker["ip"] for worker in job["worker_progress"] if worker.get("current")}
            for job in jobs
        ]
        return all(busy) and busy[0].isdisjoint(busy[1])

    def enqueue(n):
        api("download", {
            "url": sources[n][0],
            "directory": str(home / "output"),
            "name": f"file-{n}.bin",
        })

    with subprocess.Popen(
        [str(binary), "--listen", addr],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env=env,
    ) as daemon:
        try:
            wait(login)
            wait(lambda: snapshot()["settings"]["pool_ready"] == WORKERS)

            def ready_workers():
                current = native_workers(daemon.pid)
                return current if len(current) == WORKERS else False

            ids = wait(ready_workers)
            assert len(ids) == WORKERS and not snapshot()["jobs"]
            api("concurrency", {"max_concurrent_downloads": WORKERS})
            enqueue(0)
            wait(lambda: snapshot()["jobs"][0].get("bytes", 0) > 0)
            enqueue(1)
            wait(sharing)
            wait(complete)
            time.sleep(0.6)
            assert native_workers(daemon.pid) == ids
            enqueue(2)
            wait(complete)
            assert native_workers(daemon.pid) == ids
            assert len(snapshot()["jobs"]) == 3
            for n, (_, sha, size) in enumerate(sources):
                output = home / "output" / f"file-{n}.bin"
                assert output.stat().st_size == size
                with output.open("rb") as f:
                    assert hashlib.file_digest(f, "sha256").hexdigest() == sha
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=18)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait(timeout=5)
                raise
    assert not native_workers(daemon.pid)
    if daemon.returncode not in (0, 143, -15):
        diagnostics = daemon.stderr.read().decode(errors="replace")[-1400:] if daemon.stderr else ""
        raise AssertionError(f"daemon exited {daemon.returncode}: {diagnostics}")


def run(bin_dir):
    fixture_env = os.environ.copy()
    fixture_env["PYTHONPATH"] = str(HERE)
    with subprocess.Popen(
        [sys.executable, "-B", "-u", "-c", ORIGIN],
        cwd=HERE,
        env=fixture_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as server:
        try:
            sources = json.loads(server.stdout.readline())
            assert all(source[0].startswith("http://127.0.0.1:") for source in sources)
            with tempfile.TemporaryDirectory(prefix="fastdl-fd-pool-", dir="/tmp") as tmp:
                exercise(
                    (bin_dir.resolve() / "fastdl-web-rs"),
                    Path(tmp),
                    sources,
                )
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=12)
    print("PASS native loopback: two warm workers, concurrent transfers, idle reuse, 3 hashes and cleanup")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions for this test")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    run(parser.parse_args().bin_dir)
