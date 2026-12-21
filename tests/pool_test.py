#!/usr/bin/env python3
"""Exercise the real warm pool on Linux with private state and loopback only.

python3 -B tests/pool_test.py --bin-dir target/release --stress
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import socket
import tempfile
import threading
import time
import urllib.request

from adaptive_benchmark import StreamingHandler, StreamingOrigin
from fixture_http import MIB
from rpc import HTTP, ROOT, isolated_daemon, rest_client


class GateHandler(StreamingHandler):
    """Permit one verified prefix on each range, then await a deterministic gate."""

    def write_payload(self, start, stop, chunk):
        src = self.server
        if not chunk or src.release.is_set():
            return super().write_payload(start, stop, chunk)
        split = min(stop - 1, start + MIB + 137)
        super().write_payload(start, split, chunk)
        with src.cv:
            src.arrived += 1
            ordinal = src.arrived
        while ordinal > src.first_wave and not src.release.is_set():
            # Yield, pause and cancellation all close the previous HTTP body.
            if select.select([self.connection], [], [], 0.02)[0]:
                if not self.connection.recv(1, socket.MSG_PEEK):
                    self.close_connection = True
                    return
        super().write_payload(split, stop, chunk)


@contextlib.contextmanager
def origin(version, blocks=12, *, hold=True):
    with StreamingOrigin(size=blocks * MIB + 137, handler=GateHandler) as src:
        src.change_version(version)
        src.arrived = src.first_wave = 0
        if not hold:
            src.release.set()
        thread = threading.Thread(target=src.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            yield src
        finally:
            src.release.set()
            src.shutdown()
            thread.join(timeout=3)


def wait(check, description, seconds=10):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.04)
    raise AssertionError("Timed out waiting for " + description)


def pool_workers(daemon):
    """Restrict process observation and fault injection to our direct test children."""
    assert daemon.poll() is None
    children = set()
    for listing in Path(f"/proc/{daemon.pid}/task").glob("*/children"):
        try:
            children.update(map(int, listing.read_text().split()))
        except FileNotFoundError:
            pass
    workers = set()
    for pid in children:
        try:
            args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
            if len(args) > 1 and args[1] == b"pool-worker":
                workers.add(pid)
        except (FileNotFoundError, ProcessLookupError):
            pass
    return workers


def owned_stages(pid):
    result = []
    for fd in Path(f"/proc/{pid}/fd").glob("*"):
        try:
            target = os.readlink(fd)
        except FileNotFoundError:
            continue
        if "/data.part" in target:
            result.append(Path(target))
    return result


def kill_fixture_worker(daemon, pid):
    # Open a stable pidfd first, then recheck parent and command before signalling.
    fd = os.pidfd_open(pid)
    try:
        sibling = Path(daemon.args[0]).with_name("fastdl-rs")
        if pid not in pool_workers(daemon) or not Path(f"/proc/{pid}/exe").samefile(sibling):
            raise RuntimeError("The fixture worker identity changed before the failure test")
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    finally:
        os.close(fd)


class Session:
    def __init__(self, base, secret, proc, home):
        self.proc, self.home = proc, home
        self.api = rest_client(base, secret)
        self.api("concurrency", {"max_concurrent_downloads": 1}, error=401)
        self.api("pool-enabled", {"pool_enabled": False}, error=401)
        self.api("login", {"token": secret})
        self.endpoint, self.auth = base + "/jsonrpc", "token:" + secret

    def rpc(self, method, *params):
        packet = {"jsonrpc": "2.0", "id": 1, "method": "aria2." + method, "params": [self.auth, *params]}
        request = urllib.request.Request(self.endpoint, data=json.dumps(packet).encode(),
                                         headers={"Content-Type": "application/json"})
        with HTTP.open(request, timeout=5) as response:
            return json.load(response)["result"]

    def settings(self):
        return self.api("state?compact=1")["settings"]

    def wait_pool(self, size):
        status = "ready" if size else "stopped"
        def check():
            s = self.settings()
            return s["pool_status"] == status and s["pool_ready"] == size and len(pool_workers(self.proc)) == size
        wait(check, f"pool {status} with {size} children")
        return pool_workers(self.proc)

    def limit(self, n):
        key = "max_concurrent_downloads"
        assert self.api("concurrency", {key: n})["settings"][key] == n
        assert self.rpc("getGlobalOption")["max-concurrent-downloads"] == str(n)

    def target(self, folder):
        return self.home / folder / "same.bin"

    def add(self, source, folder):
        file = self.target(folder)
        return self.api("download", {"url": source.url, "directory": str(file.parent), "name": file.name})["id"]

    def jobs(self):
        return {j["id"]: j for j in self.api("state?compact=1")["jobs"]}

    def state(self, job, expected):
        def check():
            row = self.jobs().get(job)
            if row is None:
                return expected == "deleted"
            if row["state"] == "failed" and expected != "failed":
                raise AssertionError(row.get("error") or "Unexpected transfer failure")
            return row if row["state"] == expected else False
        return wait(check, expected)

    def leases(self, jobs, count):
        def check():
            current = self.jobs()
            active = [[w["ip"] for w in current[j].get("worker_progress", []) if w["current"]]
                      for j in jobs if current[j]["state"] == "running" and current[j]["bytes"] >= MIB]
            flat = [ip for group in active for ip in group]
            return (len(active) == len(jobs) and all(active) and
                    len(set(flat)) == len(flat) == count)
        wait(check, f"{count} distinct workers on {len(jobs)} tasks")

    def complete(self, job, source, folder):
        row = self.state(job, "completed")
        assert row["bytes"] == row["total"] == source.size
        assert row["reused_bytes"] + row["new_bytes"] == source.size
        with self.target(folder).open("rb") as file:
            assert hashlib.file_digest(file, "sha256").hexdigest() == source.digest
        return row


def fair_sharing(s):
    warm = s.wait_pool(3)
    assert s.settings()["max_concurrent_downloads"] == 3
    for bad in (0, -1, 4, 1.5, "1", True):
        s.api("concurrency", {"max_concurrent_downloads": bad}, error=400)
    s.limit(1)
    with origin(1, 40) as a, origin(2) as b, origin(3) as c, origin(4) as d:
        first = s.add(a, "first")
        s.leases([first], 3)
        wait(lambda: a.arrived == 3, "the first task occupied the pool")
        second = s.add(b, "second")
        third = s.add(c, "third")
        fourth = s.add(d, "fourth")
        assert [j["gid"] for j in s.rpc("tellWaiting", 0, 3)] == [j[:16] for j in (second, third, fourth)]
        s.api("pool-enabled", {"pool_enabled": False}, error=400)
        s.limit(3)
        s.state(second, "running")
        s.state(third, "running")
        a.first_wave = 3  # End the existing ranges; keep their successors open.
        s.leases([first, second, third], 3)
        assert s.rpc("getGlobalStat")["numActive"] == "3"
        assert [j["connections"] for j in s.rpc("tellActive")] == ["1"] * 3
        assert not d.requests and pool_workers(s.proc) == warm
        # Cap reductions drain existing tasks without cancelling any of them.
        s.limit(1)
        assert s.rpc("getGlobalStat")["numActive"] == "3"
        b.release.set()
        s.complete(second, b, "second")
        s.api("cancel", {"id": third})
        s.state(third, "cancelled")
        s.leases([first], 3)
        assert not d.requests and s.jobs()[fourth]["state"] == "queued"
        s.api("pause", {"id": first})
        saved = s.state(first, "paused")["bytes"]
        assert 0 < saved < a.size and saved % MIB == 0
        s.leases([fourth], 3)
        assert s.api("delete", {"id": fourth, "discard_partial": True})["pending"]
        s.state(fourth, "deleted")
        assert not list(s.target("fourth").parent.glob(".fastdl-rs-*"))
        a.release.set()
        s.api("unpause", {"id": first})
        assert s.complete(first, a, "first")["reused_bytes"] == saved
        assert not s.target("fourth").exists() and not s.target("third").exists()
        assert s.wait_pool(3) == warm and not any(owned_stages(pid) for pid in warm)
    print("PASS warm PIDs, FIFO, 3 → 1+1+1 → 3 leases, cap drain, cancel/delete, pause/resume, distinct SHA-256")


def late_arrival(s):
    s.limit(2)
    with origin(5, 24) as slow, origin(6, 2, hold=False) as quick:
        first = s.add(slow, "held")
        s.leases([first], 3)
        start = time.monotonic()
        late = s.add(quick, "late")
        s.complete(late, quick, "late")
        elapsed = time.monotonic() - start
        assert s.jobs()[first]["state"] == "running"
        assert elapsed < 8 and not slow.release.is_set()
        slow.release.set()
        s.complete(first, slow, "held")
    print(f"PASS late download finished in {elapsed:.2f}s while all original requests were held")


def faults(s):
    initial = s.wait_pool(3)
    victim = min(initial)
    kill_fixture_worker(s.proc, victim)
    wait(lambda: victim not in pool_workers(s.proc), "idle worker exit")
    before = s.wait_pool(3)
    assert len(initial & before) == 2
    with origin(7, 24) as broken, origin(8) as peer:
        first = s.add(broken, "broken")
        second = s.add(peer, "peer")
        s.leases([first, second], 3)
        victim = next(pid for pid in before if any(
            s.target("broken").parent in path.parents for path in owned_stages(pid)))
        kill_fixture_worker(s.proc, victim)
        peer.release.set()
        s.complete(second, peer, "peer")
        broken.release.set()
        # The same job must recover automatically after a confirmed exit.
        s.complete(first, broken, "broken")
        after = s.wait_pool(3)
        assert len(before & after) == 2 and victim not in after
    print("PASS isolated idle and busy worker failure, replacement, sibling completion and final hashes")


def restart_active(binary, home):
    with origin(10) as a, origin(11) as b:
        with isolated_daemon(binary, home, workers=3) as daemon:
            s = Session(*daemon, home)
            old = s.wait_pool(3)
            first = s.add(a, "before")
            second = s.add(b, "after")
            s.leases([first, second], 3)
        assert s.proc.returncode == 0
        assert not any(Path(f"/proc/{pid}").exists() for pid in old)
        with isolated_daemon(binary, home, workers=3) as daemon:
            s = Session(*daemon, home)
            s.wait_pool(3)
            paused = [s.state(job, "paused")["bytes"] for job in (first, second)]
            assert all(n >= MIB and n % MIB == 0 for n in paused)
            for job in (first, second):
                s.api("unpause", {"id": job})
            s.leases([first, second], 3)
            a.release.set()
            b.release.set()
            assert s.complete(first, a, "before")["reused_bytes"] == paused[0]
            assert s.complete(second, b, "after")["reused_bytes"] == paused[1]
        assert s.proc.returncode == 0
    print("PASS shutdown with two active jobs, verified resume and no leaked workers")


def request_sizes(binary):
    def check_average(row):
        # The engine measures a high-precision monotonic interval but publishes
        # whole milliseconds. Count only the bytes earned since this start.
        assert row["avg_speed"] > 0 and row["elapsed_ms"] > 0
        duration_ms = 1000 * row["new_bytes"] / row["avg_speed"]
        assert abs(duration_ms - row["elapsed_ms"]) < 2, (duration_ms, row["elapsed_ms"])

    def active_request(s, start, length, count):
        def ready():
            row = s.jobs()[job]
            if row.get("requests") == count and row.get("new_bytes", 0) >= start + MIB - row["reused_bytes"]:
                return row
        row = wait(ready, f"active request {count}")
        current = row["worker_progress"][0]["current"]
        assert (current["start"], current["total"]) == (start, length)
        assert row["chunks"]["chunk_bytes"] == MIB
        assert row["speed"] > 0
        check_average(row)

    with tempfile.TemporaryDirectory(prefix="fastdl-range-") as temp, origin(13, 28) as src:
        home = Path(temp)
        with isolated_daemon(binary, home, workers=1) as daemon:
            base, secret, _ = daemon
            rest_client(base, secret)("request-size", {"request_mib": 4}, error=401)
            s = Session(*daemon, home)
            warm = s.wait_pool(1)
            assert s.settings()["request_mib"] == 0
            for target in (1, 2, 4, 8, 16, 32, 64, 0):
                reply = s.api("request-size", {"request_mib": target})
                assert reply["settings"]["request_mib"] == target
            for bad in (-1, 3, 128, "4", 1.5, True, None):
                s.api("request-size", {"request_mib": bad}, error=400)
            assert s.settings()["request_mib"] == 0

            # Each gate holds one in-flight request after a verified block.
            job = s.add(src, "sizes")
            active_request(s, 0, 4 * MIB, 1)
            s.api("request-size", {"request_mib": 16})
            src.first_wave = 1
            active_request(s, 4 * MIB, 16 * MIB, 2)
            assert [bounds for bounds, _, _ in src.chunks()] == [(0, 4 * MIB - 1), (4 * MIB, 20 * MIB - 1)]
            assert s.rpc("tellStatus", job[:16])["pieceLength"] == str(MIB)
            assert s.wait_pool(1) == warm
            s.api("pause", {"id": job})
            paused = s.state(job, "paused")
            assert paused["bytes"] == 5 * MIB and paused["requests"] == 2 and paused["speed"] == 0
            check_average(paused)
            s.api("request-size", {"request_mib": 2})

        with isolated_daemon(binary, home, workers=1) as daemon:
            s = Session(*daemon, home)
            s.wait_pool(1)
            assert s.settings()["request_mib"] == 2
            s.api("unpause", {"id": job})
            active_request(s, paused["bytes"], 2 * MIB, 1)
            # After a full window without bytes, the recent rate must reach
            # zero while the average for this attempt still includes the wait.
            wait(lambda: s.jobs()[job]["speed"] == 0, "rolling speed to decay")
            held = s.jobs()[job]
            assert held["elapsed_ms"] >= 5000 and held["requests"] == 1
            assert held["reused_bytes"] == paused["bytes"]
            check_average(held)
            src.release.set()
            done = s.complete(job, src, "sizes")
            assert done["requests"] == len(src.chunks()) - paused["requests"]
            assert done["reused_bytes"] == paused["bytes"] and done["speed"] == 0
            check_average(done)
            assert all(start >= paused["bytes"] for (start, _), _, _ in src.chunks()[2:])
    print("PASS live range sizes, persistent settings, fixed resume blocks, session averages and 5s stall")


def stress(binary):
    sizes = (7, 9, 11, 13, 15, 17, 1, 4, 9, 8, 2, 11, 5, 8, 7, 15, 2, 4)
    cap = 6
    with tempfile.TemporaryDirectory(prefix="fastdl-load-") as temp, contextlib.ExitStack() as origins:
        home = Path(temp)
        sources = [origins.enter_context(origin(20 + n, size, hold=n < cap))
                   for n, size in enumerate(sizes)]
        with isolated_daemon(binary, home, workers=16) as daemon:
            s = Session(*daemon, home)
            s.wait_pool(16)
            assert s.settings()["max_concurrent_downloads"] == 3
            s.api("pool-enabled", {"pool_enabled": False})
            s.wait_pool(0)
            s.limit(cap)
            ids = [s.add(src, f"batch/{n:02}") for n, src in enumerate(sources)]
            assert not any(src.requests for src in sources)
            start = time.monotonic()
            s.api("pool-enabled", {"pool_enabled": True})
            warm = s.wait_pool(16)
            s.leases(ids[:cap], 16)
            assert s.rpc("getGlobalStat")["numWaiting"] == str(len(ids) - cap)
            assert not any(src.requests for src in sources[cap:])
            for src in sources[:cap]:
                src.release.set()
            rows = [s.complete(job, src, f"batch/{n:02}")
                    for n, (job, src) in enumerate(zip(ids, sources))]
            elapsed = time.monotonic() - start
            assert warm == s.wait_pool(16) and not any(owned_stages(pid) for pid in warm)
            starts = [row["started"] for row in rows]
            assert starts == sorted(starts), "A later job jumped the queue"
            peak = max(sum(row["started"] <= t < row["finished"] for row in rows) for t in starts)
            assert peak == cap, f"Peak simultaneous transfers {peak}, expected {cap}"
        assert s.proc.returncode == 0 and not any(Path(f"/proc/{pid}").exists() for pid in warm)
        print(f"PASS 16 warm workers, peak {peak} tasks, {len(rows)} FIFO downloads, "
              f"{sum(sizes)} MiB plus tails, all SHA-256 verified, {elapsed:.2f}s including startup")


def main():
    if not __debug__:
        raise RuntimeError("Run the test with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--stress", action="store_true", help="Additionally test 16 workers and 18 jobs")
    args = parser.parse_args()
    binary = args.bin_dir.resolve() / "fastdl-web-rs"
    request_sizes(binary)
    with tempfile.TemporaryDirectory(prefix="fastdl-pool-") as temp, origin(9, 1, hold=False) as source:
        home = Path(temp)
        restart_active(binary, home)
        with isolated_daemon(binary, home, workers=3) as daemon:
            s = Session(*daemon, home)
            fair_sharing(s)
            late_arrival(s)
            faults(s)
            s.api("pool-enabled", {"pool_enabled": False})
            s.wait_pool(0)
            queued = s.add(source, "disabled")
            s.state(queued, "queued")
            assert not source.requests
        assert s.proc.returncode == 0
        with isolated_daemon(binary, home, workers=3) as daemon:
            s = Session(*daemon, home)
            s.wait_pool(0)
            assert not source.requests and s.settings()["max_concurrent_downloads"] == 2
            s.api("pool-enabled", {"pool_enabled": True})
            s.complete(queued, source, "disabled")
            old = s.wait_pool(3)
            s.api("pool", {"start": "127.0.0.1", "end": "127.0.0.3", "count": 1, "reserved": True})
            last = s.wait_pool(1)
            assert s.settings()["max_concurrent_downloads"] == 1
            with origin(12, 4) as single:
                job = s.add(single, "solo")
                s.leases([job], 1)
                kill_fixture_worker(s.proc, next(iter(last)))
                single.release.set()
                s.complete(job, single, "solo")
                replacement = s.wait_pool(1)
                assert replacement != last
                # A completed prefix before failure must never be fetched again.
                assert single.chunks()[1][0][0] == MIB
                print("PASS sole worker restart, automatic retry from first unverified byte")
        assert s.proc.returncode == 0
        assert not any(Path(f"/proc/{pid}").exists() for pid in old | last | replacement)
        print("PASS disabled queue, persisted settings, automatic admission, pool resize and clean shutdown")
    if args.stress:
        stress(binary)


if __name__ == "__main__":
    main()
