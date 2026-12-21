#!/usr/bin/env python3
"""Compare useful throughput and early connection recovery on numeric loopback.

python3 -B tests/throughput_benchmark.py --baseline target/speed-v05 --candidate target/release
Add --case all for controls, --request-mib 16 to fix the requested range size,
or --cold-mib 2304 for a cold-start run with a full minute of progress.
No WAN or live service. Times include queueing through publication
with a warm 16-process pool. Hashing and fixture preparation are outside the timer.
"""
import argparse
import contextlib
from dataclasses import dataclass
import json
from pathlib import Path
import socket
import tempfile
import threading
import time

from adaptive_benchmark import StreamingHandler, StreamingOrigin
from fixture_http import MIB
from pool_test import Session
from rpc import isolated_daemon

WORKERS = 16
# Fixed before the trial. Ordering by offset avoids dependence on thread order.
AFFECTED = (1, 5, 9, 13)
FAST = 2.35
SLOW = 0.35
SETUP = 0.300
BURST = MIB // 16
CONTROLS = {"steady": 256, "permanent": 512, "shared": 128,
            "transient": 192, "headers": 192, "tail": 64}


@dataclass
class Span:
    client: int
    start: int
    stop: int
    at: float
    sent: int = 0


class Origin(StreamingOrigin):
    """Use the normal strong validator and non-power-of-two payload period."""

    def __init__(self, case, size):
        super().__init__(size=size, handler=RangeHandler)
        self.case = case
        self.wave = threading.Barrier(WORKERS)
        self.initial = []
        self.clients = 0
        self.spans = []
        self.slots = {}
        self.done = threading.Event()

    def connect(self, start):
        with self.cv:
            n = self.clients
            self.clients += 1
            if n < WORKERS:
                self.initial.append(start)
        if n < WORKERS:
            self.wave.wait(timeout=6)
            return sorted(self.initial).index(start)
        return n


class RangeHandler(StreamingHandler):
    disable_nagle_algorithm = True
    # BaseHTTPRequestHandler handles successive HTTP/1.1 requests on one socket.
    client = None
    served = 0

    def do_GET(self):
        src = self.server
        delay = SETUP
        if "If-Range" in self.headers:
            if self.client is None:
                start = int(self.headers["Range"].split("=")[1].split("-")[0])
                self.client = src.connect(start)
            if src.case == "headers" and self.client in AFFECTED and self.served == 0:
                delay += 1.5
        time.sleep(delay)
        super().do_GET()

    def rate(self, offset):
        src = self.server
        if src.case == "shared":
            return SLOW
        if src.case == "tail" and src.size - offset <= 3 * MIB // 8:
            return 0.08
        if src.case == "permanent" and self.client >= WORKERS:
            # Replacing a slow connection cannot fix this profile.
            return SLOW
        if self.client in AFFECTED:
            if src.case in {"cold", "permanent"}:
                return SLOW
            if src.case == "transient" and self.served < MIB // 2:
                return SLOW
        return FAST

    def write_payload(self, start, stop, chunk):
        if not chunk:
            return super().write_payload(start, stop, chunk)
        src = self.server
        span = Span(self.client, start, stop, time.monotonic())
        with src.cv:
            src.spans.append(span)
        deadline = span.at
        for offset in range(start, stop, BURST):
            end = min(stop, offset + BURST)
            deadline += (end - offset) / (self.rate(offset) * MIB)
            if src.done.wait(max(0, deadline - time.monotonic())):
                return
            try:
                if not self.connection.recv(1, socket.MSG_DONTWAIT | socket.MSG_PEEK):
                    self.close_connection = True
                    return
            except BlockingIOError:
                pass
            i = offset % src.period
            self.wfile.write(src.window[i:i + end - offset])
            span.sent += end - offset
            self.served += end - offset


@contextlib.contextmanager
def workload(case, size):
    with Origin(case, size) as src:
        thread = threading.Thread(target=src.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield src
        finally:
            src.done.set()
            src.shutdown()
            thread.join(timeout=3)


def transfer(session, src):
    start = time.monotonic()
    job = session.add(src, "throughput")
    first = (0, 0)
    first_peer = None
    max_setup = None
    while True:
        row = session.jobs()[job]
        elapsed = time.monotonic() - start
        assert elapsed < 90 + src.size / (16 * MIB), "download timed out"
        assert row["state"] != "failed", row.get("error")
        assert 0 <= row["bytes"] <= src.size
        peer = row.get("peer_restarts", 0)
        assert 0 <= peer <= row.get("restarts", 0)
        if peer and first_peer is None:
            first_peer = round(elapsed, 3)
        for worker in row.get("worker_progress", []):
            current = worker.get("current") or {}
            # Capture the original reservation early. The logical horizon can
            # grow in place, and even the write cap can later shrink on split.
            if current.get("bytes") or current.get("reserved_bytes"):
                length = current.get("reserved_bytes") or current["total"]
                key = current["start"], current["start"] + length
                src.slots.setdefault(key, worker["ip"])
            setup = current.get("setup_ms")
            if setup is not None:
                assert setup >= 0
                max_setup = max(max_setup or 0, setup)
        if elapsed <= 60:
            first = (elapsed, row["bytes"])
        if row["state"] == "completed":
            break
        time.sleep(0.05)
    final = session.complete(job, src, "throughput")  # verifies the complete SHA-256
    assert final["reused_bytes"] == 0 and final["new_bytes"] == src.size
    assert abs(final["elapsed_ms"] / 1000 * final["avg_speed"] / src.size - 1) < 0.001
    return final, start, elapsed, first, first_peer, max_setup


def trial(directory, case, request_mib, cold_mib):
    binary = directory.resolve() / "fastdl-web-rs"
    size = CONTROLS.get(case, cold_mib) * MIB + 137
    with tempfile.TemporaryDirectory(prefix="fastdl-speed-") as folder, workload(case, size) as src:
        home = Path(folder)
        with isolated_daemon(binary, home, workers=WORKERS) as daemon:
            s = Session(*daemon, home)
            warm = s.wait_pool(WORKERS)
            assert s.settings()["request_mib"] == 0
            if request_mib:
                reply = s.api("request-size", {"request_mib": request_mib})
                assert reply["settings"]["request_mib"] == request_mib
            row, start, elapsed, first, first_peer, max_setup = transfer(s, src)
            first_s, first_bytes = first
            assert s.wait_pool(WORKERS) == warm
        assert s.proc.returncode == 0
        assert len(set(src.initial)) == WORKERS
        assert len(src.spans) == len(src.chunks()) == row["requests"]
        assert all(span.start % MIB == 0 for span in src.spans)
        assert row["replayed_bytes"] <= row["restarts"] * MIB
        # A new TCP socket resuming the same suffix is independent evidence
        # of an interrupted range. Ordinary tail handoffs can reuse idle peers.
        fresh = [r for r in src.spans if r.client >= WORKERS]
        suffixes = [prev.client for r in fresh for prev in src.spans
                    if prev.client in AFFECTED and prev.start <= r.start < prev.stop == r.stop
                    and prev.sent < prev.stop - prev.start]
        # A clean boundary incurs no interrupted suffix. Map data sockets to
        # local worker slots by the exact ranges seen in the progress stream.
        slots = {}
        for span in src.spans:
            key = span.start, span.stop
            if key in src.slots:
                slots.setdefault(span.client, src.slots[key])
        affected = {slot for client, slot in slots.items() if client in AFFECTED}
        replaced = {slot for client, slot in slots.items() if client >= WORKERS}
        recovered_slots = len(affected & replaced)
        peer = row.get("peer_restarts", 0)
        assert 0 <= peer <= row["restarts"]
        if case == "cold" and "peer_restarts" in row:
            assert peer > 0 and recovered_slots, "No peer recovery on cold connections"
        if case in {"steady", "shared", "transient", "headers", "tail"}:
            assert row["restarts"] == 0, f"Unnecessary HTTP restart during {case}"
        if case == "permanent":
            assert row["restarts"] <= len(AFFECTED), "Ineffective reconnects repeated"
            assert peer <= recovered_slots, "Repeated trial on a permanently slow lane"
        return dict(case=case, request_mib=request_mib, workers=WORKERS, bytes=size,
                    seconds=round(elapsed, 3), useful_Mbps=round(8 * size / elapsed / 1e6, 2),
                    first_s=round(first_s, 3), first_bytes=first_bytes,
                    first_Mbps=round(8 * first_bytes / first_s / 1e6, 2),
                    range_GETs=row["requests"], connections=src.clients,
                    restarts=row["restarts"], peer_restarts=peer, handoffs=row["handoffs"],
                    first_peer_observed_s=first_peer, max_setup_ms=max_setup,
                    extra_origin_bytes=sum(r.sent for r in src.spans) - size,
                    replayed_bytes=row["replayed_bytes"], fresh_suffixes=len(suffixes),
                    fresh_affected_slots=recovered_slots,
                    first_fresh_body_s=round(fresh[0].at - start, 3) if fresh else None,
                    sha256=src.digest)


def main():
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--request-mib", type=int, choices=(0, 16), default=0)
    parser.add_argument("--case", choices=["all", "cold", *CONTROLS], default="cold")
    parser.add_argument("--cold-mib", type=int, choices=(512, 2304), default=512)
    parser.add_argument("--pairs", type=int, default=1)
    args = parser.parse_args()
    builds = [(k, d) for k, d in (("baseline", args.baseline), ("candidate", args.candidate)) if d]
    if not builds or args.pairs < 1:
        parser.error("specify a build directory and positive pair count")
    cases = ["cold", *CONTROLS] if args.case == "all" else [args.case]
    for pair in range(args.pairs):
        for i, case in enumerate(cases):
            order = builds if (pair + i) % 2 == 0 else builds[::-1]
            for name, path in order:
                result = trial(path, case, args.request_mib, args.cold_mib)
                print(json.dumps(dict(build=name, pair=pair + 1, **result)), flush=True)


if __name__ == "__main__":
    main()
