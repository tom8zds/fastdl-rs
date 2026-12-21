#!/usr/bin/env python3
"""Compare releases with real pool processes sharing loopback jobs.

python3 -B tests/range_benchmark.py --baseline target/range-v04 --candidate target/release

Each directory contains a matching fastdl-web-rs and fastdl-rs. A trial uses
private temporary state and a single HTTP/1.1 origin.
Default cases use two distinct objects at 1 MiB/s per worker. --extra adds
solo transfers at 1 MiB/s and 0.5 MiB/s (30 MiB total at the lower rate),
and variants with 750 ms pauses or a 1.5 s slowdown on one connection.
Use --extra --pairs 3 to cover each worker's initial assignment.
Use --large-pool for two 160 MiB files on 16 workers at 0.5 MiB/s each.
first_wave counts how many initial data requests went to each file.
Wall time includes submission, probes, range setup, writes and publication,
excluding pool startup, hashing and teardown. Only useful bytes count towards
throughput. This synthetic workload cannot predict another server's speed.
"""
import argparse
import contextlib
from collections import Counter
import hashlib
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import re
import statistics
import tempfile
import threading
import time
from types import SimpleNamespace

from fixture_http import Handler, MIB, payload
from pool_test import Session
from rpc import isolated_daemon

BURST = MIB // 16


class Origin(ThreadingHTTPServer):
    # Admit the entire first wave without TCP listen-backlog retries.
    request_queue_size = 64


class TimedRange(Handler):
    disable_nagle_algorithm = True

    def do_GET(self):
        origin = self.server
        data = origin.files.get(self.path)
        match = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
        if data is None or not match:
            return self.send_error(400)
        start, end = map(int, match.groups())
        if not 0 <= start <= end < len(data):
            return self.send_error(416)
        tag = f'"{self.path[1:]}"'
        jitter = False
        if "If-Range" not in self.headers:
            # Admit both tasks before the first can consume every slot, even
            # for the zero-delay control. Exclude probes from range statistics.
            origin.probes.wait(timeout=5)
        elif self.headers["If-Range"] != tag:
            return self.send_error(412)
        else:
            with origin.lock:
                port = self.client_address[1]
                origin.ranges.append((port, self.path, end - start + 1))
                first = len(origin.ranges) <= origin.workers
                if first:
                    origin.initial.append((self.path, start, port))
            if origin.profile in {"brief", "dip"}:
                # Use the same initial assignment for both builds in a pair.
                # Arrival order alone cannot tell which task has two workers.
                if first:
                    origin.ready.wait(timeout=5)
                counts = Counter(path for path, _, _ in origin.initial)
                ordered = sorted(origin.initial, key=lambda item: (-counts[item[0]], item[1]))
                jitter = port == ordered[origin.placement][2]
        time.sleep(origin.delay)
        self.send_response(206)
        self.send_header("ETag", tag)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
        self.send_header("Content-Length", str(end - start + 1))
        self.end_headers()
        epoch = time.monotonic()
        for pos in range(start, end + 1, BURST):
            stop = min(pos + BURST, end + 1)
            if jitter and origin.profile == "brief" and origin.sent % (5 * MIB) == 3 * MIB // 2:
                epoch += 0.75
                origin.pauses += 1
            # Three 64 KiB bursts at 1/8 of the usual rate keep the stream
            # moving throughout a single 1.5 s dip on the initial request.
            if jitter and origin.profile == "dip" and 24 * BURST <= origin.sent < 27 * BURST:
                epoch += 7 * BURST / MIB
            # Absolute deadlines keep scheduler overhead out of the rate cap.
            deadline = epoch + (stop - start) / origin.rate
            time.sleep(max(0, deadline - time.monotonic()))
            self.wfile.write(data[pos:stop])
            if jitter:
                origin.sent += stop - pos


@contextlib.contextmanager
def workload(delay_ms, profile):
    with Origin(("127.0.0.1", 0), TimedRange) as origin:
        count = 1 if profile in {"solo", "slow"} else 2
        origin.workers = 16 if profile == "large" else 3
        origin.rate = MIB // 2 if profile in {"slow", "large"} else MIB
        total = {"slow": 30, "large": 320}.get(profile, 60) * MIB
        origin.files = {f"/file{i}": memoryview(payload(total // count, i)) for i in range(count)}
        origin.profile = profile
        origin.pauses = origin.sent = 0
        origin.delay = delay_ms / 1000
        origin.lock = threading.Lock()
        origin.ranges = []
        origin.probes = threading.Barrier(count)
        origin.initial = []
        origin.ready = threading.Barrier(origin.workers)
        thread = threading.Thread(target=origin.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield origin
        finally:
            origin.shutdown()
            thread.join(timeout=3)


def trial(directory, delay_ms, profile, pair=0):
    binary = directory.resolve() / "fastdl-web-rs"
    with tempfile.TemporaryDirectory(prefix="fastdl-ranges-") as folder, workload(delay_ms, profile) as src:
        home = Path(folder)
        src.placement = pair % src.workers
        inputs = [SimpleNamespace(url=f"http://127.0.0.1:{src.server_port}{path}", size=len(data),
                                  digest=hashlib.sha256(data).hexdigest())
                  for path, data in src.files.items()]
        assert len({obj.digest for obj in inputs}) == len(inputs)
        with isolated_daemon(binary, home, workers=src.workers) as daemon:
            s = Session(*daemon, home)
            warm = s.wait_pool(src.workers)
            samples = []
            start = time.monotonic()
            jobs = [s.add(source, str(i)) for i, source in enumerate(inputs)]
            while True:
                rows = s.jobs()
                elapsed = time.monotonic() - start
                if all(rows[j]["state"] == "completed" for j in jobs):
                    break
                assert elapsed < 90 and all(rows[j]["state"] != "failed" for j in jobs)
                if elapsed >= 5 and all(rows[j]["state"] == "running" for j in jobs):
                    samples.append(sum(rows[j]["speed"] for j in jobs))
                time.sleep(0.05)
            assert s.wait_pool(src.workers) == warm
            for i, (job, source) in enumerate(zip(jobs, inputs)):
                row = s.complete(job, source, str(i))
                assert row["reused_bytes"] == 0
                if "requests" in row:
                    assert row["requests"] == sum(path == f"/file{i}" for _, path, _ in src.ranges)
                    assert abs(row["avg_speed"] * row["elapsed_ms"] / 1000 / source.size - 1) < 0.001
        assert s.proc.returncode == 0
        # One keepalive client per process. This counts actual data switches,
        # not assignment changes between ranges within the same file. A switch
        # that also reconnects is not visible here, so report client count too.
        last = {}
        switches = 0
        for port, path, _ in src.ranges:
            if port in last and last[port] != path:
                switches += 1
            last[port] = path
        assert len(samples) > 10 and statistics.mean(samples) > 0
        first = Counter(path for path, _, _ in src.initial)
        assert len({port for _, _, port in src.initial}) == src.workers
        place = None
        if profile in {"brief", "dip"}:
            assert sorted(first.values()) == [1, 2]
            assert src.sent >= 24 * BURST
            place = ("paired-first", "paired-second", "single")[src.placement]
        total_mib = sum(obj.size for obj in inputs) / MIB
        return dict(profile=profile, delay_ms=delay_ms, seconds=round(elapsed, 3),
                    total_MiB=total_mib, per_worker_MiB_s=src.rate / MIB,
                    workers=src.workers, first_wave=[first[path] for path in src.files],
                    useful_MiB_s=round(total_mib / elapsed, 4),
                    range_GETs=len(src.ranges),
                    ranges_MiB=dict(sorted(Counter(length / MIB for _, _, length in src.ranges).items())),
                    connections=len(last), file_switches=switches,
                    restarts=sum(rows[j]["restarts"] for j in jobs),
                    handoffs=sum(rows[j]["handoffs"] for j in jobs),
                    affected_worker=place, inserted_pauses=src.pauses,
                    # Relative variation of the displayed aggregate, sampled
                    # after the first 5 s until either job stops running.
                    display_cv_pct=round(100 * statistics.pstdev(samples) / statistics.mean(samples), 2),
                    verified_files=len(jobs))


def main():
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--pairs", type=int, default=1)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--extra", action="store_true", help="Include solo, slow and transient profiles")
    mode.add_argument("--large-pool", action="store_true", help="Only run the 16-worker 320 MiB case")
    args = parser.parse_args()
    builds = [(name, path) for name, path in (("baseline", args.baseline), ("candidate", args.candidate))
              if path is not None]
    if not builds or args.pairs < 1:
        parser.error("specify --baseline and/or --candidate and a positive pair count")
    cases = [("large", 160)] if args.large_pool else [("shared", 160), ("shared", 0)]
    if args.extra:
        cases.extend([("solo", 160), ("slow", 160), ("brief", 160), ("dip", 160)])
    for pair in range(args.pairs):
        for index, (profile, delay) in enumerate(cases):
            order = builds if (pair + index) % 2 == 0 else builds[::-1]
            for name, path in order:
                print(json.dumps(dict(pair=pair + 1, build=name, **trial(path, delay, profile, pair))), flush=True)


if __name__ == "__main__":
    main()
