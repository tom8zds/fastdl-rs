#!/usr/bin/env python3
"""Test the warm Web pool against one validated HTTP/1.1 object on loopback.

python3 -B tests/midpoint_benchmark.py --candidate target/release --case all
Add --baseline target/speed-v06 and --pairs 3 for alternating timing comparisons.
Times include submission, probe, body, disk writes and publication. Pool startup,
fixture generation and the independent output SHA-256 are outside the timer.
"""
import argparse
import contextlib
import json
from pathlib import Path
import tempfile
import threading
import time

from adaptive_benchmark import BURST, StreamingHandler, StreamingOrigin
from fixture_http import MIB
from pool_test import Session, wait
from rpc import isolated_daemon

LANES = 4
WIDTH = 64 * MIB
SIZE = WIDTH * LANES
INITIAL = [(i * WIDTH, (i + 1) * WIDTH) for i in range(LANES)]
TIMED = ("steady", "skew")


class Handler(StreamingHandler):
    disable_nagle_algorithm = True
    slow = None

    def do_GET(self):
        src = self.server
        if "If-Range" in self.headers:
            assert self.headers["If-Range"] == src.tag
            start, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
            if self.slow is None:  # Sticky for the lifetime of this TCP connection.
                self.slow = src.case == "skew" and start == 0
            with src.cv:
                src.wire.append((start, end + 1))
        if src.delay:
            time.sleep(src.delay)
        super().do_GET()

    def write_payload(self, start, stop, chunk):
        src = self.server
        if not chunk or src.case == "fixed":
            return super().write_payload(start, stop, chunk)
        if src.case == "resume":
            return self.gated(start, stop)
        rate = (4 if self.slow else 8) * MIB
        epoch = time.monotonic()
        for i in range(start, stop, BURST):
            end = min(i + BURST, stop)
            due = epoch + (end - start) / rate
            if src.release.wait(max(0, due - time.monotonic())):
                return
            self.wfile.write(src.window[i % src.period:i % src.period + end - i])
            with src.cv:
                src.sent += end - i

    def gated(self, start, stop):
        src = self.server
        if src.release.is_set():
            return super().write_payload(start, stop, True)
        if (start, stop) in INITIAL:
            # Leave only the first range large enough to split. The first
            # response must keep streaming after the helper gets its suffix.
            split = start + (23 * MIB + MIB // 4 if start == 0 else 57 * MIB)
            super().write_payload(start, split, True)
            if start in (0, 3 * WIDTH):
                gate = src.continue_original if start == 0 else src.finish_one
                if gate.wait(10):
                    return super().write_payload(split, stop, True)
        # No helper or parked tail may write before we examine the stage.
        src.release.wait(10)
        self.close_connection = True


@contextlib.contextmanager
def fixture(directory, case, delay):
    binary = directory.resolve() / "fastdl-web-rs"
    with tempfile.TemporaryDirectory(prefix="fastdl-midpoint-") as folder, \
            StreamingOrigin(size=SIZE, handler=Handler) as src:
        src.case = case
        src.delay = delay if case in TIMED else 0
        src.sent = 0
        src.wire = []
        src.finish_one = threading.Event()
        src.continue_original = threading.Event()
        thread = threading.Thread(target=src.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            with isolated_daemon(binary, Path(folder), workers=LANES) as daemon:
                s = Session(*daemon, Path(folder))
                warm = s.wait_pool(LANES)
                assert s.settings()["request_mib"] == 0
                yield s, src
                assert s.wait_pool(LANES) == warm
            assert s.proc.returncode == 0
        finally:
            src.finish_one.set()
            src.continue_original.set()
            src.release.set()
            src.shutdown()
            thread.join(timeout=3)


def active(row):
    return {w["ip"]: w["current"] for w in row.get("worker_progress", []) if w["current"]}


def timed(s, src, candidate):
    started = time.monotonic()
    job = s.add(src, src.case)
    slots = {}
    limits = {}
    extensions = 0
    while True:
        row = s.jobs()[job]
        elapsed = time.monotonic() - started
        assert elapsed < 70, "transfer timeout"
        assert row["state"] != "failed", row.get("error")
        ranges = []
        for slot, stream in active(row).items():
            start, total = stream["start"], stream["total"]
            slots.setdefault(slot, start // MIB)
            reserved = stream.get("reserved_bytes") or total
            assert stream["bytes"] <= total <= reserved
            ranges.append((start, start + reserved))
            if candidate and start in (0, WIDTH, 2 * WIDTH, 3 * WIDTH):
                limits.setdefault(start, set()).add(total)
                extensions = max(extensions, stream["extensions"])
        # HTTP bodies may overlap after a split, writable ranges may not.
        ranges.sort()
        assert all(a[1] <= b[0] for a, b in zip(ranges, ranges[1:])), ranges
        if row["state"] == "completed":
            break
        time.sleep(0.04)
    final = s.complete(job, src, src.case)
    assert final["new_bytes"] == SIZE and final["reused_bytes"] == 0
    assert final["requests"] == len(src.wire)
    if candidate:
        assert sorted(src.wire[:LANES]) == INITIAL, src.wire
        # Socket arrival order can vary. The warm slots preserve dispatch order.
        assert [slots[k] for k in sorted(slots)] == [0, 128, 64, 192], slots
        assert len(limits) == LANES and extensions > 0
        for values in limits.values():
            assert min(values) <= 8 * MIB and max(values) > 32 * MIB, values
        if src.case == "steady":
            assert len(src.wire) == LANES and src.sent == SIZE
        else:
            assert any(0 < a < b <= WIDTH for a, b in src.wire[LANES:]), src.wire
    return dict(seconds=round(elapsed, 3), Mbps=round(SIZE * 8 / elapsed / 1e6, 2),
                setup_ms=round(src.delay * 1000), GETs=len(src.wire),
                slots_MiB=[slots[k] for k in sorted(slots)],
                ranges_MiB=[[a // MIB, b // MIB] for a, b in src.wire],
                max_extensions=extensions, restarts=final["restarts"],
                handoffs=final["handoffs"], extra_sent=src.sent - SIZE)


def resume(s, src):
    job = s.add(src, src.case)

    def current():
        row = s.jobs()[job]
        assert row["state"] in {"queued", "running"}, row["state"]
        return {run["start"]: run for run in active(row).values()}

    def parked():
        streams = current()
        return all(streams.get(a, {}).get("bytes") == (57 * MIB if a else 23 * MIB + MIB // 4)
                   for a, _ in INITIAL)

    wait(parked, "four distinct parked writers")
    assert sorted(src.wire) == INITIAL
    src.finish_one.set()
    # Bisection of [23.25, 64) at the nearest storage block gives 44.
    # The new request may begin only after the writer reduces its cap.
    cut = 44 * MIB
    wait(lambda: len(src.wire) > LANES, "helper GET on a live range")
    assert src.wire[LANES] == (cut, WIDTH), src.wire
    wait(lambda: current().get(0, {}).get("reserved_bytes") == cut, "shortened write limit")
    src.continue_original.set()
    wait(lambda: 0 not in current(), "original response reaches the new limit")
    s.api("pause", {"id": job})
    paused = s.state(job, "paused")
    assert not any(0 <= a < cut for a, _ in src.wire[LANES:]), src.wire
    holes = [(cut, WIDTH), (121 * MIB, 2 * WIDTH), (185 * MIB, 3 * WIDTH)]
    missing = sum(b - a for a, b in holes)
    assert paused["bytes"] == SIZE - missing, paused["bytes"]
    (stage,) = s.target(src.case).parent.glob(".fastdl-rs-*/data.part")
    with stage.open("rb") as file:
        for block in src.blocks(0, cut):
            assert file.read(len(block)) == block
        for start, stop in holes:
            file.seek(start)
            assert file.read(stop - start) == bytes(stop - start), "writer crossed its new cap"

    count = len(src.wire)
    src.release.set()
    s.api("unpause", {"id": job})
    row = s.complete(job, src, src.case)
    assert row["reused_bytes"] == paused["bytes"] and row["new_bytes"] == missing
    resumed = src.wire[count:]
    assert resumed and all(any(a <= x < y <= b for a, b in holes) for x, y in resumed), resumed
    return dict(split_MiB=cut // MIB, reused_MiB=paused["bytes"] // MIB,
                resumed_MiB=missing // MIB, GETs=count, resumed_GETs=len(resumed),
                resumed_ranges_MiB=[[a // MIB, b // MIB] for a, b in resumed])


def fixed(s, src):
    step = 16 * MIB
    assert s.api("request-size", {"request_mib": 16})["settings"]["request_mib"] == 16
    row = s.complete(s.add(src, src.case), src, src.case)
    # The fixed value remains a cap. A fair tail can use smaller requests.
    ordered = sorted(src.wire)
    assert ordered[:LANES] == [(i * step, (i + 1) * step) for i in range(LANES)]
    cursor = 0
    for start, stop in ordered:
        assert start == cursor and 0 < stop - start <= step, src.wire
        cursor = stop
    assert cursor == SIZE
    assert row["requests"] == len(src.wire) and row["new_bytes"] == SIZE
    return dict(GETs=len(src.wire), cap_MiB=16)


def main():
    if not __debug__:
        raise RuntimeError("Assertions are required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--pairs", type=int, default=1)
    parser.add_argument("--case", choices=(*TIMED, "resume", "fixed", "all"), default="all")
    parser.add_argument("--setup-ms", type=int, default=700)
    args = parser.parse_args()
    builds = [(k, d) for k, d in (("baseline", args.baseline), ("candidate", args.candidate)) if d]
    if not builds or args.pairs < 1 or not 0 <= args.setup_ms <= 2000:
        parser.error("provide binaries, a positive pair count and a delay in 0..2000 ms")
    if args.case == "resume" and not args.candidate:
        parser.error("the live split test requires the candidate")
    cases = (*TIMED, "resume", "fixed") if args.case == "all" else (args.case,)
    for case in cases:
        for pair in range(args.pairs if case in TIMED else 1):
            for build, directory in (builds if pair % 2 == 0 else builds[::-1]):
                if case == "resume" and build == "baseline":
                    continue
                with fixture(directory, case, args.setup_ms / 1000) as (s, src):
                    if case in TIMED:
                        result = timed(s, src, build == "candidate")
                    elif case == "fixed":
                        result = fixed(s, src)
                    else:
                        result = resume(s, src)
                print(json.dumps(dict(build=build, pair=pair + 1, case=case, workers=LANES,
                                      bytes=SIZE, sha256=src.digest, **result)), flush=True)


if __name__ == "__main__":
    main()
