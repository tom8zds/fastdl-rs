"""Check real FastDL connection recovery with a closed, numeric-loopback fixture.

Compare the released 0.2 CLI with the candidate. The simulated origin keeps
sending instead of dropping the socket or returning an HTTP error. Only a
chosen response loses throughput, so a new request gets a healthy stream
unless the profile explicitly models a persistent loss. An unchanged 0.2
client can still finish normally on the original connection.

    python3 -B tests/recovery_benchmark.py --pairs 3
    python3 -B tests/recovery_benchmark.py --case controls
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

sys.dont_write_bytecode = True
from adaptive_benchmark import StreamingHandler, StreamingOrigin
from fixture_http import MIB

ROOT = Path(__file__).resolve().parents[1]
BURST = MIB // 64
ONSET = (2 * MIB, 2 * MIB + 12 * BURST, 2 * MIB + 24 * BURST)
PAIRED = ("single", "busy", "keepalive")
CONTROLS = ("healthy", "brief", "startup", "near-end", "common", "steady", "persistent", "pause", "modest")


def require(ok, explanation):
    if not ok:
        raise AssertionError(explanation)


@dataclass
class Span:
    port: int
    start: int
    stop: int
    sent: int = 0
    degraded: bool = False
    first_slow: float = 0
    started: float = 0
    closed: float = 0


class DripHandler(StreamingHandler):
    disable_nagle_algorithm = True

    def do_GET(self):
        origin = self.server
        if origin.case == "startup" and self.headers.get("If-Range") and len(origin.spans) == 1:
            # A long wait for the second response's headers after a fast range.
            origin.startup = True
            time.sleep(2)
        super().do_GET()

    def write_payload(self, start, stop, chunk):
        if not chunk:
            return super().write_payload(start, stop, chunk)
        o = self.server
        port = self.client_address[1]
        with o.cv:
            n = 1 + sum(row.port == port for row in o.spans)
            span = Span(port, start, stop, started=time.monotonic())
            o.spans.append(span)
            first = port == o.requests[0][1]
            case = o.case
            is_target = ((first and n == (3 if case == "keepalive" else 1))
                         or (case == "common" and n == 1))
            o.cv.notify_all()

        # Pause during the replacement without offering any additional bytes.
        if case == "pause" and not first:
            o.replaced.set()
            if not o.release.wait(8):
                raise TimeoutError("Timed out waiting for pause")

        onset = o.onset
        if case == "keepalive" or (case == "persistent" and not first):
            onset = 0
        if case == "near-end":
            onset = stop - start - MIB // 4
        if case == "modest":
            onset = MIB + MIB // 8
        affected = ((is_target and case not in ("steady", "healthy", "startup"))
                    or case == "persistent")
        slow = 0.5 if case in ("persistent", "common") else 0.2
        if case == "near-end":
            # Stay impaired beyond the detector window, with too few bytes
            # left to justify reopening an otherwise complete response.
            slow = 0.08
        if case == "modest":
            slow = 0.03
        burst = BURST // 4 if case == "modest" else BURST
        healthy = {"steady": 0.8, "modest": 0.375}.get(case, 4.0)
        deadline = time.monotonic()
        try:
            for offset in range(start, stop, burst):
                rate = healthy
                if affected and offset - start >= onset:
                    if not span.degraded:
                        span.degraded = True
                        span.first_slow = time.monotonic()
                    if case != "brief" or deadline - span.first_slow < 0.5:
                        rate = slow
                end = min(offset + burst, stop)
                deadline += (end - offset) / (rate * MIB)
                if o.shutdown_sends.wait(max(0, deadline - time.monotonic())):
                    return
                # Count only successful writes. Check for peer cancellation
                # before sending another burst to an already closed connection.
                try:
                    if not self.connection.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT):
                        self.close_connection = True
                        return
                except BlockingIOError:
                    pass
                pos = offset % o.period
                self.wfile.write(o.window[pos:pos + end - offset])
                span.sent += end - offset
        finally:
            with o.cv:
                span.closed = time.monotonic()
                o.cv.notify_all()


class DripOrigin(StreamingOrigin):
    def __init__(self, case, onset):
        self.workers = {"busy": 3, "common": 2}.get(case, 1)
        size = {"busy": 36, "keepalive": 16, "persistent": 4,
                "near-end": 4, "steady": 4, "modest": 2}.get(case, 8)
        super().__init__(size=size * MIB + 137, handler=DripHandler)
        self.case = case
        self.onset = onset
        self.spans = []
        self.replaced = threading.Event()
        self.shutdown_sends = threading.Event()
        self.startup = False


def invoke(binary, origin, output, pause=False):
    # Use only the local CLI processes. No saved credentials or daemon state,
    # no external network identity.
    env = {"HOME": str(output.parent), "FASTDL_RS_LOCAL_WORKERS": str(origin.workers), "PATH": ""}
    started = time.monotonic()
    proc = subprocess.Popen([binary, "get", origin.url, output, "--json"], env=env,
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, start_new_session=True)
    try:
        if pause:
            require(origin.replaced.wait(8), "No new socket available to pause")
            proc.send_signal(signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=13 if origin.case == "modest" else 45)
        elapsed = time.monotonic() - started
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
    require(proc.returncode == (143 if pause else 0), f"CLI exit {proc.returncode}: {stderr[-300:]!r}")
    events = [json.loads(line) for line in stdout.splitlines()]
    for event in events:
        n = event["bytes"]
        require(0 <= n <= origin.size and n == event["new_bytes"] + event["reused_bytes"],
                "Duplicate credit or invalid transfer accounting")
        if pieces := event.get("chunks"):
            states = pieces["states"]
            complete = states.count("2") * pieces["chunk_bytes"]
            if states.endswith("2") and origin.size % pieces["chunk_bytes"]:
                complete -= pieces["chunk_bytes"] - origin.size % pieces["chunk_bytes"]
            require(complete <= n, "Confirmed bytes exceed visible progress")
    final = events[-1]
    if pause:
        require(final["phase"] == "interrupted" and not output.exists(), "Interrupted output published")
    else:
        require(final["finished"] and final["bytes"] == origin.size, "Bad final amount")
        with output.open("rb") as f:
            require(hashlib.file_digest(f, "sha256").hexdigest() == origin.digest, "SHA-256 mismatch")
    return final, elapsed


def validate_recovery(o, event):
    degraded = [r for r in o.spans if r.degraded]
    require(degraded, "Did not inject the intended degradation")
    old = degraded[0]
    require(old.sent < old.stop - old.start, "Old request ran to completion without being replaced")
    fresh = [r for r in o.spans if r is not old and old.start <= r.start < old.stop]
    require(fresh and fresh[0].port != old.port, "Recovery did not use a fresh connection")
    first = fresh[0]
    replay = event["replayed_bytes"]
    require(0 <= replay < MIB, f"Replay exceeds one incomplete storage block: {replay}")
    require(first.start % MIB == 0 and first.start >= old.start and first.stop == old.stop,
            "Replacement did not cover the unconfirmed suffix")
    # Kernel buffering can put the sending side slightly ahead of the child.
    require(0 <= old.sent - (first.start - old.start) - replay <= 2 * BURST,
            "Recovery did not keep exactly the acknowledged prefix")
    require(first.started > old.first_slow, "Recovery preceded the injected impairment")
    require(event["restarts"] == 1 and event["handoffs"] == 0, "Expected one in-place restart")
    require(len({r.port for r in o.spans}) == o.workers + 1, "Socket churn during recovery")
    if o.case == "busy":
        before = [r for r in o.spans if r.started < first.started]
        require(max(r.stop for r in before) < o.size, "Recovery too late, no pending backlog")
        busy = sum(r.port != old.port and (not r.closed or r.closed > first.started) for r in before)
        require(busy == o.workers - 1, "Recovery did not occur while peers were occupied")
    if o.case == "keepalive":
        require(sum(r.port == old.port for r in o.spans) == 3, "Missing initial warm ranges")
        require(old.stop - old.start >= 2 * MIB and old.start > 0, "Warm body is too short")
    return {"recovery_ms": round(1000 * (first.started - old.first_slow), 1),
            "recovered_offset": first.start, "original_start": old.start}


def trial(binary, case, onset, candidate):
    with tempfile.TemporaryDirectory(prefix="fastdl-recovery-") as tmp, DripOrigin(case, onset) as o:
        server = threading.Thread(target=o.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        server.start()
        path = Path(tmp) / "output"
        try:
            final, elapsed = invoke(binary, o, path, case == "pause")
            require(final["reused_bytes"] == 0, "Unexpected reuse in fresh directory")
            if candidate:
                for key in ("restarts", "replayed_bytes", "handoffs"):
                    require(isinstance(final.get(key), int), "Missing counter " + key)
            if case == "pause":
                extra = validate_recovery(o, final)
                cached = final["bytes"]
                require(cached >= MIB and cached % MIB == 0, "Pause retained unsynced fragments")
                o.case = "healthy"
                o.release.set()
                resumed, _ = invoke(binary, o, path)
                require(resumed["reused_bytes"] == cached and resumed["new_bytes"] == o.size - cached,
                        "Resume did not reuse exactly the confirmed blocks")
                return {"verified_resume_B": cached, **extra, "sha256": o.digest}
        finally:
            o.shutdown_sends.set()
            o.release.set()
            o.shutdown()
            server.join(timeout=2)
        with o.cv:
            require(o.cv.wait_for(lambda: all(r.closed for r in o.spans), timeout=2),
                    "Unfinished response threads")
        require(o.requests[0][1] in {r.port for r in o.spans}, "Probe connection was not reused")
        require(len(o.chunks()) == len(o.spans) and all(tag == o.tag for _, _, tag in o.chunks()),
                "Missing If-Range validator")
        extra = {}
        if candidate and (case in (*PAIRED, "modest") or (case == "persistent" and final["restarts"])):
            extra = validate_recovery(o, final)
            if case == "modest":
                require(extra["recovered_offset"] == MIB, "Modest rate lost a complete block")
            if case == "persistent":
                require(any(r.degraded for r in o.spans if r.port != o.spans[0].port),
                        "Replacement did not inherit persistent slowdown")
        elif candidate:
            require(final["restarts"] == final["replayed_bytes"] == final["handoffs"] == 0,
                    f"Unnecessary restart in {case}")
            require(len({r.port for r in o.spans}) == o.workers, "Healthy socket replaced")
            if case == "startup":
                require(o.startup, "Did not exercise delayed headers")
            if case in ("brief", "near-end", "common", "persistent"):
                require(sum(r.degraded for r in o.spans) == o.workers, "Dip not exercised")
        else:
            require(any(r.degraded for r in o.spans), "Baseline loss not exercised")
        wire_extra = sum(r.sent for r in o.spans) - o.size
        require(0 <= wire_extra <= MIB + 2 * BURST, f"Excess network overhead {wire_extra}B")
        if candidate and not final["restarts"]:
            require(wire_extra == 0, "Unexpected duplicate payload without a restart")
        return {"seconds": round(elapsed, 4), "MiB_s": round(o.size / MIB / elapsed, 3),
                "requests": len(o.requests), "connections": len({r.port for r in o.spans}),
                "extra_B": wire_extra, "sha256": o.digest,
                **{k: final[k] for k in ("restarts", "replayed_bytes", "handoffs") if k in final}, **extra}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", type=Path, default=ROOT / "target/baseline-0.2")
    p.add_argument("--candidate", type=Path, default=ROOT / "target/release/fastdl-rs")
    p.add_argument("--pairs", type=int, default=3)
    p.add_argument("--case", choices=(*PAIRED, *CONTROLS, "controls"), action="append")
    p.add_argument("--baseline-only", action="store_true", help="Exercise old CLI on the paired cases")
    args = p.parse_args()
    if args.pairs < 1:
        p.error("--pairs must be positive")
    cases = args.case or [*PAIRED, "controls"]
    binaries = {"old": args.baseline.resolve(), "new": args.candidate.resolve()}
    for name, path in binaries.items():
        if (name == "new" and args.baseline_only) or (name == "old" and not set(PAIRED).intersection(cases)):
            continue
        with path.open("rb") as f:
            print(json.dumps({"engine": name, "binary_sha256": hashlib.file_digest(f, "sha256").hexdigest()}),
                  flush=True)
    for case in PAIRED:
        if case not in cases:
            continue
        timings = {"old": [], "new": []}
        for index in range(args.pairs if case == "single" else 1):
            order = ["old"] if args.baseline_only else (["old", "new"] if index % 2 == 0 else ["new", "old"])
            hashes = set()
            for engine in order:
                onset = ONSET[index % len(ONSET)]
                result = trial(binaries[engine], case, onset, engine == "new")
                hashes.add(result["sha256"])
                timings[engine].append(result["seconds"])
                print(json.dumps(dict(case=case, pair=index + 1, engine=engine,
                                      onset_B=0 if case == "keepalive" else onset, **result)), flush=True)
            require(len(hashes) == 1, "Different origin data in a comparison")
        if timings["new"]:
            old, new = (statistics.median(timings[k]) for k in ("old", "new"))
            print(json.dumps(dict(case=case, median_seconds={"old": old, "new": new},
                                  speedup=round(old / new, 3))), flush=True)
    if not args.baseline_only:
        for case in CONTROLS:
            if case in cases or "controls" in cases:
                result = trial(binaries["new"], case, ONSET[0], True)
                print(json.dumps(dict(case=case, **result)), flush=True)


if __name__ == "__main__":
    main()
