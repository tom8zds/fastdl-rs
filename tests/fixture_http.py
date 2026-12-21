"""Local, deterministic HTTP/1.1 object server used by the FastDL regression and A/B tests."""

from __future__ import annotations

import hashlib
import random
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MIB = 1024 * 1024
BENCH_SIZE = 64 * MIB + 137
PATH = "/fixture.bin"


def payload(size: int, version: int = 1) -> bytes:
    # A non-power-of-two period detects accidentally reordered 4 or 16 MiB ranges.
    block = random.Random(0xFACE + version).randbytes(65521)
    return (block * (size // len(block) + 1))[:size]


class Fixture(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 32

    def __init__(self, port=0, size=BENCH_SIZE, handler=None):
        super().__init__(("127.0.0.1", port), handler or Handler)
        self.url = f"http://127.0.0.1:{self.server_port}{PATH}"
        self.size = size
        self.change_version(1)
        self.mode = "ranges"
        self.requests = []
        self.cv = threading.Condition()
        self.release = threading.Event()
        self.transient_sent = False
        self.partial = None
        self.finished = []
        self.later_range = threading.Event()

    def change_version(self, version):
        self.data = payload(self.size, version)
        self.digest = hashlib.sha256(self.data).hexdigest()
        self.tag = f'"v{version}"'

    def record(self, entry):
        with self.cv:
            self.requests.append(entry)
            self.cv.notify_all()

    def chunks(self):
        # Probes in 0.1 and 0.2 use different lengths. Only scheduled ranges
        # carry the If-Range validator, including a possible single-byte tail.
        return [entry for entry in self.requests if entry[0] is not None and entry[2] is not None]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def handle(self):
        try:
            super().handle()
        except (ConnectionError, TimeoutError):
            # Probe responses can be ignored after headers. Cancellation also disconnects.
            pass

    def do_GET(self):
        s = self.server
        if self.path.split("?", 1)[0] != PATH:
            return self.send_error(404)
        raw = self.headers.get("Range")
        requested = None
        if raw:
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", raw)
            if not match:
                return self.send_error(400)
            requested = tuple(map(int, match.groups()))
        validator = self.headers.get("If-Range")
        s.record((requested, self.client_address[1], validator))
        mode = "hold" if self.path.endswith("?hold=1") else s.mode
        if mode == "host-redirect":
            self.send_response(302)
            self.send_header("Location", f"http://localhost:{s.server_port}/fixture.bin")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if mode == "redirect" and "new=1" not in self.path:
            self.send_response(302)
            self.send_header("Location", "/fixture.bin?new=1")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if requested and (requested[0] >= s.size or requested[1] < requested[0]):
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{s.size}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        chunk = requested is not None and validator is not None
        tag = s.tag
        if chunk and mode == "tail-hold" and requested[1] == s.size - 1:
            if not s.release.wait(15):
                return self.send_error(504)
        if chunk and mode == "hole" and requested[0] == 0:
            if not s.release.wait(15):
                return self.send_error(504)
        if chunk and mode == "out-of-order" and requested[0] == 0:
            if not s.later_range.wait(8):
                return self.send_error(504)
        if chunk and mode == "partial-hold" and requested[0] != 0:
            if not s.release.wait(15):
                return self.send_error(504)
        if chunk and mode == "hold" and requested[0] != 0:
            if not s.release.wait(15):
                return self.send_error(504)
        if chunk and mode == "once" and requested[0] == 0 and not s.transient_sent:
            s.transient_sent = True
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        use_range = requested and mode not in ("ignore", "unknown-size") and validator in (None, tag)
        if chunk and mode == "lost-validator":
            use_range = False
            tag = '"changed"'
        if use_range:
            start = requested[0]
            end = min(s.size - 1, requested[1])
            self.send_response(206)
            shift = int(chunk and mode == "wrong-offset")
            size = s.size + int(chunk and mode == "wrong-size")
            self.send_header("Content-Range", f"bytes {start + shift}-{end + shift}/{size}")
            if chunk and mode == "wrong-tag":
                tag = '"changed"'
            if chunk and mode == "encoding":
                self.send_header("Content-Encoding", "gzip")
        else:
            start, end = 0, s.size - 1
            self.send_response(200)
        if mode != "no-tag":
            self.send_header("ETag", ("W/" if mode == "weak-tag" else "") + tag)
        self.send_header("Content-Type", "application/octet-stream")
        if mode == "unknown-size":
            self.send_header("Connection", "close")
            self.close_connection = True
        else:
            self.send_header("Content-Length", str(end - start + 1))
        self.end_headers()
        if mode == "short" and chunk:
            self.close_connection = True
            end -= 1
        if chunk and mode in ("partial", "partial-hold") and start == 0 and s.partial is None:
            # One full block plus a short fragment from the next. A retry or
            # resume must keep the first block only and fetch the rest.
            end = min(end - 1, MIB + 137 - 1)
            self.close_connection = True
            s.partial = end + 1
        self.write_payload(start, end + 1, chunk)
        if chunk and not self.close_connection:
            with s.cv:
                s.finished.append((start, end))
                if start:
                    s.later_range.set()
                s.cv.notify_all()

    def write_payload(self, start, stop, chunk):
        self.wfile.write(memoryview(self.server.data)[start:stop])


if __name__ == "__main__":
    # A/B mode runs in a local process and binds its loopback only.
    with Fixture() as fixture:
        print(fixture.url, fixture.size, fixture.digest, flush=True)
        fixture.serve_forever()
