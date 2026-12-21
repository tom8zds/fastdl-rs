"""Exercise one native pooled worker against a loopback HTTP fixture.

    python3 -B tests/worker_fd.py --binary target/release/fastdl-rs

The worker is a direct child process. The fixture uses an authenticated Unix
socket for descriptor passing and a numeric loopback HTTP origin. No daemon,
network setup, or external address is touched.
"""
from __future__ import annotations

import argparse
import array
from contextlib import contextmanager
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parent.parent


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        ranged = self.path != "/whole"
        self.send_response(206 if ranged else 200)
        if ranged:
            self.send_header("Content-Range", "bytes 1-2/4")
            self.send_header("ETag", '"changed"' if self.path == "/bad" else '"v1"')
        self.send_header("Content-Length", "2" if ranged else "5")
        self.end_headers()
        if self.path == "/hold":
            self.wfile.write(b"z")
            self.connection.settimeout(12)
            self.connection.recv(1)  # Wait for the reader to stop or disappear.
            self.close_connection = True
        else:
            self.wfile.write(b"xy" if ranged else b"hello")


def worker_environment():
    # The fixture deliberately stays in numeric-loopback mode. A production
    # source address or interface must never leak into this child.
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
           "FASTDL_RS_LOCAL_WORKERS": "1"}
    return env


@contextmanager
def fixture(binary, sock):
    args = [str(binary), "pool-worker", str(sock)]
    origin_cmd = [sys.executable, "-B", "-u", "-", "--origin"]
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(sock))
        listener.listen(1)
        listener.settimeout(15)
        worker = subprocess.Popen(
            args,
            env=worker_environment(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        origin = None
        try:
            challenge = (uuid.uuid4().hex + "\n").encode()
            worker.stdin.write(challenge)
            worker.stdin.flush()
            channel, _ = listener.accept()
            with channel:
                channel.settimeout(5)
                assert channel.recv(len(challenge), socket.MSG_WAITALL) == challenge
                sock.unlink()
                with Path(__file__).open("rb") as script:
                    origin = subprocess.Popen(
                        origin_cmd, stdin=script, stdout=subprocess.PIPE
                    )
                url = origin.stdout.readline().decode().strip()
                assert url.startswith("http://127.0.0.1:")
                yield worker, channel, url
        finally:
            if worker.stdin is not None:
                worker.stdin.close()
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=10)
            if worker.stdout is not None:
                worker.stdout.close()
            if worker.stderr is not None:
                worker.stderr.close()
            if origin is not None:
                if origin.poll() is None:
                    origin.kill()
                origin.wait(timeout=10)
                origin.stdout.close()


def released(path):
    # Linux flock locks the open file description. Our writer has already
    # closed its copy, so this tests the lifetime of the worker's exact FD.
    with path.open("rb") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
    return True


def run(binary, tmp):
    with fixture(binary, tmp / "worker.sock") as (worker, channel, url):
        def send(frame, path=None):
            if path is not None:
                fd = os.open(path, os.O_WRONLY | os.O_NOFOLLOW)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    rights = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))]
                    assert channel.sendmsg([b"F"], rights) == 1
                finally:
                    os.close(fd)
            worker.stdin.write(json.dumps(frame).encode() + b"\n")
            worker.stdin.flush()

        def event():
            return json.loads(worker.stdout.readline())

        def terminal():
            while True:
                response = event()
                if "Progress" not in response:
                    return response

        def span(path):
            return {"Range": {"url": url + path, "start": 1, "end": 2,
                              "size": 4, "validator": '"v1"'}}

        first, second = tmp / "a.part", tmp / "b.part"
        first.write_bytes(b"....")
        second.write_bytes(b"____")
        send({"Probe": {"url": url + "/whole"}})
        assert terminal() == {"Tiny": {"hex": b"hello".hex()}}
        send(span("/data"), first)
        assert terminal() == {"Done": {"bytes": 2}}
        assert first.read_bytes() == b".xy." and released(first)
        send("Yield")  # Late control after the previous task has completed.
        assert terminal() == "Yielded"
        send(span("/bad"), second)
        assert "Error" in terminal() and released(second)
        assert second.read_bytes() == b"____"
        send(span("/hold"), second)
        assert event()["Progress"]["bytes"] == 0
        assert event()["Progress"]["bytes"] == 1 and not released(second)
        send("Yield")
        assert terminal() == "Yielded" and released(second)
        assert second.read_bytes() == b"_z__"
        send({"Whole": {"url": url + "/whole", "size": 5}}, second)
        assert terminal() == {"Done": {"bytes": 5}} and released(second)
        assert first.read_bytes() == b".xy." and second.read_bytes() == b"hello"
        # Simulate a dead coordinator with an open descriptor pipe.
        send(span("/hold"), first)
        assert event()["Progress"]["bytes"] == 0 and not released(first)
        channel.close()
        assert worker.wait(timeout=8) == 0 and released(first)
        assert second.read_bytes() == b"hello"
    print("PASS native loopback: one process, two files, Done/Error/Yield release and orphan cleanup")


def timeout(*_):
    raise TimeoutError("FD transport smoke exceeded deadline")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run these checks with assertions enabled")
    if sys.argv[1:] == ["--origin"]:
        with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as http:
            print("http://127.0.0.1:" + str(http.server_port), flush=True)
            http.serve_forever()
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--binary", type=Path, default=ROOT / "target/release/fastdl-rs")
        args = parser.parse_args()
        signal.signal(signal.SIGALRM, timeout)
        signal.alarm(45)
        with tempfile.TemporaryDirectory(prefix="fastdl-fd-", dir="/tmp") as folder:
            run(args.binary.resolve(strict=True), Path(folder))
