"""Local-only CLI submission and response validation checks.

python3 -B tests/add_test.py --bin-dir target/release
"""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import threading
import time

from fixture_http import Fixture, MIB
from rpc import isolated_daemon, rest_client

ROOT = Path(__file__).resolve().parent.parent
SIGNATURE = secrets.token_hex(16)


@contextmanager
def running(server):
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    with server:
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join(timeout=3)


def run(cli, home, port, *args, stdin=None, token=None, success=False):
    # Invalid proxy makes a missed no_proxy() observable without leaving loopback.
    env = {"HOME": str(home), "PATH": "", "HTTP_PROXY": "http://127.0.0.1:1",
           "ALL_PROXY": "http://127.0.0.1:1", "NO_PROXY": ""}
    if token is not None:
        path = home / "cli-token"
        path.write_text(token)
        path.chmod(0o600)
        env["FASTDL_RS_TOKEN_FILE"] = str(path)
    result = subprocess.run([cli, "add", "--port", str(port), *args], env=env,
                            input=stdin or "", text=True, capture_output=True, timeout=12)
    for text in result.stdout, result.stderr:
        assert SIGNATURE not in text and (token is None or token not in text)
    if success:
        assert result.returncode == 0 and not result.stderr
        assert re.fullmatch("[0-9a-f]{16}\n", result.stdout)
        return result.stdout.strip()
    assert result.returncode != 0 and not result.stdout and result.stderr


def smoke(cli, daemon, home):
    with running(Fixture(size=2 * MIB + 37)) as origin, isolated_daemon(daemon, home) as (base, secret, _):
        api = rest_client(base, secret)
        api("login", {"token": secret})
        port = int(base.rsplit(":", 1)[1])
        signed = origin.url + "?sig=" + SIGNATURE
        folder = home / "custom output"
        run(cli, home, port, "--stdin-url", stdin=signed, token=secrets.token_hex(32))
        run(cli, home, port, "--stdin-url", "--out", "../bad", stdin=signed, token=secret)
        run(cli, home, port, "--stdin-url", stdin="file:///tmp/" + SIGNATURE, token=secret)
        assert api("state")["jobs"] == []
        gid = run(cli, home, port, "--stdin-url", "--dir", str(folder), "--out", "first.bin",
                  stdin=signed + "\n", token=secret, success=True)
        default = home / ".local/share/fastdl-web/access-token"
        default.parent.mkdir(parents=True, exist_ok=True)
        default.write_text(secret + "\n")
        default.chmod(0o600)
        gid2 = run(cli, home, port, origin.url, "--dir", "~/custom output", "--out", "second.bin",
                   success=True)
        assert gid != gid2
        until = time.monotonic() + 12
        while True:
            jobs = api("state")["jobs"]
            assert {j["id"][:16] for j in jobs} == {gid, gid2}
            assert SIGNATURE not in json.dumps(jobs)
            if all(j["state"] == "completed" for j in jobs):
                break
            assert time.monotonic() < until and all(j["state"] != "failed" for j in jobs)
            time.sleep(0.05)
        assert all((folder / f"{n}.bin").read_bytes() == origin.data for n in ("first", "second"))
    print("PASS CLI add via stdin and positional URL, both token locations, custom files and exact GIDs")


class BadReply(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        s = self.server
        packet = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        s.requests.append((self.path, packet["method"]))
        secret, urls, _ = packet["params"]
        leak = secret + urls[0]
        reply = {"jsonrpc": "2.0", "id": 1}
        if s.case == "error":
            reply["error"] = {"message": leak}
        elif s.case == "wrong-id":
            reply.update(id=2, result="0123456789abcdef")
        elif s.case == "oversized":
            reply.update(result="0123456789abcdef", padding="0" * 32768)
        else:
            reply["result"] = leak
        body = json.dumps(reply).encode()
        self.send_response(307 if s.case == "redirect" else 200)
        if s.case == "redirect":
            self.send_header("Location", "/should-never-be-called")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def failures(cli, home):
    with running(ThreadingHTTPServer(("127.0.0.1", 0), BadReply)) as fake:
        for case in ["error", "wrong-id", "oversized", "bad-gid", "redirect"]:
            fake.case, fake.requests = case, []
            run(cli, home, fake.server_port, "--stdin-url",
                stdin="http://127.0.0.1/file?sig=" + SIGNATURE, token=secrets.token_hex(32))
            assert fake.requests == [("/jsonrpc", "aria2.addUri")]
    print("PASS loopback RPC privacy, response bounds, mismatched ID, invalid GID and no redirects")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run these checks with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    binaries = parser.parse_args().bin_dir.resolve()
    with tempfile.TemporaryDirectory(prefix="fastdl-add-") as tmp:
        smoke(binaries / "fastdl-rs", binaries / "fastdl-web-rs", Path(tmp))
        failures(binaries / "fastdl-rs", Path(tmp))
