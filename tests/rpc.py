#!/usr/bin/env python3
"""End-to-end checks for FastDL Rust's aria2 adapter. Uses private temporary state and loopback only."""
import argparse
import contextlib
import http.cookiejar
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

from fixture_http import Fixture, Handler, MIB

ROOT = Path(__file__).resolve().parents[1]
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


@contextlib.contextmanager
def isolated_daemon(binary, home, workers=2):
    secret = secrets.token_hex(32)
    tokenfile = home / "rpc-token"
    tokenfile.write_text(secret)
    tokenfile.chmod(0o600)
    env = {k: v for k, v in os.environ.items() if not k.startswith("FASTDL_")}
    env.update(HOME=str(home), FASTDL_RS_STATE=str(home / "state"),
               FASTDL_RS_TOKEN_FILE=str(tokenfile), FASTDL_RS_LOCAL_WORKERS=str(workers),
               NO_PROXY="*", no_proxy="*")
    with socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        addr = "127.0.0.1:" + str(port.getsockname()[1])
    base = "http://" + addr
    with subprocess.Popen([binary, "--listen", addr], env=env, stdin=subprocess.DEVNULL) as proc:
        try:
            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError("FastDL Rust daemon failed to start")
                try:
                    with HTTP.open(base + "/api/session", timeout=1) as response:
                        assert not json.load(response)["authenticated"]
                    break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError("Timed out waiting for FastDL Rust")
            yield base, secret, proc
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                raise


def exercise(base, secret, home, source):
    auth = "token:" + secret
    endpoint = base + "/jsonrpc"

    def post(data):
        raw = data if isinstance(data, bytes) else json.dumps(data).encode()
        req = urllib.request.Request(endpoint, data=raw, headers={"Content-Type": "application/json"})
        with HTTP.open(req, timeout=5) as response:
            assert response.headers.get("Access-Control-Allow-Origin") == "*"
            raw = response.read()
            assert secret.encode() not in raw
            return json.loads(raw) if raw else None

    def packet(method, *params, rid=1):
        return {"jsonrpc": "2.0", "id": rid, "method": method, "params": params}

    def rpc(method, *params):
        result = post(packet("aria2." + method, auth, *params))
        if "error" in result:
            raise RuntimeError(result["error"]["message"])
        assert result["id"] == 1 and result["jsonrpc"] == "2.0"
        return result["result"]

    def wait_for(gid, status, timeout=12):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            row = rpc("tellStatus", gid)
            if row["status"] == status:
                return row
            if row["status"] == "error":
                raise RuntimeError(row["errorMessage"])
            time.sleep(0.05)
        raise RuntimeError("Timed out waiting for " + status)

    with HTTP.open(urllib.request.Request(endpoint, method="OPTIONS"), timeout=5) as response:
        assert response.status == 204
    assert post(b"{")["error"]["code"] == -32700
    assert post([])["error"]["code"] == -32600
    assert post(packet("aria2.getGlobalStat"))["error"]["message"] == "Unauthorized"
    assert post(packet("aria2.unsupported", auth))["error"]["code"] == -32601
    assert post(packet("aria2.tellWaiting", auth, 0, -1))["error"]["code"] == -32602
    notice = packet("aria2.getVersion", auth)
    del notice["id"]
    responses = post([packet("aria2.getVersion", auth, rid="a"), notice,
                      packet("aria2.getGlobalStat", auth, rid="b")])
    assert [r["id"] for r in responses] == ["a", "b"]
    assert responses[1]["result"]["numActive"] == "0"
    calls = [{"methodName": "aria2.getGlobalStat", "params": [auth]},
             {"methodName": "aria2.addUri", "params": ["token:invalid", [source.url]]},
             {"methodName": "system.multicall", "params": [[]]}]
    multi = post(packet("system.multicall", calls))["result"]
    assert multi[0][0]["numWaiting"] == "0"
    assert multi[1]["message"] == "Unauthorized" and multi[2]["code"] == -32602
    assert rpc("getSessionInfo") == rpc("getSessionInfo")
    assert "aria2.addUri" in post(packet("system.listMethods"))["result"]
    print("PASS RPC authorization, batch, multicall, preflight, errors")
    assert rpc("getGlobalOption")["max-concurrent-downloads"] == "2"
    for bad in ("0", "3", "2.5", "invalid"):
        assert "error" in post(packet("aria2.changeGlobalOption", auth, {"max-concurrent-downloads": bad}))
    # The deletion tests require one running download and one waiting.
    assert rpc("changeGlobalOption", {"max-concurrent-downloads": "1"}) == "OK"
    assert rpc("getGlobalOption")["max-concurrent-downloads"] == "1"
    target = str(home / "test downloads")
    assert rpc("changeGlobalOption", {"dir": target}) == "OK"
    assert rpc("getGlobalOption")["dir"] == target
    assert "error" in post(packet("aria2.addUri", auth, [source.url], {"header": ["unsupported"]}))
    assert "error" in post(packet("aria2.addUri", auth, [source.url], {"out": "../bad"}))
    first = rpc("addUri", [source.url], {"out": "first.bin", "pause": "true"})
    second = rpc("addUri", [source.url], {"out": "second.bin", "pause": "true"}, 0)
    assert re.fullmatch("[a-f0-9]{16}", first)
    assert rpc("getUris", first)[0]["uri"] == source.url
    assert rpc("tellWaiting", -1, 2, ["gid"]) == [{"gid": first}, {"gid": second}]
    assert rpc("changePosition", first, -1, "POS_CUR") == 0
    assert rpc("tellWaiting", 0, 2, ["gid"]) == [{"gid": first}, {"gid": second}]
    assert rpc("changePosition", first, 0, "POS_END") == 1
    assert rpc("changeOption", second, {"out": "renamed.bin"}) == "OK"
    assert rpc("getFiles", second)[0]["path"] == target + "/renamed.bin"
    assert rpc("getOption", second) == {"dir": target, "out": "renamed.bin"}
    assert rpc("remove", second) == second
    assert rpc("tellStatus", second, ["status"]) == {"status": "removed"}
    assert "error" in post(packet("aria2.removeDownloadResult", auth, first))
    print("PASS RPC queue ordering, custom paths, option changes, cancellation")
    source.mode = "hold"
    assert rpc("unpause", first) == first
    wait_for(first, "active")
    with source.cv:
        assert source.cv.wait_for(lambda: len(source.chunks()) >= 2, timeout=8)
    assert rpc("tellActive", ["gid"]) == [{"gid": first}]
    # The fixture lets only the first HTTP request finish. One request may
    # now cover multiple storage blocks. RPC must always report fixed pieces.
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        active = rpc("tellStatus", first)
        if int(active.get("bitfield") or "0", 16):
            break
        time.sleep(0.05)
    pieces = (source.size + MIB - 1) // MIB
    assert active["pieceLength"] == str(MIB) and active["numPieces"] == str(pieces)
    assert int(active["bitfield"], 16) > 0
    assert rpc("pause", first) == first
    paused = wait_for(first, "paused")
    saved = int(paused["completedLength"])
    assert 0 < saved < source.size and saved % MIB == 0
    assert paused["downloadSpeed"] == paused["connections"] == "0"
    assert paused["pieceLength"] == str(MIB) and paused["numPieces"] == str(pieces)
    padded = ((pieces + 7) // 8) * 8
    bits = format(int(paused["bitfield"], 16), f"0{padded}b")
    assert bits == ("1" * (saved // MIB)).ljust(padded, "0")
    source.release.set()
    assert rpc("unpause", first) == first
    result = wait_for(first, "complete")
    assert result["completedLength"] == result["totalLength"] == str(source.size)
    assert result["pieceLength"] == str(MIB) and result["numPieces"] == str(pieces)
    assert format(int(result["bitfield"], 16), f"0{padded}b") == ("1" * pieces).ljust(padded, "0")
    assert result["downloadSpeed"] == "0"
    assert (Path(target) / "first.bin").read_bytes() == source.data
    assert rpc("tellStopped", -1, 2, ["gid"]) == [{"gid": first}, {"gid": second}]
    assert rpc("removeDownloadResult", first) == "OK"
    assert rpc("purgeDownloadResult") == "OK"
    assert rpc("tellStopped", 0, 10) == []
    assert (Path(target) / "first.bin").exists()
    print("PASS RPC pause/resume, stable pieces and bitfield, file integrity, history removal")


def rest_client(base, secret):
    web = urllib.request.build_opener(
        urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
    )

    def api(action, data=None, error=None):
        request = urllib.request.Request(
            f"{base}/api/{action}",
            data=json.dumps(data).encode() if data is not None else None,
            headers={"Content-Type": "application/json", "X-FastDL": "1"},
        )
        try:
            with web.open(request, timeout=8) as response:
                assert error is None, f"{action} unexpectedly succeeded"
                raw = response.read()
                assert secret.encode() not in raw
                return json.loads(raw)
        except urllib.error.HTTPError as exc:
            if exc.code != error:
                raise
            exc.close()

    return api


def exercise_deletion(base, secret, home, source):
    api = rest_client(base, secret)

    def wait_for(job_id, state=None):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            jobs = api("state")["jobs"]
            job = next((j for j in jobs if j["id"] == job_id), None)
            if state is None and job is None:
                return
            if job and job["state"] == "failed":
                raise AssertionError(job["error"])
            if job and job["state"] == state:
                if state != "running" or "2" in (job.get("chunks") or {}).get("states", ""):
                    return job
            time.sleep(0.05)
        raise AssertionError(f"Job did not reach state {state}")

    api("delete", {"id": "0" * 32}, error=401)
    api("login", {"token": secret})
    folder = home / "delete tests"
    folder.mkdir()
    keep = folder / "unrelated.txt"
    keep.write_text("keep")
    name = "original.bin"
    target = folder / name
    payload = {"url": source.url, "directory": str(folder), "name": name}
    source.mode = "hold"
    source.release.clear()
    first = api("download", payload)["id"]
    wait_for(first, "running")
    queued = api("download", dict(payload, name="queued.bin"))["id"]
    wait_for(queued, "queued")
    assert not api("delete", {"id": queued})["pending"]
    wait_for(queued)
    assert api("delete", {"id": first})["pending"]
    wait_for(first)
    assert not target.exists() and list(folder.glob(".fastdl-rs-*/data.part"))
    source.release.set()
    resumed = api("download", payload)["id"]
    complete = wait_for(resumed, "completed")
    assert complete["reused_bytes"] > 0
    # Resuming a clean, local transfer starts a new attempt. Saved bytes do
    # not count as replay, and the UI snapshots agree with the full record.
    compact = next(j for j in api("state?compact=1")["jobs"] if j["id"] == resumed)
    for key in ("restarts", "replayed_bytes", "handoffs"):
        assert type(complete[key]) is int and type(compact[key]) is int
        assert complete[key] == compact[key] == 0
    assert complete["new_bytes"] + complete["reused_bytes"] == source.size
    api("delete", {"id": resumed, "discard_partial": True}, error=400)
    assert not api("delete", {"id": resumed})["pending"]
    wait_for(resumed)
    assert target.read_bytes() == source.data
    for state in ("paused", "running"):
        source.release.clear()
        job = api("download", dict(payload, name=state + ".bin"))["id"]
        wait_for(job, "running")
        if state == "paused":
            api("pause", {"id": job})
            paused = wait_for(job, state)
            assert not paused["worker_progress"] and "1" not in paused["chunks"]["states"]
        assert list(folder.glob(".fastdl-rs-*/data.part"))
        response = api("delete", {"id": job, "discard_partial": True})
        assert response["pending"] == (state == "running")
        wait_for(job)
        source.release.set()
        assert set(folder.iterdir()) == {keep, target}
        assert keep.read_text() == "keep" and target.read_bytes() == source.data
    print("PASS authenticated queue deletion, stop before removal, resume and safe partial discard")


class BrowserHandler(Handler):
    """Let the browser observe several live progress samples per task."""

    def write_payload(self, start, stop, chunk):
        if not chunk or not self.path.endswith("?parallel=1"):
            return super().write_payload(start, stop, chunk)
        step = MIB // 16
        for pos in range(start, stop, step):
            time.sleep(1 / 24)
            self.wfile.write(self.server.data[pos:min(stop, pos + step)])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target" / "debug")
    parser.add_argument("--browser", action="store_true", help="Also run the optional Playwright UI test")
    args = parser.parse_args()
    binary = args.bin_dir.resolve() / "fastdl-web-rs"
    with tempfile.TemporaryDirectory(prefix="fastdl-rpc-") as temp, Fixture(size=12*MIB + 31, handler=BrowserHandler) as src:
        listener = threading.Thread(target=src.serve_forever, daemon=True)
        listener.start()
        try:
            home = Path(temp)
            with isolated_daemon(binary, home) as (base, secret, _):
                exercise(base, secret, home, src)
                exercise_deletion(base, secret, home, src)
                if args.browser:
                    src.release.clear()
                    src.requests.clear()
                    src.mode = "ranges"
                    payload = json.dumps({"base": base, "secret": secret, "url": src.url, "home": temp})
                    subprocess.run(["node", str(ROOT / "tests" / "rpc_browser.cjs")],
                                   input=payload, text=True, check=True, timeout=90)
        finally:
            src.release.set()
            src.shutdown()
            listener.join()


if __name__ == "__main__":
    main()
