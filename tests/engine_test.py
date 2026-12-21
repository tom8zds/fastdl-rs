"""Black-box CLI checks. Uses only an in-process loopback origin and local workers.

Build fastdl-rs, then run python3 tests/engine_test.py -v.
FASTDL_RS_BIN selects a different binary, for instance the debug build.
"""
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.dont_write_bytecode = True
from fixture_http import Fixture, MIB

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("FASTDL_RS_BIN", ROOT / "target/release/fastdl-rs")).resolve()
WORKERS = 3
BASELINE = Path(os.environ.get("FASTDL_RS_BASELINE", ROOT / "target/baseline-0.1")).resolve()
CHUNK = 4 * MIB  # storage piece length in the old Rust version
SECRET = "test-secret-do-not-log"
SIZE = CHUNK * 7 + 137


class CliTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not BIN.is_file():
            raise RuntimeError("Build the release binary or set FASTDL_RS_BIN.")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="fastdl-rs-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.out = self.root / "output with spaces.bin"
        self.env = dict(os.environ, FASTDL_RS_LOCAL_WORKERS=str(WORKERS), HOME=self.temp.name)
        self.server = Fixture(size=SIZE)
        server_thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        server_thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.addCleanup(self.server.release.set)
        self.url = self.server.url + "?token=" + SECRET

    def start(self, via_stdin=True, binary=BIN):
        args = ["--stdin-url", "--output-file", self.out] if via_stdin else [self.url, self.out]
        p = subprocess.Popen(
            [binary, "get", "--json", *args], env=self.env, cwd=self.root, start_new_session=True,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        self.addCleanup(self.stop, p)
        if via_stdin:
            p.stdin.write(self.url + "\n")
        p.stdin.close()
        p.stdin = None
        return p

    @staticmethod
    def stop(p):
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        p.communicate(timeout=5)

    def finish(self, p, expect_success=True, timeout=20):
        stdout, stderr = p.communicate(timeout=timeout)
        self.assertNotIn(SECRET, stdout + stderr)
        self.assertEqual(p.returncode == 0, expect_success, stderr[-1500:] or stdout[-1500:])
        progress = [json.loads(line) for line in stdout.splitlines() if line.strip()]
        events = [event for event in progress if event.get("event") == "progress"]
        if expect_success:
            self.assertTrue(events, stdout[-1500:])
            self.assertEqual(events[-1]["bytes"], self.server.size)
            self.assertEqual(events[-1]["total"], self.server.size)
            self.assertEqual(events[-1]["reused_bytes"] + events[-1]["new_bytes"], self.server.size)
            with self.out.open("rb") as f:
                self.assertEqual(hashlib.file_digest(f, "sha256").hexdigest(), self.server.digest)
        return events

    def test_exact_ranges_tail_reuse_and_metrics(self):
        final = self.finish(self.start(via_stdin=False))[-1]
        self.assertEqual(final["reused_bytes"], 0)
        self.assertEqual(final["new_bytes"], SIZE)
        chunks = self.server.chunks()
        self.assert_coverage(chunks)
        self.assertLessEqual(len({port for _, port, _ in chunks}), WORKERS)
        self.assertLess(len(chunks), final["chunks"]["count"])
        self.assertEqual(final["chunks"]["chunk_bytes"], MIB)
        self.assertEqual(final["chunks"]["states"], "2" * ((SIZE + MIB - 1) // MIB))
        self.assertNotIn((SIZE - 137, SIZE - 1), [r for r, _, _ in chunks])
        self.assertFalse(list(self.root.glob(".fastdl-rs-*")))

    def assert_coverage(self, chunks, offset=0):
        # Compare byte coverage, not request count. Coalescing and order can
        # legitimately vary with measured worker rate and the tail policy.
        for (start, end), _, tag in sorted(chunks):
            self.assertEqual(tag, self.server.tag)
            self.assertEqual(start, offset, "unexpected gap or duplicate data")
            self.assertGreaterEqual(end, start)
            self.assertEqual(start % MIB, 0)
            offset = end + 1
        self.assertEqual(offset, self.server.size)

    def test_exact_boundary_and_short_tail(self):
        for size in (MIB, 4 * MIB + 1, 64 * MIB + 137):
            with self.subTest(size=size):
                self.server.size = size
                self.server.change_version(2)
                self.server.requests.clear()
                self.out = self.root / str(size)
                final = self.finish(self.start())[-1]
                self.assertEqual(final["new_bytes"], size)
                rows = self.server.chunks()
                self.assert_coverage(rows)
                if size % MIB:
                    self.assertNotIn((size - size % MIB, size - 1), [r for r, _, _ in rows])

    def test_small_files_use_a_single_verified_request(self):
        for size, mode in [(1, "ranges"), (201, "ranges"), (16384, "ranges"), (997, "ignore")]:
            with self.subTest(size=size, mode=mode):
                self.server.size = size
                self.server.mode = mode
                self.server.change_version(2)
                self.server.requests.clear()
                self.out = self.root / f"tiny-{size}"
                final = self.finish(self.start())[-1]
                self.assertEqual(final["new_bytes"], size)
                self.assertEqual(len(self.server.requests), 1)
                self.assertEqual(self.server.requests[0][0], (0, 16383))
                self.assertIsNone(self.server.requests[0][2])
                self.assertFalse(self.server.chunks())

    def test_direct_write_and_publish_preserve_inode(self):
        # Hold the head of the file back. A later range must already be at its
        # final offset in the same inode ultimately published under the new name.
        self.server.mode = "hole"
        proc = self.start()
        with self.server.cv:
            self.assertTrue(self.server.cv.wait_for(lambda: self.server.finished, timeout=5))
            offset = self.server.finished[0][0]
        self.assertGreater(offset, 0)
        self.assertFalse(self.out.exists())
        (partial,) = self.root.glob(".fastdl-rs-*/data.part")
        with partial.open("rb", buffering=0) as f:
            stat = os.fstat(f.fileno())
            self.assertEqual(stat.st_size, self.server.size)
            self.assertEqual(f.read(4096), bytes(4096))
            want = self.server.data[offset:offset + 4096]
            deadline = time.monotonic() + 1
            while os.pread(f.fileno(), len(want), offset) != want:
                if time.monotonic() > deadline:
                    self.fail("Later range missing from final offset in partial file")
                time.sleep(0.01)
            self.server.release.set()
            events = self.finish(proc)
            self.assertTrue(os.path.samestat(stat, self.out.stat()))
            self.assertFalse(partial.exists())
            self.assertEqual(events[-1]["phase"], "complete")
            self.assertIn("finalizing", [e.get("phase") for e in events])
            for field in ("finalize_ms", "checkpoint_ms", "cleanup_ms", "publish_ms"):
                self.assertGreaterEqual(events[-1][field], 0)

    def test_out_of_order_coverage(self):
        self.server.mode = "out-of-order"
        self.finish(self.start())
        self.assertNotEqual(self.server.finished[0][0], 0)
        self.assert_coverage(self.server.chunks())

    def test_partial_range_retry_keeps_whole_blocks(self):
        self.server.mode = "partial"
        final = self.finish(self.start())[-1]
        self.assertEqual(self.server.partial, MIB + 137)
        self.assertEqual(final["new_bytes"], SIZE)
        self.assertEqual(final["reused_bytes"], 0)
        rows = sorted(self.server.chunks())
        self.assertEqual(rows[0][0][0], 0)
        self.assert_coverage(rows[1:], offset=MIB)

    def test_pause_during_batched_checkpoint_and_resume(self):
        # Transfer enough to trigger a size-based checkpoint. Hold the last
        # range and pause while the scheduler may still be syncing a snapshot.
        self.server.size = 96 * MIB + 137
        self.server.change_version(2)
        self.server.mode = "tail-hold"
        p = self.start()

        def ready():
            delivered = sum(end - start + 1 for start, end in self.server.finished)
            return delivered >= 72 * MIB and any(
                r[1] == self.server.size - 1 for r, _, _ in self.server.chunks())

        with self.server.cv:
            self.assertTrue(self.server.cv.wait_for(ready, timeout=8))
        p.send_signal(signal.SIGTERM)
        paused = self.finish(p, expect_success=False, timeout=8)[-1]
        self.assertEqual(p.returncode, 143)
        self.assertEqual(paused["phase"], "interrupted")
        self.assertFalse(self.out.exists())
        states = paused["chunks"]["states"]
        self.assertNotIn("1", states)
        self.assertEqual(states[-1], "0")
        self.assertGreaterEqual(states.count("2"), 64)
        self.assertEqual(paused["bytes"], states.count("2") * MIB)
        self.server.mode = "ranges"
        self.server.release.set()
        self.server.requests.clear()
        final = self.finish(self.start())[-1]
        self.assertEqual(final["reused_bytes"], paused["bytes"])
        fetched = [i for (start, end), _, _ in self.server.chunks()
                   for i in range(start // MIB, end // MIB + 1)]
        self.assertEqual(sorted(fetched), [i for i, state in enumerate(states) if state == "0"])

    def test_pause_after_incomplete_group(self):
        self.server.mode = "partial-hold"
        p = self.start()
        with self.server.cv:
            self.assertTrue(self.server.cv.wait_for(
                lambda: self.server.partial is not None and any(
                    r[0] == MIB for r, _, _ in self.server.chunks()), timeout=8))
        p.send_signal(signal.SIGTERM)
        events = self.finish(p, expect_success=False, timeout=8)
        self.assertEqual(p.returncode, 143)
        self.assertFalse(self.out.exists())
        self.assertEqual(events[-1]["bytes"], MIB)
        self.assertEqual(events[-1]["chunks"]["states"], "2" + "0" * (SIZE // MIB))
        self.server.mode = "ranges"
        self.server.release.set()
        self.server.requests.clear()
        final = self.finish(self.start())[-1]
        self.assertEqual(final["reused_bytes"], MIB)
        self.assert_coverage(self.server.chunks(), offset=MIB)

    def test_loopback_policy_rejects_nonliteral_host_on_redirect(self):
        self.server.mode = "host-redirect"
        self.finish(self.start(), expect_success=False)
        self.assertFalse(self.out.exists())
        self.assertFalse(self.server.chunks())

    def test_whole_file_fallback(self):
        for mode in ("ignore", "weak-tag", "no-tag", "unknown-size"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                self.server.requests.clear()
                self.out = self.root / mode
                self.finish(self.start())
                self.assertFalse(self.server.chunks())
                self.assertIn(None, [req[0] for req in self.server.requests])

    def test_same_origin_redirect(self):
        self.server.mode = "redirect"
        self.finish(self.start())
        self.assertTrue(self.server.chunks())

    def test_empty_object(self):
        self.server.size = 0
        self.server.change_version(2)
        self.finish(self.start())
        self.assertEqual(self.out.stat().st_size, 0)

    def test_bad_chunks_never_published(self):
        for mode in ("wrong-offset", "wrong-size", "wrong-tag", "encoding", "lost-validator", "short"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                self.server.requests.clear()
                self.out = self.root / mode
                self.finish(self.start(), expect_success=False)
                self.assertTrue(self.server.chunks())
                self.assertFalse(self.out.exists())

    def test_transient_retry(self):
        self.server.mode = "once"
        final = self.finish(self.start())[-1]
        self.assertTrue(self.server.transient_sent)
        self.assertEqual(final["new_bytes"], SIZE)
        self.assertEqual(sum(1 for (start, _), _, _ in self.server.chunks() if start == 0), 2)

    def hold(self, binary=BIN):
        self.server.mode = "hold"
        p = self.start(binary=binary)
        with self.server.cv:
            # Only chunk zero can finish. Its worker asking for another means the
            # coordinator acknowledged that chunk and progressed the queue.
            ready = self.server.cv.wait_for(
                lambda: len({r for r, _, _ in self.server.chunks()}) > WORKERS or p.poll() is not None,
                timeout=8,
            )
        if p.poll() is not None:
            self.fail(p.communicate()[1])
        self.assertTrue(ready, self.server.requests)
        self.initial = next(r[1] + 1 for r, _, _ in self.server.chunks() if r[0] == 0)
        self.assertGreaterEqual(self.initial, MIB)
        self.assertFalse(self.out.exists())
        return p

    def interrupt(self, crash=False, binary=BIN):
        p = self.hold(binary=binary)
        # A forced crash needs to land after the periodic checkpoint. A graceful
        # shutdown should flush completed chunks even before the first period.
        time.sleep(1.25 if crash else 0.3)
        p.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        self.finish(p, expect_success=False, timeout=8)
        self.assertEqual(p.returncode, -signal.SIGKILL if crash else 143)
        self.assertFalse(self.out.exists())
        self.server.release.set()
        self.server.requests.clear()
        self.server.mode = "ranges"

    def test_signal_and_verified_resume(self):
        self.interrupt()
        final = self.finish(self.start())[-1]
        self.assertEqual(final["reused_bytes"], self.initial)
        self.assertEqual(final["new_bytes"], SIZE - self.initial)
        rows = self.server.chunks()
        self.assertNotIn(0, [r[0] for r, _, _ in rows])
        self.assertEqual(sum(end - start + 1 for (start, end), _, _ in rows), SIZE - self.initial)

    def test_crash_recovery(self):
        self.interrupt(crash=True)
        final = self.finish(self.start())[-1]
        self.assertEqual(final["reused_bytes"], self.initial)
        self.assertNotIn(0, [r[0] for r, _, _ in self.server.chunks()])

    @unittest.skipUnless(BASELINE.is_file(), "set FASTDL_RS_BASELINE to a Rust 0.1 CLI")
    def test_legacy_checkpoint_migration(self):
        self.interrupt(binary=BASELINE)
        self.assertEqual(self.initial, CHUNK)
        final = self.finish(self.start())[-1]
        self.assertEqual(final["chunks"]["chunk_bytes"], MIB)
        self.assertEqual(final["reused_bytes"], CHUNK)
        self.assertEqual(final["new_bytes"], SIZE - CHUNK)
        self.assert_coverage(self.server.chunks(), offset=CHUNK)

    def test_changed_validator_invalidates_checkpoint(self):
        self.interrupt()
        self.server.change_version(2)
        final = self.finish(self.start())[-1]
        self.assertEqual(final["reused_bytes"], 0)
        self.assertEqual(final["new_bytes"], SIZE)
        self.assertIn(0, [r[0] for r, _, _ in self.server.chunks()])

    def test_parallel_target_lock(self):
        p = self.hold()
        self.finish(self.start(), expect_success=False, timeout=4)
        self.assertFalse(self.out.exists())
        self.server.release.set()
        self.finish(p)

    def test_output_created_mid_transfer_is_protected(self):
        p = self.hold()
        self.out.write_bytes(b"do not overwrite")
        self.server.release.set()
        self.finish(p, expect_success=False)
        self.assertEqual(self.out.read_bytes(), b"do not overwrite")

    def test_duplicate_and_dangling_link_refuse_overwrite(self):
        self.out.write_bytes(b"keep")
        self.finish(self.start(), expect_success=False)
        self.assertEqual(self.out.read_bytes(), b"keep")
        self.out.unlink()
        target = self.root / "other"
        self.out.symlink_to(target)
        self.finish(self.start(), expect_success=False)
        self.assertTrue(self.out.is_symlink())
        self.assertFalse(target.exists())


if __name__ == "__main__":
    unittest.main()
