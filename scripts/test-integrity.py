"""Linux fault tests. Run with python3 scripts/test-integrity.py after cargo build."""

import errno
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import tempfile
import time
import unittest


BINARY = Path(__file__).resolve().parents[1] / "target/debug/lilswarmsync"
ENV = {**os.environ, "RUST_LOG": "info", "TOKIO_WORKER_THREADS": "4", "LC_ALL": "C"}
ENV.pop("LILSWARMSYNC_SEEDS", None)


def cli(*args, check=True):
    return subprocess.run(
        [BINARY, *args], env=ENV, capture_output=True, text=True, check=check, timeout=20
    )


def ignore_size_signal():
    # Only this child should get EFBIG instead of dying when we lower its limit.
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


class IntegrityTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir="/tmp", prefix="lss-test-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.a, self.b = self.root / "a", self.root / "b"
        self.key = self.root / "key"
        self.key.write_text(cli("keygen").stdout)

    def start(self, folder, *extra, wait_for="initial scan done", seed=True):
        folder.mkdir(exist_ok=True)
        args = [BINARY, "watch", folder, "--group-key-file", self.key, *extra]
        if folder == self.b and seed:
            port = (self.a / ".lil/port").read_text().strip()
            args.extend(["--seed", f"127.0.0.1:{port}"])
        log = folder.with_suffix(".log")
        with log.open("w") as out:
            child = subprocess.Popen(
                args, env=ENV, stdout=out, stderr=subprocess.STDOUT,
                preexec_fn=ignore_size_signal if folder == self.b else None,
            )
        self.addCleanup(stop, child)
        deadline = time.monotonic() + 10
        while wait_for not in log.read_text():
            if child.poll() is not None or time.monotonic() >= deadline:
                self.fail(log.read_text())
            time.sleep(0.02)
        return child

    def pair(self, *extra):
        self.writer = self.start(self.a, *extra)
        self.receiver = self.start(self.b, *extra)
        cli("wait", self.a, "--peers", "1", "--timeout-secs", "10")

    def flush(self):
        cli("flush", self.a, "--peers", "1", "--timeout-secs", "10")

    def test_watch_exclusions_and_invalid_name_warning(self):
        self.pair()
        (self.a / "private").write_bytes(b"existing copy")
        self.flush()
        self.assertEqual((self.b / "private").read_bytes(), b"existing copy")
        rules = b"private\nbuild/\n!build/keep.txt\n"
        (self.a / ".nolil").write_bytes(rules)
        self.flush()
        self.assertEqual((self.b / ".nolil").read_bytes(), rules)
        (self.a / "private").unlink()
        (self.a / "build").mkdir()
        (self.a / "build/drop.txt").write_bytes(b"local")
        (self.a / "build/keep.txt").write_bytes(b"transfer")
        invalid = r"bad\name"
        (self.a / invalid).write_bytes(b"cannot transfer")
        self.flush()
        self.assertEqual((self.b / "build/keep.txt").read_bytes(), b"transfer")
        self.assertEqual((self.b / "private").read_bytes(), b"existing copy")
        self.assertFalse((self.a / "private").exists())
        self.assertFalse((self.b / "build/drop.txt").exists())
        self.assertFalse((self.b / invalid).exists())
        self.assertEqual((self.a / invalid).read_bytes(), b"cannot transfer")
        self.assertIn(r'skipping unsupported path "bad\\name"', (self.root / "a.log").read_text())

    def test_scan_error_cannot_acknowledge_an_old_root(self):
        self.pair("--poll", "--interval-ms", "300000")
        src, dst = self.a / "file", self.b / "file"
        src.write_bytes(b"baseline")
        self.flush()
        self.assertEqual(dst.read_bytes(), b"baseline")
        ignore = self.a / ".nolil"
        ignore.write_bytes(b"\xff")
        src.write_bytes(b"changed")
        for args in [("rescan", self.a), ("flush", self.a, "--peers", "1", "--timeout-secs", "3")]:
            with self.subTest(command=args[0]):
                result = cli(*args, check=False)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                error = json.loads(result.stdout)
                self.assertFalse(error["ok"])
                self.assertIn(".nolil", error["error"])
                self.assertEqual(dst.read_bytes(), b"baseline")
        ignore.unlink()
        self.flush()
        self.assertEqual(dst.read_bytes(), b"changed")

    def assert_unready(self):
        cli("ping", self.b, "--timeout-secs", "2")
        # Both the local barrier (even with zero peers) and remote GetRoot
        # must exclude B's stale index. The two stored roots still match.
        for folder, peers in [(self.b, "0"), (self.a, "1")]:
            with self.subTest(folder=folder.name):
                result = cli("wait", folder, "--peers", peers, "--timeout-secs", "1", check=False)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertFalse(json.loads(result.stdout)["ok"])

    def test_unverified_startup_and_scan_failure(self):
        options = ["--poll", "--interval-ms", "300000"]
        self.pair(*options)
        (self.a / "file").write_bytes(b"baseline")
        self.flush()
        stop(self.receiver)
        dst = self.b / "file"
        dst.unlink()
        # Pause the scan at a known read without sleeping or depending on
        # disk throughput. Release it with invalid data, then repair it.
        ignore = self.b / ".nolil"
        os.mkfifo(ignore)
        self.receiver = self.start(self.b, *options, wait_for="initial scan started")
        self.assert_unready()
        with os.fdopen(os.open(ignore, os.O_WRONLY | os.O_NONBLOCK), "wb") as writer:
            writer.write(b"\xff")
        log = self.b.with_suffix(".log")
        deadline = time.monotonic() + 5
        while "scan failed" not in log.read_text():
            if time.monotonic() >= deadline:
                self.fail(log.read_text())
            time.sleep(0.02)
        self.assertNotIn("initial scan done", log.read_text())
        self.assert_unready()
        ignore.unlink()
        dst.write_bytes(b"offline change")
        cli("rescan", self.b)
        cli("wait", self.b, "--peers", "1", "--timeout-secs", "10")
        self.assertEqual((self.a / "file").read_bytes(), b"offline change")

    def test_wait_catches_up_after_peer_was_busy_at_startup(self):
        # Keep periodic heartbeats outside this test. B misses A's edit
        # and cannot fetch its root until A's routine refresh finishes.
        options = ["--poll", "--interval-ms", "300000", "--announce-interval-secs", "300"]
        self.pair(*options)
        (self.a / "first").write_bytes(b"already synced")
        self.flush()
        cli("wait", self.b, "--peers", "1", "--timeout-secs", "10")
        self.assertEqual((self.b / "first").read_bytes(), b"already synced")
        stop(self.receiver)
        (self.a / "payload").write_bytes(b"missed edit")
        cli("rescan", self.a)
        ignore = self.a / ".nolil"
        os.mkfifo(ignore)
        refresh = subprocess.Popen([BINARY, "rescan", self.a], env=ENV, stdout=subprocess.DEVNULL)
        self.addCleanup(stop, refresh)
        deadline = time.monotonic() + 5
        while True:
            try:
                pipe = os.open(ignore, os.O_WRONLY | os.O_NONBLOCK)
                break
            except OSError as exc:
                if exc.errno != errno.ENXIO or time.monotonic() >= deadline:
                    raise
                time.sleep(0.02)
        with os.fdopen(pipe, "wb"):
            self.receiver = self.start(self.b, *options)
            log = self.b.with_suffix(".log")
            deadline = time.monotonic() + 5
            while "local state is not ready" not in log.read_text():
                if time.monotonic() >= deadline:
                    self.fail(log.read_text())
                time.sleep(0.02)
            blocked = cli("wait", self.b, "--peers", "1", "--timeout-secs", "1", check=False)
            self.assertNotEqual(blocked.returncode, 0, blocked.stdout)
            ignore.unlink()
        self.assertEqual(refresh.wait(timeout=5), 0)
        result = cli("wait", self.b, "--peers", "1", "--timeout-secs", "5", check=False)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual((self.b / "payload").read_bytes(), b"missed edit")

    def test_lower_clock_install_survives_kill_after_ack(self):
        options = ["--poll", "--interval-ms", "300000"]
        self.b.mkdir()
        for i in range(5):
            (self.b / f"local-{i}").write_text(str(i))
        stop(self.start(self.b, *options, seed=False))
        clock = self.b / ".lil/lamport"
        before = clock.stat().st_ino, clock.read_bytes()
        self.a.mkdir()
        (self.a / "older").write_bytes(b"lower clock, independent file")
        self.pair(*options)
        self.flush()
        expected = cli("dump-state", self.a, "--prefix", "older").stdout
        self.assertTrue(expected.strip())
        self.receiver.kill()
        self.receiver.wait(timeout=5)
        self.assertEqual((clock.stat().st_ino, clock.read_bytes()), before)
        self.assertEqual(cli("dump-state", self.b, "--prefix", "older").stdout, expected)
        self.receiver = self.start(self.b, *options)
        cli("wait", self.b, "--peers", "1", "--timeout-secs", "10")
        self.assertEqual((self.b / "older").read_bytes(), b"lower clock, independent file")
        self.assertEqual(cli("dump-state", self.b, "--prefix", "older").stdout, expected)
        for i in range(5):
            self.assertEqual((self.b / f"local-{i}").read_text(), str(i))
        (self.b / "next").write_text("after restart")
        cli("rescan", self.b)
        self.assertGreater(int.from_bytes(clock.read_bytes(), "little"),
                           int.from_bytes(before[1], "little"))

    def test_failed_receiver_index_retries_without_another_edit(self):
        options = ["--poll", "--interval-ms", "300000"]
        self.pair(*options)
        index = self.b / ".lil/entries.bin"
        index.mkdir()
        data = b"must survive restart"
        (self.a / "payload").write_bytes(data)
        result = cli("flush", self.a, "--peers", "1", "--timeout-secs", "2", check=False)
        self.assertEqual((self.b / "payload").read_bytes(), data)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertFalse(json.loads(result.stdout)["ok"])
        failed = cli("rescan", self.b, check=False)
        self.assertNotEqual(failed.returncode, 0, failed.stdout)
        self.assertIn("entries.bin", json.loads(failed.stdout)["error"])
        index.rmdir()
        cli("rescan", self.b)
        self.assertTrue(index.is_file())
        self.flush()
        expected = cli("dump-state", self.a, "--prefix", "payload").stdout
        self.assertEqual(json.loads(expected)["size"], len(data))
        self.assertEqual(cli("dump-state", self.b, "--prefix", "payload").stdout, expected)
        stop(self.receiver)
        self.receiver = self.start(self.b, *options)
        cli("wait", self.b, "--peers", "1", "--timeout-secs", "10")
        self.assertEqual((self.b / "payload").read_bytes(), data)
        self.assertEqual(cli("dump-state", self.b, "--prefix", "payload").stdout, expected)

    def test_polling_during_bulk_sync(self):
        # A single directory batch must span multiple refreshes. Every
        # hash is different, so the download coordinator cannot share it.
        self.a.mkdir()
        for n in range(512):
            (self.a / f"file-{n}").write_bytes(f"data-{n}".encode())
        self.writer = self.start(self.a, "--poll", "--interval-ms", "50")
        self.receiver = self.start(self.b, "--poll", "--interval-ms", "50")
        result = cli("wait", self.b, "--peers", "1", "--timeout-secs", "15", check=False)
        self.assertEqual(
            result.returncode, 0,
            result.stdout + self.b.with_suffix(".log").read_text()[-1800:],
        )
        for n in range(512):
            self.assertEqual((self.b / f"file-{n}").read_bytes(), f"data-{n}".encode())

    def check_write_failure(self, size, limit, overwrite=False, delta=False):
        self.pair()
        src, dst = self.a / "payload", self.b / "payload"
        if overwrite:
            src.write_bytes(b"keep the original")
            self.flush()
            self.assertEqual(dst.read_bytes(), src.read_bytes())

        def index():
            return cli("dump-state", self.b, "--prefix", "payload").stdout

        before = index()
        self.assertEqual(bool(before.strip()), overwrite)
        original = resource.prlimit(self.receiver.pid, resource.RLIMIT_FSIZE)
        resource.prlimit(self.receiver.pid, resource.RLIMIT_FSIZE, (limit, original[1]))
        data = b"a" * size
        src.write_bytes(data)
        ack = cli("flush", self.a, "--peers", "1", "--timeout-secs", "3", check=False)
        self.assertNotEqual(ack.returncode, 0, ack.stdout)
        self.assertFalse(json.loads(ack.stdout)["ok"])
        log = self.b.with_suffix(".log").read_text()
        self.assertIn("File too large", log)
        if delta:
            self.assertIn("falling back to full", log)
        self.assertIsNone(self.writer.poll())
        self.assertIsNone(self.receiver.poll())
        self.assertEqual(src.read_bytes(), data)
        self.assertEqual(index(), before)
        if overwrite:
            self.assertEqual(dst.read_bytes(), b"keep the original")
        else:
            self.assertFalse(dst.exists())
        self.assertEqual(list((self.b / ".lil").glob("recv-*")), [])

        resource.prlimit(self.receiver.pid, resource.RLIMIT_FSIZE, original)
        self.flush()
        self.assertEqual(src.read_bytes(), data)
        self.assertEqual(dst.read_bytes(), data)
        self.assertEqual(json.loads(index())["size"], size)

    def test_failed_last_frame(self):
        self.check_write_failure(70_000, 65_536)

    def test_failed_single_frame_overwrite(self):
        self.check_write_failure(15_000, 12_000, overwrite=True)

    def test_failed_delta_and_full_fallback(self):
        self.check_write_failure(300_000, 294_912, overwrite=True, delta=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
