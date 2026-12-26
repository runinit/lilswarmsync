"""Disposable loopback daemons. Run after cargo build --locked on Linux."""

import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest


BINARY = Path(__file__).resolve().parents[1] / "target/debug/lilswarmsync"
ENV = {**os.environ, "TOKIO_WORKER_THREADS": "3", "RUST_LOG": "info"}
ENV.pop("LILSWARMSYNC_SEEDS", None)


class Handoff(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir="/tmp", prefix="lss-move-")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.processes = {}
        self.key = self.root / "key"
        self.key.write_bytes(subprocess.check_output([BINARY, "keygen"], env=ENV, timeout=10))

    def control(self, node, cmd, **kwargs):
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(5)
            sock.connect(str(self.root / node / ".lil/control.sock"))
            sock.sendall((json.dumps({"cmd": cmd, **kwargs}) + "\n").encode())
            with sock.makefile("rb") as reader:
                return json.loads(reader.readline())

    def status(self, node):
        return self.control(node, "status")["status"]

    def eventually(self, predicate, timeout=15):
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail({n: self.status(n) for n in self.processes})
            time.sleep(0.1)

    def start(self, node, seeds="", *extra):
        folder = self.root / node
        folder.mkdir(exist_ok=True)
        args = [BINARY, "watch", folder, "--poll", "--interval-ms", "300000",
                "--group-key-file", self.key, "--name", node, "--announce-interval-secs", "1", *extra]
        for seed in seeds:
            args.extend(["--seed", f"127.0.0.1:{self.status(seed)['port']}"])
        log = self.root / f"{node}.log"
        with log.open("w") as output:
            child = subprocess.Popen(args, env=ENV, stdout=output, stderr=subprocess.STDOUT)
        self.processes[node] = child
        self.addCleanup(self.stop, node)
        deadline = time.monotonic() + 10
        while "initial scan done" not in log.read_text():
            if child.poll() is not None or time.monotonic() > deadline:
                self.fail(log.read_text())
            time.sleep(0.02)

    def stop(self, node):
        child = self.processes.pop(node, None)
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()

    def barrier(self, cmd, node, peers, checkpoint=None, timeout=12, success=True):
        args = [BINARY, cmd, self.root / node, "--peers", str(peers), "--timeout-secs", str(timeout)]
        if checkpoint is not None:
            args.extend(["--checkpoint", checkpoint])
        result = subprocess.run(args, env=ENV, text=True, capture_output=True, timeout=timeout + 6)
        self.assertEqual(result.returncode, 0 if success else 1, result.stdout + result.stderr)
        response = json.loads(result.stdout)
        self.assertEqual(response["ok"], success)
        if success:
            self.assertGreaterEqual(len(set(response["matched"])), peers)
        return response

    def partial_routes(self, seeds, edge):
        for node, targets in zip("abcd", seeds):
            self.start(node, targets)
        self.eventually(lambda: all(len(self.status(n)["peers"]) == 3 for n in "abcd"))
        self.barrier("wait", edge, 1)
        result = self.barrier("wait", edge, 3, timeout=3, success=False)
        status = self.status(edge)
        missing = [p for p in status["peers"] if not p.get("endpoint")]
        self.assertEqual(len(missing), 2, status)
        self.assertTrue(status["degraded"])
        for peer in missing:
            self.assertEqual(peer["state"], "no route")
            self.assertIn(peer["id"], result["lagging"])
        self.assertEqual(len(result["matched"]), 1, result)
        self.eventually(lambda: "no route" in subprocess.check_output(
            [BINARY, "status", self.root / edge], env=ENV, timeout=5, text=True))

    def test_one_common_seed(self):
        self.partial_routes(("", "a", "a", "a"), "b")

    def test_chain(self):
        self.partial_routes(("", "a", "b", "c"), "a")

    def test_route_failure_and_port_change(self):
        self.start("a")
        self.start("b", "a")
        self.barrier("wait", "a", 1)
        old = self.status("b")["port"]
        self.eventually(lambda: self.status("a")["peers"][0].get("endpoint"))
        peer = self.status("a")["peers"][0]
        # Select the replacement while the old port is still in use.
        with socket.socket() as reservation:
            reservation.bind(("0.0.0.0", 0))
            replacement = reservation.getsockname()[1]
            self.stop("b")
            self.barrier("wait", "a", 1, timeout=1, success=False)
            disconnected = self.status("a")
        self.assertTrue(disconnected["degraded"])
        last = disconnected["peers"][0]
        self.assertEqual(last["endpoint"], peer["endpoint"])
        self.assertIn("last_seen_ms", last)
        self.assertEqual(last["state"], "probe failed")
        self.start("b", "a", "--port", str(replacement))
        port = self.status("b")["port"]
        self.assertNotEqual(old, port)
        self.assertEqual(port, replacement)
        self.eventually(lambda: self.status("a")["peers"][0]["endpoint"].endswith(f":{port}"))
        (self.root / "a/moved").write_bytes(b"after restart")
        self.barrier("flush", "a", 1)
        self.assertEqual((self.root / "b/moved").read_bytes(), b"after restart")
        self.eventually(lambda: not self.status("a")["degraded"])
        current = self.status("a")
        self.assertFalse(current["degraded"])
        self.assertEqual(current["peers"][0]["id"], peer["id"])
        self.assertEqual(current["peers"][0]["state"], "synced")

    def test_checkpoint_survives_gc_and_rejects_bad_requests(self):
        for node, seeds in zip("abc", ("", "a", "ab")):
            self.start(node, seeds)
        old = self.root / "a/old"
        old.write_bytes(b"delete")
        self.barrier("flush", "a", 2)
        self.stop("c")  # withhold the third acknowledgement to delay GC
        old.unlink()
        (self.root / "a/kept").write_bytes(b"remain")
        before = self.barrier("flush", "a", 1)
        self.assertFalse((self.root / "b/old").exists())
        self.start("c")
        self.eventually(lambda: all(self.status(node)["state_root"] != before["state_root"]
                                    and self.status(node)["live_root"] == before["live_root"]
                                    for node in "abc"))
        after = self.barrier("wait", "c", 2, before["checkpoint"])
        self.assertNotEqual(before["state_root"], after["state_root"])
        self.assertEqual(before["checkpoint"], after["live_root"])
        self.assertFalse((self.root / "c/old").exists())
        self.assertEqual((self.root / "c/kept").read_bytes(), b"remain")
        self.assertFalse(self.control("c", "wait_checkpoint", checkpoint="xyz", min_peers=0)["ok"])
        self.assertFalse(self.control("c", "wait", checkpoint="0" * 64, min_peers=0)["ok"])
        self.assertFalse(self.control("c", "wait_checkpoint", min_peers=0)["ok"])

    def test_disjoint_pairs(self):
        for node, seeds in zip("abcd", ("", "a", "ab", "abc")):
            self.start(node, seeds)
        log = self.root / "a/records"
        log.write_bytes(b"1\n")
        initial = self.barrier("flush", "a", 3)
        for node in "abcd":
            self.barrier("wait", node, 3)
            self.eventually(lambda: not self.status(node)["degraded"])
            status = self.status(node)
            self.assertFalse(status["degraded"], status)
            self.assertTrue(all(p["state"] == "synced" and p["endpoint"] and p["last_seen_ms"]
                                for p in status["peers"]))
            self.assertEqual((self.root / node / "records").read_bytes(), b"1\n")
        for node in "cd":
            self.stop(node)
        log.write_bytes(b"1\n2\n")
        written = self.barrier("flush", "a", 1)
        self.assertEqual((self.root / "b/records").read_bytes(), b"1\n2\n")
        self.assertNotEqual(written["live_root"], initial["live_root"])
        for node in "ab":
            self.stop(node)
        for node in "cd":
            self.start(node)
        stale = self.barrier("wait", "c", 1)
        self.assertEqual(stale["live_root"], initial["live_root"])
        self.assertEqual((self.root / "c/records").read_bytes(), b"1\n")
        checkpoint = written["checkpoint"]
        self.assertEqual(checkpoint, written["live_root"])
        for count in (1, 0):
            failure = self.barrier("wait", "c", count, checkpoint, timeout=1, success=False)
            self.assertEqual(failure["matched"], [])
            self.assertEqual(failure["required_checkpoint"], checkpoint)
            self.assertEqual(failure["live_root"], stale["live_root"])
        self.start("b")
        restored = self.barrier("wait", "c", 1, checkpoint)
        self.assertEqual(restored["checkpoint"], checkpoint)
        self.assertEqual((self.root / "c/records").read_bytes(), b"1\n2\n")


if __name__ == "__main__":
    unittest.main()
