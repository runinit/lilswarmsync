"""Disposable loopback daemons. Run after cargo build --locked on Linux."""

import json
import os
from pathlib import Path
import socket
import signal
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

    def start(self, node, seeds="", *extra, native=False, binary=BINARY):
        folder = self.root / node
        folder.mkdir(exist_ok=True)
        watcher = ["--interval-ms", "500"] if native else ["--poll", "--interval-ms", "300000"]
        args = [binary, "watch", folder, *watcher, "--group-key-file", self.key,
                "--name", node, "--announce-interval-secs", "300" if native else "1", *extra]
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

    def node_id(self, node):
        peers = subprocess.check_output([BINARY, "peers", self.root / node], env=ENV, timeout=5, text=True)
        return next(line.split()[1] for line in peers.splitlines() if "[self]" in line)

    def set_writer(self, node, writer, checkpoint):
        result = subprocess.check_output(
            [BINARY, "set-writer", self.root / node, writer, "--checkpoint", checkpoint],
            env=ENV, timeout=10, text=True)
        self.assertEqual(json.loads(result)["writer_id"], writer)
        self.assertEqual(self.status(node)["writer_id"], writer)

    def test_promoted_writer_survives_stale_rejoin(self):
        self.start("a")
        self.start("b", "a")
        empty = self.barrier("wait", "a", 1)["checkpoint"]
        # Arrange the tie so ordinary Lamport ordering would pick the old writer.
        ids = {n: self.node_id(n) for n in "ab"}
        old, new = sorted(ids, key=ids.get, reverse=True)
        for n in ids:
            self.set_writer(n, ids[old], empty)
        source, promoted = (self.root / n / "dump.rdb" for n in (old, new))
        source.write_bytes(b"through 16")
        # The poller hasn't indexed this save. A stale approval must still fail.
        self.assertFalse(self.control(old, "set_writer", writer_id=ids[new], checkpoint=empty)["ok"])
        self.assertEqual(self.status(old)["writer_id"], ids[old])
        saved = self.barrier("flush", old, 1)["checkpoint"]
        self.assertEqual(promoted.read_bytes(), b"through 16")

        # Crash after the save but before the next scan.
        source.write_bytes(b"through 24")
        self.processes[old].kill()
        self.processes[old].wait(timeout=5)
        self.stop(old)
        for writer, checkpoint in [(ids[new], empty), ("0" * 64, saved), ("bad", saved)]:
            self.assertFalse(self.control(new, "set_writer", writer_id=writer, checkpoint=checkpoint)["ok"])
            self.assertEqual(self.status(new)["writer_id"], ids[old])
        self.set_writer(new, ids[new], saved)
        promoted.write_bytes(b"through 16 + resumed")
        current = self.barrier("flush", new, 0)["checkpoint"]
        self.stop(new)
        self.start(new)
        self.start(old, new)
        for n in (new, old):
            self.assertEqual(self.status(n)["writer_id"], ids[n])
            self.barrier("wait", n, 1, timeout=1, success=False)
            self.assertTrue(self.status(n)["degraded"])
        self.assertEqual(self.status(new)["lamport"], self.status(old)["lamport"])
        self.assertEqual(source.read_bytes(), b"through 24")
        self.assertEqual(promoted.read_bytes(), b"through 16 + resumed")

        # Higher versions, new files and deletes from the old writer stay out too.
        (self.root / old / "foreign").write_bytes(b"stray")
        source.unlink()
        self.barrier("flush", old, 0)
        self.barrier("wait", new, 1, timeout=1, success=False)
        self.assertEqual(self.barrier("wait", new, 0)["checkpoint"], current)
        self.assertFalse((self.root / new / "foreign").exists())
        self.assertEqual(promoted.read_bytes(), b"through 16 + resumed")

    def test_planned_writer_switch_and_replica_isolation(self):
        self.start("a")
        self.start("b", "a")
        self.start("c", "ab")
        empty = self.barrier("wait", "a", 2)["checkpoint"]
        ids = {n: self.node_id(n) for n in "abc"}
        for n in "abc":
            self.set_writer(n, ids["a"], empty)
        (self.root / "a/key").write_bytes(b"first")
        saved = self.barrier("flush", "a", 2)["checkpoint"]
        for n in "bac":
            self.set_writer(n, ids["b"], saved)
        (self.root / "b/key").write_bytes(b"second")
        self.barrier("flush", "b", 2)
        for n in "ac":
            self.assertEqual((self.root / n / "key").read_bytes(), b"second")
        (self.root / "b/key").unlink()
        self.barrier("flush", "b", 2)
        self.eventually(lambda: all(self.status(n)["state_root"] ==
                                    self.status(n)["live_root"] for n in "abc"))
        (self.root / "a/stray").write_bytes(b"unapproved")
        self.barrier("flush", "a", 0)
        self.barrier("wait", "c", 2, timeout=1, success=False)
        for n in "bc":
            self.assertFalse((self.root / n / "stray").exists())
            self.assertFalse((self.root / n / "key").exists())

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

    @unittest.skipUnless(os.environ.get("LILSWARMSYNC_OLD_BINARY"), "supply a pre-cursor daemon")
    def test_mixed_directory_protocols(self):
        self.start("a", binary=os.environ["LILSWARMSYNC_OLD_BINARY"])
        self.start("b", "a")
        self.barrier("wait", "b", 1)
        for source, dest in [("a", "b"), ("b", "a")]:
            files = {f"{source}-{n:04}": f"{source}/{n}".encode() for n in range(520)}
            for name, payload in files.items():
                (self.root / source / name).write_bytes(payload)
            written = self.barrier("flush", source, 1, timeout=45)
            self.barrier("wait", dest, 1, written["checkpoint"])
            for name, payload in files.items():
                self.assertEqual((self.root / dest / name).read_bytes(), payload)

    def test_offline_burst_and_overflow_repair(self):
        self.start("a")
        self.start("b", "a")
        self.start("c", "ab")
        for node in "abc":
            self.barrier("wait", node, 2)
        self.stop("a")
        # The socket stays open but the peer cannot answer. Recovery
        # probes of this peer must leave the writer free to process edits.
        frozen = self.processes["c"]
        frozen.send_signal(signal.SIGSTOP)
        try:
            self.start("a", native=True)
            self.assertEqual(len(self.status("a")["peers"]), 2)
            receiver = self.root / "b/record"
            log = self.root / "b.log"

            def peak_kib(node):
                path = Path(f"/proc/{self.processes[node].pid}/status")
                return int(next(line for line in path.read_text().splitlines()
                                if line.startswith("VmHWM:")).split()[1])

            def delivered(payload):
                return receiver.exists() and receiver.read_bytes() == payload

            def until(predicate, label):
                deadline = time.monotonic() + 10
                while not predicate():
                    if time.monotonic() > deadline:
                        self.fail(f"{label} timed out: {log.read_text()[-800:]}")
                    time.sleep(0.01)

            print("initial peak KiB", [peak_kib(n) for n in "ab"])
            for sample in range(3):
                before = log.stat().st_size
                for i in range(50):
                    data = f"{sample}/{i}\n".encode()
                    (self.root / "a/record").write_bytes(data)
                start = time.monotonic()
                until(lambda: b"peer filesystem origin=" in log.read_bytes()[before:], "announcement")
                announced = time.monotonic()
                until(lambda: delivered(data), "bytes")
                print(f"50 edits, announcement {announced-start:.3f}s, bytes {time.monotonic()-start:.3f}s",
                      "peak KiB", [peak_kib(n) for n in "ab"])
                self.assertEqual(self.status("a")["state_root"], self.status("b")["state_root"])
            self.assertNotIn("stale directory", log.read_text())
            self.assertNotIn("stale node", log.read_text())

            # Deliberately exceed the debounce path budget. No forced
            # rescan or barrier can repair the file before this assertion.
            for i in range(3000):
                (self.root / "a/record").write_bytes(f"overflow {i}".encode())
            until(lambda: delivered(b"overflow 2999"), "overflow repair")
            self.assertIn("scheduling full rescan", (self.root / "a.log").read_text())
            self.assertIsNone(frozen.poll())
        finally:
            frozen.send_signal(signal.SIGCONT)
        for node in "abc":
            self.barrier("wait", node, 2, timeout=20)
            self.assertEqual((self.root / node / "record").read_bytes(), b"overflow 2999")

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
