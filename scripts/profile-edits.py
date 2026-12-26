"""Measure actual state-file writes and syncs. Requires Linux and strace."""
import json
from pathlib import Path
import re
import statistics
import subprocess
import tempfile


def measure():
    build = subprocess.check_output([
        "cargo", "test", "--release", "--locked", "--bin", "lilswarmsync",
        "--no-run", "--message-format=json",
    ], text=True)
    binary, = [event["executable"] for event in map(json.loads, build.splitlines())
               if event.get("executable") and event.get("profile", {}).get("test")]
    batches = {"EDIT": [], "NOOP": [], "REMOTE": []}
    with tempfile.TemporaryDirectory(prefix="lss-edits-") as temp:
        trace = Path(temp) / "trace"
        subprocess.run(["strace", "-f", "-y", "-s", "48", "-e", "trace=write,fsync,fdatasync",
                        "-o", trace, binary, "--ignored", "--nocapture", "--exact",
                        "state::tests::profile_incremental_persistence"], check=True)
        current = None
        for line in trace.read_text().splitlines():
            marker = re.search(r'"PROFILE_([A-Z]+)', line)
            if marker:
                label = marker.group(1)
                current = None if label == "END" else [0, 0]
                if current is not None:
                    batches[label].append(current)
            elif current is not None:
                if "write(" in line and "/.lil/." in line and ".tmp>" in line:
                    current[0] += int(line.split()[-1])
                if ("fsync(" in line or "fdatasync(" in line) and line.endswith("= 0"):
                    current[1] += 1
    for key, values in batches.items():
        assert len(values) == 20, (key, values)
        size, syncs = zip(*values)
        if key == "NOOP":
            assert max(size) == max(syncs) == 0
        else:
            assert min(size) > 0 and min(syncs) > 0
        print(key, "n =", len(values), "median snapshot bytes =", statistics.median(size),
              "median syncs =", statistics.median(syncs))


if __name__ == "__main__":
    measure()
