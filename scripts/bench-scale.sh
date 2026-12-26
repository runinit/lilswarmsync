#!/usr/bin/env bash
# Scale benchmark (PLAN.md D0): generate a corpus, then record initial
# scan time, warm rescan time, index size, one-file-change batch time,
# and two-node initial-sync wall time. Each invocation is one sample.
# BENCH_DIR selects a parent for a fresh directory. Keep its path short
# enough for the Unix control socket.
#
#   cargo build --release && scripts/bench-scale.sh [path/to/lilswarmsync]
#
# Env: BENCH_DIR (default /tmp), SMALL_FILES (default 100000),
# BIG_MB (default 256; set 2048 to include the 2 GiB delta case).
set -euo pipefail

BIN=${1:-$(dirname "$0")/../target/release/lilswarmsync}
if [ "$#" -eq 0 ] && [ ! -x "$BIN" ]; then
    BIN=$(dirname "$0")/../target/debug/lilswarmsync
fi
BIN=$(realpath "$BIN")
parent=${BENCH_DIR:-/tmp}
mkdir -p -- "$parent"
W=$(mktemp -d -- "$parent/lss-bench.XXXXXXXX")
echo "Test directory retained at $W"
unset LILSWARMSYNC_SEEDS
SMALL_FILES=${SMALL_FILES:-100000}
BIG_MB=${BIG_MB:-256}
PORT_A=17481
PORT_B=17482
export RUST_LOG=${RUST_LOG:-info}

mkdir -p "$W/A" "$W/B"
"$BIN" keygen >"$W/key"
PA=
PB=
cleanup() {
    kill $PA $PB 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

now_ms() { date +%s%3N; }

wait_for_scan() {
    local pid=$1 log=$2 deadline=$((SECONDS + 600))
    while kill -0 "$pid" 2>/dev/null && (( SECONDS < deadline )); do
        if grep -q "initial scan done" "$log"; then return 0; fi
        if grep -q "initial scan failed" "$log"; then break; fi
        sleep 0.2
    done
    echo "Initial scan failed, exited or timed out. See $log" >&2
    tail -20 "$log" >&2
    exit 1
}

# Use an independent content manifest outside the watched folders and
# outside the measured sync intervals. Include unexpected files as well.
manifest() (
    cd "$1"
    find . -name .lil -prune -o -type f -print0 |
        LC_ALL=C sort -z | xargs -0 -r sha256sum
)

echo "== generating corpus: $SMALL_FILES small files + ${BIG_MB} MiB big file"
python3 - "$W/A" "$SMALL_FILES" "$BIG_MB" <<'PY'
import os, sys
root, n, big_mb = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
if min(n, big_mb) < 1:
    sys.exit("SMALL_FILES and BIG_MB must be positive")
dirs = min(n, 100)
per, extra = divmod(n, dirs)
for d in range(dirs):
    p = f"{root}/dir{d:03d}"
    os.makedirs(p)
    for f in range(per + (d < extra)):
        with open(f"{p}/file{f:05d}.txt", "wb") as fh:
            fh.write(b"lilswarmsync bench\n" * 8)
with open(f"{root}/big.bin", "wb") as fh:
    for _ in range(big_mb):
        fh.write(os.urandom(1024 * 1024))
PY

echo "== node A cold start (initial scan)"
T0=$(now_ms)
"$BIN" watch "$W/A" --port $PORT_A --name bench-a --group-key-file "$W/key" \
    --seed 127.0.0.1:$PORT_B >"$W/a.log" 2>&1 &
PA=$!
wait_for_scan "$PA" "$W/a.log"
T1=$(now_ms)
grep "initial scan done" "$W/a.log" | tail -1
echo "initial scan (process start -> scan done): $((T1 - T0)) ms"
echo "index: $(du -h "$W/A/.lil/entries.bin" | cut -f1) entries.bin, $(du -h "$W/A/.lil/scan-cache-v3.bin" 2>/dev/null | cut -f1) scan cache"

echo "== warm rescan (no changes)"
T0=$(now_ms)
"$BIN" rescan "$W/A" >/dev/null
T1=$(now_ms)
echo "warm rescan: $((T1 - T0)) ms"

echo "== one small file changes (per-batch cost at this scale)"
printf 'changed\n' >>"$W/A/dir000/file00000.txt"
T0=$(now_ms)
"$BIN" rescan "$W/A" >/dev/null
T1=$(now_ms)
echo "rescan with 1 changed file (scan + trees + full index rewrite): $((T1 - T0)) ms"

manifest "$W/A" >"$W/expected"
echo "== node B initial sync of the whole corpus"
T0=$(now_ms)
"$BIN" watch "$W/B" --port $PORT_B --name bench-b --group-key-file "$W/key" \
    --seed 127.0.0.1:$PORT_A >"$W/b.log" 2>&1 &
PB=$!
wait_for_scan "$PB" "$W/b.log"
"$BIN" wait "$W/B" --peers 1 --timeout-secs 3600 >/dev/null
T1=$(now_ms)
echo "two-node initial sync: $((T1 - T0)) ms"
for volume in A B; do
    manifest "$W/$volume" >"$W/after-$volume"
    cmp "$W/expected" "$W/after-$volume"
done
echo "All $(wc -l <"$W/expected") files match the initial manifest"

echo "== big-file delta: overwrite 64 KiB in the middle"
dd if=/dev/urandom of="$W/A/big.bin" bs=64k count=1 seek=$((BIG_MB * 8)) conv=notrunc 2>/dev/null
T0=$(now_ms)
"$BIN" flush "$W/A" --peers 1 --timeout-secs 600 >/dev/null
T1=$(now_ms)
echo "delta flush: $((T1 - T0)) ms"
grep "delta path=big.bin " "$W/b.log" | tail -1
cmp "$W/A/big.bin" "$W/B/big.bin"
echo "big.bin identical after delta"
echo "== done. Raw logs: $W/a.log $W/b.log"
