#!/usr/bin/env bash
# Two daemons on localhost with a group key: join, delta transfer, mtime,
# flush/wait/ping, barrier peer rules, removal, and temp-file cleanup.
#
#   cargo build && scripts/smoke-two-nodes.sh [path/to/lilswarmsync]
#
# Uses ports 17441/17442 and a short work dir (Unix socket paths must stay
# under ~108 bytes). Exits non-zero on the first failed check.
set -euo pipefail

BIN=${1:-$(dirname "$0")/../target/debug/lilswarmsync}
BIN=$(realpath "$BIN")
W=${SMOKE_DIR:-/tmp/lss-smoke}
PORT_A=17441
PORT_B=17442
export RUST_LOG=${RUST_LOG:-info}

rm -rf "$W"
mkdir -p "$W/A" "$W/B"
"$BIN" keygen >"$W/key"
PA=
PB=
cleanup() {
    kill $PA $PB 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*" >&2
    echo "--- a.log" >&2; tail -20 "$W/a.log" >&2
    echo "--- b.log" >&2; tail -20 "$W/b.log" >&2
    exit 1
}
pass() { echo "ok   $*"; }

start_a() {
    "$BIN" watch "$W/A" --port $PORT_A --name node-a --group-key-file "$W/key" \
        --seed 127.0.0.1:$PORT_B >>"$W/a.log" 2>&1 &
    PA=$!
}
start_b() {
    "$BIN" watch "$W/B" --port $PORT_B --name node-b --group-key-file "$W/key" \
        --seed 127.0.0.1:$PORT_A >>"$W/b.log" 2>&1 &
    PB=$!
}
wait_for_socket() {
    for _ in $(seq 50); do
        [ -S "$1/.lil/control.sock" ] && return 0
        sleep 0.1
    done
    fail "no control socket in $1"
}

# A alone: barriers wait for a peer instead of passing vacuously.
start_a
wait_for_socket "$W/A"
"$BIN" ping "$W/A" >/dev/null || fail "ping"
pass "ping answers"
if "$BIN" wait "$W/A" --timeout-secs 1 >"$W/out" 2>&1; then
    fail "wait with no peers succeeded"
fi
grep -q "group has 0 active" "$W/out" || fail "wait with no peers: $(cat "$W/out")"
pass "wait with no peers times out"
"$BIN" wait "$W/A" --peers 0 --timeout-secs 1 >/dev/null || fail "wait --peers 0"
pass "wait --peers 0 succeeds alone"

# B joins through the seed loop while A is already waiting for it.
"$BIN" wait "$W/A" --peers 1 --timeout-secs 40 >"$W/out" 2>&1 &
WAITER=$!
start_b
wait "$WAITER" || fail "wait for a joining peer: $(cat "$W/out")"
pass "wait --peers 1 succeeds once B joins"

# Full transfer, then a delta, with the origin's mtime.
head -c 8000000 /dev/urandom >"$W/A/big.bin"
touch -d '2020-01-02 03:04:05' "$W/A/big.bin"
"$BIN" flush "$W/A" --timeout-secs 30 >/dev/null || fail "flush after write"
cmp -s "$W/A/big.bin" "$W/B/big.bin" || fail "big.bin differs"
[ "$(stat -c %Y "$W/A/big.bin")" = "$(stat -c %Y "$W/B/big.bin")" ] || fail "mtime differs"
pass "full transfer with mtime"

python3 - "$W/A/big.bin" <<'PY'
import sys
p = sys.argv[1]
d = bytearray(open(p, "rb").read())
d[4_000_000:4_001_000] = b"\xab" * 1000
d[100:100] = b"inserted" * 512
open(p + ".tmp", "wb").write(d)
PY
mv "$W/A/big.bin.tmp" "$W/A/big.bin"
"$BIN" flush "$W/A" --timeout-secs 30 >/dev/null || fail "flush after edit"
cmp -s "$W/A/big.bin" "$W/B/big.bin" || fail "edited big.bin differs"
grep -q "delta path=big.bin" "$W/b.log" || fail "no delta transfer logged"
pass "delta transfer: $(grep -o 'reused=[0-9]* fetched=[0-9]*' "$W/b.log" | tail -1)"

# Owner and mtime are in the index.
"$BIN" dump-state "$W/B" --prefix big.bin | grep -q '"mtime_ms":' || fail "dump-state mtime"
pass "dump-state shows mtime"

# Edits flow the other way too.
echo hello >"$W/B/small.txt"
"$BIN" flush "$W/B" --timeout-secs 30 >/dev/null || fail "flush from B"
[ "$(cat "$W/A/small.txt")" = hello ] || fail "small.txt did not reach A"
pass "B to A"

# No received temp files are left behind.
leftover=$(find "$W/A/.lil" "$W/B/.lil" -name 'recv-*' | wc -l)
[ "$leftover" = 0 ] || fail "$leftover recv-* files left"
pass "no recv-* files left"

# A restarted node catches up through wait.
kill $PB
wait $PB 2>/dev/null || true
echo while-down >"$W/A/while-down.txt"
# Index it on A deterministically; B must then pull it on startup
# (its post-scan peer probe), not merely match A's pre-write root.
"$BIN" rescan "$W/A" >/dev/null || fail "rescan A"
start_b
wait_for_socket "$W/B"
"$BIN" wait "$W/B" --peers 1 --timeout-secs 20 >/dev/null || fail "wait after restart"
[ -f "$W/B/while-down.txt" ] || fail "while-down.txt missing on B"
pass "restarted node catches up"

# A removed node stays removed although it still holds the key.
B_ID=$("$BIN" peers "$W/A" | awk '!/self/ {print $2}')
kill $PB
wait $PB 2>/dev/null || true
"$BIN" remove "$W/A" "$B_ID" >/dev/null
start_b
sleep 40
"$BIN" peers "$W/A" | grep "$B_ID" | grep -q Removed || fail "removed peer came back: $("$BIN" peers "$W/A")"
pass "removed node stays removed after a 40s seed round"

echo "all checks passed"
