# Hardening plan: stability, performance, durability

Status: implemented on branch `phase0-server-test` (Phases A–C, D0,
D1, D3, D4 as commits; D2 delivered as the DESIGN.md persistence
section, code deferred — D0 showed index rewrites are noise at the
100k-entry target scale). Deviations: A1 needed major crypto bumps
(ed25519-dalek 3, snow 0.10) because RUSTSEC-2026-0620 is only fixed
in curve25519-dalek 5.1. Base: `ce3da5d`.
Source: full-code audit (all 24 modules, Phase 0 diff, live probes).
Until Phase B is done, lilswarmsync holds test data only.

## Goal

Close every finding from the audit in risk order: first make the Swarm
test honest and reproducible, then make synced data survive crashes and
edits the scanner can miss, then remove the stalls that show up under
load, and only then chase scale. No wire-protocol or index-format breaks
in Phases A–C, so a rolling Swarm update stays possible throughout.

## Success Criteria

- All existing tests, the two-node smoke test, and new regression tests
  pass; `cargo fmt --check` and `cargo clippy -- -D warnings` are clean;
  `cargo audit` reports no vulnerabilities in shipped (non-dev) crates.
- A received file, delete, symlink or directory that the index records
  also survives a power loss: after restart, disk and index cannot
  disagree in a way that mints a stale-content version.
- Rewriting a file at the same size with a restored mtime is detected
  and synced (audit probe 1 becomes a passing regression test).
- TESTING.md scenario expectations match observed behavior, including
  last-writer-wins with no conflict copy once both edits are indexed.
- The daemon answers RPC and `ping` while the first scan of a large
  volume is still running (Phase C), and one unreachable peer cannot
  stall local change announcements for minutes.
- Every fix lands as its own commit with its test, on
  `phase0-server-test` (assumption, see Risks), continuing the Phase 0
  one-commit-per-item pattern.

## Approach

Key decisions, with the alternatives considered:

- **Durability (B1): fsync directories per batch, not per file.**
  Collect the parent directories touched while applying a remote batch
  (installs, deletes, conflict renames) and fsync each once before
  `save_entries()`, reusing the existing `sync_parent_dir` helper in
  `src/state.rs`. Per-file directory fsyncs would be correct but cost a
  disk flush per file on spinning disks. A startup "re-fetch foreign
  entries whose disk content disagrees" redesign was rejected for now:
  it changes conflict semantics and needs its own design.
- **Scan cache (B2): widen the key, version the file.** Add ctime,
  inode and device (Unix) to the cached stat in `src/scan.rs`, and
  write the cache as `scan-cache-v2.bin` so an old cache is ignored
  rather than mis-deserialized. The cache is a local optimization only,
  so losing it costs one re-hash. Hashing every file on every scan was
  rejected: it removes the main rescan optimization.
- **Non-UTF-8 filenames (B3): skip and warn, don't encode.** Paths are
  `String` across the index, tree and wire protocol; byte-safe paths
  are a protocol redesign. For the Swarm-volume target, refusing such
  names loudly (one warning per scan, with count) beats silently
  mangling them via `to_string_lossy`. Revisit only if a target app
  needs such names (Open Question 1).
- **Dependencies (A1): minimum bumps, no majors.** `cargo update` for
  `curve25519-dalek`, `snow` (0.9.x, not 0.10) and `serde_json`;
  commit the `Cargo.lock` change alone. `bincode` 1.x is unmaintained
  but only reads local state files; migrating it is deferred.
- **Cold start (C4): serve the loaded index, scan through the gate.**
  Split state loading (index, lamport, watermark) from the initial
  rescan, bind RPC and the control socket first, then run the first
  scan through the normal reconcile-gate path. Peers then see last
  run's roots while hashing proceeds. Just raising the healthcheck
  start period (A5) is the stopgap, not the fix.
- **Reconcile storms (C2): coalesce per peer.** Track
  running/pending per peer; a new announcement while one is queued
  only updates the pending root. After a reconcile, re-check once if
  the pending root moved. No queue of stale tasks behind the gate.
- **Connect stalls (C3): one budget per connect.** A total deadline
  across all endpoints (30 s, per-endpoint share capped at 10 s)
  instead of 20 s per endpoint times up to 8.
- **Flat-directory ceiling (D1): document now, paginate later.**
  Raising the 16 MiB blob cap trades a sync limit for a memory-DoS
  surface. Proper `GetEntries` pagination is an additive protocol
  change and belongs in Phase D.
- **Scale work (Phase D) is measure-first.** Index rewrite cost, tree
  rebuild cost and RTT-bound tree walking only matter past the
  assumed test scale (see Risks). D0 builds the benchmark before any
  redesign is chosen.

## Findings map

| ID | Finding (audit) | Sev. | Step |
|---|---|---|---|
| D1 | Install/delete renames not dir-fsynced; crash rollback can win cluster-wide | High | B1 |
| D2 | Scan cache trusts size+mtime; same-size preserved-mtime edit missed (reproduced) | High | B2 |
| D3 | Indexed concurrent edits: last-writer-wins, loser lost, no conflict copy (reproduced) | Med | A3 (docs) |
| D4 | Non-UTF-8 filenames lossy-mangled, can collide | Med | B3 |
| D5 | Silent skips: `..`/absolute symlinks, `.lil` components, mtime-only changes, hardlinks | Low | A3 (docs) |
| D6 | Crash mid-batch re-labels remote files as local edits; identity dir not fsynced | Low | B1, B4 |
| S1 | Unbounded queues; reconcile task per announcement, no coalescing | Med | C2, D4 |
| S2 | One slow peer holds reconcile gate for minutes (connect + delta timeouts) | Med | C3, D3 |
| S3 | No RPC/control socket until initial scan completes | Med | A5, C4 |
| S4 | 16 MiB message cap = hard per-directory file-count ceiling | Low | A3, D1 |
| S5 | `panic=abort`; recursive scan/glob worst cases (trusted peers only) | Low | Deferred |
| S6 | `stop`/`status` trust PIDs blindly; control reads have no timeout | Low | C1 |
| S7 | Members never expire: dead node blocks barriers and tombstone GC; eviction race | Med | Deferred (design) |
| P1 | Whole-index rewrite+fsync per batch; full tree rebuilds; O(N) incremental updates | Med | D0, D2 |
| P2 | Sequential 2-RTT-per-directory walk; JSON entries; no TCP_NODELAY | Med | C1, D1 |
| P3 | Large file read ~4x (hash, CDC both sides, rebuild) | Low | D3 |
| V1 | `cargo audit`: curve25519-dalek, snow, serde_json advisories in shipped code | Med | A1 |
| V2 | bincode 1.x unmaintained (local files only) | Low | Deferred |
| V3 | No CI test workflow; clippy fails on current stable | Med | A2, A4 |
| R1 | Test-guide and README overpromise (conflicts, empty dirs) | Med | A3 |

## Steps

Sizes: S = under an hour, M = a few hours, L = a day or more.
Each step is one commit and ships with its test named below.

### Phase A — before the Swarm test (honesty and hygiene)

- **A1. Dependency bumps (S).** `cargo update` for `curve25519-dalek`
  (RUSTSEC-2026-0620), `snow` to the fixed 0.9.x (RUSTSEC-2026-0626),
  and `serde_json` (three 2026 advisories). Commit `Cargo.lock` (and
  `Cargo.toml` only if a version floor must move). Verify the MSRV
  build still works via the Dockerfile build (rust:1.94-bookworm).
- **A2. Clippy `as_chunks` fix (S).** Replace the two
  `chunks_exact` uses (`src/delta.rs`, `src/identity.rs`) so clippy on
  current stable passes with `-D warnings`; the A1 Docker build
  (rust:1.94) confirms MSRV accepts it. If it does not, scope an
  `#[allow]` to those two sites until MSRV moves.
- **A3. Documentation corrections (S).** In
  `deploy/swarm/TESTING.md`: scenario 5 expects convergence with one
  winner and states a conflict copy appears only if the losing edit
  was not yet indexed; scenario 6 states edit-vs-delete is decided by
  version, not guaranteed edit survival. In `README.md`: empty
  directories *are* tracked; conflict wording matches DESIGN.md; add
  a short Limits list (per-directory entry ceiling from the 16 MiB
  cap, non-UTF-8 names after B3, symlink target restrictions,
  hardlinks stored as copies, mtime-only changes not synced, numeric
  uid/gid ownership assumption). Update `DESIGN.md` if wording there
  disagrees.
- **A4. CI test workflow (S).** Add `.github/workflows/test.yml` on
  push/PR: `cargo fmt --check`, `cargo clippy --all-targets --
  -D warnings`, `cargo test`, and `cargo audit` failing on
  vulnerabilities (warnings allowed). Keep the release workflow as
  is. Add `scripts/smoke-two-nodes.sh` as a manual/nightly job only
  if runner time is acceptable; otherwise document it as the
  pre-release manual gate.
- **A5. Healthcheck start-period stopgap (S).** Raise the Dockerfile
  `--start-period` from 5m to 15m with the existing comment updated,
  and note in TESTING.md that first boot on a pre-filled volume is
  deaf until the initial scan finishes (proper fix is C4).

Gate A: full test suite + clippy + fmt + `cargo audit` clean for
shipped crates; image builds; smoke test 11/11.

### Phase B — before real data (durability)

- **B1. Fsync directories touched by remote applies (M).** In
  `src/state.rs`, collect parent directories dirtied by a batch in
  `apply_remote_entries` (file installs, tombstone deletes, dir and
  symlink installs, conflict renames, created parent dirs) and fsync
  each once before `save_lamport`/`save_entries`. Scope is the
  remote-apply path only; app-made local deletes are the app's own
  fsync responsibility. Test: unit-test the dirty-dir collection
  (each parent appears once), plus a manual `strace`-style check or a
  kill -9-during-transfer smoke step showing restart converges
  without minting a new version of stale content.
- **B2. Scan-cache v2 with ctime/inode/device (M).** Extend
  `CachedFile` in `src/scan.rs`; lookup requires all fields to match
  (non-Unix falls back to size+mtime). Save as `scan-cache-v2.bin`
  and best-effort delete the old file at load. Tests: rewrite the
  audit probe as a unit test (same size, restored mtime, new content
  must re-hash — assert the real hash, not the cached one); inode
  replacement (write-temp-then-rename with restored mtime) also
  misses the cache; existing cache tests updated.
- **B3. Non-UTF-8 filenames: skip with a warning (S–M).** Make
  `relative_path` fallible on non-UTF-8 components; scan and event
  paths skip such entries and count them, logging one `warn` per
  scan (`skipped N non-UTF-8 paths`). Never index a lossy name.
  Test: create an invalid-UTF-8 filename via `OsStr` bytes, assert
  it is absent from scan results while siblings are indexed.
- **B4. Identity durability nit (S).** After creating a new node key
  in `src/identity.rs`, fsync the containing directory so a
  first-boot power loss cannot silently mint a second identity.

Gate B: new regression tests pass; smoke test 11/11; a manual
two-node run where the receiver is `kill -9`ed mid-transfer and,
after restart, both nodes converge to the sender's content with no
extra version of the old content (observe via `dump-state` lamport
and origin).

### Phase C — stability under load

- **C1. Small socket and timeout fixes (S).** `TCP_NODELAY` on both
  connect and accept paths in `src/transport.rs` / `src/rpc.rs`. An
  overall client-side timeout in `control::request` for
  flush/wait/rescan (server timeout plus a grace margin) so the CLI
  cannot hang forever on a wedged daemon, and a read timeout on
  control-socket connections server-side. `stop` verifies the PID's
  command name before signalling (Unix; `/proc/<pid>` or `ps`
  fallback: refuse with a clear error when unverifiable); `status`
  labels a daemon known only from a status snapshot as unverified
  rather than running. Test:
  existing transport/control tests; `stop` unit test with a
  non-daemon PID file pointing at a live non-lilswarmsync process.
- **C2. Coalesce reconciles per peer (M).** In `src/daemon.rs`,
  replace spawn-per-announcement with a per-peer pending map
  (running flag + latest advertised root/hint). A finishing
  reconcile loops once if its peer's pending root moved. Test:
  unit-test the pending-state transitions; behaviour check via the
  existing two-node TCP test plus a write-burst smoke addition
  (50 rapid edits, assert convergence and no `stale node` warnings
  in the receiver log).
- **C3. One connect budget per peer (S–M).** In `RpcClient::connect`
  (`src/rpc.rs`), apply a single deadline (30 s) across endpoint
  attempts, each attempt capped at 10 s, keeping observed-endpoint-
  first order. Test: unit-test budget arithmetic with an injected
  clock or deadline parameter; manual check with an unroutable first
  endpoint that sync still completes via the second.
- **C4. Serve before the initial scan finishes (M–L).** Split
  `FolderState::new` into load (index/clock/watermark, no scan) and
  the existing finish-scan path. `run_sync` binds RPC, spawns the
  control socket and status writer, then triggers the first scan as
  a gated filesystem event. Guard: local changes found by that scan
  must not be announced before it completes (they are not — publish
  follows `finish_scan`). Object fetches served from the stale
  loaded index during that first scan may fail their size or hash
  checks at receivers and retry after the scan; that is expected
  and self-healing. Tests: lifecycle test extended to assert
  `ping` answers and `GetRoot` returns the loaded index's root while
  a scan of a slow (many-file) folder is in flight; existing startup
  tests (`FolderState::new` callers in tests) updated to the new
  constructor shape.

Gate C: full suite + smoke pass; on a 100k-file folder (multi-second
scan), `ping` answers within 1 s of process start, where today it
waits for the whole scan; write-burst convergence without
stale-node warning spam.

### Phase D — scale (after the first Swarm run; gated on D0)

- **D0. Benchmark harness (M).** A script under `scripts/` that
  generates 100k small files and a few large files, then records
  initial scan time, warm rescan time, per-batch save time (index
  bytes are already observable), and two-node initial-sync wall
  time. These numbers decide D1–D3 ordering. No code changes.
- **D1. Entry-fetch pagination (M–L, additive protocol).** Add a
  cursor-based entries request so a directory node larger than the
  16 MiB cap syncs in pages; old peers answering `Error` keep the
  current behaviour (sync of that node fails loudly, as today).
  Skip the `get_entries` round trip when only children changed
  (P2) in the same step if D0 shows it matters.
- **D2. Incremental index persistence (L, design first).** Replace
  whole-map rewrite per batch (options: append-only journal with
  periodic snapshots, or sharded snapshot files) only if D0 shows
  save time dominating. Needs a DESIGN.md section and a crash-
  recovery test story before code; index format gains a new magic
  with migration from `LILIDX2`, following the existing pattern.
- **D3. Large-file delta timeouts (M).** Scale the object-header
  timeout with expected size, and treat a basis far larger than the
  target as not worth chunking. Measure with the D0 large files
  (256 MiB and 2 GiB edits) before and after.
- **D4. Bounded event queues (M).** Replace the two unbounded
  channels with bounded ones whose overflow collapses to "full
  rescan" (filesystem) or drops to next heartbeat (announcements),
  preserving correctness because both already have periodic repair.

### Deferred, with reasons

- **Membership expiry / quorum (S7)** and **eviction race**: needs a
  liveness design (last-seen, drain state) that changes barrier and
  GC semantics. Until then: `--peers 1` on Swarm, stop-then-remove
  procedure, both already documented.
- **bincode migration (V2)**: unmaintained but only parses local
  state an attacker would already need write access to. Revisit
  with D2, which touches the same format.
- **`panic=abort` and recursive worst cases (S5)**: supervisors
  restart the daemon; inputs that could recurse deeply come from
  trusted members. Revisit only if the member trust model changes.
- **Byte-safe (non-UTF-8) paths, `..` symlink targets, hardlink
  preservation (D4/D5)**: protocol-level work with no current
  target-app requirement; documented as limits in A3 instead.
- **State dir outside the synced volume, `--advertise-addr`**:
  carried over from the earlier Phase 2 list; unchanged priority.

## Validation Plan

- Per step: the test named in the step, then `cargo test`,
  `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`.
- Per phase gate: `scripts/smoke-two-nodes.sh` (11 checks today;
  B-gate and C2 add cases), `cargo audit`, and a container build
  (`docker build -f deploy/swarm/Dockerfile`, or Podman equivalent)
  with a run + `ping` + `status` smoke inside the container.
- Durability evidence beyond unit tests: the Gate B kill -9 manual
  run, recorded in the phase commit message or PR description.
  True power-loss testing is out of scope here; B1's correctness
  argument is ordering (data and directory fsyncs precede the index
  write), verified by code inspection against the test.
- Swarm-only items stay on the TESTING.md checklist for the server
  run: root ownership sync between two daemons, task restart with a
  new IP, drain and volume wipe, key rotation.
- Highest-risk validation: Gate B's kill -9 convergence check,
  because it is the only end-to-end evidence for finding D1.

## Risks / Open Questions

- **Assumption: work stacks on `phase0-server-test`** (currently
  unpushed, at `ce3da5d`), one commit per step. If Phase 0 is
  merged or PR'd first, the same steps rebase onto `main` unchanged;
  tell me if you would rather branch separately.
- **Assumption: first-test scale** is at most ~100k files, ~10k
  files per directory, largest file ~2 GiB. Bigger targets move D1
  or D3 ahead of Phase C.
- **Open Question 1:** must any target app keep non-UTF-8 filenames
  or `..` symlink targets working? Default in this plan: no (B3
  skips with a warning; symlinks stay restricted). A "yes" turns B3
  into a protocol project and reprioritizes it.
- **Open Question 2:** is running the same app writable on two nodes
  a real use case? Default: no — last-writer-wins (D3) is accepted
  and documented. A "yes" means conflict copies must be guaranteed,
  which needs version-vector-style detection; that is a redesign,
  not a step in this plan.
- Rollback is per commit: every step reverts independently. The two
  stateful changes in A–C are safe to roll back — scan-cache v2 is
  ignored by old binaries (they re-hash), and dependency bumps
  revert with `Cargo.lock`. Phases A–C change neither the wire
  protocol nor the `entries.bin` format, so mixed old/new daemons
  keep syncing throughout. Phase D is the exception by design: D1
  is additive on the wire and D2 migrates the index format.


