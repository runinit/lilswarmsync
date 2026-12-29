# Hardening plan for server testing

**Two-node pilot verified with disposable data. Keep real workloads
outside the pilot.** See [the pilot runbook](deploy/swarm/PILOT.md)
and [the remaining gates](#i--evidence-and-release-gates).

The review of `0fa8025` covered all 24 modules and 31 commits since
`8a8bffa`. It reopened B1, B2 and C4. The original A–D plan follows
as history. The gates below supersede its readiness and performance
claims. A completed code change and acceptance on a Swarm are separate
milestones.

At the review baseline, 131 unit tests, one lifecycle test, formatting,
all-target Clippy and all 11 smoke scenarios passed. Cargo audit reported
zero vulnerabilities and five warnings. Recheck those warnings, including
bincode, Tokio and pin-project-lite in the normal Linux tree. Additional
local probes still found lost data and false acknowledgements. In every
test compare actual bytes, paths and metadata against an independent
expected manifest. Compare stored versions after restart as well.
Matching roots alone can hide damage.

## E — Data integrity and readiness

**Local implementation complete, 2026-12-26.** An unchecked
item still needs work. The failure examples in E–G were observed on
disposable local nodes unless marked as inspection.

The locked debug build passed 140 unit tests, one lifecycle test,
eight two-node integrity regressions and 11 smoke checks. Formatting,
all-target Clippy with warnings denied and the branch whitespace check
passed. Cargo audit still reported zero vulnerabilities and five warnings.
The Linux normal dependency tree contains bincode 1.3.3 (unmaintained),
Tokio 1.52.3 (unsoundness notice) and pin-project-lite 0.2.17 (yanked).
The other notices covered anyhow and rustix outside that tree.

To repeat locally on Linux, use a short path for the control sockets.
The smoke script uses ports 17441 and 17442. The integrity suite uses
temporary volumes, OS-assigned ports and limits on its own children.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked
python3 scripts/test-integrity.py
python3 scripts/test-handoff.py
bash scripts/smoke-two-nodes.sh
cargo audit
```

These results exclude hosted CI, container builds, full-scale benchmarks,
Swarm, root-to-root ownership and power cuts.

- [x] **E1 · P0 · Reject incomplete full transfers.** A 70,000-byte write
  under a 65,536-byte receiver limit returned success. The normal watcher
  propagated the shorter file back to the writer. Flush pending writes,
  check the actual length and sync the file before install, including
  full fallback from delta. Inject single-frame and final-frame failures
  on new and existing files. Require failed acknowledgement, intact
  source and old destination, unchanged receiver index, no leaked temps
  and a successful retry after lifting the limit.
  Local result on Linux, 2026-12-25. All three cases in
  `python3 scripts/test-integrity.py` failed before the change and passed
  afterwards, including delta fallback. The original watcher probe kept
  all 70,000 bytes and the receiver installed and indexed nothing.
  The workflow now runs the regressions after a locked debug build.
- [x] **E2 · P1 · Bind hashes to verified observations (B2).** Replacing an
  open 192 MiB file with the same size, mode and mtime left the old hash
  cached for the new inode through two full rescans. Hash an open handle,
  check identity and changes around the read and against the final path.
  Record only the validated metadata. Retire potentially poisoned v2
  caches. Force a replacement during hashing and verify a fresh scan
  and cache reload against the replacement bytes.
  Verified a forced mid-read rename and v2 invalidation in unit tests.
  The Linux 192 MiB probe now matches a cold rehash on the first scan
  and both rescans. Upgrading incurs one full rehash for cache v3.
  The parallel suite hit the lock failure tracked in G2a. The isolated
  lock test and the full serial suite passed.
- [x] **E3 · P1 · Surface scan errors.** Invalid UTF-8 in `.nolil` caused
  rescan and flush to succeed with stale bytes. Propagate scanner errors
  and incomplete observations through both commands. Test an unreadable
  or malformed ignore file, unstable paths, recovery and actual peer bytes.
  Both commands falsely succeeded on the old binary. The two-node test
  now gets the named error and verifies the edit arrives after repair.
  A partial observation test preserves the indexed child of an unstable
  directory. Each full scan uses one set of ignore rules throughout.
- [x] **E4 · P1 · Separate liveness from readiness (C4).** On restart a
  missing file passed wait before the scan finished. Keep ping responsive.
  Exclude startup, deferred and failed scan state from successful barriers,
  root reports and GC until a successful full scan. Exercise both ends
  over real sockets. Never log successful completion for a deferred scan.
  Linux regression, 2026-12-26. Pausing an initial scan with a FIFO
  reproduced stale acknowledgements at both ends. Ping stayed available
  after the fix, local and remote waits failed during the pause and after
  a scan error, and repair plus rescan converged on the offline edit.
  A unit test verifies that an intervening event requires a fresh scan.
  Upgrade every daemon before relying on these gates.
- [x] **E5 · P1 · Make persistence failures visible (B1/B4).** Blocking
  the receiver's index rename still let the source flush succeed. A
  subsequent unchanged scan never retried. Require a durable retry before
  acknowledging. Test index, clock and watermark failures and recovery.
  By inspection, directory open/sync errors are ignored, metadata follows
  the receive file sync and identity creation ignores directory errors.
  Check actual surviving parent directories, file and directory metadata,
  identity and state-file ordering. Exercise failed writes separately
  from process kills and real power loss.
  Local Linux result, 2026-12-26. The obstructed index now prevented a
  successful flush. An unchanged rescan after repair persisted the same
  source version and a restart preserved it. Clock and GC write failures,
  corrupt state and missing or replaced directories have targeted tests.
  The required syncs now propagate errors on Unix. Power-cut behavior
  remains a separate server gate in I4.
- [x] **E6 · Preserve progress while polling.** A follow-up under E4 with
  512 different files and a 50 ms poll interval repeatedly interrupted
  object transfers on the source. Preserve verified read access during
  ordinary scans without making startup or failed state eligible.
  All 512 distinct payloads arrived byte-for-byte on three consecutive
  Linux runs after the fix. A unit test checks read and acknowledgement
  eligibility through startup, refresh, scan failure and recovery.
- [x] **E7 · Catch up after a busy peer.** A restarted replica missed
  an edit when the writer was scanning during the first probe. With
  periodic announcements held back, wait timed out even after the
  writer recovered. Wait now uses a differing authenticated root to
  schedule reconciliation through the usual per-peer queue. The
  two-node regression confirms the receiver gets the missing bytes
  before the next heartbeat. This does not satisfy G1 across partitions.

## F — Convergence and recovery

**Local implementation complete, 2026-12-26.** The locked
debug build passed 151 unit tests, one daemon lifecycle test, nine Linux
integrity regressions and all 11 two-node smoke checks. Formatting,
all-target Clippy with warnings denied and the whitespace check passed.
Cargo audit reported zero vulnerabilities and the same five warnings as
Phase E. The Linux commands above reproduce the checks.

This is local evidence only. The upgrade changes the on-disk GC format.
Upgrade peers together and keep old volumes offline. See [recovery
instructions](README.md#recovering-a-stale-replica). Swarm acceptance
and a writer checkpoint across partitions remain open.

- [x] **F1 · P1 · Define subtree conflict semantics.** A v3 directory
  deletion with v4 child deletion removed a v6 child edit by generating
  a v7 tombstone. Resolve descendants before destructive pruning, retain
  newer data or a conflict copy, test both pull orders and include
  directory-to-file and symlink replacements.

  A delete leaves newer children and ignored files in place. A file or
  symlink replacement saves the whole directory as a conflict copy if
  it holds a newer live descendant. Inherited deletions use the parent's
  version until explicit child records arrive. The loopback test checks
  both pull orders for each parent change, the surviving bytes and the
  persisted v6 edit or v4 deletion at the original path. A separate test
  caught an early implementation moving an ignored log on deletion and
  now verifies that the log stays at its original path.
- [x] **F2 · P1 · Prevent stale snapshot resurrection.** Restoring an
  acknowledged peer's pre-delete state after GC brought a v1 file back.
  Document clean reseeding and quarantine stale restores. Design path-level
  delete history or an enforced rejoin checkpoint. Reject stale live
  versions while permitting unrelated older files from the same origin.

  The atomic GC record now retains a local version per deleted path.
  A two-node rollback test restores the original identity, bytes, clock
  and index after both replicas collect a deletion. The current node
  rejects v1 after restart and reports the need to reseed. Controls cover
  unrelated paths, higher recreations, watermark merge, legacy migration
  and corrupt state. History covers only deletions collected locally
  after upgrade. See the README before restoring any volume.
- [x] **F3 · P1 · Reconcile newly ignored files.** A missing, previously
  indexed ignored file blocked an unrelated file on a new replica.
  Separate local exclusions from transferable live state. Preserve
  existing remote data, make independent transfers progress, report
  incomplete convergence and test joins and rule changes.

  The receiver installs a winning `.nolil` and completes a gated scan
  before filtering siblings. Scans remove excluded paths from the index
  and object map without sending deletes. A three-node test checks the
  existing copy, clean join, persisted exclusions and re-inclusion.
  A separate missing-object test checks partial progress in two
  directories, a named pull error and convergence after repair.
- [x] **F4 · P2 · Align scan, watch and receive rules.** A Unix name with
  a backslash was advertised but rejected silently. The README example
  for `build/` and `!build/keep.txt` lost the exception during traversal.
  Unify path validation and ignore semantics, including directory-only
  rules and invalid names, and assert identical full and incremental
  manifests with useful warnings.

  Full and event scans share the same file observation code. All three
  paths use the same filename and ordered ignore checks. Directory-only
  rules allow a regular file of the same name. Excluded parents of
  included files are implicit. A newer exception can cross an old
  directory tombstone, and a loopback test verifies it survives GC and
  restart. Other checks cover identical full and event indexes, legacy
  invalid paths, a missed rule event and the daemon warning on Unix.

## G — Handoff and operations

**Local implementation complete, 2026-12-26.** The locked
debug build passed 156 unit tests, two daemon lifecycle tests, nine
Linux integrity tests, five handoff and routing tests and all 11 smoke
checks. Formatting, all-target Clippy with warnings denied and the
branch whitespace check passed. Cargo audit reported zero vulnerabilities
and the same five warnings recorded under E. The Linux commands above
include the new multi-node suite, now also configured in CI.

Use [the Swarm test guide](deploy/swarm/TESTING.md) with disposable
volumes and the same build on every node. Hosted CI, container builds,
Swarm DNS, task IP changes, ownership and power-loss tests remain
unverified. A loopback port change exercises endpoint replacement only.

- [x] **G1 · P1 · Require a writer checkpoint.** With four fully connected
  nodes at v1, C/D stopped, A flushed v2 to B with `--peers 1`. After
  switching the running pair, C matched D at v1 and plain wait passed.

  The source returns its confirmed live root as `checkpoint`. Destination
  `wait --checkpoint` requires it and rechecks local readiness, both roots
  and membership. A separate local verb rejects old daemons. Upgrade
  all peers for verified startup. Loopback tests cover disjoint pairs,
  zero peers, timeout, recovery with v2 bytes, invalid requests and GC.
  Unit tests cover mixed replies. The application still needs to stop
  writes and verify the final sequence independently.
- [x] **G2 · P2 · Bind stop to a folder.** A stale PID for another live
  daemon stopped the wrong volume. Verify control socket or lock ownership
  and process lifetime, keep PID cleanup under the owning lock and test
  two simultaneous folders and a replacement process.

  The CLI connects before reading the PID. Only a matching background
  owner accepts shutdown on that same connection. A lifecycle test
  verifies that crossed PID records, a redirected state directory and a
  replaced process all fail safely. Normal stop still releases the lock
  and removes the owner's PID record.
- [x] **G2a · Lock lifetime.** The daemon guard test failed to reacquire
  the folder after PID cleanup during one parallel run. Keeping a duplicate
  descriptor open reproduced the failure deterministically. Explicit unlock
  after cleanup passed that regression and the parallel suite.
- [x] **G3 · P2 · Distinguish membership, routing and freshness.** Four
  nodes learned all IDs with one common seed and with a chain. In both
  cases an edge node matched one of three peers and reported two missing
  routes. Seeding every pair gave three matches from every node. Documented
  the full-seed requirement. Nodes still advertise only their own endpoints.

  Status separates known addresses, last contact, last root and failed
  probes. A stopped peer kept its saved endpoint but failed a direct
  probe. Restarting the same ID on a new port restored a successful
  barrier and transferred the expected bytes. Tests cover delayed
  announcements, stale snapshots, clock rollback and the independent
  150-second limit on GC announcements. A direct probe can clear a
  failure in status without providing a GC acknowledgement.

## H — Algorithm and load work from source inspection

**Local implementation complete, 2026-12-26. Next is I2.** Formatting,
all-target Clippy with warnings denied, branch whitespace checks, 167
unit tests, two lifecycle tests, ten integrity tests, seven handoff and
load tests and all eleven smoke checks passed. Both opt-in measurement
tests ran separately in release mode. Cargo audit reported zero
vulnerabilities and the same five warnings recorded under E.

Use the Linux checks under E. Set `LILSWARMSYNC_OLD_BINARY` to the path
of a daemon built from `e55f179` for the seventh handoff check. With no
old binary the mixed-version check is skipped. For the staging guard,
`SMALL_FILES=4096 BIG_MB=80 bash scripts/bench-scale.sh target/release/lilswarmsync`
after `cargo build --release --locked` matched all 4,097 files on both
nodes and the final 80 MiB file after a delta. This single run validates
content above the staging budget. Representative server performance,
hosted CI, real Swarm and power-loss testing remain open.

- [x] **H1 · High.** F1 had already replaced the full descendant walk
  with a sorted seek and prefix check. The explicit half-open range from
  `path/` through (excluding) `path0` handles adjacent names, nested
  Unicode paths and existing tombstones. The original five billion visits
  were a source estimate for a growing flat 100k import.

  Run `cargo test --locked --release --bin lilswarmsync profile_descendant_lookup -- --ignored --nocapture`.
  Five Linux release samples on a Ryzen 9 8945HS with a prebuilt 100k
  flat index took 18.05–18.60 ms thread CPU, 18.09–18.65 ms of work under
  a single write lock and 18.31–18.94 ms for a competing loopback GetRoot.
  This isolates 100k empty descendant lookups. Transfers, installs, tree
  updates and persistence are outside this measurement.
- [x] **H2 · High (D1).** Both Merkle metadata and entry values use
  256-row sorted ranges pinned to a node hash. Changed-page digests
  allow streaming verification before installation. The offset protocol
  remains available for older peers. A 48,001-entry loopback fixture
  produced 17,580,697-byte node and 20,208,393-byte entry JSON messages
  against the 16,777,216-byte cap. The paged pull verified the changed
  bytes and final root with zero legacy reads. Tests cover separate child
  pages and directory mutation between requests. A Phase G daemon built
  from `e55f179` exchanged 520 files in each direction with this version.
  The old whole-node limit still applies to mixed groups.
- [x] **H3 · Medium.** Refill at most eight fetch jobs and install a
  batch before staging the next one. Limit a batch to 256 files and
  64 MiB including the shared-copy allowance. A larger object can run
  alone. Check available space on the receive filesystem before each
  batch. This is an estimate, with write and sync errors still decisive.
  A simulated three-byte budget skipped a larger object and installed
  its two-byte sibling. Tests cover retry, independent progress on a
  failed transfer, cancelled leaders and waiters, and cancellation while
  waiting to install staged files.
- [x] **H4 · Medium (D0/D2).** Patch direct hashes and rehash dirty
  ancestors. Both incremental maps matched complete derivation across
  160 mixed batches. Skip identical cache records and previously synced
  clock values. The lower-clock install test reproduced the duplicate
  write, then checked the clock inode, bytes and stored version across
  SIGKILL after acknowledgement. This does not simulate a power cut.

  `python3 scripts/profile-edits.py` traces Linux release tests with
  strace on a 1,024-file fixture. Across 20 batches per case on tmpfs,
  median snapshot writes and sync calls for local single-file edits
  stayed at 227,131.5 bytes and six calls. Duplicate events stayed at
  zero. Installing a lower-clock remote directory dropped from 123,776.5
  bytes and six calls to 123,768.5 bytes and four calls. Changed indexes
  and caches remain whole snapshots. Defer the journal decision to I2,
  with no fixed entry-count threshold.
- [x] **H5 · Medium (C2/C3/D4).** Bound raw watcher events, debounce
  paths, outgoing announcements, probes, startup peer-list work and
  per-barrier fanout. Initial root discovery moved outside the mutation
  gate. Each metadata or stream-open deadline includes discovery, pooled
  retries, reconnect and the header. See [RPC limits](DESIGN.md#rpcs)
  for the remaining cumulative waits. A busy-startup test caught a lost
  diagnostic during this change. Restoring the failed-sync record and
  warning made the original regression pass.

  On Linux loopback with debug binaries, pause C with SIGSTOP and restart
  A. Three bursts of 50 writes reached B in 1.259–1.262 s each from the
  final write, including the 500 ms debounce and file stabilization.
  Announcement observation and verified bytes fell in the same 10 ms
  sampling window. A and B peak RSS moved from 16,292 and 16,080 KiB to
  16,776 and 16,804 KiB. A separate 3,000-write overflow triggered a full
  scan. B received the final bytes before any barrier. After resuming C
  all three matched the expected bytes and passed all-peer waits.

## I — Evidence and release gates

- [x] **I1.** Give both scripts private temporary subdirectories. Never
  remove caller-selected directories. Bound startup, check child liveness,
  fail on byte or manifest mismatch and exercise daemon fault checks in CI.
  Each script now prints and retains a private run directory. Parent
  sentinel files survived failed launches and successful runs. Local
  smoke passed 11 checks. A debug benchmark with 127 small files and
  8 MiB of random data matched both manifests and the final delta. A
  deliberately altered small file made a separate run fail. CI runs
  the fault suite on Linux and the smoke test on manual dispatch.
- [ ] **I2.** Profile unique and duplicate small files and non-repeating
  large data with repeated warm, incremental, initial sync and 256 MiB
  and 2 GiB delta runs. Separate CPU, disk, lock and network costs.
  Record sample counts and environment. The prior 76 s run did not
  isolate per-file network latency. Repeat on representative servers.
- [x] **I3.** Correct DESIGN.md hash fields, byte order, pooled connections,
  paging and GC limits. Document shared secret storage and rotation in
  SECURITY.md. Align README and the Swarm guide with actual readiness,
  handoff, ignore, discovery and restore semantics.
- [ ] **I4.** On isolated Swarm volumes verify reachable task addresses
  and identities, root-to-root ownership, writable app directories,
  privileged chown and historical mtime set before indexing. Include
  restart with a new IP, partition, verified migration, drain and clean
  reseed. Confirm eviction on every survivor before reactivation and
  exercise key rotation. Preserve the build ID, diagnostics and teardown
  instructions. Test power interruption separately from kill -9.

### Two-node pilot, 2026-12-29

The release binary came from `2ed11c8589cf` using the Swarm Dockerfile
and Rust 1.94.1. Its SHA-256 on both hosts was
`68512d1c2f13ddd1b91d2fd3a59be2f5f0beba01c7a57cd02554c5c68b6512f8`.
Formatting, strict Clippy, 167 unit, 2 lifecycle, 10 integrity, 7 handoff
and 11 smoke checks passed locally, including the separate mixed-version
check against `e55f179`. Two profiling tests were ignored. Cargo audit
reported the five warnings listed under E and no vulnerabilities.

Two Linux amd64 hosts running Docker 29.10.1 used separate local Btrfs
directories. Task DNS recovered on the first 30 s retry. Both tasks
reported each other's expected IDs and matching roots. Disk checks
confirmed non-root writes, modes 0600 and 0755, a 2022 file mtime,
a separate chown-only change and deletion. A 64 KiB edit in 16 MiB
of random data fetched 80,300 bytes. Both SHA-256 comparisons passed.

The Redis writer saved records 1–4 and stopped. The destination accepted
the writer's checkpoint, rejected the earlier checkpoint, passed
`redis-check-rdb` and loaded exactly 1–4. The fifth record and new
snapshot then replicated in reverse. While one sync task was down, a
one-peer flush timed out. The replacement kept its identity, learned a
new address and caught up with an atomic page replacement. Both HTTP
readers served the new bytes. [The pilot check](scripts/check-pilot.sh)
passed and rejected the reversed writer assignment.

I4 remains open for a controlled partition, drain, reseed, eviction,
rotation and power interruption. Use dedicated hosts for disruptive
checks. I2 and independent restore validation remain open. This trial
covered explicit snapshots with one writer and manual handoff only.

### Crash and rejoin, 2026-12-29

With two-way sync, the former writer's last local RDB and the promoted
writer's first save tied on Lamport time. The former writer's higher
node ID won. Both files then matched, but restoring either lost the
post-promotion write that remained in memory. A local replay with the
same files reproduced the rollback.

The [single-writer procedure](deploy/swarm/PILOT.md#unplanned-promotion)
passed on the same two-node Swarm with `b624170d1cf1`. Both nodes pinned
the original writer. After SIGKILL of that Redis task and its local sync
task, the survivor recovered 16 of 26 acknowledged test records. Its
operator-directed promotion took about nine seconds to the first observed
write. On rejoin both RDBs had version 27. Both peers reported degraded
health, rejected a one-peer wait and retained their original bytes. The
wrong checkpoint could not change the former writer's pin.

Independent restores recovered records 17–24 from the old disk. We
inserted those records before the new write on the survivor and verified
the merged save, then explicitly authorized the old node to follow it.
The planned move back loaded all 24 saved records and the new write.
Records 25–26 never reached an RDB. The upgraded pilot check also caught
an unsaved key with identical disk copies. The original two keys and
all five healthy tasks were verified after cleanup.

Local gates passed with 169 unit tests, two lifecycle tests, ten
integrity tests, nine handoff tests including the separate `e55f179`
compatibility check, 11 smoke checks, formatting and strict Clippy.
Two profiling tests remained ignored. Audit reported the five existing
warnings. I4 remains open for host-level failures and the other scenarios
above. Manual isolation and application reconciliation were essential.

**Acceptance order.** Run focused tests, locked suite, format and
all-target Clippy for each code step. Run the local smoke and fault suite
before a server trial. Require E, F and the handoff guarantees in G,
independent backups and acceptance on disposable volumes before real
application data. Track hosted CI, container, actual Swarm and power-loss
evidence separately. Keep one writable application instance at a time.

## Historical A–D plan and findings

The original baseline was `ce3da5d`. A–C and D0/D1/D3/D4 landed as
code. D2 was a design decision. A1 required ed25519-dalek 3 and snow
0.10 to pick up curve25519-dalek 5.1. C4 superseded the 15-minute
healthcheck stopgap. The following records the original intent and
estimates, including assumptions superseded above.

### Goal

Close every finding from the audit in risk order: first make the Swarm
test honest and reproducible, then make synced data survive crashes and
edits the scanner can miss, then remove the stalls that show up under
load, and only then chase scale. No wire-protocol or index-format breaks
in Phases A–C, so a rolling Swarm update stays possible throughout.

### Success Criteria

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

### Approach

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

### Findings map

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

### Steps

Sizes: S = under an hour, M = a few hours, L = a day or more.
Each step is one commit and ships with its test named below.

#### Phase A — before the Swarm test (honesty and hygiene)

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

#### Phase B — before real data (durability)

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

#### Phase C — stability under load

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

#### Phase D — scale (after the first Swarm run; gated on D0)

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

### Validation Plan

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

### Risks / Open Questions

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
