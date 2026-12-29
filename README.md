# lilswarmsync

Peer-to-peer folder sync for replicated Docker Swarm volumes.

lilswarmsync is a hard fork of [lilsync](https://github.com/vrypan/lilsync)
by Panagiotis Vryonis, taken at v0.5.0. It keeps lilsync's model (a small,
trusted group of equal nodes, each holding a full copy of the folder, over
Noise-encrypted TCP) and adds what a Swarm cluster needs:

- delta transfers, so edits to large files send only the changed chunks
- ownership and mtime sync, for containers that run as non-root users
- a local control socket with `flush` and `wait --checkpoint` to verify
  the writer's last confirmed tree before a task moves
- group-key joining, so nodes admit each other without invite tickets

Its wire protocol is **not compatible** with lilsync; the two refuse each
other at the handshake.

> [!WARNING]
> lilswarmsync is **experimental**, as is the lilsync code it builds on.
> There may be bugs that could DELETE or EXPOSE your files. Use it at your
> own risk.

## How it works

`lilswarmsync` syncs a folder between a small, **trusted** group of nodes.

- Designed for peer-to-peer sync between your own machines or other trusted
  peers.

- End-to-end encrypted: peers talk over Noise-encrypted TCP connections
  authenticated by their Ed25519 node keys.

- Works on any network where your nodes can reach each other directly: a
  LAN, a Swarm overlay network, a [Tailscale](https://tailscale.com) tailnet,
  or a VPN. Peers are bootstrapped from a shared group key and seed list, or
  from join tickets, and keep each other's addresses up to date over the
  encrypted connections. There is no relay, NAT traversal, or central
  discovery service.

- No central node: every node is equal. Each keeps a full copy of the synced
  folder and each can admit new nodes.

## What lilswarmsync adds

### Delta transfers

Changed files are rebuilt from the copy already on disk. The sender splits
the new version into content-defined chunks (FastCDC, 16 KiB to 1 MiB
average depending on file size) and sends the list of chunk hashes. The
receiver chunks its local copy the same way, reuses every matching chunk and
fetches only the missing byte ranges. Each chunk and the whole file are
checked against BLAKE3 hashes before install; any failure falls back to a
full transfer. Files under 256 KiB are always sent whole. Logged as
`delta path=... reused=... fetched=...`.

In testing, a 4 KiB insert, a 1 KiB overwrite and a 100 KiB append to a
64 MiB file fetched 178 KB.

### Ownership and modification times

Entries carry the file's uid/gid and mtime. When the daemon runs as root,
ownership is applied to received files and directories, and a `chown` alone
syncs as a change. That is what containers running as non-root users need.
Non-root daemons (or `--no-preserve-owner`) neither apply nor report
ownership, so they never fight a root node over it. If a `chown` is refused
(rootless containers, root-squashed mounts), ownership tracking switches off
for that process with a warning. mtimes are applied to files, not
directories.

### Control socket, flush and wait

The daemon serves `<folder>/.lil/control.sock` (mode 0600), one JSON
request per connection:

```bash
lilswarmsync flush <folder> [--peers N] [--timeout-secs 30]   # rescan now, wait for N peers to hold it
lilswarmsync wait  <folder> [--checkpoint LIVE_ROOT] [--peers N] [--timeout-secs 30]   # wait until N peers match this node
lilswarmsync rescan <folder>
lilswarmsync ping   <folder> [--timeout-secs 5]                # health check: does the daemon answer?
```

`ping` checks liveness. During startup, a pending rescan or a failed
scan, the daemon can answer ping while its roots are unavailable.
`rescan` and `flush` exit nonzero on a scan error. Repair the reported
path and run `rescan` to verify the full folder again.

`flush` and `wait` poll peers directly with `GetRoot`. When a peer
reports a different root, `wait` can trigger a local sync. All counted peers
must match the same local state and live roots in a single round. The
commands return both roots on success and exit nonzero on timeout.
Upgrade all peers before relying on these checks. Older peers can
report a stale index at startup.

**Before moving a writer**, stop application writes and keep them stopped
through verification. Run `lilswarmsync flush /data --peers 1` on the
source. Require exit 0 and copy the complete 64-digit `checkpoint` from
its JSON response through the handoff controller, outside the synced tree.
On the destination, supply that value as `CHECKPOINT` and run

```bash
lilswarmsync wait /data --peers 1 --checkpoint "${CHECKPOINT:?missing writer checkpoint}"
```

Stop on any failure. Plain `wait` can succeed on an isolated pair holding
old data. A checkpoint requires the exact live tree confirmed by the
writer, including versions. Garbage collection can change the state root
while keeping this checkpoint valid. Later edits can make it unreachable.
In that case investigate and flush again on the authoritative writer.
This check does not fence other writers or force a destination disk scan.
Independently verify the manifest and last application sequence number
before enabling writes. Keep an external backup and use disposable volumes.

Without `--peers`, every active member must match, and a member that is
down (a drained or wiped Swarm node that was never removed) makes every
barrier time out. On Swarm, pass `--peers 1` (or a quorum) instead. A node
that has not joined any peer yet keeps waiting until it has enough of them
or the timeout passes. `--peers 0` still requires local readiness and any
supplied checkpoint.

Raw protocol: `{"cmd":"ping"}`, `{"cmd":"status"}`, `{"cmd":"rescan"}`,
`{"cmd":"flush","min_peers":1,"timeout_ms":30000}`,
`{"cmd":"set_writer","writer_id":"<full node ID>","checkpoint":"<64 hex digits>"}`,
`{"cmd":"wait","min_peers":1,"timeout_ms":30000}`, or
`{"cmd":"wait_checkpoint","checkpoint":"<64 hex digits>","min_peers":1,"timeout_ms":30000}`.
Each answer is one JSON line with `"ok"`. Use the dedicated verb for
checkpointed waits. An old daemon can silently ignore extra fields on
ordinary `wait`. Require upgraded peers and never fall back to plain wait.

### Single-writer folders

By default, peers exchange edits in both directions. For a folder owned
by one application writer, pin **every daemon** to that writer's full
node ID. This covers the entire folder, including ignore rules and
deletions. Use separate roots for apps that move independently.

1. Upgrade all nodes and stop application writes. Verify a common
   checkpoint and the application data as above. Record the writer's
   64-digit ID from its own `peers` output (`[self]`).
2. Run this on the writer first, then locally on each replica with the
   same ID and checkpoint.

   ```bash
   lilswarmsync set-writer /data "${WRITER_ID:?}" --checkpoint "${CHECKPOINT:?}"
   lilswarmsync wait /data --checkpoint "$CHECKPOINT"
   ```

3. Require success and the expected `writer_id` on **each node** before
   starting the app. Repeat the sequence with the destination ID during
   a planned move. A barrier compares trees. Its `writer_id` reports
   only the local configuration.

The command rescans under the same lock as incoming changes and requires
the approved local live root and an active member ID. The writer pulls
no remote changes. Replicas pull directly from that authenticated peer
only. Normal version checks still apply. A conflicting replica can stay
out of sync until you [reseed it](#recovering-a-stale-replica).

The pin survives restarts in `.lil/writer-id`. Keep it with the local
identity. A fresh volume starts in two-way mode and an older binary
ignores the pin. Never downgrade or restore a stale volume into a live
group. To return to two-way sync, stop all writers, verify convergence,
stop every daemon, and remove only the pin file on each member.

**After a crash**, fence the old app and isolate its sync task first.
Validate the surviving application snapshot, accept any loss explicitly
and pin the survivor to itself **before** allowing writes or reconnecting
the old node. Keep both histories for review. See the [pilot recovery
steps](deploy/swarm/PILOT.md#unplanned-promotion). This is manual
source selection. It cannot stop an application, elect a leader, or
recover a save that never reached the survivor.

### Group-key joining (no invite tickets)

```bash
# Once, outside the sync root. Install this same key privately on each node.
(umask 077 && set -C && lilswarmsync keygen > group.key)
lilswarmsync watch /data --port 7420 --group-key-file group.key --seed host1:7420 --seed host2:7420
# or: LILSWARMSYNC_GROUP_KEY_FILE=... LILSWARMSYNC_SEEDS=tasks.lilswarmsync_lilswarmsync:7420
```

**Give every node a seed list that resolves to every other node.** On
Swarm use `tasks.<stack>_<service>:7420` and verify the task addresses
from inside each container. A service VIP, a chain or a shared seed
that resolves to a single host can spread all member IDs while leaving
peers without direct addresses. Allow TCP between every pair. With all
nodes up, run `lilswarmsync wait /data` on each one to check the full group.

Nodes re-resolve seeds every 30 s and skip their own and known active
addresses. Each side proves it knows the key over both node IDs. The
joiner checks the responder's proof before merging its member list by
Lamport clock. Invite tickets still work alongside.

A node removed with `lilswarmsync remove` stays removed: key joins from its
node ID are refused, and the seed loop does not re-add it. Only an invite
ticket re-admits that ID. To evict a node:

1. Stop it first. A node that is still running can key-join a member that
   has not heard of the removal yet, and the newer join wins.
2. Run `lilswarmsync remove <folder> <node-id>` on any member.
3. Confirm the removal on every survivor before reconnecting that node.
   If it could start with a fresh identity, [rotate the group key](SECURITY.md#protecting-and-rotating-the-group-key).

### Docker Swarm

[`deploy/swarm/`](deploy/swarm/) has a Dockerfile and a stack file. They run
one lilswarmsync task per node (`mode: global`) over a bind-mounted
`/var/lib/lilvol`, with the group key as a Docker secret and seeds from
Swarm DNS. The [two-node pilot](deploy/swarm/PILOT.md) uses a separate
directory and secret. It exercises a read-only HTTP site and manual
Redis snapshots on an isolated Swarm. Keep real application data out
of the pilot. A checkpoint does not prevent concurrent writers or
provide automatic failover.

Mount a subfolder such as `/var/lib/lilvol/myapp` into application
containers, not `/var/lib/lilvol` itself: the top folder holds `.lil`, with
the node's private key and control socket. The stack file's comments cover
the stack name, firewall ports, barriers and inotify limits.
[`deploy/swarm/TESTING.md`](deploy/swarm/TESTING.md) walks through building,
deploying and testing on a real Swarm.

### Compatibility

- **Wire protocol:** new RPCs (`GetChunkList`, `GetChunks`, `KeyJoin`), a new
  entry hash (`lil-entry-v2`) and a new handshake label. lilsync nodes are
  refused, and so are tickets from them (ticket version 3).
- **Upgrading in place:** an existing `.lil/entries.bin` from lilsync 0.5 is migrated
  on first start, and new indexes are written with a `LILIDX2` header. Every
  member of a group must be switched over together.

## Installation

There are no published release binaries or Homebrew formula yet. Build from
source with Rust 1.94.1 or newer:

```bash
git clone https://github.com/runinit/lilswarmsync
cd lilswarmsync
cargo build --release
sudo install -m 0755 target/release/lilswarmsync /usr/local/bin/lilswarmsync
```

For Docker Swarm, build the image instead (see [`deploy/swarm/`](deploy/swarm/)):

```bash
docker build -f deploy/swarm/Dockerfile -t lilswarmsync:0.6.0 .
```

## Basic Usage

Start the sync daemon in the background (creates a new single-node group on
first run):

```bash
lilswarmsync start /path/to/folder
```

Logs are written to `/path/to/folder/.lil/sync.log` (10 MB rolling, one
backup). To stop the daemon:

```bash
lilswarmsync stop /path/to/folder
```

`stop` asks the background daemon on this folder's control socket to
shut itself down. It checks the PID and the folder's device and inode.
A successful response means shutdown was accepted. The owner removes
its PID record before releasing the lock. A missing or redirected socket,
an old daemon or a mismatched PID fails closed. Use a short folder path
so the Unix socket can bind. If control is unavailable, verify the process
and folder through the service supervisor before stopping it. Never send
a signal based on a stale PID file alone.

To run in the foreground instead (useful for debugging):

```bash
lilswarmsync watch /path/to/folder
```

State is stored inside the synced folder under `.lil/`:

| File | Purpose |
|---|---|
| `private.key` | Node identity key |
| `port` | Persisted RPC listen port (reused across restarts) |
| `endpoints.json` | Last known peer addresses |
| `daemon.lock` | Exclusive process lock |
| `daemon.pid` | PID of the background daemon (written after acquiring the daemon lock, removed by the owner on exit) |
| `sync.log` | Daemon log file (rolling, 10 MB cap) |
| `peers.json` | Known peers and group membership |
| `invites.json` | Pending invite tokens |
| `invites.lock` | Interprocess lock for creating and consuming invite tokens |
| `entries.bin` | Persisted entry index (survives restarts) |
| `lamport` | Persisted Lamport clock |
| `gc-watermark.bin` | Persisted tombstone garbage-collection watermark |
| `writer-id` | Optional local writer pin for this folder |
| `status.json` | Disposable snapshot of daemon activity and peer health |
| `control.sock` | Local control socket (ping, flush, wait, wait_checkpoint, set_writer, rescan, status, stop) |

## Adding a Second Node

Generate an invite on the first node:

```bash
lilswarmsync invite /path/to/folder
```

This prints a base62 ticket that embeds the inviter's node ID, a one-time
secret, and the addresses where the inviter is reachable (detected from its
local interfaces — including Tailscale/VPN addresses). Use
`--endpoint <host:port>` to override the detected addresses, e.g. with a DNS
name. On the second node:

```bash
lilswarmsync join /path/to/folder2 <ticket>
```

`join` completes the handshake and then starts the daemon in the foreground.
Use `--exit` to join and exit instead, then run `lilswarmsync start` to launch the
background daemon.

## Subcommands

```
lilswarmsync start  <folder> [--name <name>] [--poll] [--interval-ms <ms>]
                    [--announce-interval-secs <secs>] [--port <port>]
lilswarmsync watch  <folder> [--name <name>] [--poll] [--interval-ms <ms>]
                    [--announce-interval-secs <secs>] [--status] [--port <port>]
lilswarmsync stop   <folder>
lilswarmsync status <folder>
lilswarmsync invite <folder> [--expire-secs <secs>] [--endpoint <host:port>]...
lilswarmsync join   <folder> <ticket> [--name <name>] [--exit] [--port <port>]
lilswarmsync peers  <folder>
lilswarmsync remove <folder> <id>
lilswarmsync flush  <folder> [--peers N] [--timeout-secs S]
lilswarmsync wait   <folder> [--checkpoint LIVE_ROOT] [--peers N] [--timeout-secs S]
lilswarmsync set-writer <folder> <writer-id> --checkpoint LIVE_ROOT
lilswarmsync rescan <folder>
lilswarmsync ping   <folder> [--timeout-secs S]
lilswarmsync keygen
```

`start`, `watch` and `join` also take `--group-key-file`, `--seed` and
`--no-preserve-owner` (environment: `LILSWARMSYNC_GROUP_KEY_FILE`,
`LILSWARMSYNC_SEEDS`, `LILSWARMSYNC_NO_PRESERVE_OWNER`). `--name` can also be
set with `LILSWARMSYNC_NAME`, which lets a Swarm stack use
`{{.Node.Hostname}}`.

- `start` forks into the background; logs go to `<folder>/.lil/sync.log`.
- `status` is read-only. `ROUTE` shows whether a candidate address is
  known, `SEEN` shows the last authenticated contact and `ROOT AGE` shows
  how old the last root report is. `synced` requires a known route, recent
  contact and matching state and live roots. Contact and root reports
  expire independently after 150 seconds. A failed barrier probe stays
  visible until a direct root request succeeds. Run `wait` without
  `--peers` to check all active peers again.
- Health is `degraded` while the local index is unverified or any active
  peer lacks a route, is unconfirmed, stale, syncing or otherwise out of
  sync. Check the expected membership separately. A ready node can be
  alone, and a recent report is no guarantee of current reachability.
- `watch` runs in the foreground; logs go to the terminal.
- `--status` (watch only) shows a live colour peer-status view instead of log lines.
- `--name` sets a human-readable label shared with peers while the daemon runs.
- `--poll` uses filesystem polling instead of native OS notifications.
- `--interval-ms` sets the watcher debounce window (default 500 ms).
- `--announce-interval-secs` sets how often the daemon checks whether to
  re-announce its state (default 10 s). Local changes are announced
  immediately; state that changed by other means (such as a sync) goes out
  at the next check, and unchanged state is re-announced every 60 s.
- `--port` sets the RPC listen port. The port is persisted in `.lil/port` and
  reused on later runs, so peers keep a stable address for this node; without
  `--port` the first run picks a free port. Each synced folder on a machine
  needs its own port.
- `--expire-secs` sets invite lifetime (default 3600 s).
- `--endpoint` overrides the addresses embedded in the ticket (repeatable);
  useful when the joining node should connect via a specific address or DNS
  name.
- `--exit` makes `join` stop after writing group state instead of starting the daemon.

## Networking

Peers find each other over authenticated, encrypted TCP connections.

- **Bootstrap**: a join ticket carries the inviter's addresses. Group-key
  joining uses the full seed list described above.
- **Refresh**: every node periodically gossips its listen port and interface
  addresses to the other members over the encrypted RPC channel, and each
  receiver also records the address it actually saw the sender connect from.
  Last known addresses are persisted in `.lil/endpoints.json` and reused
  across restarts.

Each node advertises only its own endpoints. If addresses change while
the group is offline, refresh the seeds or use fresh invites for the
missing connections. Check every node for `no route` or `probe failed`
before relying on the group.

## Recovering a stale replica

Keep a restored snapshot **offline**. Stop the writer and the stale
daemon. If a pull reports a stale path after garbage collection, isolate
the named peer and keep its volume for inspection. On a current member,
remove the stopped identity with `lilswarmsync remove <folder> <old-id>`.
Rejoin from an empty volume with a fresh identity and a current invite.
Never copy the old `.lil/` or data tree into the new volume. Compare the
files, permissions and application checkpoint against a trusted replica
before allowing writes. Recover any extra edits separately after review.

Each upgraded node remembers the paths it garbage-collects and refuses
older live versions there. This local history grows with distinct deleted
paths. It cannot cover earlier collections, newly joined nodes that missed
those deletions, a rollback of the whole group or restored bytes indexed
as new edits. Upgrade the group together. After the next GC write the
older binary cannot read the upgraded watermark file.

## Ignore Rules

Create `.nolil` inside the synced folder to exclude paths:

```text
files/
*.tmp
build/
!build/keep.txt
```

Supported syntax (gitignore-like):

- blank lines and `#` comments are ignored
- `!` negates a rule
- `*`, `?`, `**` wildcards
- leading `/` anchors to the root
- trailing `/` matches directories only
- the last matching rule wins, including matches on parent directories

With the example above, a peer receives `build/keep.txt` and creates
its parent as needed. The other contents and metadata of `build/` stay
local. A regular file named `build` still syncs. Negations can require
walking excluded directories to find matches, even on a full scan.
They cannot re-include `.lil/` or built-in OS exclusions.

The root `.nolil` file syncs. A receiver applies an updated rule file and
rescans before accepting the other entries. Ignoring a path withdraws it
from the index and new transfers without deleting existing copies. Each
replica keeps its own excluded bytes. Removing a rule reindexes any copies
still on disk as local edits, so review differing copies before doing so.

If an advertised file disappears during a pull, the sync error names the
path. Other verified files can still arrive. The replicas have not
converged until the missing path is repaired or withdrawn and roots agree.

## Notes

- `.lil/` is always excluded from sync. Temporary files for in-flight
  transfers (`recv-*`) are stored there and removed on completion or error.
- File content is streamed over encrypted TCP without buffering the whole file in
  memory; BLAKE3 hash is verified before the temp file is renamed into place.
- Up to 8 file downloads run in parallel per reconciliation pass.
- Periodic `SyncState` announcements (checked every 10 s by default, with
  a 60 s heartbeat) drive repair. Any node
  with a different root hash initiates a Merkle tree sync. Filesystem-change
  announcements also include a small bounded tree hint to reduce follow-up RPCs.
- **Conflicts**: concurrent edits are resolved by version (Lamport clock,
  then node ID); the newer one wins on every node. Before a remote version
  replaces a local file, `lilswarmsync` checks the file on disk: if it holds
  changes not yet indexed (or is not tracked at all), it is renamed to
  `<name>.conflict-<YYYYMMDD-HHMMSS>.<ext>` and that copy is synced as a new
  file. If both edits were already indexed when they met, there is no
  conflict copy: the losing version is overwritten (last writer wins).
  A recursive delete leaves newer indexed children in place. If a file
  or symlink replaces a directory with a newer indexed child, the whole
  directory moves to a sibling conflict copy. The next scan picks up
  that copy under its new name, subject to ignore rules. A rule for the
  original path might no longer match the copy.
  Never run the same app writable on two nodes at once. A remote deletion
  never removes unindexed local edits, ignored files, or untracked files;
  an unindexed local edit survives a remote delete and is re-synced as a
  new version, while an already-indexed edit loses to a newer delete.
- Tombstones (records of deleted files) are persisted across restarts and
  garbage-collected after all active peers report the same state root. Nodes
  publish GC watermarks so stale tombstones are not accepted again later.
- Some OS metadata files are always ignored: `.DS_Store`, `Thumbs.db`,
  `Desktop.ini`, `._*`, `.Spotlight-V100`, `$RECYCLE.BIN`, `lost+found`.
- Empty directories are tracked and synced like other entries.

## Limits

- Upgraded peers fetch entry hashes, child hashes and entry values in
  pages of up to 256 rows. A changed directory can interrupt a pull.
  Legacy whole-directory responses still have a 16 MiB message limit.
  Upgrade every peer before relying on paging.
- Filenames must be valid UTF-8 and cannot contain backslashes, even
  on Unix. A scan warns and skips unsupported names. The files remain
  local. Rename them to include them in the next sync.
- Symlinks with absolute targets or targets containing `..` are not
  synced, and no path containing a `.lil` component is synced. FIFOs,
  sockets and device files are skipped.
- Hardlinks are stored as independent copies; the link relationship is
  not preserved.
- Changing only a file's mtime (`touch`) does not create a new version
  and does not sync.
- Ownership syncs as numeric uid/gid and is only applied by daemons
  running as root; all nodes must agree on what those numbers mean.

## Running as a systemd Service

See [deploy/systemd/README.md](deploy/systemd/README.md) for running
`lilswarmsync` under systemd, including named instances for syncing multiple
folders.

## Debugging

Use `lilswarmsync watch` to keep the daemon in the foreground. Log verbosity is
controlled via `RUST_LOG` (default: `info`):

```bash
RUST_LOG=info  lilswarmsync watch /tmp/node-a
RUST_LOG=debug lilswarmsync watch /tmp/node-a
```

When running as a background daemon (`lilswarmsync start`), logs are written to
`<folder>/.lil/sync.log`. `RUST_LOG` is still respected.
