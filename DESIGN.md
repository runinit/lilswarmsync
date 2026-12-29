# lilswarmsync Design

## Goal

`lilswarmsync` syncs a folder between a small, trusted group of nodes on a network
where they can reach each other directly — a LAN, a Tailscale tailnet, or a
VPN. Every node keeps a full copy of the folder and a full membership ledger.

There is no central node, relay server, NAT traversal, or discovery service.
Peers bootstrap with join tickets or a shared group key and seed addresses.
They exchange addresses, data and announcements over direct Noise-encrypted
TCP connections.

## Model

`peers.json` is the source of truth for group membership. A node is trusted only
if it appears as active in the local membership ledger.

- the persisted address book (`endpoints.json`) maps node IDs to candidate
  `host:port` endpoints; it is routing information, never trust.
- direct RPCs are the source of truth for sync data.
- announcements are a hint and repair trigger, not an authoritative write.
- every active node fans announcements out to every other active node it has
  an address for.

## Non-Goals

- NAT traversal or relaying; peers must be directly routable.
- Trust announcement payloads as authoritative writes.
- Discover unrelated groups on the local network.

## Identity And Transport

Each node stores a 32-byte Ed25519 private key in `.lil/private.key`. The
Ed25519 public key is the node ID.

(lilswarmsync signs `lilswarmsync-noise-auth-v1` where lilsync signs
`lilsync-noise-auth-v1`, so the two refuse each other.)

Peers establish a Noise `NN` session over TCP and then exchange signed identity
payloads inside the encrypted session. The Ed25519 signature binds each node ID
to the Noise handshake transcript, so the encrypted connection is associated
with the same identity used by the membership ledger.

## Addressing

Each daemon listens on a stable TCP port: set with `--port` or picked freely
on first run, then persisted in `.lil/port` and reused so previously shared
endpoints stay valid across restarts.

Peers bootstrap direct TCP connections and refresh their own addresses.

- **Bootstrap**: a ticket embeds its issuer's `host:port` endpoints.
  Group-key joining resolves the configured seeds and records the address
  of each authenticated responder.
- **Endpoint gossip**: each daemon periodically announces its listen port and
  interface addresses to active members via an `Endpoints` message. The
  receiver stores the advertised endpoints and puts the connection's observed
  source address (paired with the advertised port) first. This is a
  candidate for the return connection. Routing can be asymmetric.

Learned endpoints are persisted in `.lil/endpoints.json`. When connecting,
a node tries each candidate endpoint in order; the Noise handshake pins the
expected node identity, so a stale or wrong address fails closed. Endpoints
may be DNS names; they are resolved at dial time.

Member lists carry IDs without routes. Endpoint announcements describe
only their sender. A shared seed or a chain can distribute the entire
ledger without providing direct connections between the other members.
For group-key deployments, configure seeds covering all tasks on every
node. A DNS name is sufficient if it resolves to every task address.

## Sync Tree

The sync tree is a path-based directory-mirroring Merkle tree. It provides:

- **Two roots.** The state tree includes tombstones. The live tree omits
  them and retains the versions of all live entries.
- **Locality**: a change to `src/foo/bar.rs` recomputes only the file leaf, the
  `src/foo/` node, the `src/` node, and the root.

### Entry hashes

[The tree encoder](src/tree.rs) hashes these fields in order with BLAKE3.
Integers are big-endian. Strings have a u64 byte length followed by UTF-8.
Optional values start with a byte of 0 for absent or 1 followed by the value.

1. The string `lil-entry-v2`, relative path and kind string.
2. Optional 32-byte content hash and optional symlink target string.
3. Size (u64), optional mode (u32), Lamport clock (u64) and origin string.
4. Optional owner pair (two u32s) and optional mtime in milliseconds (i64).

A deletion uses the kind `tombstone` with absent content hash and target.

### Directory Nodes

Hash the raw bytes `lil-node-v1`, then the length-prefixed display prefix
(`/` or e.g. `/src/`). Append direct entries in name order, then child
nodes in name order. Each row consists of the string `entry` or `child`,
the name string and the raw 32-byte hash. Empty directories have nodes too.

## RPCs

Each client keeps up to eight idle connections per peer. At checkout it
discards connections idle for 60 seconds or longer. A failed pooled
request or stream header can retry once on a fresh connection within
the same deadline.

| RPC | Purpose |
|---|---|
| `Join` | Consume an invite token and return the full member ledger |
| `GetRoot` | Read a peer's state root, live root, and Lamport clock |
| `GetPeers` | Read the peer's member ledger (allowed for removed members, so they learn of their removal) |
| `GetNode` | Read a page of entry hashes, child hashes or values for a pinned node, or a whole node for legacy clients |
| `GetEntriesPage`, `GetEntries` | Legacy offset and whole-node entry requests |
| `GetObject` | Stream file content by content hash |
| `GetChunkList` | Stream an object's FastCDC chunk list (36-byte records with a big-endian `u32` length and BLAKE3 hash) |
| `GetChunks` | Stream ascending, non-overlapping byte ranges of an object |
| `KeyJoin` | Join by group-key proof; answered with the ledger and the responder's proof |
| `Announce` | Deliver a sync-state, filesystem-changed, peers, or endpoints announcement |

A cursor request names the expected node hash, section and last name
seen. The server seeks past that name and reads at most 256 rows plus
one lookahead. The client hashes ordered entry and child pages using the
same encoding as a local node, retaining cursors and digests for changed
pages. It verifies the node before applying values, fetches the rules
page first and checks each fetched page against its digest. Each page is
checked against the current node hash under the server's read lock.
A changed directory interrupts that pull. Completed batches are durable
and a later pull starts from current roots.

Old servers ignore the optional page field and reply with a whole Node.
Only that first response enables the legacy path. Old offset pages are
checked against the node, and a pre-paging peer that closes on the first
offset request can still serve a whole entry list. Those whole responses
remain subject to the 16 MiB message cap. Upgrade both ends for large
directories.

File content is streamed in encrypted chunks. The sender transmits exactly
the size announced in its header, even if the file changes underneath it.
The receiver verifies the BLAKE3 hash before installing a downloaded object.

Reconciliation schedules up to eight fetches at once. A batch contains
up to 256 files with a 64 MiB staging budget. Reserve twice each file's
logical size for a shared download and private copies. A file that cannot
fit this allowance runs alone using its original staging file, provided
the volume reports enough available bytes. The estimate excludes index
writes, allocation overhead and concurrent users. Actual write, flush and
sync failures still fail the pull. Independent downloads can finish.

The server bounds every connection: the handshake and identity exchange
share a 10 s deadline, the identity payload is capped at 1 KiB, requests
from peers not in the ledger are capped at 4 KiB, idle connections close
after 120 s, and at most 256 inbound connections are served at once.

A metadata request shares a 30-second deadline across discovery, a stale
pooled attempt, reconnects and the response. Opening an object stream
uses the same rule for its header. The chunk-list header adds one second
per 32 MiB, capped at 1,800 seconds total. A subsequent chunk request
has its own 30-second header deadline. Chunk-list reads and file data
reads have 60-second timeouts per operation. Delta fallback gets a new
full-transfer budget. These limits apply per operation. Pages, batches,
ongoing transfers and local filesystem work can still hold the reconcile
gate for longer. There is no fixed deadline for an entire pull.

## Delta Transfers

For objects of at least 256 KiB, the receiver looks for a regular file at
the same path to use as its starting copy (the basis). If there is one, it
asks the sender for the object's chunk list. The sender chooses the FastCDC
average from the size (about 8192 chunks, clamped to 16 KiB–1 MiB; min is
avg/4, max is avg×4), chunks the file, and checks that the whole-file hash
equals the requested content hash; if not, the file changed on disk and it
answers with an error. Lists are cached per (content hash, average). The
receiver chunks the basis with the same settings and plans each target
chunk as local (copied from a basis offset) or remote. Consecutive remote
chunks are merged into ranges and requested with one `GetChunks`. The
receiver writes the target in order, checking every chunk's BLAKE3 and then
the whole file before the usual temp-file install. Any error (no basis,
mismatch, more than 100 000 ranges) falls back to `GetObject`.

## File Metadata

`Entry.meta` holds `owner: Option<(uid, gid)>` and `mtime_ms`. Both are
included in the entry hash (`lil-entry-v2`). Ownership counts as part of
the observed state, so a `chown` makes a new version, but owners are only
compared when both sides recorded one. mtime travels with a version and
never creates one. Ownership is observed and applied only by root daemons;
a refused `lchown` disables ownership tracking for the process, so an owner
that cannot be applied is never reported back as a local change. Times and
owner are set on the temp file before the rename. Installing a file also
drops its scan-cache entry, so a cached hash keyed by an older
(size, mtime) can never stand in for the new content.

## Control Socket

`.lil/control.sock` (0600) accepts one JSON request line per connection.
`ping` is answered without taking any state lock, so a health check passes
during a long scan but fails if the daemon's runtime stops answering.
`flush` runs a full scan under the reconcile gate. An incomplete scan
fails the request. Until the initial scan or any required recovery scan
succeeds, the daemon withholds its roots, tree, objects and GC decisions.
Control status reports `ready: false` during this time. During routine
refreshes, active transfers may still read the previous verified tree and
fetch objects by hash. Root checks and GC wait for the refresh to finish.

A barrier polls active peers with `GetRoot` (2 s per probe, 250 ms between
rounds). A successful round matches one pair of verified state and live
roots, rechecked locally after probing. A barrier with `min_peers: 0`
requires only local readiness. The default requires every active peer
and at least one. `wait` skips the forced rescan. A differing peer root
can trigger reconciliation through the same queue used by announcements.
This lets a restarted peer catch up after a failed startup probe. Only
a fresh matching response counts toward success. The daemon rechecks
membership and readiness after probing. It returns the verified live
root as `checkpoint` alongside both roots.

A writer handoff uses the distinct local `wait_checkpoint` request. The
writer's live root must match even with zero peers. The state root may
advance across GC between commands, but both current roots must agree
within the successful round. A later tree is not proof of the requested
checkpoint. The CLI checks the returned checkpoint and live root.
Older daemons reject the new verb. New daemons reject extra fields on
ordinary wait. There is no peer protocol change or automatic fallback.
Upgrade every participant because older peers can answer before startup
verification. A successful barrier grants no writer lease.

The optional `set_writer` control request takes `writer_id` and
`checkpoint`. It drains in-flight pulls, rescans under the reconcile gate,
verifies local readiness, the approved live root and active membership,
then atomically persists the full ID before releasing the gate. On restart
the daemon loads this policy before opening its listener. A missing file
keeps two-way sync for existing installations. Invalid pins fail startup.

Startup probes, announcements and barrier-triggered pulls check the
authenticated peer against the pin **after acquiring the gate**. A
self-pinned node accepts no remote edits. Followers accept data and GC
watermarks only from the pinned peer. Only the writer initiates deletion
collection once every active peer has acknowledged the tree. Peers still
exchange roots so divergence is visible. Entry versions, conflict ordering,
tree hashes and the peer protocol are unchanged.

The pin is local operator configuration. `wait` and `flush` recheck it
with the local roots and return `writer_id` (null for two-way sync).
Check each member independently. Two self-pinned nodes can agree on a
checkpoint yet refuse each other's next edit. A local pin cannot prevent
another application from writing, choose a winner across a partition or
merge divergent databases.

Control status, the terminal view and the local snapshot use the same
peer states. Each active peer has a candidate address, last contact and
last root receipt when available. A direct `GetRoot` response can update
the status report and clear a failed barrier probe. A lower-clock
announcement refreshes contact alone. Peer lists and endpoint messages
also leave the root age unchanged. Contact and reports expire after
150 seconds, allowing two missed default heartbeats plus 30 seconds.
The CLI recalculates ages on read. A daemon with an unverified index or
any active peer outside `synced` reports `degraded: true`. A barrier
always polls again even when the display is healthy.

For background shutdown, the CLI connects to the folder socket before
reading the PID and sends the request on that same connection. The
listener belongs to one daemon lifetime. Only a background lock holder
matching the folder device, inode and process ID acknowledges shutdown.
The daemon then wakes its shutdown loop. The client never signals a PID
or removes a PID file. The owner checks and removes its record before
unlocking. Foreground tasks still use their normal termination signals.

## Group Keys

`key = BLAKE3.derive_key("lilswarmsync group key v1", secret)`. A joiner
sends `MAC(key, "lilswarmsync-key-join" ‖ joiner ‖ responder)`. The responder
checks it against the authenticated Noise peer and its own ID, adds the
joiner (refusing an ID the ledger marks removed), and returns the ledger together
with `MAC(key, "lilswarmsync-key-accept" ‖ joiner ‖ responder)`. The joiner
checks that before merging the ledger. A background loop re-resolves the
seeds every 30 s and key-joins any address that isn't this node or a known
active member's endpoint; a responder the ledger marks removed is not
re-added.

## Path selection

A full scan, an event scan and a receiver use the same portable path
validation and ordered ignore rules. Built-in exclusions cannot be
negated. An excluded directory can contain an included descendant. The
tree represents that directory as an intermediate node with no directory
entry. The receiver creates real parent directories on demand. The
directory itself never contributes metadata or a deletion merely because
a rule changed.

Event scans observe each reported subtree and its visible ancestors. A
changed rule set triggers a full scan even when the watcher only reported
an unrelated file. A receiver installs a winning root `.nolil` before
deciding which other entries to fetch, and withholds acknowledgements
until that scan finishes. Missing ordinary objects leave the pull in
error while verified siblings and other subtrees can still make progress.

## Applying Remote Changes

A remote entry must beat the local index entry. A live child cannot be
installed below a file or symlink. A deleted parent needs a winning
directory version first, except when the directory itself is excluded
and a re-included child is newer than the deletion.
Before touching disk, the receiver checks that every parent of the path is a
real directory (no symlink is ever written or deleted through), then
compares what is on disk with the local index:

- **Synced** content (identical to the indexed entry) is replaced or deleted.
- **Unsynced** content — a local edit the watcher has not reported yet, or an
  untracked file — is renamed aside to `<stem>.conflict-<UTC stamp><ext>`
  before a remote file, directory or symlink is installed in its place. The
  next scan syncs the copy as a new file.
- A remote **deletion** removes only synced content. A locally edited file
  stays (the next scan records it as a newer version, so the edit beats the
  delete). Untracked or ignored files and newer indexed children stay
  in place. The post-pull scan records surviving parent directories.
- If a winning file or symlink replaces a directory containing
  any indexed live descendant newer than the incoming parent, the receiver
  first renames the **whole directory** to a sibling conflict path. The
  next scan indexes the copy subject to its new path's ignore rules.
  The parent version covers displaced children until any newer explicit
  child tombstones arrive. A receiver never creates a fresh local version
  for those inherited deletions.

Scans read the filesystem without holding the state lock, so peers' RPCs are
answered while large files hash. Scans and remote applies are serialized by
the reconcile gate. Initial peer root discovery runs outside that gate
with a two-second deadline. Filesystem events that arrive during a sync
are folded into one full rescan when the gate is free. The native watcher
buffers at most 1,024 raw events, gathers up to 2,048 paths per debounce
window and sends batches through a 64-slot queue. Overflow at any stage
or a dropped-event notification from the OS requests a full rescan.
A safety-net full rescan runs every 10 minutes.

## Announcements

Announcements are sent by direct fanout RPC to active peers. They carry an
`origin` node ID and are accepted only if the origin is active in the local
member ledger and matches the authenticated RPC peer.

| Message | Published by | When |
|---|---|---|
| `FilesystemChanged` | any node | after local filesystem changes |
| `SyncState` | ready nodes | after startup verification or recovery, to each peer the first time it is heard from, when the state changed since the last announcement (checked every `--announce-interval-secs`), and every 60 s |
| `Peers` | any node | after join/removal and periodically |
| `Endpoints` | any node | on startup, after a join, and periodically |

Receivers use announcements as hints:

- a different root schedules a Merkle reconciliation against the origin.
- a filesystem hint can reduce the tree walk to changed prefixes.
- a peers announcement merges newer member ledger entries.
- an endpoints announcement updates the persisted address book.

## Membership

### Invite Ticket

An existing member creates an invite token and stores it in `.lil/invites.json`.
The ticket encodes a version byte, the issuer node ID, the token secret, and
the issuer's `host:port` endpoints (detected from local interfaces, or set
with `--endpoint`). Tokens are single-use and expire. Creation and consumption
hold the same interprocess lock (`.lil/invites.lock`) throughout each storage
transaction, so CLI commands and concurrent join requests cannot reuse a token
or overwrite each other's changes.

### Join Flow

1. Joiner seeds its address book with the issuer endpoints from the ticket.
2. Joiner connects to the issuer and sends `Join`.
3. Issuer consumes the invite token.
4. Issuer adds the joiner to its member ledger.
5. Issuer returns the full member ledger.
6. Joiner writes that ledger to `.lil/peers.json` and persists the issuer's
   endpoints to `.lil/endpoints.json`.
7. If not started with `--exit`, the joiner starts its sync daemon and
   announces its own endpoints to the group, which is how the issuer (and
   everyone else) learns the joiner's address.

### Member Removal

Any node can mark another member as removed. Removed entries remain in the
ledger with their Lamport values so stale announcements cannot resurrect old
members. Remaining peers apply the removal when they receive a newer `Peers`
announcement or reconnect and reconcile.

Ledger entries merge by Lamport value; on a tie, `removed` beats `active`, so
concurrent changes to one member converge. Every write of `peers.json` is a
read-merge-write under `.lil/peers.lock`, so the `remove` and `invite`
commands can edit it while the daemon runs. The daemon reloads the file
every 2 s, so a `remove` takes effect (and is broadcast) without a restart.

## Tombstone Garbage Collection

GC requires a matching state root announcement from every active peer
received less than 150 seconds ago on the local monotonic clock. Direct
probe results used for status and barriers cannot authorize collection.
The daemon rechecks membership and report freshness after taking the
state write lock, then removes tombstones from the index and Merkle
trees. Before the smaller index is published,
one atomic write to `.lil/gc-watermark.bin` records both the per-origin
watermark and the highest collected version for each deleted path.
A peer watermark also records the local tombstones it causes to be pruned.
An interrupted prune can finish on restart. A corrupt record or a local
live index older than retained deletion history prevents startup.

Only the watermark travels in SyncState. It suppresses replayed tombstones.
For a live entry the receiver compares its version against the deletion of
that path and its ancestors. An equal or older version cannot restore the
path. A current replica reports an incomplete pull when a peer offers such
a missing path. Other paths from that origin can still sync, and a higher
version can recreate the path. The local clock advances past observed GC
watermarks.

The history grows with distinct collected paths. The versioned file reads
legacy watermark-only state and upgrades on the next GC write. Old binaries
cannot read the upgraded file. There is no retroactive history for earlier
collections or for a fresh node that never saw the tombstones. This cannot
identify a rollback of every replica, or old data re-indexed as a new edit.
Follow the clean reseed procedure in the README for any suspected rollback.

## State Files

All state lives in `<sync-folder>/.lil/`:

| File | Contents |
|---|---|
| `private.key` | 32-byte Ed25519 private key (mode 0600; `.lil/` is 0700) |
| `port` | persisted RPC listen port |
| `endpoints.json` | last known peer endpoints |
| `daemon.lock` | exclusive sync process lock |
| `peers.json` | full membership ledger |
| `invites.json` | outstanding invite tokens with expiry |
| `entries.bin` | persisted replicated entry index |
| `lamport` | persisted Lamport clock |
| `scan-cache-v3.bin` | optional local hashes bound to verified file metadata |
| `gc-watermark.bin` | per-origin GC watermark and local deletion versions by path |
| `writer-id` | optional, local-only full node ID of the approved writer |
| `status.json` | Live daemon snapshot with readiness, degraded status, sync activity, peer routes, root reports, contact and sync outcomes. Checked every second, rewritten on change and removed on shutdown. |

### `peers.json` Schema

```json
{
  "members": [
    { "id": "<node-id>", "status": "active", "lamport": 42 },
    { "id": "<node-id>", "status": "removed", "lamport": 105 }
  ]
}
```

Peer display names are not part of the ledger: they arrive with `Endpoints`
announcements and are stored in `endpoints.json`, stripped of control
characters and capped at 64 characters.

Older files may contain a `topic_id` field from the previous transport. It is
ignored and omitted on the next save.

### Persistence and recovery

The receiver flushes writes, verifies the staged length and content hash
and syncs file data before installing an object. A second file sync covers
the final metadata. On Unix it syncs surviving directories touched by the
batch, including directories whose own metadata changed. The daemon
writes a changed GC watermark before the clock and replacement index.
It skips the clock write when the same value is already durable.
Each state file uses a synced temporary file, rename and directory sync.

Required write errors block root acknowledgements. Repair the reported
path and run `rescan`. A successful scan retries pending writes even if
the entries have not changed. Pending work is in memory. A restart uses
the persisted files and scans the volume to detect changes. A corrupt
index, clock or watermark stops startup. The scan cache is disposable.

### Index performance

Incremental changes update direct names and recompute affected ancestor
hashes in both trees. Rehashing a wide ancestor still visits its immediate
members. Repeated identical file observations keep the cache clean. A
changed index or cache still requires a whole snapshot. Use
`python3 scripts/profile-edits.py` to trace per-batch writes and syncs
on Linux.

A localhost release run with 100k small files and a 256 MiB file recorded
a 19 MiB index, a warm scan around 940 ms, a scan with one edit around
960 ms and an initial sync around 76 s. Those single measurements include
the walk, rebuilding trees and other work. Repeated content also limits
what they show about network cost. Keep the whole-map snapshot while
measuring repeated edits, write and sync cost, and lock time on realistic
volumes. Options to evaluate include

1. Append-only journal of changed entries per batch with periodic
   snapshot compaction (snapshot stays `write_atomic`; recovery =
   snapshot + journal replay; needs a journal-will-not-grow-forever
   compaction trigger and a torn-append story).
2. Sharded snapshot files by top-level directory (parallel writes,
   but partial-save atomicity across shards needs care).

Either lands as a new index magic with migration from `LILIDX2`,
following the existing pattern, and is a natural point to also drop
the unmaintained bincode 1.x.

## Risks

### Direct-Reachability Availability

Peers cannot sync unless they can open TCP connections to each other's
persisted or gossiped addresses. This is an intentional trade-off after
removing relay and NAT traversal support. When all addresses change
offline, refresh the seed list or reconnect missing pairs with fresh
invites. Verify the expected member list and an all-peer barrier from
each node. A saved address may be unreachable or have a new owner.

### Authorization Drift

Member lists are persisted independently and may diverge while a node is
offline. Periodic `Peers` announcements repair this when nodes are online
together.

### Announcement Fanout

Eight announcement workers serve peers in rotation. Each peer has at most
one active send and one pending message per kind. Repeated updates replace
the pending message. A separate eight-worker queue retains the latest
pending reconciliation per peer. Startup peer-list requests and each
barrier also use up to eight concurrent requests. Pending state scales
with membership. If many peers are slow, waiting peers may miss a short
barrier deadline. Verify membership, reachability and roots on each node.

### Backward Compatibility

Existing data and private keys are reused, but peer IDs are now stored as raw
Ed25519 public-key hex strings. Very old `peers.json` files that only contain
transport-specific node ID encodings may need to be rejoined.
