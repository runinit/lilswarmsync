# Testing lilswarmsync on a Docker Swarm

For a two-node Swarm that already hosts other services, use the
[isolated HTTP and Redis pilot](PILOT.md). The full scenarios below
require a dedicated test Swarm with at least three nodes. Draining a node
affects every stack scheduled there.

lilswarmsync is experimental. Use test data only, on folders nothing else
depends on.

## 1. Prerequisites

- Docker Swarm with 3+ nodes (`docker node ls` on a manager).
- Firewall between nodes: TCP 2377, TCP/UDP 7946, UDP 4789 (Swarm's own
  ports). lilswarmsync's port 7420 runs inside the overlay network and
  needs nothing extra. Only if you turn on `encrypted: "true"` for the
  overlay: IP protocol 50 (ESP) as well.
- A registry all nodes can pull from or a copy of the same local image
  on each node (the image is not published).
- Run as root on each node: the daemon runs as root in its container, and
  the host-side commands below talk to its root-only control socket.

## 2. Build the image

From a checkout of the branch under test:

```bash
git clone https://github.com/runinit/lilswarmsync
cd lilswarmsync
git switch main                      # or check out the exact commit under test
git rev-parse --short HEAD            # note this in your test report

export LILSWARMSYNC_IMAGE=registry.example.com/lilswarmsync:$(git rev-parse --short HEAD)
docker build -f deploy/swarm/Dockerfile -t "$LILSWARMSYNC_IMAGE" .
docker push "$LILSWARMSYNC_IMAGE"
```

Build on a machine with the same CPU architecture as the servers, or use
`docker buildx build --platform linux/amd64,linux/arm64 --push ...` for a
mixed cluster.

No registry? `docker save "$LILSWARMSYNC_IMAGE" | ssh <node> docker load` on
every node, then deploy with `--resolve-image never`.

## 3. Prepare the nodes

On every node:

```bash
mkdir -m 0700 /var/lib/lilvol   # stop if the directory already exists
sysctl fs.inotify.max_user_watches   # raise it if you will sync large trees
```

On a manager:

```bash
docker run --rm "$LILSWARMSYNC_IMAGE" keygen | docker secret create lilswarmsync_group_key -
```

## 4. Deploy

On a manager, in the shell where `LILSWARMSYNC_IMAGE` is exported:

```bash
docker stack deploy -c deploy/swarm/stack.yml --with-registry-auth lilswarmsync
docker service ps lilswarmsync_lilswarmsync    # one task per node, all Running
```

Deploy under the stack name `lilswarmsync`. Under any other name, change
`LILSWARMSYNC_SEEDS` in `stack.yml` to `tasks.<stack>_lilswarmsync:7420`
first.

## 5. Check it is healthy

Within a minute or two, on each node:

```bash
docker ps --filter name=lilswarmsync        # STATUS shows (healthy)
task=$(docker ps -q -f name=lilswarmsync_lilswarmsync)
docker exec "$task" getent hosts tasks.lilswarmsync_lilswarmsync
lilswarmsync() { docker exec "$(docker ps -q -f name=lilswarmsync_lilswarmsync)" lilswarmsync "$@"; }
lilswarmsync peers /data                    # every node listed as Active
lilswarmsync wait /data --timeout-secs 60   # require every other task in matched
lilswarmsync status /data                   # every peer "synced", same root
```

(The shell function runs the CLI inside the local task; use it for every
command below.)

Check the DNS answers against **every task's overlay address**. A
service VIP or a single seed host can leave peers with the complete
member list and no direct route to each other. Check the expected IDs
on every node before accepting the all-peer wait. For three nodes,
each must return two distinct matches. Docker health checks only
require a response to `ping`.

If health is `degraded`, compare `ROUTE`, `SEEN` and `ROOT AGE`.
For `no route`, check task DNS and the seed list. For `probe failed`,
check peer readiness, the current address and TCP 7420 between the
affected tasks. A saved endpoint can outlive its task. Contact and
root reports expire after 150 seconds. Once repaired, repeat the
all-peer wait on every node and confirm healthy status.

On a **pre-filled** volume the daemon answers `ping` while its first
full scan runs. The 60 s healthcheck start period covers process start
and index loading. Only a completed scan makes local state eligible for
`wait` and peer root checks. Inspect the logs for `initial scan done`.
After a scan error, repair the affected path and run
`lilswarmsync rescan /data`. Upgrade every node for this test.

Use `docker service logs -f lilswarmsync_lilswarmsync` to check startup.
Task DNS can lag the first lookup. A `seed ... did not resolve` warning
can clear on the next 30 s seed round. If it persists, check the stack
name, overlay and `LILSWARMSYNC_SEEDS`. For `group key proof rejected`,
check that the nodes use the same secret.

Quick sync check:

```bash
# node 1
echo hello > /var/lib/lilvol/hello.txt
lilswarmsync flush /data --peers 2          # exits 0 once 2 peers have it
# node 2 and 3
cat /var/lib/lilvol/hello.txt
```

## 6. Test scenarios

Run these and record pass/fail with the commit hash. Use `--peers 1` (or the
number of live peers) for `flush` and `wait`: without it every member must
answer, and a drained node blocks them.

| # | Scenario | Steps | Expected |
|---|---|---|---|
| 1 | Cold start | Deploy on empty folders and run the checks in section 5 from every task | Every expected ID is active, every peer has a reachable overlay address and every all-peer wait succeeds |
| 2 | Non-root app | On one node create `app1` owned by 1000:1000. Mount only that subdirectory in an app running as 1000:1000. Create files with modes 0600 and 0755. Set a historical mtime before publishing one file by rename. Flush and verify. Then as root on the source, `chown 1001:1001` the other file and flush again. | `stat -c '%u:%g %a %Y'` matches on all nodes, including the chown-only change. `lilswarmsync dump-state /data` shows `owner` and `mtime_ms`. |
| 3 | Task restart, new IP | Record node 2's ID and address. Remove its task with `docker rm -f`, write a file on node 1 during the outage and repeat section 5 after restart | Same ID, updated route on the other nodes, all peers match and the new bytes are present. If the IP stayed the same, address change remains untested |
| 4 | Large file delta | Create a 256 MB file, then a 2 GB file; after each syncs, overwrite 64 KB in the middle (`dd if=/dev/urandom of=F bs=64k count=1 seek=100 conv=notrunc`) | Same `sha256sum` everywhere; log shows `delta path=... fetched=` far below the size; no `falling back to full` |
| 5 | Concurrent edit | Write different content to the same file on nodes 1 and 2 at the same time | All nodes converge on one winner (higher version). A `<name>.conflict-<time>.<ext>` copy appears **only if** the losing edit was not yet indexed when the winner arrived; if both edits were already indexed, the loser is simply overwritten — that is expected, not a failure. Never run the same app writable on two nodes at once |
| 6 | Partition | Block TCP 7420 between node 3 and the others for 2 min (iptables in the task's network namespace, or `docker network disconnect`); edit and delete files on both sides; restore | All converge after healing. Edit-vs-delete is decided by version: an edit made after the delete's version survives, an older edit does not — either outcome is correct if all nodes agree. Also replace a directory while its child gets a higher version on the other side. Verify the replacement and the child's bytes under a sibling conflict directory after rescanning. During the partition `flush --peers 1` on node 1 succeeds and plain `flush` times out listing node 3 |
| 7 | Clean reseed | Drain the dedicated third node and verify its task stopped. Remove its old ID on a survivor and confirm removal on both survivors. Retain the offline directory for inspection and provision a new empty one before reactivation. | A new identity joins and pulls the current data. The old ID stays Removed. Verify all-peer waits and compare the full manifest. |
| 8 | Eviction | Stop node 3's task by draining its dedicated host. Run `lilswarmsync remove /data <node-3 id>` and confirm removal on every survivor before reactivation. | Survivors keep the old ID Removed even with the same group key. For a fresh identity follow the [key rotation procedure](../../SECURITY.md#protecting-and-rotating-the-group-key). |
| 9 | App move | Writer app on node 1 appends to `/var/lib/lilvol/app1/seq.log`; stop it; run `flush /data --peers 1` on node 1 and require success. Pass its full JSON `checkpoint` value out of band to node 2 and run `wait /data --peers 1 --checkpoint "$CHECKPOINT"`. Verify matching `live_root`, file checksums and final sequence number before starting the app on node 2 | Stop on any mismatch, even when both commands passed. No missing or duplicated records |
| 10 | Restart all | `docker service update --force lilswarmsync_lilswarmsync` | All rejoin with the same IDs; data unchanged |

With four test nodes, sync record 1 everywhere. Stop C and D, write
record 2 on A and flush to B. Stop A and B and restart C and D. Plain
wait on C can match D. A wait on C with A's checkpoint must time out.
Restore B and verify C now passes the same checkpoint with record 2
on disk. Keep application writers stopped throughout the handoff.

These scenarios use default two-way sync. For a separate single-writer
test, follow [the pilot procedure](PILOT.md#unplanned-promotion). Keep
the former app stopped. After promotion, reconnect the former sync task
with its original self-pin and divergent snapshot. Require degraded
health, a failed one-peer wait and unchanged files on both sides.
Verify each snapshot by loading it in isolation before reconciliation.

## 7. When something fails

Collect, from every node:

```bash
docker service logs --timestamps lilswarmsync_lilswarmsync > lilswarmsync.log
lilswarmsync status /data;  lilswarmsync peers /data
lilswarmsync dump-state /data > dump-state.jsonl
ls -la /var/lib/lilvol/.lil/
```

For more detail, set `RUST_LOG: debug` in `stack.yml` and redeploy.
Don't post `.lil/private.key` or the group key secret.

## 8. Tear down

```bash
docker stack rm --detach=false lilswarmsync
docker secret rm lilswarmsync_group_key
```

Verify no task or app uses the bind mounts before archiving or deleting
the disposable folders on each host. Never reuse a stale volume as a
new member. See [recovering a stale replica](../../README.md#recovering-a-stale-replica).

## Not yet supported

- Nothing runs `flush`/`wait` automatically when a task stops or starts;
  scenario 9 runs them by hand.
- Removed members are never forgotten on their own. A node that is gone
  for good blocks plain `flush`/`wait` and tombstone cleanup until it is
  removed.
- Delta transfers of multi-GB files on slow disks may time out and fall
  back to a full copy (logged at `info`).
