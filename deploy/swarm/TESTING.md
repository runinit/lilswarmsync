# Testing lilswarmsync on a Docker Swarm

A step-by-step guide for a first test on real servers. It assumes a working
Swarm of at least 3 nodes and a registry every node can pull from.

lilswarmsync is experimental. Use test data only, on folders nothing else
depends on.

## 1. Prerequisites

- Docker Swarm with 3+ nodes (`docker node ls` on a manager).
- Firewall between nodes: TCP 2377, TCP/UDP 7946, UDP 4789 (Swarm's own
  ports). lilswarmsync's port 7420 runs inside the overlay network and
  needs nothing extra. Only if you turn on `encrypted: "true"` for the
  overlay: IP protocol 50 (ESP) as well.
- A container registry all nodes can pull from (the image is not published).
- Run as root on each node: the daemon runs as root in its container, and
  the host-side commands below talk to its root-only control socket.

## 2. Build the image

From a checkout of the branch under test:

```bash
git clone https://github.com/runinit/lilswarmsync
cd lilswarmsync
git checkout phase0-server-test       # or the branch/tag you were given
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
mkdir -p /var/lib/lilvol        # must start empty for a first test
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

Logs: `docker service logs -f lilswarmsync_lilswarmsync`. Expect
`joined group via seed` and no `WARN` lines. A `seed ... did not resolve`
warning means the stack name and `LILSWARMSYNC_SEEDS` don't match;
`group key proof rejected` means the nodes have different secrets.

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
| 2 | Non-root app | Run a container as uid 1000 mounting `/var/lib/lilvol/app1`; create files with modes 0600 and 0755, `touch -d 2022-01-01` one, `chown 1001:1001` another | `stat -c '%u:%g %a %Y'` matches on all nodes, including the chown-only change; `lilswarmsync dump-state /data` shows `owner` and `mtime_ms` |
| 3 | Task restart, new IP | Record node 2's ID and address. Remove its task with `docker rm -f`, write a file on node 1 during the outage and repeat section 5 after restart | Same ID, updated route on the other nodes, all peers match and the new bytes are present. If the IP stayed the same, address change remains untested |
| 4 | Large file delta | Create a 256 MB file, then a 2 GB file; after each syncs, overwrite 64 KB in the middle (`dd if=/dev/urandom of=F bs=64k count=1 seek=100 conv=notrunc`) | Same `sha256sum` everywhere; log shows `delta path=... fetched=` far below the size; no `falling back to full` |
| 5 | Concurrent edit | Write different content to the same file on nodes 1 and 2 at the same time | All nodes converge on one winner (higher version). A `<name>.conflict-<time>.<ext>` copy appears **only if** the losing edit was not yet indexed when the winner arrived; if both edits were already indexed, the loser is simply overwritten — that is expected, not a failure. Never run the same app writable on two nodes at once |
| 6 | Partition | Block TCP 7420 between node 3 and the others for 2 min (iptables in the task's network namespace, or `docker network disconnect`); edit and delete files on both sides; restore | All converge after healing. Edit-vs-delete is decided by version: an edit made after the delete's version survives, an older edit does not — either outcome is correct if all nodes agree. Also replace a directory while its child gets a higher version on the other side. Verify the replacement and the child's bytes under a sibling conflict directory after rescanning. During the partition `flush --peers 1` on node 1 succeeds and plain `flush` times out listing node 3 |
| 7 | Drain and wipe | `docker node update --availability drain node3`; wipe `/var/lib/lilvol` on node 3; set it back to `active`; then `lilswarmsync remove /data <old node-3 id>` | Node 3 rejoins with a new ID and pulls everything; after the remove, `peers` shows the old ID as Removed and plain `flush` works again |
| 8 | Eviction | Stop node 3's task (drain it), then `lilswarmsync remove /data <node-3 id>`; set it back to `active` | Node 3 stays Removed in `peers` on all nodes, even though it still has the key |
| 9 | App move | Writer app on node 1 appends to `/var/lib/lilvol/app1/seq.log`; stop it; run `flush /data --peers 1` on node 1 and require success. Pass its full JSON `checkpoint` value out of band to node 2 and run `wait /data --peers 1 --checkpoint "$CHECKPOINT"`. Verify matching `live_root`, file checksums and final sequence number before starting the app on node 2 | Stop on any mismatch, even when both commands passed. No missing or duplicated records |
| 10 | Restart all | `docker service update --force lilswarmsync_lilswarmsync` | All rejoin with the same IDs; data unchanged |

With four test nodes, sync record 1 everywhere. Stop C and D, write
record 2 on A and flush to B. Stop A and B and restart C and D. Plain
wait on C can match D. A wait on C with A's checkpoint must time out.
Restore B and verify C now passes the same checkpoint with record 2
on disk. Keep application writers stopped throughout the handoff.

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
docker stack rm lilswarmsync
docker secret rm lilswarmsync_group_key
rm -rf /var/lib/lilvol            # on every node, only if it held test data
```

## Not yet supported

- Nothing runs `flush`/`wait` automatically when a task stops or starts;
  scenario 9 runs them by hand.
- Removed members are never forgotten on their own. A node that is gone
  for good blocks plain `flush`/`wait` and tombstone cleanup until it is
  removed.
- Delta transfers of multi-GB files on slow disks may time out and fall
  back to a full copy (logged at `info`).
