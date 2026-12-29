# Two-node Swarm pilot

Use two trusted Linux nodes with disposable local storage. The `lsspilot`
stack runs a sync task per node on a private overlay. The `lssapps` stack
serves a read-only page on each node and runs one Redis writer pinned to
a named node. The apps listen only on container loopback. Neither stack
publishes ports or needs a proxy. Apps never mount the sync root.

**If already deployed**, run this from the checkout with the writer's
SSH name first. Both hosts need Bash, Docker access and jq.

```bash
scripts/check-pilot.sh "$WRITER" "$OTHER"
```

The check polls both daemons with `wait` (which can trigger catch-up),
checks the two IDs against each other, compares binary hashes, live roots,
file hashes, ownership, modes and file mtimes to the second, and checks
both HTTP responses against disk. It requires both writer pins and one
Redis service task, checks the RDB, then starts a temporary Redis with
networking disabled and the writer's volume mounted read-only. It compares
all keys, types and values against live Redis. This is only for the tiny
pilot with persistent strings and lists in DB 0. Keep writes paused while
checking. Compare the IDs and printed list to your own records. Matching
replicas alone cannot detect a shared rollback.

## First install

1. On the manager, check `docker node ls`, `docker stack ls`, `docker
   network ls` and `docker secret ls`. Require exactly two ready, active
   nodes and unused pilot names. The global services target all active
   nodes. Stop here on a larger cluster. Do not drain shared hosts.
2. Build one image for both hosts from a clean checkout. This example
   uses two amd64 nodes. On the build host, set `A`
   and `B` to the two SSH names. With Podman, use `podman build --format
   docker` to keep the health check and `podman save --format docker-archive`.

```bash
set -euo pipefail
export LILSWARMSYNC_IMAGE=localhost/lilswarmsync:$(git rev-parse --short=12 HEAD)
git archive HEAD | docker build -f deploy/swarm/Dockerfile -t "$LILSWARMSYNC_IMAGE" -
mkdir -p dist
archive=dist/lilswarmsync-$(git rev-parse --short=12 HEAD)-linux-amd64.tar.gz
docker save "$LILSWARMSYNC_IMAGE" | gzip -1 > "$archive"
for host in "$A" "$B"; do ssh "$host" docker load < "$archive"; done
```

Keep the archive outside the sync directory. If unused images are pruned,
reload the same archive immediately before deploying. The two app images
are pinned by digest in [pilot-apps.yml](pilot-apps.yml) and require
Docker Hub access or preloading.

3. On **each** node create a new empty root with
   `mkdir -m 0700 /var/lib/lilswarmsync-pilot` as root. Alternatively
   use the loaded image in Bash with Docker access. Stop if the path exists.

```bash
path=/var/lib/lilswarmsync-pilot
test ! -e "$path" && test ! -L "$path" &&
  docker run --rm --network none -v "$path:/data" --entrypoint sh "$LILSWARMSYNC_IMAGE" \
    -ec 'test -z "$(ls -A /data)" && chmod 0700 /data'
```

4. On the manager, from the checkout with the same `LILSWARMSYNC_IMAGE`
   exported, inspect the combined configuration first. Require the pilot
   bind path, external secret `lsspilot_group_key`, internal overlay and
   `tasks.lsspilot_lilswarmsync:7420`. Use both files in that order.

```bash
set -euo pipefail
files=(-c deploy/swarm/stack.yml -c deploy/swarm/pilot.yml)
docker stack config "${files[@]}"
docker run --rm --network none "$LILSWARMSYNC_IMAGE" keygen | docker secret create lsspilot_group_key -
docker stack deploy --resolve-image never "${files[@]}" lsspilot
docker stack ps --no-trunc lsspilot
```

5. In Bash on **each** node define these helpers. Wait for both tasks
   to be healthy. Require both task IPs, two active IDs and the other
   ID in `matched`. Initial DNS can take another 30 s seed round.

```bash
pilot_sync() {
  docker exec "$(docker ps -q --filter label=com.docker.swarm.service.name=lsspilot_lilswarmsync)" "$@"
}
pilot_redis() {
  docker exec "$(docker ps -q --filter label=com.docker.swarm.service.name=lssapps_redis)" redis-cli -e --raw "$@"
}
pilot_sync getent hosts tasks.lsspilot_lilswarmsync
pilot_sync lilswarmsync wait /data --peers 1 --timeout-secs 90
pilot_sync lilswarmsync peers /data
pilot_sync lilswarmsync status /data
```

6. Pin the whole pilot folder to A. For an existing unpinned pilot,
   upgrade both sync tasks first, pause writes and verify the application
   data against your last known good snapshot. Start with two identical
   trees. Never enable two-way sync to reconcile divergent databases.

```bash
# On A. Carry these exact values to B outside the synced tree.
WRITER_ID=$(pilot_sync lilswarmsync peers /data | awk '/\[self\]/{print $2}')
CHECKPOINT=$(pilot_sync lilswarmsync flush /data --peers 1 | jq -er 'select(.ok) | .checkpoint')
printf '%s\n' "$WRITER_ID" "$CHECKPOINT"
# On A first, then B
pilot_sync lilswarmsync set-writer /data "${WRITER_ID:?}" --checkpoint "${CHECKPOINT:?}"
pilot_sync lilswarmsync wait /data --peers 1 --checkpoint "$CHECKPOINT" |
  jq -e --arg w "$WRITER_ID" 'select(.ok and .writer_id == $w)'
```

7. Initialize directories on **A only**. Check the page and numeric
   ownership on B before starting the apps. Use the actual Swarm
   hostname of A for `REDIS_NODE` on the manager. Leave the existing
   stacks alone if the pilot is already running.

```bash
# A
pilot_sync install -d -m 0755 -o 1000 -g 1000 /data/site
pilot_sync install -d -m 0700 -o 999 -g 1000 /data/redis
pilot_sync sh -ec 'echo "lilswarmsync trial 1" > /data/site/index.html && chown 1000:1000 /data/site/index.html'
pilot_sync lilswarmsync flush /data --peers 1
# B
pilot_sync stat -c '%u:%g %a %n' /data/site /data/redis
pilot_sync cat /data/site/index.html
# Manager
export REDIS_NODE="${REDIS_NODE:?set this to the Swarm hostname of A}"
docker stack deploy --resolve-image never -c deploy/swarm/pilot-apps.yml lssapps
docker stack ps --no-trunc lssapps
```

## Test the apps and move the writer

On A, seed an empty Redis once. Check for `3` and `OK`. Redis uses
[manual RDB snapshots](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/).
Unsaved changes exist only in memory. Keep all other writers stopped.

```bash
pilot_redis RPUSH pilot:records 1 2 3
pilot_redis SAVE
pilot_sync lilswarmsync flush /data --peers 1
```

Run the check from the top of this page with A first. To test a move,
append record 4 and issue `SAVE` again on A. Record the exact list.
On the manager run `docker service scale --detach=false lssapps_redis=0`.
Confirm there is no Redis task on **either** host before continuing.

```bash
# A, after shutdown. Transfer this value to B outside the shared tree.
set -eo pipefail
CHECKPOINT=$(pilot_sync lilswarmsync flush /data --peers 1 | jq -er 'select(.ok) | .checkpoint')
echo "$CHECKPOINT"
# B, with CHECKPOINT set to the exact value from A
pilot_sync lilswarmsync wait /data --peers 1 --checkpoint "${CHECKPOINT:?missing writer checkpoint}"
# Both hosts
pilot_sync sha256sum /data/redis/dump.rdb /data/site/index.html
pilot_sync stat -c '%u:%g %a %Y %n' /data/redis/dump.rdb /data/site/index.html
```

Stop on any mismatch. While Redis is stopped, repeat step 6 with B's
full node ID and the verified handoff checkpoint. Pin **B first, then A**.
Require the same writer ID and checkpoint on both. Set `REDIS_NODE` to B's Swarm hostname
on the manager, export it and repeat the **app stack** deploy command.
On B, verify `pilot_redis LRANGE pilot:records 0 -1` returns exactly 1–4
before appending 5 and issuing `SAVE`. Flush B and run the check with B
first. Never change placement with a live writer. A checkpoint cannot
fence a second writer or make a multi-file database transaction atomic.

## Unplanned promotion

1. Prevent Swarm from restarting the old Redis task. Keep its sync task
   isolated. Verify there is no running writer on either host. An
   unreachable node needs an independent fence before promotion.
2. Keep a copy of the surviving RDB outside the sync tree. Verify its
   checksum, load it in isolation and compare the last record with the
   application log. A successful Redis SAVE can still be missing on the
   survivor. Decide whether the recovered history is acceptable.
3. On the survivor, use `pilot_sync lilswarmsync flush /data --peers 0`.
   Recheck that the RDB hash still matches the copy you inspected.
   Use the returned local checkpoint and the survivor's own ID in the
   `set-writer` command from step 6, on the survivor only. Verify with
   `wait /data --peers 0 --checkpoint "$CHECKPOINT"` while the peer is
   down. This local check proves no replication.
4. Start the single Redis task on the survivor. Verify the recovered
   records before writing. Save and verify the first new write.
5. Keep the old Redis task stopped. The previous writer still pins itself
   on restart. Two self-pinned nodes leave different histories separate
   and a one-peer wait times out. Never treat a healthy process as proof
   of agreement. Preserve both copies before choosing or merging records.
   If you can reconcile all differences in the app, save and independently
   restore the merged data. Only then authorize the former node to follow
   the promoted ID with `set-writer` using the former node's reviewed
   **local** checkpoint. Normal version ordering still applies. If in
   doubt or the new checkpoint fails to converge, keep the old node
   isolated and [reseed it](../../README.md#recovering-a-stale-replica)
   from the approved writer. Pin any fresh replica to that writer and
   confirm the exact checkpoint on both sides. Run the pilot check and
   verify the expected last record before a planned move back.

## Diagnose and remove

Use `docker stack ps --no-trunc` with each stack name and
`docker service logs --tail 100 lsspilot_lilswarmsync`. Check DNS,
membership, routes and the mount before retrying. Never copy `.lil`
across hosts. Keep secrets out of logs. For a missing local image reload
the saved archive on the affected node and verify the binary hash.

When finished, on the manager run the following in order.

```bash
docker stack rm --detach=false lssapps
docker stack rm --detach=false lsspilot
docker secret rm lsspilot_group_key
```

This leaves the bind directories on disk. Inspect them on each host
and remove only the disposable pilot data once all mounts are released.
