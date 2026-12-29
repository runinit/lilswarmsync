#!/usr/bin/env bash
# Check the two pilot stacks from deploy/swarm/PILOT.md after a Redis SAVE.
set -euo pipefail
if [[ $# != 2 ]]; then
    echo "Usage: $0 <Redis writer SSH host> <other SSH host>" >&2
    exit 2
fi

check_node() {
    echo "Checking $1 ($2)" >&2
    ssh -o BatchMode=yes -- "$1" bash -se -- "$2" <<'REMOTE'
set -uo pipefail
trap 'echo "Failed on $(hostname): $BASH_COMMAND" >&2' ERR
task() { docker ps -q --filter "label=com.docker.swarm.service.name=$1"; }
sync_id=$(task lsspilot_lilswarmsync)
web_id=$(task lssapps_web)
redis_id=$(task lssapps_redis)
for id in "$sync_id" "$web_id"; do
    test "$(docker inspect -f '{{.State.Health.Status}}' "$id")" = healthy
done
docker exec "$sync_id" sha256sum /usr/local/bin/lilswarmsync

self=$(docker exec "$sync_id" lilswarmsync peers /data | awk '/\[self\]/{print $2}')
# Do not ask an unpinned daemon to pull while checking its configuration.
docker exec "$sync_id" lilswarmsync wait /data --peers 0 |
    jq -e --arg self "$self" --arg role "$1" '
        .ok and (.writer_id | length) == 64 and
        ((.writer_id == $self) == ($role == "writer"))' >/dev/null || {
        echo "Missing or incorrect writer pin on $(hostname). Check set-writer before continuing." >&2
        exit 1
    }
docker exec "$sync_id" lilswarmsync wait /data --timeout-secs 30 |
    jq -er --arg self "$self" --arg role "$1" '
        select(.ok and .needed == 1 and (.matched | length) == 1 and
               ($self | length) == 64 and .matched[0] != $self and (.live_root | length) == 64) |
        (if $role == "writer" then [$self, .matched[0]] else [.matched[0], $self] end) as $ids |
        select(.writer_id == $ids[0]) |
        "writer \($ids[0])", "peer   \($ids[1])", "root   \(.live_root)"'

page=$(docker exec "$web_id" wget -q -T 3 -O - http://127.0.0.1:8080/ | sha256sum)
file=$(docker exec "$sync_id" sha256sum /data/site/index.html)
test "${page%% *}" = "${file%% *}"
docker exec "$sync_id" sh -ec '
    cd /data
    stat -c "%n %u:%g %a %Y" site/index.html redis/dump.rdb
    sha256sum site/index.html redis/dump.rdb'

if [[ $1 == writer ]]; then
    [[ -n $redis_id ]] || { echo "No running Redis writer on $(hostname)" >&2; exit 1; }
    test "$(docker inspect -f '{{.State.Health.Status}}' "$redis_id")" = healthy
    test "$(docker exec "$redis_id" redis-cli --raw PING)" = PONG
    docker exec "$redis_id" redis-check-rdb /data/dump.rdb >/dev/null
    # This tiny disposable DB has persistent strings and lists in DB 0 only.
    # A valid, matching RDB can still differ from the live writer.
    compare='
        local info = redis.call("INFO", "keyspace")
        assert(info:match("^# Keyspace\r\ndb0:keys=%d+,expires=0,[^\r]+\r\n$"), "unexpected pilot keyspace")
        local keys = redis.call("KEYS", "*")
        table.sort(keys)
        local rows = {}
        for i,k in ipairs(keys) do
            local kind = redis.call("TYPE", k).ok
            assert(kind == "string" or kind == "list", "unexpected pilot value type")
            rows[i] = {k, kind, kind == "list" and redis.call("LRANGE", k, 0, -1) or redis.call("GET", k)}
        end
        return rows'
    image=$(docker inspect -f '{{.Image}}' "$redis_id")
    restored=$(docker run --rm --network none --read-only --user 999:1000 \
        --volumes-from "$redis_id:ro" --entrypoint sh "$image" -ec '
        redis-server --bind 127.0.0.1 --dir /data --save "" --appendonly no >/dev/null &
        for i in $(seq 1 50); do
            if redis-cli PING 2>/dev/null | grep -q PONG; then
                exec redis-cli -e --quoted-json EVAL_RO "$1" 0
            fi
            sleep 0.1
        done
        echo "Pilot RDB restore failed" >&2
        exit 1' sh "$compare")
    live=$(docker exec "$redis_id" redis-cli -e --quoted-json EVAL_RO "$compare" 0)
    [[ -n $live && $live == "$restored" ]] || {
        echo "Restored RDB differs from live Redis. Keep the writer running and investigate." >&2
        exit 1
    }
    echo "Independent RDB restore matches live Redis." >&2
    echo "Redis pilot:records" >&2
    docker exec "$redis_id" redis-cli -e --raw LRANGE pilot:records 0 -1 >&2
else
    test -z "$redis_id"
fi
REMOTE
}

writer=$(check_node "$1" writer)
peer=$(check_node "$2" peer)
diff -u <(echo "$writer") <(echo "$peer")
echo "$writer"
echo "Both pilot files match. Only $1 runs Redis."
