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
docker exec "$sync_id" lilswarmsync wait /data --timeout-secs 30 |
    jq -er --arg self "$self" --arg role "$1" '
        select(.ok and .needed == 1 and (.matched | length) == 1 and
               ($self | length) == 64 and .matched[0] != $self and (.live_root | length) == 64) |
        (if $role == "writer" then [$self, .matched[0]] else [.matched[0], $self] end) as $ids |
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
