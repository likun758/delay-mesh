#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks the results of build/package.sh and build/image.sh: the checksums, the files in the
# packages and in the image, and that a node starts from both. Neither Redis nor ETCD are needed,
# because a node also answers /health while it waits for them.

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
# shellcheck source=build/package/common.sh
source build/package/common.sh

require curl diff docker node tar
version=$(project_version)
server=delaymesh-server-$version
image=delaymesh-server:$version
node build/package/check-dist.mjs target/dist "$version"
docker image inspect "$image" > /dev/null 2>&1 || fail "There is no image $image. Run build/image.sh first."

work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-verify.XXXXXX")
container=''
process=''
# shellcheck disable=SC2329 # used by the trap
clean() {
  [[ -z $container ]] || docker rm -f "$container" > /dev/null
  [[ -z $process ]] || kill -KILL "$process" 2> /dev/null || true
  rm -rf "$work"
}
trap clean EXIT

# wait_for_health <port> <command that shows the log>...
wait_for_health() {
  local port=$1 end=$((SECONDS + 60))
  shift
  until curl -fsS -m 5 "http://127.0.0.1:$port/health" > /dev/null 2>&1; do
    if ((SECONDS >= end)); then
      "$@" | tail -n 20 >&2
      fail 'The node does not answer /health'
    fi
    sleep 0.5
  done
}

tar -xpzf "target/dist/$server.tgz" -C "$work"
# Nothing listens there.
settings=(DELAYMESH_REDIS_NODES=127.0.0.1:1 DELAYMESH_ETCD_ENDPOINTS=http://127.0.0.1:1)

printf '==> %s.tgz\n' "$server"
read -r http management grpc <<< "$(node -e '
  const servers = [0, 0, 0].map(() => require("net").createServer().listen(0));
  setTimeout(() => {
    console.log(servers.map((server) => server.address().port).join(" "));
    process.exit();
  }, 100);')"
# Without the other settings of whoever runs this.
env -i PATH="$PATH" ${JAVA_HOME:+"JAVA_HOME=$JAVA_HOME"} "${settings[@]}" \
  DELAYMESH_HTTP_PORT="$http" DELAYMESH_MANAGEMENT_PORT="$management" DELAYMESH_GRPC_PORT="$grpc" \
  "$work/$server/bin/delaymesh" run > "$work/node.log" 2>&1 &
process=$!
wait_for_health "$management" cat "$work/node.log"
kill "$process"
status=0
wait "$process" || status=$?
process=''
((status == 143)) || fail "After SIGTERM, the node has ended with $status instead of 143"

printf '==> %s\n' "$image"
container=$(docker create --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges \
  --publish 127.0.0.1::8081 "${settings[@]/#/--env=}" "$image")
docker cp -q "$container:/opt/delaymesh" "$work/image"
diff -r "$work/$server" "$work/image" || fail "$image has not been built from $server.tgz"
docker start "$container" > /dev/null
port=$(docker port "$container" 8081/tcp)
wait_for_health "${port##*:}" docker logs "$container"
docker stop -t 60 "$container" > /dev/null
status=$(docker inspect "$container" --format '{{.State.ExitCode}}')
((status == 143)) || fail "After SIGTERM, the container has ended with $status instead of 143"
printf 'The packages and the image are complete, and a node starts from both\n'
