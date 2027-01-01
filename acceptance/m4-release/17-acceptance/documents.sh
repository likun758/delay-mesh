#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Runs the commands of docs/guide and docs/runbooks in a cluster of Docker Compose, the runbooks
# with the failure that they are about. The argument is a repository with the image and the admin
# console. Further arguments select documents.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
# shellcheck source=acceptance/m4-release/16-packaging/limited.sh
source "$root/acceptance/m4-release/16-packaging/limited.sh"
copy=$1
shift
selected=" ${*:-} "
work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-documents.XXXXXX")
export COMPOSE_PROJECT_NAME=dm-acceptance-17-$$
export DELAYMESH_TOKEN=business-token-for-the-acceptance DELAYMESH_ADMIN_TOKEN=admin-token-for-the-acceptance
compose() { (cd "$copy" && docker compose --file docker-compose.yml --file "$work/override.yml" "$@" < /dev/null); }
traffic=
fault=
# end <process>: without a message of the shell about it.
end() {
  [[ -n $1 ]] || return 0
  kill "$1" 2> /dev/null || true
  wait "$1" 2> /dev/null || true
}
stop_background() {
  end "$traffic"
  end "$fault"
  traffic='' fault=''
}
clean() {
  stop_background
  # A paused container cannot be removed with some versions.
  compose unpause > /dev/null 2>&1 || true
  compose down --volumes > /dev/null 2>&1 || true
  rm -rf "$work"
}
trap clean EXIT
fail() { die "$EXIT_FAILED" "$*"; }

# "target" is what the failures are about. It accepts everything, or refuses it with 400.
target() {
  cat > "$work/target.conf" << END
server {
  listen 80;
  access_log off;
  location / { return $1; }
}
END
}
target 200
chmod 755 "$work"
chmod 644 "$work/target.conf"
{
  echo 'services:'
  for i in 1 2 3; do
    printf '  delaymesh-%s:\n    environment:\n' "$i"
    printf '      %s\n' 'DELAYMESH_SINK_HTTP_ALLOWED_HOSTS: echo,target' \
      "DELAYMESH_API_TOKENS: $DELAYMESH_TOKEN" "DELAYMESH_ADMIN_TOKENS: $DELAYMESH_ADMIN_TOKEN"
    # Free ports, so that this also works while somebody tries out DelayMesh.
    if [[ $i == 1 ]]; then
      printf '    ports: !override ["127.0.0.1::8080", "127.0.0.1::8081"]\n'
    fi
  done
  printf '  echo:\n    ports: !reset []\n  admin-web:\n    ports: !reset []\n'
  printf '  target:\n    image: nginx:1.29.4-alpine\n    volumes: ["%s:/etc/nginx/conf.d:ro"]\n' "$work/conf"
} > "$work/override.yml"
mkdir "$work/conf"
chmod 755 "$work/conf"
answer() {
  target "$1"
  # The file itself must stay the same, because the container sees that one.
  cat "$work/target.conf" > "$work/conf/default.conf"
  chmod 644 "$work/conf/default.conf"
  [[ ${2:-} != quiet ]] || return 0
  # "nginx -s reload" returns before the old processes have stopped answering.
  compose restart --timeout 5 target > /dev/null 2>&1
  until_true 30 answers "$1" || fail "The target does not answer with $1"
}
answers() {
  [[ $(compose exec -T target curl -s -m 5 -o /dev/null -w '%{http_code}' http://127.0.0.1/ 2> /dev/null) == "$1" ]]
}
answer 200 quiet

start() {
  compose down --volumes > /dev/null 2>&1 || true
  answer 200 quiet
  limited 240 docker compose --project-directory "$copy" --file "$copy/docker-compose.yml" --file "$work/override.yml" \
    up --wait redis etcd kafka echo target delaymesh-1 delaymesh-2 delaymesh-3 > "$work/up.log" 2>&1 < /dev/null || {
    tail -n 20 "$work/up.log"
    die "$EXIT_ENVIRONMENT" 'The cluster does not start'
  }
  address
  until_true 180 balanced || fail 'The cluster does not become balanced'
}
address() {
  DELAYMESH_URL=http://$(compose port delaymesh-1 8080)
  DELAYMESH_ADMIN_URL=http://$(compose port delaymesh-1 8081)
  export DELAYMESH_URL DELAYMESH_ADMIN_URL
}
admin() { curl -fsS -m 10 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"; }
# Every time wheel has two nodes, and each node leads the same number.
balanced() {
  admin /timewheels | jq -e '(.items | length) >= 12 and all(.items[]; .status == "running" and .leader and .follower)' > /dev/null 2>&1 &&
    admin /cluster | jq -e --argjson n "${nodes:-3}" '(.nodes | length) == $n and ([.nodes[].leaders] | max - min <= 1)' > /dev/null 2>&1
}
until_true() {
  local end=$((SECONDS + $1))
  shift
  until "$@"; do
    ((SECONDS < end)) || return 1
    sleep 1
  done
}
submit() {
  curl -sS -m 10 -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $DELAYMESH_TOKEN" -H 'Content-Type: application/json' \
    -d "{\"delay_seconds\": $1, \"sink_type\": \"http\", \"sink_config\": {\"url\": \"http://target/orders\"}, \"payload\": \"aGk=\", \"business_tag\": \"${2:-traffic}\"}" \
    "$DELAYMESH_URL/api/v1/messages" 2> /dev/null || true
}
# About five messages per second that are due soon.
start_traffic() {
  (while :; do
    submit 1 > /dev/null
    sleep 0.2
  done) &
  traffic=$!
}

# commands <document> [<section>]: runs them in one shell that ends with the first failure.
commands() {
  local document=$1 part=${2:-} seconds=${3:-120}
  node "$directory/docs.mjs" commands "$copy" "$document" ${part:+"$part"} > "$work/commands.sh"
  [[ -s $work/commands.sh ]] || fail "docs/$document.md has no commands${part:+ in section $part}"
  (cd "$copy" && limited "$seconds" bash -euo pipefail "$work/commands.sh" < /dev/null) > "$work/commands.log" 2>&1
}
succeeds() {
  commands "$@" || {
    tail -n 30 "$work/commands.log"
    fail "The commands of docs/$1.md${2:+, section $2,} fail: $because"
  }
}
fails() {
  local status=0
  commands "$@" || status=$?
  ((status != 0)) || {
    tail -n 30 "$work/commands.log"
    fail "The commands of docs/$1.md, section $2, succeed: $because"
  }
  ((status != 124)) || fail "The commands of docs/$1.md, section $2, do not end: $because"
}
wants() { [[ $selected == '  ' || $selected == *" $1 "* ]]; }

# unknown <document>: whoever pastes a check into a terminal sees its verdict, even if a command
# before it has failed. Without an answer of a node, it must not say that all is well or that not.
# Other commands may follow the verdict, so it need not be the last line.
unknown() {
  local part verdict
  for part in 3 5; do
    node "$directory/docs.mjs" commands "$copy" "$1" "$part" > "$work/commands.sh"
    (cd "$copy" && DELAYMESH_URL=http://127.0.0.1:1 DELAYMESH_ADMIN_URL=http://127.0.0.1:1 \
      limited 120 bash "$work/commands.sh" < /dev/null) > "$work/commands.log" 2>&1 || true
    verdict=$(grep -xE 'true|false|unknown' "$work/commands.log" || true)
    [[ $verdict == unknown ]] || {
      tail -n 30 "$work/commands.log"
      fail "The commands of docs/$1.md, section $part, say \"$verdict\" instead of \"unknown\" although no node can be reached"
    }
  done
}

# The steps begin when the node is ready again. Whether the cluster has recovered is for the runbook.
repaired() { [[ $(code) == 200 ]]; }
# runbook <name>: "begin" starts the failure, "proof" shows that it is there, "finish" ends it.
runbook() {
  local name=$1
  wants "$name" || return 0
  printf '==> %s\n' "$name"
  unknown "runbooks/$name"
  start
  start_traffic
  # With some deliveries, but before the failure.
  sleep 15
  because='nothing has happened yet'
  fails "runbooks/$name" 3
  begin
  until_true 90 proof || fail "The failure for $name has no effect"
  because='this is during the failure'
  until_true 60 commands "runbooks/$name" 3 || succeeds "runbooks/$name" 3
  fails "runbooks/$name" 5
  finish
  until_true 60 repaired || fail "The nodes are not ready again after the failure for $name"
  because='the cause has been removed'
  succeeds "runbooks/$name" 4
  until_true 120 commands "runbooks/$name" 5 || {
    tail -n 30 "$work/commands.log"
    fail "According to docs/runbooks/$name.md, the cluster has not recovered after 2 minutes"
  }
  stop_background
}
code() { curl -s -m 5 -o /dev/null -w '%{http_code}' "$DELAYMESH_ADMIN_URL/ready" || true; }

guides=(api idempotency receiving sinks plugins faq)
needs_cluster=false
for name in "${guides[@]}"; do if wants "$name"; then needs_cluster=true; fi; done
if $needs_cluster; then
  printf '==> guide\n'
  start
  because='nothing has failed'
  for name in "${guides[@]}"; do
    wants "$name" || continue
    if node "$directory/docs.mjs" commands "$copy" "guide/$name" | grep -q .; then succeeds "guide/$name"; fi
    if [[ $name == api ]]; then
      grep -q '"status": *"delivered"' "$work/commands.log" || fail 'The commands of docs/guide/api.md do not show a message that has been delivered'
      grep -q '"status": *"cancelled"' "$work/commands.log" || fail 'The commands of docs/guide/api.md do not show a message that has been cancelled'
    fi
  done
fi

begin() { compose stop redis > /dev/null 2>&1; }
proof() { [[ $(code) == 503 && $(submit 1) == 503 ]]; }
finish() { compose start redis > /dev/null 2>&1; }
runbook redis-unavailable

begin() { compose stop etcd > /dev/null 2>&1; }
proof() { admin /cluster | jq -e '.connected == false' > /dev/null && [[ $(code) == 200 && $(submit 1) == 201 ]]; }
finish() { compose start etcd > /dev/null 2>&1; }
runbook etcd-unavailable

begin() { compose pause target > /dev/null 2>&1; }
overdue() { admin '/messages?status=delivering&limit=100' | jq -e --argjson n "$1" '(.items | length) > $n' > /dev/null; }
proof() { overdue 10; }
finish() { compose unpause target > /dev/null 2>&1; }
runbook delivery-backlog

# A node that is paused loses its lease after a few seconds. It is paused again when it leads some
# time wheels again, which takes about a minute. The first node answers the commands.
begin() {
  failovers=$(epochs)
  touch "$work/goes-on"
  (while [[ -e $work/goes-on ]]; do
    compose pause delaymesh-2 > /dev/null 2>&1
    sleep 12
    compose unpause delaymesh-2 > /dev/null 2>&1
    until_true 120 leads_or_ends || true
  done) &
  fault=$!
}
leads_or_ends() { [[ ! -e $work/goes-on ]] || leads delaymesh-2; }
leads() { admin /cluster | jq -e --arg id "$1" 'any(.nodes[]; .node_id == $id and .leaders > 0)' > /dev/null 2>&1; }
epochs() { admin /timewheels | jq '[.items[].epoch] | add'; }
proof() { (($(epochs) > failovers + 3)); }
finish() {
  # Killing it could leave a command behind that pauses the node later.
  rm "$work/goes-on"
  wait "$fault"
  fault=
}
repaired() { admin /cluster | jq -e '(.nodes | length) == 3 and all(.nodes[]; .status == "ready")' > /dev/null; }
runbook leader-changes
repaired() { [[ $(code) == 200 ]]; }

failed() { admin '/messages?status=failed&limit=100' | jq '.items | length'; }
begin() {
  end "$traffic"
  traffic=
  answer 400
  for _ in $(seq 100); do submit 1 orders > /dev/null; done
}
proof() { (($(failed) == 100)); }
finish() { answer 200; }
runbook many-failures
if wants many-failures; then
  (($(failed) == 0)) || fail "After the steps of docs/runbooks/many-failures.md, $(failed) messages are still failed"
fi

if wants scaling; then
  printf '==> scaling\n'
  start
  compose stop delaymesh-3 > /dev/null 2>&1
  nodes=2 until_true 120 balanced || fail 'Two nodes do not become balanced'
  active() { admin /timewheels | jq '[.items[] | select(.lifecycle == "active")] | length'; }
  before=$(active)
  because='one of three nodes has been stopped'
  succeeds runbooks/scaling
  (($(active) < before)) || fail "docs/runbooks/scaling.md has not reduced the $before time wheels"
fi
printf 'All documents have passed\n'
