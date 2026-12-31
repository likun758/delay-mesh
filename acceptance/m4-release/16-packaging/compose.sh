#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Follows docs/deploy/quick-start.md and docs/deploy/host.md literally. The argument is the copy of
# the repository with the packages and the image.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
# shellcheck source=acceptance/m4-release/16-packaging/limited.sh
source "$directory/limited.sh"
copy=$1
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' "$copy/pom.xml" | head -n 1)
work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-compose.XXXXXX")
id=dm-acceptance-16-docs-$$
# Another name than that of a user who tries out DelayMesh on this computer.
export COMPOSE_PROJECT_NAME=$id
unset DELAYMESH_IMAGE
compose() { (cd "$copy" && docker compose "$@" < /dev/null); }
# shellcheck disable=SC2329 # used by the trap
clean() {
  compose down --volumes > /dev/null 2>&1 || true
  docker rm -f "$id-redis" "$id-etcd" "$id-orders" "$id-host" > /dev/null 2>&1 || true
  docker network rm "$id" > /dev/null 2>&1 || true
  rm -rf "$work"
}
trap clean EXIT
fail() { die "$EXIT_FAILED" "$*"; }

compose config --format json > "$work/config.json" || fail 'docker-compose.yml is not valid'
node - "$work/config.json" << 'END' || fail 'docker-compose.yml is not as specified'
const services = Object.values(JSON.parse(require('fs').readFileSync(process.argv[2], 'utf8')).services);
const nodes = services.filter((s) => /delaymesh-server/.test(s.image));
const problems = [];
if (nodes.length !== 3) problems.push(`There are ${nodes.length} nodes`);
for (const s of services) {
  for (const p of s.ports ?? []) if (p.host_ip !== '127.0.0.1') problems.push(`Port ${p.published} is open for everybody`);
  if (!/:.+/.test(s.image) || /:latest$/.test(s.image)) problems.push(`${s.image} has no version`);
}
for (const n of nodes) {
  if (!n.environment.DELAYMESH_SINK_HTTP_ALLOWED_HOSTS || !n.environment.DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP) problems.push('A node can deliver to everywhere');
  if ((n.ports ?? []).some((p) => p.target !== 8080)) problems.push('Only the business port of a node may be open');
  if (!n.read_only) problems.push('The file system of a node can be written');
}
if (nodes.filter((n) => n.ports?.length).length !== 1) problems.push('One node has to have a port');
problems.forEach((p) => console.error(p));
process.exit(problems.length ? 1 : 0);
END

for port in $(node -e 'for (const s of Object.values(JSON.parse(require("fs").readFileSync(process.argv[1])).services)) for (const p of s.ports ?? []) console.log(p.published)' "$work/config.json"); do
  if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
    die "$EXIT_ENVIRONMENT" "Port $port is in use, but docker-compose.yml needs it"
  fi
done

# follow <name> <text>...: the output of the commands has to contain the texts.
follow() {
  local name=$1 text
  shift
  node "$directory/docs.mjs" commands "$copy" "$name" > "$work/$name.sh"
  [[ -s $work/$name.sh ]] || fail "docs/deploy/$name.md has no commands"
  grep -qE '^\$ ' "$work/$name.sh" && fail "The commands in $name.md start with a prompt"
  (cd "$copy" && limited 300 bash -euo pipefail "$work/$name.sh" < /dev/null) > "$work/$name.log" 2>&1 || {
    tail -n 40 "$work/$name.log"
    fail "The commands in docs/deploy/$name.md fail"
  }
  for text in "$@"; do
    grep -q "$text" "$work/$name.log" || {
      tail -n 40 "$work/$name.log"
      fail "The commands in docs/deploy/$name.md do not show $text"
    }
  done
}

printf '==> quick start\n'
follow quick-start '"status":"delivered"'
[[ $(compose ps -q | wc -l) -eq 0 ]] || fail 'After the quick start, containers are still running'

printf '==> docker compose\n'
compose up --wait > "$work/up.log" 2>&1 || {
  tail -n 20 "$work/up.log"
  fail 'docker compose up --wait has failed'
}
compose exec -T echo true > /dev/null 2>&1 || fail 'There is no service called echo'
submit() {
  curl -fsS -m 10 -H 'Content-Type: application/json' -d "$1" http://127.0.0.1:8080/api/v1/messages |
    sed 's/.*"message_id":"\([^"]*\)".*/\1/'
}
http=$(submit '{"delay_seconds":1,"sink_type":"http","sink_config":{"url":"http://echo/orders"},"payload":"YWNjZXB0YW5jZQ=="}') || fail 'A message to HTTP is refused'
kafka=$(submit '{"delay_seconds":1,"sink_type":"kafka","sink_config":{"bootstrap_servers":"kafka:9092","topic":"orders"},"payload":"YWNjZXB0YW5jZQ=="}') || fail 'A message to Kafka is refused'
delivered() {
  local end=$((SECONDS + 30))
  until curl -fsS -m 10 "http://127.0.0.1:8080/api/v1/messages/$1" | grep -q '"status":"delivered"'; do
    ((SECONDS < end)) || fail "$2 has not been delivered: $(curl -sS -m 10 "http://127.0.0.1:8080/api/v1/messages/$1")"
    sleep 0.5
  done
}
delivered "$http" 'The message to HTTP'
delivered "$kafka" 'The message to Kafka'
compose logs echo | grep "$http" | grep -q acceptance || fail 'The log of echo does not show the message'
[[ $(curl -sS -m 10 -o /dev/null -w '%{http_code}' http://127.0.0.1:8088/) == 200 ]] || fail 'The console does not answer'
[[ $(curl -sS -m 10 http://127.0.0.1:8088/admin/v1/cluster | grep -o '"node_id"' | wc -l) -eq 3 ]] || fail 'The console does not see three nodes'
if curl -sS -m 10 -H 'Content-Type: application/json' -d '{"delay_seconds":1,"sink_type":"http","sink_config":{"url":"http://redis:6379/"},"payload":""}' \
  http://127.0.0.1:8080/api/v1/messages | grep -q message_id; then
  fail 'Messages can be delivered to other services'
fi
compose down > /dev/null 2>&1
compose up --wait > /dev/null 2>&1 || fail 'docker compose cannot start again'
curl -fsS -m 10 "http://127.0.0.1:8080/api/v1/messages/$http" | grep -q delivered || fail 'The data has not survived docker compose down'
compose down --volumes > /dev/null 2>&1
[[ -z $(docker volume ls -q --filter "label=com.docker.compose.project=$id") ]] || fail 'Volumes are left behind'

printf '==> host\n'
# A computer with nothing but a JRE, and with Redis and ETCD at the addresses of the document.
docker network create "$id" > /dev/null
docker run -d --name "$id-redis" --network "$id" --network-alias redis.example.internal redis:8.12.2 > /dev/null
docker run -d --name "$id-etcd" --network "$id" --network-alias etcd.example.internal quay.io/coreos/etcd:v3.7.5 \
  etcd --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls http://etcd.example.internal:2379 > /dev/null
docker run -d --name "$id-orders" --network "$id" --network-alias orders.example.internal \
  -v "$copy/deploy/receiver/default.conf:/etc/nginx/conf.d/default.conf:ro" nginx:1.29.4-alpine > /dev/null
node "$directory/docs.mjs" commands "$copy" host > "$work/host.sh"
# The message is in a block with console, because its last command needs the ID.
node - "$copy/docs/deploy/host.md" >> "$work/host.sh" << 'END' || fail 'docs/deploy/host.md does not show how to deliver a message'
const text = require('fs').readFileSync(process.argv[2], 'utf8');
const block = [...text.matchAll(/^```console\n([\s\S]*?)^```$/gm)].map((m) => m[1]).find((b) => b.includes('<message_id>'));
const [, submit, query] = /^([\s\S]*\n)(curl .*<message_id>.*)\n$/.exec(block);
console.log(`{\n${submit}} > /tmp/answer
id=$(sed 's/.*"message_id":"\\([^"]*\\)".*/\\1/' /tmp/answer)
for _ in $(seq 60); do
  ${query.replace('<message_id>', '"$id"')} | tee /tmp/state
  ! grep -q '"status":"delivered"' /tmp/state || break
  sleep 0.5
done`);
END
[[ -s $work/host.sh ]] || fail 'docs/deploy/host.md has no commands'
chmod 755 "$work"
chmod 644 "$work/host.sh"
limited 300 docker run --rm --name "$id-host" --network "$id" -v "$work/host.sh:/host.sh:ro" -v "$copy/target/dist:/downloads:ro" \
  --entrypoint bash "$(sed -n 's/^FROM //p' "$copy/Dockerfile")" \
  -c "cp /downloads/*.tgz /downloads/*.json /downloads/SHA256SUMS /tmp && cd /tmp && bash -euo pipefail /host.sh" > "$work/host.log" 2>&1 || {
  tail -n 40 "$work/host.log"
  fail 'The commands in docs/deploy/host.md fail'
}
grep -q "delaymesh-server-$version" "$work/host.sh" || fail "docs/deploy/host.md is for another version than $version"
grep -q '^Ready, process ' "$work/host.log" || fail 'The commands in docs/deploy/host.md do not start a node'
grep -q '"status":"delivered"' "$work/host.log" || {
  tail -n 5 "$work/host.log"
  fail 'The message in docs/deploy/host.md is not delivered'
}
