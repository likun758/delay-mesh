#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks the start script, the image and the settings with the packages that packages.sh has built.
# The argument is the copy of the repository with these packages.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
# shellcheck source=acceptance/m4-release/16-packaging/limited.sh
source "$directory/limited.sh"
copy=$1
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' "$copy/pom.xml" | head -n 1)
image=delaymesh-server:$version
id=dm-acceptance-16-$$
work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-node.XXXXXX")
# shellcheck disable=SC2329 # used by the trap
clean() {
  local containers
  containers=$(docker ps -aq --filter "label=$id")
  # shellcheck disable=SC2086 # several words
  [[ -z $containers ]] || docker rm -f $containers > /dev/null
  docker network rm "$id" > /dev/null 2>&1 || true
  rm -rf "$work"
}
trap clean EXIT

fail() { die "$EXIT_FAILED" "$*"; }

# within <seconds> <command>...: waits until the command succeeds.
within() {
  local end=$((SECONDS + $1))
  shift
  until "$@" > /dev/null 2>&1; do
    ((SECONDS < end)) || return 1
    sleep 0.3
  done
}

printf '==> images\n'
(cd "$copy" && limited 600 ./build/image.sh) > "$work/image.log" 2>&1 || {
  tail -n 40 "$work/image.log"
  fail 'build/image.sh has failed'
}
native=$(docker version --format '{{.Server.Arch}}')
for architecture in amd64 arm64; do
  (cd "$copy" && limited 600 ./build/image.sh --platform "linux/$architecture") > "$work/image.log" 2>&1 || {
    tail -n 40 "$work/image.log"
    fail "build/image.sh --platform linux/$architecture has failed"
  }
  [[ $(docker image inspect "$image-$architecture" --format '{{.Architecture}}') == "$architecture" ]] ||
    fail "$image-$architecture has another architecture"
  container=$(docker create --platform "linux/$architecture" --label "$id" "$image-$architecture")
  mkdir "$work/$architecture"
  docker cp -q "$container:/opt/delaymesh" "$work/$architecture/"
  docker rm "$container" > /dev/null
done
mkdir "$work/tgz"
tar -xzf "$copy/target/dist/delaymesh-server-$version.tgz" -C "$work/tgz" --strip-components 1
for architecture in amd64 arm64; do
  diff -r "$work/tgz" "$work/$architecture/delaymesh" > /dev/null || fail "$image-$architecture contains something else than the TGZ"
done
[[ $(docker image inspect "$image" --format '{{.Architecture}} {{.Config.User}}') == "$native 10001:10001" ]] ||
  fail "The image has the wrong architecture or user: $(docker image inspect "$image" --format '{{.Architecture}} {{.Config.User}}')"
labels=$(docker image inspect "$image" --format '{{json .Config.Labels}}')
for label in "version\":\"$version\"" "revision\":\"$(git -C "$copy" rev-parse HEAD)\"" 'licenses":"Apache-2.0"' 'source":"https://github.com/likun758/delay-mesh"' 'title":"DelayMesh"'; do
  [[ $labels == *"org.opencontainers.image.$label"* ]] || fail "The image has no label $label: $labels"
done
[[ $labels != *[Uu]buntu* ]] || fail "The image has labels of its base image: $labels"
grep -Eq '^FROM eclipse-temurin:21-jre@sha256:[0-9a-f]{64}$' "$copy/Dockerfile" || fail 'The base image is not pinned'
! grep -Eq '^(RUN|ADD)' "$copy/Dockerfile" || fail 'The Dockerfile must only copy files'

docker network create "$id" > /dev/null
# service <name> <image> [<argument>...]
service() {
  local name=$1
  shift
  docker run -d --label "$id" --name "$id-$name" --network "$id" --network-alias "$name" "$@" > /dev/null
}
service redis redis:8.12.2 redis-server --requirepass redis-password-of-the-test
service etcd quay.io/coreos/etcd:v3.7.5 etcd --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls http://etcd:2379
within 30 docker exec "$id-etcd" etcdctl endpoint health || die "$EXIT_ENVIRONMENT" 'ETCD does not start'
hardened=(--read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges)
needed=(-e DELAYMESH_REDIS_NODES=redis:6379 -e DELAYMESH_REDIS_PASSWORD=redis-password-of-the-test
  -e DELAYMESH_ETCD_ENDPOINTS=http://etcd:2379)

# get <container> <path>: the first line of the answer of the management port.
get() {
  docker exec "$id-$1" bash -c "exec 3<> /dev/tcp/127.0.0.1/${3:-8081}; printf 'GET $2 HTTP/1.0\r\n\r\n' >&3; head -n 1 <&3"
}
is_ready() { [[ $(get "$1" /ready "${2:-8081}") == *' 200'* ]]; }

printf '==> start script\n'
docker run --rm --label "$id" --name "$id-script" --network "$id" "${needed[@]}" \
  -v "$copy/target/dist:/dist:ro" -v "$directory/start-script.sh:/start-script.sh:ro" \
  --entrypoint bash "$(sed -n 's/^FROM //p' "$copy/Dockerfile")" \
  /start-script.sh "/dist/delaymesh-server-$version.tgz" || fail 'The start script does not work as specified'

printf '==> the container\n'
service node "${hardened[@]}" "${needed[@]}" "$image"
within 60 is_ready node || {
  docker logs "$id-node" 2>&1 | tail -n 20
  fail 'The container does not become ready'
}
command_line=$(docker exec "$id-node" bash -c 'tr "\0" " " < /proc/1/cmdline')
[[ $command_line == *java*' -XX:MaxRAMPercentage=60 '*com.delaymesh.server.DelayMeshServer* ]] || fail "Process 1 is $command_line"
[[ $(docker exec "$id-node" id -u) == 10001 ]] || fail 'The container runs as another user'
# Without --read-only, because otherwise nothing could be written anyway.
changeable=$(docker run --rm --label "$id" --entrypoint find "$image" /opt/delaymesh -not -type l '(' -not -user 0 -o -perm /022 ')')
[[ -z $changeable ]] || fail "The user can change the installation: $changeable"
docker stop -t 60 "$id-node" > /dev/null
code=$(docker inspect "$id-node" --format '{{.State.ExitCode}}')
[[ $code == 143 ]] || fail "After SIGTERM, the container ends with $code instead of 143"
docker logs "$id-node" > "$work/node.log" 2>&1
grep -q '"level":"ERROR"' "$work/node.log" && fail 'The container logs errors'
service options "${hardened[@]}" "${needed[@]}" -e JAVA_OPTS='-Xmx300m -Dacceptance=yes' "$image"
within 60 is_ready options || fail 'The container does not start with other JAVA_OPTS'
command_line=$(docker exec "$id-options" bash -c 'tr "\0" " " < /proc/1/cmdline')
[[ $command_line == *' -Xmx300m -Dacceptance=yes '* && $command_line != *MaxRAMPercentage* ]] || fail "JAVA_OPTS does not replace the defaults: $command_line"
docker rm -f "$id-options" > /dev/null

# A plugin is found in its directory. This one is empty, so the start has to fail and name it.
mkdir "$work/plugin"
chmod 755 "$work" "$work/plugin"
plugin=$(docker run -d --label "$id" --network "$id" "${hardened[@]}" "${needed[@]}" -v "$work/plugin:/opt/delaymesh/plugins/acceptance:ro" "$image")
# shellcheck disable=SC2016 # is evaluated by the inner shell
within 10 bash -c 'docker logs "$1" 2>&1 | grep plugins/acceptance' _ "$plugin" || fail 'Plugins in /opt/delaymesh/plugins are ignored'

printf '==> settings\n'
# output <argument>...: what a container that ends by itself within ten seconds logs.
output() {
  local container
  container=$(docker run -d --label "$id" --network "$id" "${hardened[@]}" "$@" "$image")
  # shellcheck disable=SC2016 # is evaluated by the inner shell
  within 10 bash -c '[[ $(docker inspect "$1" --format "{{.State.Status}}") == exited ]]' _ "$container" || {
    printf 'STILL RUNNING '
    docker logs "$container" 2>&1 | tail -n 3
    return
  }
  printf 'EXIT %s ' "$(docker inspect "$container" --format '{{.State.ExitCode}}')"
  docker logs "$container" 2>&1
}
text=$(output)
[[ $text == 'EXIT 1 '*'DELAYMESH_ETCD_ENDPOINTS is required'* && $text == *'DELAYMESH_REDIS_NODES is required'* ]] ||
  fail "Without settings, the container does not end with the names of those that are missing: $text"

# <name>|<a valid value that is not the default>|<an invalid value, if there is any>
cat > "$work/settings" << 'END'
DELAYMESH_CLUSTER_NAME|acceptance|Not_Valid
DELAYMESH_NODE_ID|node-1|not valid
DELAYMESH_ADVERTISED_HOST|node-1.internal|not valid
DELAYMESH_HTTP_PORT|18080|x
DELAYMESH_MANAGEMENT_PORT|18081|x
DELAYMESH_GRPC_PORT|19080|x
DELAYMESH_API_TOKENS|business-token-of-the-test|short
DELAYMESH_ADMIN_TOKENS|admin-token-of-the-test|short
DELAYMESH_ETCD_ENDPOINTS|http://etcd:2379|not valid
DELAYMESH_REDIS_MODE|standalone|other
DELAYMESH_REDIS_NODES|redis:6379|not valid
DELAYMESH_TIMEWHEELS_PER_NODE|2|0
DELAYMESH_TIMEWHEEL_MAX_ENTRIES|1000|0
DELAYMESH_TIMEWHEEL_MAX_PENDING|1000|0
DELAYMESH_STATUS_RETENTION|1h|1y
DELAYMESH_DELIVERY_MAX_INFLIGHT|10|0
DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION|5|0
DELAYMESH_ADMIN_CORS_ORIGINS|https://example.internal|*
DELAYMESH_LOG_LEVEL|WARN|LOUD
OTEL_EXPORTER_OTLP_ENDPOINT|http://127.0.0.1:4318|not valid
OTEL_TRACES_SAMPLER_ARG|0.5|2
DELAYMESH_SINK_HTTP_ALLOWED_HOSTS|example.internal|not valid
DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK|true|maybe
DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP|kafka:9092|kafka
DELAYMESH_SINK_KAFKA_CLIENT_CONFIG|/dev/null|/does/not/exist
DELAYMESH_REDIS_PASSWORD|redis-password-of-the-test|
DELAYMESH_REDIS_USERNAME|default|
DELAYMESH_REDIS_SENTINEL_MASTER|other|
DELAYMESH_ETCD_USERNAME||
DELAYMESH_ETCD_PASSWORD||
DELAYMESH_SINK_SIGNING_KEY|signing-key-of-the-test|
END
documented=$(sed -n '/^### 14.3/,/^### 14.4/p' "$root/docs/init/03-technical-design.md" | grep '^| `' | cut -d '|' -f 2 |
  grep -oE '`[A-Z_]+`' | tr -d '`' | sort)
[[ $(cut -d '|' -f 1 "$work/settings" | sort) == "$documented" ]] ||
  fail 'The technical design has other settings than this acceptance'
[[ $(grep -oE '^#[[:space:]]?[A-Z][A-Z_]+:' "$copy/build/package/application.yml" | tr -d '#: ' | sort) == "$documented" ]] ||
  fail 'conf/application.yml has other settings than the technical design'

: > "$work/invalid.env"
: > "$work/invalid.yml"
: > "$work/valid.env"
: > "$work/valid.yml"
while IFS='|' read -r name valid invalid; do
  if [[ -n $invalid ]]; then
    printf '%s=%s\n' "$name" "$invalid" >> "$work/invalid.env"
    printf '%s: "%s"\n' "$name" "$invalid" >> "$work/invalid.yml"
  fi
  if [[ -n $valid ]]; then
    printf '%s=%s\n' "$name" "$valid" >> "$work/valid.env"
    printf '%s: "%s"\n' "$name" "$valid" >> "$work/valid.yml"
  fi
done < "$work/settings"
# The user of the container has to be able to read them.
chmod 755 "$work"
chmod 644 "$work"/*.yml
file=/opt/delaymesh/conf/application.yml
by_environment=$(output --env-file "$work/invalid.env")
by_file=$(output -v "$work/invalid.yml:$file:ro")
for name in $(grep -v '^DELAYMESH_SINK_' "$work/invalid.env" | cut -d = -f 1); do
  [[ $by_environment == 'EXIT 1 '*"$name "* ]] || fail "An invalid $name in the environment is not reported: $by_environment"
  [[ $by_file == 'EXIT 1 '*"$name "* ]] || fail "An invalid $name in the file is not reported: $by_file"
done
# The sinks check theirs one after the other.
while IFS='|' read -r name _ invalid; do
  [[ $name == DELAYMESH_SINK_* && -n $invalid ]] || continue
  text=$(output "${needed[@]}" -e "$name=$invalid")
  [[ $text == 'EXIT 1 '*"$name"* ]] || fail "An invalid $name in the environment is not reported: $text"
  printf '%s: "%s"\n' "$name" "$invalid" > "$work/one.yml"
  chmod 644 "$work/one.yml"
  text=$(output "${needed[@]}" -v "$work/one.yml:$file:ro")
  [[ $text == 'EXIT 1 '*"$name"* ]] || fail "An invalid $name in the file is not reported: $text"
done < "$work/settings"
text=$(output "${needed[@]}" -e DELAYMESH_ETCD_USERNAME=root)
[[ $text == 'EXIT 1 '*DELAYMESH_ETCD_PASSWORD* ]] || fail "An ETCD user without a password is not reported: $text"

# All valid values in the file have an effect, and the environment takes precedence over the file.
service file "${hardened[@]}" -v "$work/valid.yml:$file:ro" "$image"
within 60 is_ready file 18081 || {
  docker logs "$id-file" 2>&1 | tail -n 5
  fail 'The node does not become ready with the settings in the file'
}
[[ $(get file /admin/v1/cluster 18081) == *' 401'* ]] || fail 'DELAYMESH_ADMIN_TOKENS in the file has no effect'
[[ $(get file /api/v1/messages/1-1 18080) == *' 401'* ]] || fail 'DELAYMESH_API_TOKENS in the file has no effect'
docker rm -f "$id-file" > /dev/null
service both "${hardened[@]}" --env-file "$work/valid.env" -v "$work/invalid.yml:$file:ro" "$image"
within 60 is_ready both 18081 || {
  docker logs "$id-both" 2>&1 | tail -n 5
  fail 'The environment does not take precedence over the file'
}
