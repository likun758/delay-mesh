#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks bin/delaymesh in a container that only has a JRE. The argument is the TGZ, the environment
# contains the settings that are required.

set -uo pipefail

failed=0
output=
# expect <exit code> <text> <seconds at most> <command>...
expect() {
  local code=$1 text=$2 seconds=$3 begin=$SECONDS actual
  shift 3
  # Nothing may hang, for example a node that runs in the foreground.
  output=$(timeout --kill-after 5 "$((seconds + 5))" "$@" 2>&1)
  actual=$?
  if [[ $actual != "$code" || $output != *"$text"* ]] || ((SECONDS - begin > seconds)); then
    printf 'FAILED: %s\n  exit code %s instead of %s after %s s\n  %s\n' "$*" "$actual" "$code" \
      "$((SECONDS - begin))" "${output:0:600}"
    failed=1
  fi
}
expect_that() {
  local message=$1
  shift
  "$@" || {
    printf 'FAILED: %s\n' "$message"
    failed=1
  }
}

mkdir -p '/work/with a blank'
tar -xzf "$1" -C '/work/with a blank'
home=$(echo '/work/with a blank'/*)
ln -s "$home/bin/delaymesh" /work/link
ln -s link /work/second-link
delaymesh=/work/second-link
cd / || exit 1

expect 2 'Usage' 1 $delaymesh
expect 2 'Usage' 1 $delaymesh restart
expect 3 '' 1 $delaymesh status
expect 0 '' 1 $delaymesh stop

expect 1 'DELAYMESH_REDIS_NODES' 10 env -u DELAYMESH_REDIS_NODES $delaymesh start
expect 3 '' 1 $delaymesh status

expect 0 '' 60 $delaymesh start
expect 0 '' 5 $delaymesh status
first=$(head -n 1 "$home/run/delaymesh.pid")
expect 1 '' 5 $delaymesh start
expect_that 'the first line of the PID file must be the PID' kill -0 "$first"
expect_that 'a second start must not replace the first' test "$first" = "$(head -n 1 "$home/run/delaymesh.pid")"
expect_that 'there must be one node' test "$(pgrep -fc com.delaymesh.server.DelayMeshServer)" = 1
expect_that 'the log must be in logs/delaymesh.log' test -s "$home/logs/delaymesh.log"
expect 0 '' 60 $delaymesh stop
expect_that 'stop must wait for the end' test "$(pgrep -fc com.delaymesh.server.DelayMeshServer)" = 0
expect 3 '' 1 $delaymesh status

# A process that has got the number of a node which has been killed.
expect 0 '' 60 $delaymesh start
kill -9 "$(head -n 1 "$home/run/delaymesh.pid")"
sleep 1000 &
other=$!
sed -i "1s/.*/$other/" "$home/run/delaymesh.pid"
expect 3 '' 1 $delaymesh status
expect 0 '' 1 $delaymesh stop
expect_that 'stop has ended the process of somebody else' kill -0 "$other"
expect 0 '' 60 $delaymesh start
expect 0 '' 60 $delaymesh stop

# The port is taken from the file. ETCD is not there, so the node waits.
printf 'DELAYMESH_MANAGEMENT_PORT: "9999"\n' >> "$home/conf/application.yml"
expect 1 "$home" 75 env DELAYMESH_ETCD_ENDPOINTS=http://127.0.0.1:1 $delaymesh start
expect 1 '' 6 $delaymesh status
expect 0 '' 60 $delaymesh stop
expect 0 '' 60 $delaymesh start
expect 0 '' 5 $delaymesh status
expect 0 '' 60 $delaymesh stop

# A node that does not end is not killed.
expect 0 '' 60 $delaymesh start
node=$(head -n 1 "$home/run/delaymesh.pid")
kill -STOP "$node"
expect 1 '' 70 $delaymesh stop
expect_that 'stop must not kill the node' kill -0 "$node"
kill -CONT "$node"
# Its lease in ETCD has expired, so the end can take longer than usual.
for _ in $(seq 300); do
  kill -0 "$node" 2> /dev/null || break
  sleep 0.2
done
expect 3 '' 1 $delaymesh status

expect 1 'Java 21' 5 env JAVA_HOME=/does/not/exist $delaymesh run
mkdir -p /work/old/bin
printf '#!/bin/sh\necho '"'"'openjdk version "17.0.9" 2023-10-17'"'"' >&2\n' > /work/old/bin/java
chmod +x /work/old/bin/java
expect 1 '21' 5 env JAVA_HOME=/work/old $delaymesh run

exit $failed
