#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m4-release/17-acceptance.md, section 7.
#
# DELAYMESH_DIST can name a directory with packages that have been published. Without it, they are
# built from a copy of the repository. The image is always built from the packages.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

require_yq
docker info > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required and must be running'
docker compose version > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker Compose is required'
for tool in node npm curl jq perl; do
  command -v "$tool" > /dev/null || die "$EXIT_ENVIRONMENT" "$tool is required"
done
[[ -x ${JAVA_HOME:-}/bin/java ]] || die "$EXIT_ENVIRONMENT" 'JAVA_HOME must name a JDK 21'

node -e 'const [a, b] = process.versions.node.split("."); process.exit(a > 22 || (a == 22 && b >= 12) ? 0 : 1)' ||
  die "$EXIT_ENVIRONMENT" "Node.js 22.12 or newer is required, but this is $(node --version)"
read -r cpus memory <<< "$(docker info --format '{{.NCPU}} {{.MemTotal}}')"
# Docker Desktop reports less than what is set.
((cpus >= 4 && memory >= 5 * 1024 * 1024 * 1024)) ||
  die "$EXIT_ENVIRONMENT" "Docker needs 4 processors and 6 GiB of memory, but has $cpus and $((memory / 1024 / 1024)) MiB"

work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-release.XXXXXX")
trap 'rm -rf "$work"' EXIT
yq -o json "$root/openapi/delaymesh-v1.yaml" > "$work/openapi.json"
printf '==> documents\n'
node "$directory/docs.mjs" check "$root" "$work/openapi.json" || die "$EXIT_FAILED" 'The documents are not as specified'
# Iteration 17 may also change what iteration 16 has written.
node "$directory/../16-packaging/docs.mjs" check "$root" || die "$EXIT_FAILED" 'docs/deploy is not as iteration 16 specifies'
node "$directory/docs.mjs" files "$root" "$work/guide" || die "$EXIT_FAILED" 'The guide does not contain the receiver and the plugin'

for image in redis:8.12.2 quay.io/coreos/etcd:v3.7.5 nginx:1.29.4-alpine apache/kafka:4.4.0 \
  otel/opentelemetry-collector:0.143.0; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit "$EXIT_ENVIRONMENT"
done

copy=$work/repository
mkdir "$copy"
# What would be committed now, as a repository of its own, because the build asks Git for its commit.
(cd "$root" && git ls-files -z --cached --others --exclude-standard |
  while IFS= read -r -d '' file; do [[ ! -e $file ]] || printf '%s\0' "$file"; done |
  tar -cf - --null -T -) | tar -xf - -C "$copy"
git -C "$copy" init -q
git -C "$copy" add -A
git -C "$copy" -c user.name=acceptance -c user.email=acceptance@example.invalid -c commit.gpgsign=false commit -q -m acceptance
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' "$copy/pom.xml" | head -n 1)
dist=$copy/target/dist
if [[ -n ${DELAYMESH_DIST:-} ]]; then
  mkdir -p "$dist"
  cp "$DELAYMESH_DIST"/*.tgz "$DELAYMESH_DIST"/*.cdx.json "$DELAYMESH_DIST/SHA256SUMS" "$dist/"
  (cd "$dist" && shasum -a 256 -c SHA256SUMS) || die "$EXIT_FAILED" "The checksums in $DELAYMESH_DIST are wrong"
  mkdir -p "$dist/admin-web"
  tar -xpzf "$dist/delaymesh-admin-web-$version.tgz" -C "$dist/admin-web" --strip-components 1
else
  printf '==> packages\n'
  (cd "$copy" && ./build/package.sh) > "$work/build.log" 2>&1 < /dev/null || {
    tail -n 60 "$work/build.log"
    die "$EXIT_FAILED" 'build/package.sh has failed'
  }
fi
# An image of the same name that exists already is put back at the end.
old=$(docker image inspect "delaymesh-server:$version" --format '{{.Id}}' 2> /dev/null || true)
export DELAYMESH_IMAGE=delaymesh-server:acceptance-17-$$
# shellcheck disable=SC2329 # used by the trap
clean() {
  if [[ $old != "$(docker image inspect "delaymesh-server:$version" --format '{{.Id}}' 2> /dev/null)" ]]; then
    docker rmi "delaymesh-server:$version" > /dev/null 2>&1 || true
    [[ -z $old ]] || docker tag "$old" "delaymesh-server:$version" || true
  fi
  docker rmi "$DELAYMESH_IMAGE" > /dev/null 2>&1 || true
  rm -rf "$work"
}
trap clean EXIT
(cd "$copy" && ./build/image.sh) > "$work/image.log" 2>&1 < /dev/null || {
  tail -n 40 "$work/image.log"
  die "$EXIT_FAILED" 'build/image.sh has failed'
}
docker tag "delaymesh-server:$version" "$DELAYMESH_IMAGE"
mkdir "$work/home"
tar -xzf "$dist/delaymesh-server-$version.tgz" -C "$work/home" --strip-components 1

# The packages may have been built in the copy, which has another commit.
source=$(git -C "$root" rev-parse HEAD)
[[ -z $(git -C "$root" status --porcelain) ]] || source="$source, with changes that are not committed"
[[ -z ${DELAYMESH_DIST:-} ]] || source="$source, with packages that were built before"
report=$root/target/verify/acceptance-1.0.md
mkdir -p "$(dirname "$report")"
results=$root/target/acceptance/acceptance-17-acceptance/surefire-reports
rm -rf "$results"
status=0
DELAYMESH_ACCEPTANCE_HOME=$work/home DELAYMESH_ACCEPTANCE_GUIDE=$work/guide \
  "$directory/../../run-java.sh" "$directory" || status=$?
((status == 0)) || {
  # The logs of all nodes, because a failure by chance cannot be explained without them.
  (cd "$(dirname "$results")" && tar -czf "$(dirname "$report")/acceptance-17-nodes.tgz" node*) ||
    printf 'The logs of the nodes cannot be kept\n'
}
documents=passed
if ((status == 0)); then
  "$directory/documents.sh" "$copy" || {
    status=$?
    documents=failed
  }
else
  documents='not run'
fi
# Also after a failure: a report must not only exist when everything is well. Earlier ones stay.
[[ ! -e $report ]] || mv "$report" "${report%.md}-$(date -u +%Y%m%dT%H%M%SZ)-before.md"
node "$directory/report.mjs" "$results" "$work/home/VERSION" "$documents" "$source" > "$report"
printf 'The report is in %s\n' "$report"
((status != 0)) || grep -q "^\*\*Everything has passed" "$report" || die "$EXIT_FAILED" "The report is not complete"

exit "$status"
