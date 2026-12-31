#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m4-release/README.md, section 2. It takes the files of a release and
# builds nothing:
#
#   DELAYMESH_DIST     the directory with the packages, their SBOMs and SHA256SUMS
#   DELAYMESH_IMAGE    the image of the same version
#   DELAYMESH_RESULTS  the directory with performance.json and trials.json

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

for name in DELAYMESH_DIST DELAYMESH_IMAGE DELAYMESH_RESULTS; do
  [[ -n ${!name:-} ]] || die "$EXIT_ENVIRONMENT" "$name is required, see the beginning of $0"
done
DELAYMESH_DIST=$(cd "$DELAYMESH_DIST" && pwd) || exit "$EXIT_ENVIRONMENT"
export DELAYMESH_DIST
docker info > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required and must be running'
for tool in node npm kind kubectl curl jq perl; do
  command -v "$tool" > /dev/null || die "$EXIT_ENVIRONMENT" "$tool is required"
done
docker image inspect "$DELAYMESH_IMAGE" > /dev/null 2>&1 || docker pull -q "$DELAYMESH_IMAGE" ||
  die "$EXIT_ENVIRONMENT" "The image $DELAYMESH_IMAGE does not exist"
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' "$root/pom.xml" | head -n 1)

work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-artifacts.XXXXXX")
# An image of the same name that exists already is put back at the end.
name=delaymesh-server:$version
id_of() { docker image inspect "$1" --format '{{.Id}}' 2> /dev/null || true; }
old=$(id_of "$name")
# shellcheck disable=SC2329 # used by the trap
clean() {
  if [[ $old != "$(id_of "$name")" ]]; then
    docker rmi "$name" > /dev/null 2>&1 || true
    [[ -z $old ]] || docker tag "$old" "$name" || true
  fi
  rm -rf "$work"
}
trap clean EXIT
docker tag "$DELAYMESH_IMAGE" "$name"

printf '==> artifacts\n'
copy=$work/repository
dist=$copy/target/dist
mkdir -p "$dist"
git -C "$root" archive HEAD | tar -xf - -C "$copy"
cp "$DELAYMESH_DIST"/*.tgz "$DELAYMESH_DIST"/*.cdx.json "$DELAYMESH_DIST/SHA256SUMS" "$dist/"
(cd "$dist" && shasum -a 256 -c SHA256SUMS) || die "$EXIT_FAILED" 'The checksums are wrong'
(cd "$copy" && ./build/verify-dist.sh) || die "$EXIT_FAILED" 'build/verify-dist.sh refuses the packages'
mkdir "$dist/admin-web" "$work/server"
tar -xpzf "$dist/delaymesh-admin-web-$version.tgz" -C "$dist/admin-web" --strip-components 1
tar -xzf "$dist/delaymesh-server-$version.tgz" -C "$work/server" --strip-components 1
commit=$(sed -n 's/^commit: //p' "$work/server/VERSION")
git -C "$root" cat-file -e "$commit^{commit}" 2> /dev/null || die "$EXIT_FAILED" "The packages were built from $commit, which is not in this repository"
# What is in the image has to be the same program.
container=$(docker create "$DELAYMESH_IMAGE")
docker cp "$container:/opt/delaymesh" "$work/image" > /dev/null
docker rm "$container" > /dev/null
diff -r "$work/server/lib" "$work/image/lib" && cmp "$work/server/VERSION" "$work/image/VERSION" ||
  die "$EXIT_FAILED" 'The image contains another program than the package'

printf '==> E6 and E7: results\n'
node "$directory/results.mjs" "$DELAYMESH_RESULTS" "$version" "$commit" || die "$EXIT_FAILED" 'The results are not sufficient'

printf '==> E1 and E3: host and Docker Compose\n'
"$directory/../16-packaging/compose.sh" "$copy"
printf '==> E2 and E4: Kubernetes\n'
"$directory/../16-packaging/kubernetes.sh" "$copy"
printf '==> E5: the scenarios of iteration 17\n'
"$directory/../17-acceptance/run.sh"
printf 'M4 has passed with version %s, commit %s\n' "$version" "$commit"
