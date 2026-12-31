#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m4-release/16-packaging.md, section 7. It works in a copy of the
# repository, builds everything there, and deploys it in all three ways.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
# shellcheck source=acceptance/m4-release/16-packaging/limited.sh
source "$directory/limited.sh"

require_yq
docker info > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required and must be running'
docker compose version > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker Compose is required'
read -r cpus memory <<< "$(docker info --format '{{.NCPU}} {{.MemTotal}}')"
# Docker Desktop reports less than what is set.
((cpus >= 4 && memory >= 8 * 1024 * 1024 * 1024)) ||
  die "$EXIT_ENVIRONMENT" "Docker needs 4 processors and 9 GiB of memory for the cluster, but has $cpus and $((memory / 1024 / 1024)) MiB"
for tool in node npm kind kubectl unzip curl perl; do
  command -v "$tool" > /dev/null || die "$EXIT_ENVIRONMENT" "$tool is required"
done
node -e 'const [a, b] = process.versions.node.split("."); process.exit(a > 22 || (a == 22 && b >= 12) ? 0 : 1)' ||
  die "$EXIT_ENVIRONMENT" "Node.js 22.12 or newer is required, but this is $(node --version)"
cd "$root"
for file in build/package.sh build/image.sh build/verify-dist.sh build/package/application.yml build/package/delaymesh Dockerfile \
  .dockerignore docker-compose.yml deploy/k8s/base/kustomization.yaml deploy/k8s/overlays/example/kustomization.yaml docs/deploy/README.md; do
  [[ -s $file ]] || die "$EXIT_FAILED" "$file is missing"
done
for image in redis:8.12.2 quay.io/coreos/etcd:v3.7.5 nginx:1.29.4-alpine apache/kafka:4.4.0; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit "$EXIT_ENVIRONMENT"
done

node "$directory/docs.mjs" check "$root" || die "$EXIT_FAILED" 'The documentation is not as specified'

work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-packaging.XXXXXX")
trap 'rm -rf "$work"' EXIT
copy=$work/repository
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' pom.xml | head -n 1)
# Images of the same name that exist already are put back at the end.
restore() {
  local tag old
  for tag in "$version" "$version-amd64" "$version-arm64"; do
    old=$(sed -n "s/^$tag //p" "$work/images")
    [[ -z $old || $old != "$(docker image inspect "delaymesh-server:$tag" --format '{{.Id}}' 2> /dev/null)" ]] || continue
    docker rmi "delaymesh-server:$tag" > /dev/null 2>&1 || true
    [[ -z $old ]] || docker tag "$old" "delaymesh-server:$tag" || true
  done
  rm -rf "$work"
}
for tag in "$version" "$version-amd64" "$version-arm64"; do
  printf '%s %s\n' "$tag" "$(docker image inspect "delaymesh-server:$tag" --format '{{.Id}}' 2> /dev/null || true)"
done > "$work/images"
trap restore EXIT
if command -v shellcheck > /dev/null; then
  shellcheck --severity=warning build/*.sh build/package/delaymesh || die "$EXIT_FAILED" 'ShellCheck reports problems'
fi
# macOS still has Bash 3.2.
if [[ $(uname) == Darwin ]]; then
  /bin/bash -n build/package/delaymesh || die "$EXIT_FAILED" 'bin/delaymesh does not work with Bash 3.2'
fi
"$directory/packages.sh" "$copy"
"$directory/node.sh" "$copy"
printf '==> build/verify-dist.sh\n'
(cd "$copy" && limited 300 ./build/verify-dist.sh) > "$work/verify.log" 2>&1 || {
  tail -n 40 "$work/verify.log"
  die "$EXIT_FAILED" 'build/verify-dist.sh refuses packages that are correct'
}
cp "$copy/target/dist/SHA256SUMS" "$work/SHA256SUMS"
# A checksum of another file, and a line that is not a checksum at all, which shasum only warns of.
for change in '1s/^[0-9a-f]\{64\}/0000000000000000000000000000000000000000000000000000000000000000/' '1s/^./x/'; do
  sed "$change" "$work/SHA256SUMS" > "$copy/target/dist/SHA256SUMS"
  if (cd "$copy" && limited 300 ./build/verify-dist.sh) > /dev/null 2>&1; then
    die "$EXIT_FAILED" "build/verify-dist.sh accepts wrong checksums: $change"
  fi
done
# A package with one more file, and with checksums that fit.
mkdir "$work/more"
# The files must not be refused only for their owner.
root_owns=(--owner=0 --group=0 --numeric-owner)
[[ $(tar --version) != bsdtar* ]] || root_owns=(--uid 0 --gid 0)
cp "$copy"/target/dist/*.tgz "$work/more/"
tar -xzf "$work/more/delaymesh-server-$version.tgz" -C "$work/more"
echo 'local: settings' > "$work/more/delaymesh-server-$version/conf/local.yml"
tar "${root_owns[@]}" -czf "$copy/target/dist/delaymesh-server-$version.tgz" -C "$work/more" "delaymesh-server-$version"
(cd "$copy/target/dist" && shasum -a 256 ./*.tgz ./*.cdx.json | sed 's#\./##' > SHA256SUMS)
if (cd "$copy" && limited 300 ./build/verify-dist.sh) > /dev/null 2>&1; then
  die "$EXIT_FAILED" 'build/verify-dist.sh accepts a package with a file that does not belong there'
fi
cp "$work/more/delaymesh-server-$version.tgz" "$copy/target/dist/"
cp "$work/SHA256SUMS" "$copy/target/dist/SHA256SUMS"
"$directory/compose.sh" "$copy"
"$directory/kubernetes.sh" "$copy"
