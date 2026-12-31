#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Builds the packages of the server and of the admin console, their SBOMs and the checksums in
# target/dist, and unpacks the console in target/dist/admin-web. Runs no tests. Needs JDK 21 and
# Node.js 22.12, and deletes the results of earlier builds.

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
# shellcheck source=build/package/common.sh
source build/package/common.sh

readonly DIST=target/dist
# Without the checksums, nobody can take an incomplete build for a complete one.
rm -rf "$DIST"

require git node npm tar gzip
[[ $# -eq 0 ]] || fail 'build/package.sh has no arguments. The version is the one of pom.xml.'
version=$(project_version)
commit=$(git rev-parse HEAD) || fail 'The packages can only be built in a clone of the Git repository'
changes=$(git status --porcelain)
if [[ -n $changes ]]; then
  [[ $version == *-SNAPSHOT ]] ||
    fail "Version $version has to be built from a commit, but there are changes:"$'\n'"$changes"
  commit+=' with uncommitted changes'
fi
# The same for all files, so that two builds of a commit are identical.
timestamp=$(TZ=UTC git log -1 --date=format-local:%Y%m%d%H%M.%S --format=%cd)

work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-package.XXXXXX")
trap 'rm -rf "$work"' EXIT

checksums() {
  if command -v sha256sum > /dev/null; then
    sha256sum "$@"
  else
    shasum -a 256 "$@"
  fi
}

# pack <name>: puts the directory with this name into an archive that only depends on its content.
pack() {
  local owner=(--owner=0 --group=0 --numeric-owner)
  if [[ $(tar --version) == bsdtar* ]]; then
    owner=(--uid 0 --gid 0 --uname '' --gname '' --no-mac-metadata --no-xattrs)
  fi
  find "$work/$1" -type d -exec chmod 755 {} +
  find "$work/$1" -type f -exec chmod 644 {} +
  if [[ -e $work/$1/bin/delaymesh ]]; then
    chmod 755 "$work/$1/bin/delaymesh"
  fi
  find "$work/$1" -exec env TZ=UTC touch -t "$timestamp" {} +
  (cd "$work" && find "$1" | LC_ALL=C sort |
    tar "${owner[@]}" --format ustar --no-recursion -cf - -T -) | gzip -n -9 > "$work/$1.tgz"
}

printf '==> the server\n'
# Classes of an earlier build could become part of the JARs, therefore clean.
./mvnw -B -ntp -Ppackage -pl delaymesh-server -am clean package \
  -Dmaven.test.skip=true -Djacoco.skip=true
server=delaymesh-server-$version
mkdir -p "$work/$server"/{bin,conf,lib,plugins}
cp build/package/delaymesh "$work/$server/bin/"
cp build/package/application.yml "$work/$server/conf/"
cp delaymesh-server/target/lib/*.jar "delaymesh-server/target/$server.jar" "$work/$server/lib/"
cp LICENSE NOTICE "$work/$server/"
printf 'version: %s\ncommit: %s\n' "$version" "$commit" > "$work/$server/VERSION"
node build/package/libraries.mjs server "$work/$server/lib" delaymesh-server/target/sbom.json \
  "$work/$server.cdx.json" "$work/$server/THIRD-PARTY.txt"
pack "$server"

printf '==> the admin console\n'
(cd delaymesh-admin-web && npm ci --no-audit --no-fund && npm run build)
web=delaymesh-admin-web-$version
mkdir -p "$work/$web"/{assets,nginx}
built=delaymesh-admin-web/dist
cp "$built"/assets/* "$work/$web/assets/"
cp "$built"/{index.html,config.js,licenses.txt} "$work/$web/"
cp delaymesh-admin-web/nginx/default.conf "$work/$web/nginx/"
cp LICENSE NOTICE "$work/$web/"
node build/package/libraries.mjs web "$built/licenses.txt" "$version" \
  "$work/$web.cdx.json" "$work/$web/THIRD-PARTY.txt"
pack "$web"

mkdir -p "$DIST/admin-web"
# Nginx reads it as another user, whatever the umask is.
chmod 755 "$DIST/admin-web"
tar -xpzf "$work/$web.tgz" -C "$DIST/admin-web" --strip-components 1
files=("$web.cdx.json" "$web.tgz" "$server.cdx.json" "$server.tgz")
(cd "$work" && checksums "${files[@]}" > SHA256SUMS)
for file in "${files[@]}" SHA256SUMS; do
  cp "$work/$file" "$DIST/"
done
printf 'The packages are in %s\n' "$DIST"
