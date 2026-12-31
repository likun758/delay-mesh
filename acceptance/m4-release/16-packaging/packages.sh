#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Builds the packages three times and checks what is in them. Leaves those of the first build in the
# directory given as the argument: a complete copy of the repository.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
# shellcheck source=acceptance/m4-release/16-packaging/limited.sh
source "$directory/limited.sh"
first=$1
work=$(dirname "$first")

fail() { die "$EXIT_FAILED" "$*"; }

# What would be committed now, as a repository of its own. So the build cannot use anything that is
# ignored, and a change that is not committed yet does not matter.
mkdir -p "$first"
(cd "$root" && git ls-files -z --cached --others --exclude-standard |
  while IFS= read -r -d '' file; do [[ ! -e $file ]] || printf '%s\0' "$file"; done |
  tar -cf - --null -T -) | tar -xf - -C "$first"
commit() {
  git -C "$1" add -A
  git -C "$1" -c user.name=acceptance -c user.email=acceptance@example.invalid \
    -c commit.gpgsign=false commit -q -m "$2"
}
git -C "$first" init -q
commit "$first" first
second=$work/another-directory-with-a-longer-name
git clone -q "$first" "$second"

# build <directory>
build() {
  printf '==> build/package.sh in %s\n' "$1"
  (cd "$1" && limited 900 ./build/package.sh) > "$work/build.log" 2>&1 || {
    tail -n 60 "$work/build.log"
    fail "build/package.sh has failed in $1"
  }
  [[ -z $(git -C "$1" status --porcelain) ]] || fail "The build has changed $(git -C "$1" status --porcelain)"
}
snapshots() { find "$HOME/.m2/repository/com/delaymesh" -type f -exec ls -ln {} + 2> /dev/null | sort || true; }
before=$(snapshots)
build "$first"
build "$second"
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' "$first/pom.xml" | head -n 1)
server=delaymesh-server-$version
web=delaymesh-admin-web-$version
dist=$first/target/dist

for file in "$server.tgz" "$server.cdx.json" "$web.tgz" "$web.cdx.json"; do
  [[ -s $dist/$file ]] || fail "target/dist/$file is missing"
  cmp "$dist/$file" "$second/target/dist/$file" || fail "Two builds of one commit differ in $file"
done
[[ $(awk '{print $2}' "$dist/SHA256SUMS" | sed 's/^\*//' | sort | tr '\n' ' ') == \
  "$web.cdx.json $web.tgz $server.cdx.json $server.tgz " ]] || fail "SHA256SUMS lists other files: $(cat "$dist/SHA256SUMS")"
(cd "$dist" && shasum -a 256 -c SHA256SUMS > /dev/null) || fail 'SHA256SUMS is wrong'
[[ -s $dist/admin-web/index.html ]] || fail 'target/dist/admin-web is missing'

# A short name could also be a word.
computer=$(hostname)
((${#computer} >= 8)) || computer=$first
mkdir "$work/unpacked"
tar -xzf "$dist/$server.tgz" -C "$work/unpacked"
tar -xzf "$dist/$web.tgz" -C "$work/unpacked"
node "$directory/check-packages.mjs" "$first" "$work/unpacked" "$version" "$first" "$second" "$HOME" "$computer" ||
  fail 'The packages are not as specified'

# A release has to be what its commit says.
release=9.8.7
git -C "$second" ls-files -z '*pom.xml' | (cd "$second" && xargs -0 sed -i.bak "s/${version//./\\.}/$release/g")
find "$second" -name 'pom.xml.bak' -not -path '*/node_modules/*' -delete
if (cd "$second" && limited 900 ./build/package.sh) > "$work/dirty.log" 2>&1; then
  fail 'A release is built although there are uncommitted changes'
fi
(cd "$second" && [[ ! -e target/dist/SHA256SUMS || ! -e target/dist/delaymesh-server-$release.tgz ]]) ||
  fail 'The refused build has left packages that look complete'
commit "$second" release
build "$second"
[[ $(tar -xzOf "$second/target/dist/delaymesh-server-$release.tgz" "delaymesh-server-$release/VERSION") == \
  *"$release"*"$(git -C "$second" rev-parse HEAD)"* ]] || fail 'VERSION does not contain the version and the commit'
[[ $(snapshots) == "$before" ]] || fail 'The build, or another one at the same time, has changed com.delaymesh in the local Maven repository'
rm -rf "$second"
