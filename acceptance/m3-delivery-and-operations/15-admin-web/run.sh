#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m3-delivery-and-operations/15-admin-web.md, section 7. It builds the
# console from scratch and operates it in Chrome. The nodes use Redis and ETCD in Docker.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

docker info > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required and must be running'
command -v npm > /dev/null || die "$EXIT_ENVIRONMENT" 'Node.js 22.12 or newer is required'
node -e 'const [a, b] = process.versions.node.split("."); process.exit(a > 22 || (a == 22 && b >= 12) ? 0 : 1)' ||
  die "$EXIT_ENVIRONMENT" "Node.js 22.12 or newer is required, but this is $(node --version)"
if [[ ! -d '/Applications/Google Chrome.app' ]] && ! command -v google-chrome > /dev/null; then
  die "$EXIT_ENVIRONMENT" 'Google Chrome is required'
fi
for image in redis:8.12.2 quay.io/coreos/etcd:v3.7.5; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit "$EXIT_ENVIRONMENT"
done

cd "$root/delaymesh-admin-web"

# run <command>...: the output of a command that fails must be easy to find.
run() {
  printf '==> %s\n' "$*"
  "$@" || die "$EXIT_FAILED" "Failed: $*"
}

run node "$directory/check-licenses.mjs" package.json package-lock.json
rm -rf node_modules dist src/generated
run npm ci --no-audit --no-fund
for command in 'run generate' 'run check' test 'run test:e2e' 'run build'; do
  # shellcheck disable=SC2086 # two words
  run npm $command
done
[[ -z $(git status --porcelain --untracked-files=all .) || ${ALLOW_CHANGES:-} == true ]] ||
  die "$EXIT_FAILED" "The commands have changed the working tree: $(git status --porcelain .)"
if grep -rnE 'v-html|innerHTML|outerHTML|insertAdjacentHTML' src --include='*.vue' --include='*.ts' --exclude-dir=generated; then
  die "$EXIT_FAILED" 'Text of the server must not be inserted as HTML'
fi

# Without a field that the console shows, the check has to fail.
copy=$root/target/acceptance/admin-web-copy
rm -rf "$copy"
mkdir -p "$copy/openapi"
cp -R "$root/delaymesh-admin-web" "$copy/"
sed 's/business_tag/other_tag/g' "$root/openapi/delaymesh-v1.yaml" > "$copy/openapi/delaymesh-v1.yaml"
if (cd "$copy/delaymesh-admin-web" && npm run check) > "$copy/check.log" 2>&1; then
  die "$EXIT_FAILED" 'npm run check does not notice that the API has changed'
fi
grep -q 'business_tag' "$copy/check.log" || {
  cat "$copy/check.log"
  die "$EXIT_FAILED" 'npm run check has failed for another reason'
}
rm -rf "$copy"

exec "$directory/../../run-java.sh" "$directory"
