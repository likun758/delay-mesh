#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks 2, 4 to 7 and 9: the files of the repository and the scripts. Run by run.sh.

set -euo pipefail

# shellcheck source=acceptance/m0-baseline/00-engineering-baseline/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

# The repositories created below must depend neither on the user's Git settings nor on the pull
# request that is being checked.
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=acceptance GIT_AUTHOR_EMAIL=acceptance@example.com
export GIT_COMMITTER_NAME=acceptance GIT_COMMITTER_EMAIL=acceptance@example.com
unset GITHUB_HEAD_REF GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE DELAYMESH_REUSE_JARS

# --- 2: modules and packages -------------------------------------------------------------------

printf '2. Modules and packages\n'
modules='delaymesh-spi com.delaymesh.spi
delaymesh-common com.delaymesh.common
delaymesh-rpc com.delaymesh.rpc
delaymesh-storage-redis com.delaymesh.storage.redis
delaymesh-cluster com.delaymesh.cluster
delaymesh-timewheel com.delaymesh.timewheel
delaymesh-router com.delaymesh.router
delaymesh-delivery com.delaymesh.delivery
delaymesh-sink-http com.delaymesh.sink.http
delaymesh-sink-kafka com.delaymesh.sink.kafka
delaymesh-observability com.delaymesh.observability
delaymesh-api com.delaymesh.api
delaymesh-server com.delaymesh.server
delaymesh-test-support com.delaymesh.testsupport'

expect 0 'the root pom.xml lists exactly the modules of the spec' \
  diff <(cut -d' ' -f1 <<<"$modules" | sort) \
  <(yq -p xml -o yaml '.project.modules.module[]' pom.xml | sort)
while read -r module package; do
  sources=$module/src/main/java
  if [[ ! -f $sources/${package//.//}/package-info.java ]]; then
    failed "$module has no package-info.java in $package"
  elif outside=$(find "$sources" -name '*.java' ! -path "$sources/${package//.//}/*") &&
    [[ -n $outside ]]; then
    failed "$module has classes outside of $package: $outside"
  else
    passed "$module: $package"
  fi
done <<<"$modules"
expect 0 'the admin console has a directory' test -d delaymesh-admin-web

# --- 4: rules and governance files -------------------------------------------------------------

printf '4. Rules and governance files\n'
for file in LICENSE NOTICE README.md README.zh-CN.md CONTRIBUTING.md SECURITY.md GOVERNANCE.md \
  CHANGELOG.md AGENTS.md CLAUDE.md .gitignore .github/PULL_REQUEST_TEMPLATE.md \
  .github/ISSUE_TEMPLATE/{config,bug_report,feature_request,plugin_proposal}.yml \
  .github/{CODEOWNERS,dependabot.yml} .github/workflows/{ci,pr-guard}.yml; do
  if [[ ! -s $file ]]; then
    failed "$file is missing or empty"
  elif [[ $file != LICENSE ]] && grep -nE 'TODO|TBD|FIXME|XXX|\[(fullname|yyyy|name|email)[^]]*\]' "$file"; then
    failed "$file contains a placeholder"
  else
    passed "$file"
  fi
done
expect 0 'AGENTS.md has at most 200 lines' test "$(wc -l <AGENTS.md)" -le 200
expect 0 'CLAUDE.md only refers to AGENTS.md' test "$(cat CLAUDE.md)" = '@AGENTS.md'
expect 0 'README.md warns that it is not ready' grep -q 'not ready for production' README.md
expect 0 'README.zh-CN.md warns that it is not ready' grep -q '尚不能用于生产' README.zh-CN.md

for path in "${PROTECTED_PATHS[@]}"; do
  expect 0 "CODEOWNERS covers $path" grep -qE "^/${path%\*\*} +@" .github/CODEOWNERS
done

# --- 5: loop.yaml ------------------------------------------------------------------------------

printf '5. loop.yaml\n'
expect 0 'loop.yaml is valid' scripts/check-loop.sh

fixture=$WORK/loop
mkdir -p "$fixture/docs/specs/m0-baseline" "$fixture/docs/specs/m1-core" \
  "$fixture/acceptance/m0-baseline/00-base" "$fixture/acceptance/m1-core/06-timewheel" \
  "$fixture/acceptance/m1-core/07-other"
touch "$fixture/docs/specs/m0-baseline/00-base.md" "$fixture/docs/specs/m1-core/README.md" \
  "$fixture/docs/specs/m1-core/06-timewheel.md" "$fixture/docs/specs/m1-core/07-other.md" \
  "$fixture/acceptance/m0-baseline/00-base/run.sh" \
  "$fixture/acceptance/m1-core/06-timewheel/run.sh" "$fixture/acceptance/m1-core/07-other/run.sh"
cat >"$fixture/valid.yaml" <<'YAML'
version: 1
defaults:
  write_paths: [CHANGELOG.md]
milestones:
  - {id: m0-baseline, status: ready, spec: docs/specs/m0-baseline/00-base.md, acceptance: acceptance/m0-baseline/00-base/run.sh}
  - {id: m1-core, status: ready, spec: docs/specs/m1-core/README.md, acceptance: acceptance/m1-core/06-timewheel/run.sh}
  - {id: m2-later, status: draft, spec: none, acceptance: none}
iterations:
  - {id: "00", name: base, milestone: m0-baseline, status: done, execution: loop, regression: pr, depends_on: [], write_paths: [], spec: docs/specs/m0-baseline/00-base.md, acceptance: acceptance/m0-baseline/00-base/run.sh}
  - {id: "06", name: timewheel, milestone: m1-core, status: ready, execution: loop, regression: pr, depends_on: ["00"], write_paths: [delaymesh-timewheel/**], spec: docs/specs/m1-core/06-timewheel.md, acceptance: acceptance/m1-core/06-timewheel/run.sh}
  - {id: "07", name: other, milestone: m1-core, status: draft, execution: design-first, regression: daily, depends_on: ["06"], write_paths: [pom.xml], spec: docs/specs/m1-core/07-other.md, acceptance: acceptance/m1-core/07-other/run.sh}
YAML
expect 0 'accepts a valid file' scripts/check-loop.sh "$fixture/valid.yaml"

# invalid <description> <yq expression that breaks the valid file> <expected message>
invalid() {
  yq "$2" "$fixture/valid.yaml" >"$fixture/invalid.yaml"
  expect 1 "rejects $1" scripts/check-loop.sh "$fixture/invalid.yaml"
  expect_output "$3"
}
invalid 'a repeated number' '.iterations[2].id = "06"' 'iteration 06 is listed twice'
invalid 'a repeated milestone' '.milestones[2].id = "m1-core"' 'milestone m1-core is listed twice'
invalid 'an unknown milestone' '.iterations[2].milestone = "m9-none"' "unknown milestone 'm9-none'"
invalid 'an unknown dependency' '.iterations[2].depends_on = ["42"]' "unknown dependency '42'"
invalid 'a cycle' '.iterations[1].depends_on = ["07"]' 'form a cycle: 06 07'
invalid 'a dependency on itself' '.iterations[2].depends_on = ["07"]' 'form a cycle: 07'
for path in 'acceptance/**' 'docs/**' 'docs/init/01.md' 'scripts/verify.sh' 'loop.yaml' '*.md' \
  '**' '.github/workflows/*'; do
  invalid "the protected path $path" ".iterations[2].write_paths = [\"$path\"]" \
    "includes a protected path: '$path'"
done
invalid 'a protected default path' '.defaults.write_paths = ["AGENTS.md"]' \
  "defaults: write_paths includes a protected path: 'AGENTS.md'"
invalid 'an unsupported wildcard' '.iterations[2].write_paths = ["src/[ab]"]' 'unsupported path'
invalid 'a missing spec' '.iterations[1].name = "gone" |
  .iterations[1].spec = "docs/specs/m1-core/06-gone.md"' 'its spec does not exist'
invalid 'a missing acceptance' '.iterations[1].name = "gone" |
  .iterations[1].acceptance = "acceptance/m1-core/06-gone/run.sh"' 'its acceptance does not exist'
milestone_without_acceptance='.milestones[1].acceptance = "acceptance/m1-core/e2e/run.sh"'
yq "$milestone_without_acceptance" "$fixture/valid.yaml" >"$fixture/ready.yaml"
expect 0 'accepts a ready milestone without an acceptance' \
  scripts/check-loop.sh "$fixture/ready.yaml"
invalid 'a finished milestone without an acceptance' \
  "$milestone_without_acceptance | .milestones[1].status = \"done\"" \
  "milestone m1-core is 'done', but its acceptance does not exist"
invalid 'a ready milestone without a spec' '.milestones[1].spec = "docs/specs/m1-core/gone.md"' \
  "milestone m1-core is 'ready', but its spec does not exist"
invalid 'an acceptance in another place' '.iterations[1].acceptance = "delaymesh-timewheel/run.sh"' \
  'unexpected acceptance'
invalid 'a ready iteration in a draft milestone' '.milestones[1].status = "draft"' \
  'its milestone is still a draft'
invalid 'an invalid status' '.iterations[1].status = "finished"' "invalid status 'finished'"
invalid 'an invalid regression' '.iterations[1].regression = "weekly"' "invalid regression 'weekly'"
invalid 'a missing regression' 'del(.iterations[1].regression)' "invalid regression ''"

# --- 6: scope of a change ----------------------------------------------------------------------

printf '6. Scope of a change\n'
cat >"$WORK/scope.yaml" <<'YAML'
defaults:
  write_paths: [CHANGELOG.md]
iterations:
  - {id: "00", name: engineering-baseline, status: done, write_paths: []}
  - {id: "06", name: timewheel, status: ready, write_paths: [delaymesh-timewheel/**, build/*.sh, acceptance/**]}
  - {id: "08", name: ingress-routing, status: draft, write_paths: [delaymesh-router/**]}
YAML

# scope <branch> <path>...
scope() {
  local branch=$1
  shift
  printf '%s\0' "$@" | scripts/check-scope.sh "$branch" "$WORK/scope.yaml"
}
main=delaymesh-timewheel/src/main/java/com/delaymesh/timewheel
expect 0 'an iteration changes its module and the changelog' \
  scope iter/06-timewheel "$main/TimeWheel.java" CHANGELOG.md
expect 0 'an iteration changes the AGENTS.md of its module' \
  scope iter/06-timewheel delaymesh-timewheel/AGENTS.md
expect 3 'an iteration changes the root AGENTS.md' scope iter/06-timewheel AGENTS.md
expect 3 'an iteration changes another module' \
  scope iter/06-timewheel "$main/TimeWheel.java" delaymesh-router/pom.xml
expect_output '- delaymesh-router/pom.xml'
for path in acceptance/m1-core/06-timewheel/run.sh docs/init/02-requirements.md \
  docs/specs/README.md loop.yaml .github/workflows/ci.yml scripts/verify.sh scripts/lib.sh; do
  expect 3 "an iteration changes $path" scope iter/06-timewheel "$main/TimeWheel.java" "$path"
  expect_output "- $path"
done
for path in delaymesh-timewheel delaymesh-timewheel2/A.java x/delaymesh-timewheel/A.java \
  x/CHANGELOG.md CHANGELOG-md; do
  expect 3 "an iteration changes the similar path $path" scope iter/06-timewheel "$path"
done
expect 0 'one * matches a file name' scope iter/06-timewheel build/package.sh
expect 3 'one * does not match a directory' scope iter/06-timewheel build/linux/package.sh
for branch in iter/99-unknown iter/06-other iter/6-timewheel iter/timewheel; do
  expect 3 "the branch $branch does not exist in loop.yaml" scope "$branch" "$main/TimeWheel.java"
done
expect 3 'the iteration is not frozen' scope iter/08-ingress-routing delaymesh-router/A.java
expect 3 'the iteration is not frozen, and changes a protected file' \
  scope iter/08-ingress-routing acceptance/m1-core/run.sh
expect_output '- acceptance/m1-core/run.sh'
expect_output "iteration 08 is 'draft'"
expect 3 'the iteration is finished' scope iter/00-engineering-baseline CHANGELOG.md
expect 0 'another branch changes any module' scope fix/typo delaymesh-router/A.java
expect 0 'another branch changes AGENTS.md' scope fix/typo AGENTS.md
expect_output '- AGENTS.md'

marker=$WORK/executed
odd=("$main/a b.java" "$main/时间轮.java" "$main/\$(touch $marker).java" "$main/\`touch $marker\`"
  "$main/"$'line\nbreak.java')
expect 0 'unusual file names in the module' scope iter/06-timewheel "${odd[@]}"
expect 3 'unusual file names in another module' \
  scope iter/06-timewheel "${odd[@]/timewheel/router}" $'router/x\n::error::forged'
expect_output 'router/x?::error::forged'
expect 0 'unusual branch name' scope "fix/\$(touch $marker)" README.md
expect 1 'nothing in a file or branch name was executed' test -e "$marker"

many_changes() {
  local i
  for ((i = 0; i < 3001; i++)); do
    printf 'delaymesh-timewheel/%d\0' "$i"
  done | scripts/check-scope.sh "$1" "$WORK/scope.yaml"
}
expect 3 'more than 3,000 files' many_changes fix/typo
expect 2 'an unreadable loop.yaml is not a pass' scripts/check-scope.sh iter/06-timewheel "$WORK/none"

# --- 7: exit codes of verify.sh ----------------------------------------------------------------

printf '7. verify.sh\n'
# A small repository with the real scripts, and a build and acceptances that only record that they
# ran. A branch is checked against its remote main.
repository=$WORK/verify
mkdir -p "$repository/scripts" "$WORK/bin"
cp scripts/*.sh "$repository/scripts/"
cat >"$repository/mvnw" <<'SH'
#!/usr/bin/env bash
case " $* " in
  *' -pl '*) echo "test:$(sed 's/.* -pl \([^ ]*\) .*/\1/' <<<" $* ")" >>ran ;;
  *' install '*) echo install >>ran ;;
  *) echo build >>ran ;;
esac
[[ ! -f build-output ]] || cat build-output
[[ ! -f build-output ]]
SH
chmod +x "$repository/mvnw"
printf 'target/\nran\nbuild-output\nacceptance-code\n' >"$repository/.gitignore"
{
  printf 'defaults: {write_paths: [CHANGELOG.md]}\nmilestones:\n'
  for milestone in m0-first m1-second; do
    printf '  - {id: %s, status: ready, spec: spec.md, acceptance: acceptance/%s/e2e/run.sh}\n' \
      "$milestone" "$milestone"
  done
  printf 'iterations:\n'
  while read -r id name milestone status regression; do
    acceptance=acceptance/$milestone/$id-$name/run.sh
    spec=docs/specs/$milestone/$id-$name.md
    printf '  - {id: "%s", name: %s, milestone: %s, status: %s, regression: %s, execution: loop, ' \
      "$id" "$name" "$milestone" "$status" "$regression"
    printf 'depends_on: [], write_paths: [module/**], spec: %s, acceptance: %s}\n' "$spec" "$acceptance"
    mkdir -p "$repository/$(dirname "$acceptance")" "$repository/$(dirname "$spec")"
    touch "$repository/$spec"
    # Reading standard input must not make verify.sh skip the acceptances that follow.
    # shellcheck disable=SC2016 # Expanded when the acceptance runs.
    printf 'cat >/dev/null\necho %s >>ran\n[[ ! -f acceptance-code ]] || exit "$(cat acceptance-code)"\n' \
      "$id" >"$repository/$acceptance"
  done <<'ITERATIONS'
01 every-pr m0-first done pr
02 every-day m0-first done daily
03 every-release m0-first done release
04 current m1-second ready daily
ITERATIONS
} >"$repository/loop.yaml"
touch "$repository/spec.md"
printf '<project><modules><module>a</module><module>b</module><module>c</module></modules></project>\n' \
  >"$repository/pom.xml"
for milestone in m0-first m1-second; do
  mkdir -p "$repository/acceptance/$milestone/e2e"
  printf 'echo %s >>ran\n' "$milestone" >"$repository/acceptance/$milestone/e2e/run.sh"
done
git -C "$repository" init -q -b main
git -C "$repository" add -A
git -C "$repository" commit -qm 'fixture'
git -C "$repository" update-ref refs/remotes/origin/main HEAD

verify() {
  rm -f "$repository/ran"
  "$repository/scripts/verify.sh" "$@"
}

# expect_ran <name>...: exactly these ran, in this order.
expect_ran() {
  local actual=''
  if [[ -f $repository/ran ]]; then
    actual=$(tr '\n' ' ' <"$repository/ran")
  fi
  if [[ ${actual% } == "$*" ]]; then
    passed "  ran: ${*:-nothing}"
  else
    failed "  ran: $actual instead of: $*"
  fi
}

# expect_result <yq expression>: it is true for result.json.
expect_result() {
  if [[ $(yq -p json -o yaml "$1" "$repository/target/verify/result.json") == true ]]; then
    passed "  result.json: $1"
  else
    failed "  result.json: not $1"
  fi
}

expect 0 'without argument' verify
expect_ran build 01
expect_result '.exitCode == 0 and .level == "pr" and .steps[-1].name == "acceptance-01"'
expect 0 'level daily' verify --level daily
expect_ran build 01 02
expect 0 'level release' verify --level release
expect_ran build 01 02 03
expect 0 'a milestone' verify m0-first
expect_ran build 01 m0-first
expect 2 'a milestone with unfinished iterations' verify m1-second
expect 2 'an unknown iteration' verify 42
expect 2 'an unknown level' verify --level weekly

# All parts together run everything once.
expect 0 'the first part of the build' verify --part build:1/2
expect_ran install test:.,b
expect_result '.exitCode == 0 and .part == "build:1/2" and .steps[-1].name == "build"'
expect 0 'the second part of the build' verify --part build:2/2
expect_ran install test:a,c
expect 0 'the first part of the acceptances' verify --level release --part acceptance:1/2
expect_ran 01 03
expect 0 'the second part of the acceptances' verify --level release --part acceptance:2/2
expect_ran 02
expect 0 'a part with the acceptance of a milestone' verify --part acceptance:2/2 m0-first
expect_ran m0-first
expect 0 'a part without the acceptance of a milestone' verify --part acceptance:1/2 m0-first
expect_ran 01
for part in build build:0/2 build:3/2 build:1 other:1/2 ''; do
  expect 2 "the part '$part' does not exist" verify --part "$part"
  expect_ran
done
expect 2 'more parts than modules' verify --part build:5/5

echo 'BUILD FAILURE' >"$repository/build-output"
expect 1 'the build fails' verify
expect_ran build
expect_result '.exitCode == 1 and .steps[-1].name == "build" and .steps[-1].exitCode == 1'
expect 1 'a part of the build fails' verify --part build:1/2
expect_ran install
echo 'Could not transfer artifact a:b:1 from/to central' >"$repository/build-output"
expect 2 'a download fails' verify
rm "$repository/build-output"
mkdir "$repository/delaymesh-server"
expect 1 'the build does not run the architecture tests' verify
rm -r "$repository/delaymesh-server"
for code in 1 2 7; do
  echo "$code" >"$repository/acceptance-code"
  expect $((code == 2 ? 2 : 1)) "an acceptance exits with $code" verify
done
rm "$repository/acceptance-code"

printf '#!/bin/sh\nexit 127\n' >"$WORK/bin/yq"
chmod +x "$WORK/bin/yq"
expect 2 'yq is missing' env "PATH=$WORK/bin:$PATH" "$repository/scripts/verify.sh"
expect_result '.exitCode == 2 and (.steps | length) == 0'
rm "$WORK/bin/yq"
printf '#!/bin/sh\necho '\''openjdk version "17.0.1"'\'' >&2\n' >"$WORK/bin/java"
chmod +x "$WORK/bin/java"
expect 2 'the wrong JDK is used' env "JAVA_HOME=$WORK" "$repository/scripts/verify.sh"
rm "$WORK/bin/java"
printf '#!/bin/sh\nexit 1\n' >"$WORK/bin/docker"
chmod +x "$WORK/bin/docker"
expect 0 'Docker is not running, but no test needs it' \
  env "PATH=$WORK/bin:$PATH" "$repository/scripts/verify.sh"
mkdir -p "$repository/delaymesh-x/src/test/java"
touch "$repository/delaymesh-x/src/test/java/StorageIT.java"
expect 2 'Docker is not running, and an integration test needs it' \
  env "PATH=$WORK/bin:$PATH" "$repository/scripts/verify.sh"
rm -r "$repository/delaymesh-x"

# Only documents: acceptance 00 checks them. An iteration with this number has to exist here.
sed 's/"01", name: every-pr/"00", name: every-pr/; s/01-every-pr/00-every-pr/g' "$repository/loop.yaml" \
  >"$WORK/documents.yaml"
git -C "$repository" mv acceptance/m0-first/01-every-pr acceptance/m0-first/00-every-pr
git -C "$repository" mv docs/specs/m0-first/01-every-pr.md docs/specs/m0-first/00-every-pr.md
cp "$WORK/documents.yaml" "$repository/loop.yaml"
echo code >"$repository/code"
git -C "$repository" add code
git -C "$repository" commit -qam 'fixture for documents'
git -C "$repository" tag documents
expect 0 'nothing has changed' verify --since documents
expect_ran build 01
mkdir -p "$repository/docs/guide"
echo new >"$repository/docs/guide/new.md"
echo new >"$repository/README.md"
git -C "$repository" add docs/guide/new.md
expect 0 'only documents have changed' verify --since documents --level release
expect_ran 01
expect_result '.documentsOnly and .exitCode == 0'
git -C "$repository" add -A
git -C "$repository" commit -qm 'documents'
expect 0 'only documents have changed: the build' verify --since documents --part build:1/2
expect_ran
expect 0 'only documents have changed: the first acceptances' \
  verify --since documents --level release --part acceptance:1/2
expect_ran 01
expect 0 'only documents have changed: the other acceptances' \
  verify --since documents --level release --part acceptance:2/2
expect_ran
expect 0 'a milestone is always verified completely' verify --since documents m0-first
expect_ran build 01 m0-first
expect 2 'an unknown commit' verify --since unknown
expect_ran
for file in module/A.java module/README.md docs.sh loop.yaml AGENTS.md; do
  mkdir -p "$repository/module"
  echo '# new' >>"$repository/$file"
  expect 0 "documents and $file have changed" verify --since documents
  expect_ran build 01
  git -C "$repository" reset -q --hard
  git -C "$repository" clean -qfd
done
git -C "$repository" mv code docs/guide/code
expect 0 'a file moved to the documents' verify --since documents
expect_ran build 01
git -C "$repository" reset -q --hard
git -C "$repository" update-index --add --cacheinfo "160000,$(git -C "$repository" rev-parse HEAD),sub"
git -C "$repository" commit -qm 'a submodule that is not checked out'
expect 0 'a submodule was added' verify --since documents
expect_ran build 01
git -C "$repository" reset -q --hard origin/main

expect 2 'an iteration is verified on main' verify 04
git -C "$repository" switch -qc iter/04-current
mkdir "$repository/module"
echo new >"$repository/module/Untracked.java"
expect 0 'an iteration within its scope' verify 04
expect_ran build 01 04
expect_result '.target == "04" and .uncommittedChanges and .steps[0].name == "scope"'
echo new >"$repository/untracked"
expect 3 'an untracked file out of scope' verify 04
expect_ran
rm "$repository/untracked"
echo changed >>"$repository/spec.md"
expect 3 'an uncommitted change out of scope' verify 04
git -C "$repository" add spec.md
git -C "$repository" show HEAD:spec.md >"$repository/spec.md"
expect 3 'a staged change out of scope that was undone in the file' verify 04
git -C "$repository" commit -qm 'out of scope'
expect 3 'a committed change out of scope' verify 04
git -C "$repository" reset -q --hard origin/main
git -C "$repository" mv spec.md module/spec.md
expect 3 'a file moved into the scope' verify 04
expect_output '- spec.md'
git -C "$repository" reset -q --hard origin/main
git -C "$repository" rm -q spec.md
expect 3 'a deleted file out of scope' verify 04
git -C "$repository" reset -q --hard origin/main
yq -i '.iterations[3].write_paths += ["spec.md"]' "$repository/loop.yaml"
expect 3 'an iteration that extends its own scope' verify 04
expect_output '- loop.yaml'
# main has moved on since the branch was created. What counts is the loop.yaml of main.
git -C "$repository" reset -q --hard origin/main
git -C "$repository" switch -q main
yq -i '.iterations[3].status = "done"' "$repository/loop.yaml"
git -C "$repository" commit -qam 'finish iteration 04'
git -C "$repository" update-ref refs/remotes/origin/main HEAD
git -C "$repository" switch -q iter/04-current
expect 3 'an iteration that is finished on main' verify 04
expect_output "iteration 04 is 'done'"

# --- 9: workflows ------------------------------------------------------------------------------

printf '9. Workflows\n'
guard=.github/workflows/pr-guard.yml
ci=.github/workflows/ci.yml
release=.github/workflows/release.yml

# workflow <description> <file> <yq expression that is true>
workflow() {
  expect 0 "$2 $1" test "$(yq "$3" "$2")" = true
}
# shellcheck disable=SC2016 # These are expressions of GitHub, not of the shell.
for file in .github/workflows/*.yml; do
  # Only the job that publishes a release can write. What it may do is checked below.
  jobs='.jobs[]'
  [[ $file != "$release" ]] || jobs='.jobs | del(.publish) | .[]'
  workflow 'gives read-only permissions' "$file" \
    '[.permissions, ('"$jobs"' | .permissions | select(. != null))] |
      all_c(tag == "!!map" and (to_entries | all_c(.value == "read" or .value == "none")))'
  workflow 'pins every action to a commit' "$file" \
    '[.jobs[] | (.uses, .steps[].uses) | select(. != null) |
      select(test("^[A-Za-z0-9_./-]+@[0-9a-f]{40}$") | not)] | length == 0'
  workflow 'puts no expression into a command' "$file" \
    '[.jobs[].steps[] | (.run, .with.script) | select(. != null and test("\$\{\{"))] | length == 0'
  workflow 'limits the time of every job' "$file" '[.jobs[]] | all_c(has("timeout-minutes"))'
  workflow 'never ignores a failure' "$file" \
    '[.jobs[], .jobs[].steps[]] | all_c(has("continue-on-error") | not)'
  workflow 'leaves no token in the checkout' "$file" \
    '[.jobs[].steps[] | select((.uses // "") | test("^actions/checkout@"))] |
      all_c(.with.persist-credentials == false)'
  expect 1 "$file uses no secrets" grep -nE '\$\{\{[^}]*secrets|secrets: *inherit' "$file"
  if [[ $file != "$guard" ]]; then
    expect 1 "$file does not use pull_request_target" grep -nE '^[^#]*(pull_request_target|workflow_run)' "$file"
  fi
done
workflow 'runs only for pull_request_target' "$guard" '.on | keys | join(",") == "pull_request_target"'
workflow 'checks again when the title is edited' "$guard" \
  '.on.pull_request_target.types | contains(["opened", "reopened", "synchronize", "edited"])'
workflow 'has the jobs scope and metadata' "$guard" '.jobs | keys | join(",") == "scope,metadata"'
# shellcheck disable=SC2016
workflow 'checks out only the default branch' "$guard" \
  '[.jobs[].steps[] | select(has("uses"))] | all_c(
    (.uses | test("^actions/checkout@")) and
    .with.ref == "${{ github.event.repository.default_branch }}" and (.with | has("repository") | not))'
workflow 'runs only pr-guard.sh' "$guard" \
  '[.jobs[].steps[] | select(has("run")) | .run] | join(",") ==
    "./scripts/pr-guard.sh scope,./scripts/pr-guard.sh metadata"'
workflow 'runs for pull requests and main' "$ci" '.on | keys | join(",") == "pull_request,push"'
workflow 'has the jobs check, build and acceptance' "$ci" \
  '.jobs | keys | join(",") == "check,build-part,build,acceptance-part,acceptance"'
# build and acceptance are required for merging. Without always(), a failed part would skip them,
# and GitHub accepts a skipped job.
# Another shell, or anything around the command, could hide its exit code.
workflow 'uses the default shell' "$ci" '[.. | select(tag == "!!map") | keys | .[] |
  select(. == "shell" or . == "defaults")] | length == 0'
for job in build acceptance; do
  # shellcheck disable=SC2016
  expected='./scripts/verify.sh --part "$PART" ${SINCE:+--since "$SINCE"}'
  if [[ $job == acceptance ]]; then
    # shellcheck disable=SC2016
    expected='if [[ $GITHUB_HEAD_REF =~ ^iter/([0-9][0-9])- ]]; then
  ./scripts/verify.sh --part "$PART" "${BASH_REMATCH[1]}"
else
  ./scripts/verify.sh --part "$PART" ${SINCE:+--since "$SINCE"}
fi'
  fi
  actual=$(JOB=$job-part yq '.jobs[strenv(JOB)].steps[] | select((.run // "") | contains("verify.sh")) | .run' "$ci")
  expect 0 "$ci runs only verify.sh in every part of $job" test "$actual" = "$expected"
  workflow "runs every part of $job" "$ci" \
    '.jobs.'"$job"'-part | [
      ((.strategy | keys | join(",")) == "fail-fast,matrix"), (.strategy.fail-fast == false),
      ((.strategy.matrix | keys | join(",")) == "part"), ((.strategy.matrix.part | length) > 1),
      (.strategy.matrix.part | to_entries | all_c(.value == .key + 1)),
      (has("if") | not), ([.steps[] | select(has("run") and has("if"))] | length == 0)] | all'
  # shellcheck disable=SC2016
  workflow "passes the number of parts of $job to verify.sh" "$ci" \
    '[.jobs.'"$job"'-part.steps[] | select((.run // "") | contains("verify.sh"))] | [
      (length == 1), (.[0].env | length == 2),
      (.[0].env.PART == "'"$job"':${{ matrix.part }}/${{ strategy.job-total }}"),
      (.[0].env.SINCE ==
        "${{ github.event_name == '"'pull_request' && 'origin/main' || ''"' }}")] | all'
  # shellcheck disable=SC2016
  workflow "fails $job unless every part has passed" "$ci" \
    '.jobs.'"$job"' | [
      (.needs == "'"$job"'-part"), (.if == "always()"), (.steps | length == 1),
      ((.steps[0] | keys | join(",")) == "name,env,run"),
      (.steps[0].env.RESULT == "${{ needs.'"$job"'-part.result }}"),
      (.steps[0].run == "[[ $RESULT == success ]]")] | all'
done
workflow 'runs only for version tags' "$release" \
  '(.on | keys | join(",") == "push") and (.on.push | keys | join(",") == "tags") and
    (.on.push.tags | join(",") == "v*")'
workflow 'can write only the release and the image' "$release" \
  '.jobs.publish.permissions | to_entries | map(.key + "=" + .value) | sort | join(",") ==
    "contents=write,packages=write"'
workflow 'uses only one action where it can write' "$release" \
  '[.jobs.publish.steps[] | select(has("uses")) | .uses | sub("@.*"; "")] | join(",") ==
    "actions/download-artifact"'
workflow 'has no other shell or container where it can write' "$release" \
  '([.jobs.publish | keys | .[] |
      select(test("^(needs|runs-on|timeout-minutes|permissions|env|steps)$") | not)] | length == 0) and
    ([.jobs.publish.steps[] | keys | .[] | select(test("^(name|uses|with|run)$") | not)] | length == 0) and
    (.defaults.run | keys | join(",") == "shell") and (.defaults.run.shell == "bash")'
# A list of known commands that get the repository, or start a file or an image. It finds mistakes,
# not every way around it, so changes of this workflow have to be reviewed.
workflow 'has no command that runs something from the repository where it can write' "$release" \
  '[.jobs.publish.steps[] | select(has("run")) | .run |
    select(test("(^|[^a-z-])(git|gh repo|gh release download|docker (container )?run|docker (start|compose)|bash|sh|source|eval|curl|wget|python3?|node) |\./|archive|tarball|zipball"))] |
    length == 0'

# A gh that answers from files instead of calling GitHub.
mkdir -p "$WORK/github"
cat >"$WORK/bin/gh" <<'SH'
#!/usr/bin/env bash
for argument in "$@"; do
  case $argument in
    repos/o/r/pulls/7) name=pull ;;
    repos/o/r/pulls/7/files\?*) name=files ;;
    repos/o/r/pulls/7/commits\?*) name=commits ;;
  esac
done
cat "$(dirname "$0")/../github/${name:?}.json"
SH
chmod +x "$WORK/bin/gh"
# The real script with a loop.yaml in which iteration 06 is ready.
mkdir -p "$WORK/guard/scripts"
cp scripts/*.sh "$WORK/guard/scripts/"
cp "$WORK/scope.yaml" "$WORK/guard/loop.yaml"

# guard <check> <variable=value>...
guard() {
  local check=$1
  shift
  env "PATH=$WORK/bin:$PATH" GITHUB_REPOSITORY=o/r PR_NUMBER=7 PR_HEAD_SHA=abc \
    PR_BRANCH=iter/06-timewheel PR_TITLE='feat(timewheel): add wheel' PR_AUTHOR_TYPE=User "$@" \
    "$WORK/guard/scripts/pr-guard.sh" "$check"
}
# github <changed files> <commits> <files as JSON pages> <commits as JSON pages>
github() {
  printf '{"head": {"sha": "abc"}, "changed_files": %s, "commits": %s}' "$1" "$2" >"$WORK/github/pull.json"
  printf '%s' "$3" >"$WORK/github/files.json"
  printf '%s' "$4" >"$WORK/github/commits.json"
}
# commit <author type> <email> <message> [<number of parents>]
commit() {
  local parents='{}'
  if [[ ${4:-1} -eq 2 ]]; then
    parents='{}, {}'
  fi
  printf '{"sha": "c0ffee", "author": {"type": "%s"}, "parents": [%s], "commit": {"author": {"email": "%s"}, "message": "%s"}}' \
    "$1" "$parents" "$2" "$3"
}
signed=$(commit User a@example.com 'x\n\nSigned-off-by: A <A@example.com>')
unsigned=$(commit User a@example.com 'x')
inside='{"filename": "delaymesh-timewheel/A.java"}'
outside='{"filename": "delaymesh-router/A.java"}'

github 2 1 "[[$inside], [{\"filename\": \"CHANGELOG.md\"}]]" "[[$signed]]"
expect 0 'scope: a change in the scope, on two pages' guard scope
github 2 1 "[[$inside], [$outside]]" "[[$signed]]"
expect 3 'scope: a file on the second page is out of scope' guard scope
github 1 1 '[[{"filename": "delaymesh-timewheel/A.java", "previous_filename": "delaymesh-router/A.java"}]]' "[[$signed]]"
expect 3 'scope: a file moved into the scope' guard scope
expect_output '- delaymesh-router/A.java'
github 1 1 '[[{"filename": "delaymesh-timewheel/x\ndelaymesh-router"}]]' "[[$signed]]"
expect 0 'scope: a line break in a file name' guard scope
github 3001 1 "[[$inside]]" "[[$signed]]"
expect 2 'scope: GitHub does not list all files' guard scope
github 1 1 "[[$inside]]" "[[$signed]]"
expect 2 'scope: the pull request has changed' guard scope PR_HEAD_SHA=def
github 1 1 'error' "[[$signed]]"
expect 2 'scope: GitHub answers with an error' guard scope

github 1 1 "[[$inside]]" "[[$signed]]"
for title in 'feat: add x' 'fix(router)!: reject y' 'build(deps): bump z from 1 to 2'; do
  expect 0 "metadata: the title '$title'" guard metadata "PR_TITLE=$title"
done
for title in 'Add x' 'feat add x' 'feature: add x' 'feat(Router): x' 'feat: ' "\$(touch $marker)"; do
  expect 1 "metadata: the title '$title'" guard metadata "PR_TITLE=$title"
done
expect 1 'metadata: nothing in the title was executed' test -e "$marker"
github 1 2 "[[$inside]]" "[[$signed], [$unsigned]]"
expect 1 'metadata: a commit is not signed off' guard metadata
expect_output 'c0ffee'
other=$(commit User b@example.com 'y\n\nSigned-off-by: B <b@example.com>')
github 1 3 "[[$inside]]" "[[$signed, $other], [$signed]]"
expect 0 'metadata: several commits of two authors, all signed off' guard metadata
github 1 3 "[[$inside]]" "[[$signed, ${unsigned/c0ffee/badc0de}, $other]]"
expect 1 'metadata: only the second of three commits is not signed off' guard metadata
expect_output 'badc0de'
expect 1 'metadata: the signed commits are not reported' grep -q c0ffee "$OUTPUT"
github 1 1 "[[$inside]]" "[[$(commit User a@example.com 'x\n\nSigned-off-by: B <b@example.com>')]]"
expect 1 'metadata: somebody else signed off' guard metadata
github 1 2 "[[$inside]]" "[[$signed, $(commit User a@example.com 'Merge main' 2)]]"
expect 0 'metadata: a merge commit needs no sign-off' guard metadata
github 1 1 "[[$inside]]" "[[$(commit Bot bot@example.com 'x')]]"
expect 0 'metadata: a bot needs no sign-off' guard metadata PR_AUTHOR_TYPE=Bot
expect 1 'metadata: a person uses the name of a bot' guard metadata
github 1 2 "[[$inside]]" "[[$(commit Bot bot@example.com 'x'), $unsigned]]"
expect 1 'metadata: a person adds a commit to the pull request of a bot' guard metadata PR_AUTHOR_TYPE=Bot
github 1 251 "[[$inside]]" "[[$signed]]"
expect 2 'metadata: GitHub does not list all commits' guard metadata

finish
