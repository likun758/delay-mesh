#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Runs all checks: the build, the tests and the acceptances of finished iterations.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
cd "$root"

readonly REPORT_DIR=target/verify

usage() {
  cat <<'USAGE'
Usage: ./scripts/verify.sh [--level pr|daily|release] [--part <part>] [<iteration> | <milestone>]

  (no argument)     before every commit
  06                an iteration: also checks the scope of the change and runs its acceptance
  m1-core           a finished milestone: also runs its end-to-end acceptance
  --level daily     includes acceptances that are too slow for every pull request (default: pr)
  --part build:1/3       only the first third of the modules, with their tests
  --part acceptance:2/5  only the second fifth of the acceptances, without the build
                    The CI runs all parts at the same time. Together they are the whole run.
  --since <commit>  if only documents have changed since then, runs no build and only the
                    acceptances that check documents. For pull requests in the CI

Exit code:
  0  everything passed
  1  the build, a test or an acceptance failed
  2  the environment is not usable, for example yq, JDK 21 or Docker is missing
  3  the change touches files outside of its scope

The logs and result.json are in target/verify.
USAGE
}

level='pr'
part=''
since=''
target=''
while [[ $# -gt 0 ]]; do
  case $1 in
    -h | --help)
      usage
      exit 0
      ;;
    --level)
      level=${2:-}
      shift
      [[ $# -gt 0 ]] && shift
      ;;
    --part)
      part=${2:-}
      [[ $part =~ ^(build|acceptance):([1-9][0-9]?)/([1-9][0-9]?)$ ]] &&
        [[ ${BASH_REMATCH[2]} -le ${BASH_REMATCH[3]} ]] ||
        die "$EXIT_ENVIRONMENT" "Not a part: $part (see --help)"
      shift 2
      ;;
    --since)
      since=${2:-}
      [[ -n $since ]] || die "$EXIT_ENVIRONMENT" 'A commit is missing after --since'
      shift 2
      ;;
    -*) die "$EXIT_ENVIRONMENT" "Unknown option: $1 (see --help)" ;;
    *)
      [[ -z $target ]] || die "$EXIT_ENVIRONMENT" 'Only one iteration or milestone can be given'
      target=$1
      shift
      ;;
  esac
done
[[ $level =~ ^(pr|daily|release)$ ]] || die "$EXIT_ENVIRONMENT" "Unknown level: $level"
[[ -z $target || $target =~ ^([0-9][0-9]|m[0-9]-[a-z0-9-]+)$ ]] ||
  die "$EXIT_ENVIRONMENT" "Not an iteration or milestone: $target"

# What to run, and which share of it. Without --part, this is everything.
part_of=${part%%:*}
part_number=1
part_count=1
if [[ -n $part ]]; then
  part_number=${part#*:}
  part_count=${part_number#*/}
  part_number=${part_number%/*}
fi

# Files that neither the build nor the acceptance of an iteration reads, except those named below.
# Everything else counts as code, also the documents next to the code, such as observability/README.md, which a test reads.
readonly DOCUMENTS=('docs/**' 'README.md' 'README.zh-CN.md' 'CONTRIBUTING.md' 'GOVERNANCE.md'
  'SECURITY.md' 'CHANGELOG.md')
# The iterations whose acceptance checks documents.
readonly DOCUMENT_ACCEPTANCES=' 00 16 17 '

steps=''
documents_only=false
started=$SECONDS

write_result() {
  local code=$? commit dirty=false
  trap - EXIT
  commit=$(git rev-parse HEAD 2>/dev/null || true)
  if [[ -n $(git status --porcelain 2>/dev/null || true) ]]; then
    dirty=true
  fi
  # Every value has been validated or is produced here, so nothing has to be escaped.
  cat >"$REPORT_DIR/result.json" <<JSON
{
  "target": "$target",
  "level": "$level",
  "part": "$part",
  "documentsOnly": $documents_only,
  "commit": "$commit",
  "uncommittedChanges": $dirty,
  "exitCode": $code,
  "seconds": $((SECONDS - started)),
  "steps": [$steps
  ]
}
JSON
  if [[ $code -eq 0 ]]; then
    printf 'Verification passed in %d s.\n' "$((SECONDS - started))"
  else
    printf 'Verification failed with exit code %d. See %s.\n' "$code" "$REPORT_DIR" >&2
  fi
  exit "$code"
}

# run_step <name> <command>...: runs the command and stops the script if it fails.
run_step() {
  local name=$1 log="$REPORT_DIR/$1.log" begin=$SECONDS code=0
  shift
  printf '==> %s\n' "$name"
  # In a subshell, so that a step that exits still gets reported. Without standard input, so that
  # it cannot consume the list of the remaining steps.
  ("$@") >"$log" 2>&1 </dev/null || code=$?
  steps+="${steps:+,}
    {\"name\": \"$name\", \"exitCode\": $code, \"seconds\": $((SECONDS - begin)), \"log\": \"$log\"}"
  if [[ $code -ne 0 ]]; then
    tail -n 40 "$log" >&2
    printf 'FAILED: %s (full log: %s)\n' "$name" "$log" >&2
    exit "$code"
  fi
}

check_environment() {
  local java=java
  require_yq
  git rev-parse --git-dir >/dev/null || die "$EXIT_ENVIRONMENT" 'Not a Git repository'
  if [[ -n ${JAVA_HOME:-} ]]; then
    java=$JAVA_HOME/bin/java
  fi
  [[ "$("$java" -version 2>&1 || true)" == *'version "21'* ]] ||
    die "$EXIT_ENVIRONMENT" 'JDK 21 is required. Point JAVA_HOME to a JDK 21.'
  # Integration tests use Testcontainers. Acceptances check what they need themselves.
  if compgen -G 'delaymesh-*/src/test/java' >/dev/null &&
    [[ -n $(find delaymesh-*/src/test/java -name '*IT.java' | head -n 1) ]]; then
    docker info >/dev/null 2>&1 ||
      die "$EXIT_ENVIRONMENT" 'Docker is required by the integration tests, but it is not running'
  fi
}

# list_changes <commit>: committed, staged, unstaged and untracked changes since then, each ending
# with a zero byte. Without rename detection, a renamed file is listed with both of its paths.
list_changes() {
  git diff -z --name-only --no-renames "$1" HEAD &&
    git diff -z --name-only --no-renames --cached "$1" &&
    git diff -z --name-only --no-renames "$1" &&
    git ls-files -z --others --exclude-standard
}

check_scope() {
  # GitHub checks out a detached commit, and passes the branch of the pull request separately.
  local branch=${GITHUB_HEAD_REF:-} base work=$REPORT_DIR
  if [[ -z $branch ]]; then
    branch=$(git symbolic-ref --quiet --short HEAD) ||
      die "$EXIT_ENVIRONMENT" 'No branch is checked out'
  fi
  [[ $branch == "iter/$target-"* ]] ||
    die "$EXIT_ENVIRONMENT" "Iteration $target is verified on its own branch, not on $branch"
  base=$(git merge-base origin/main HEAD) ||
    die "$EXIT_ENVIRONMENT" 'No common commit with origin/main. Run git fetch origin first.'
  git show origin/main:loop.yaml >"$work/loop.yaml" ||
    die "$EXIT_ENVIRONMENT" 'origin/main has no loop.yaml'
  list_changes "$base" >"$work/changes" || die "$EXIT_ENVIRONMENT" 'The changes cannot be determined'
  sort -zu "$work/changes" | scripts/check-scope.sh "$branch" "$work/loop.yaml"
}

build() {
  ./mvnw -B -ntp verify || return "$(maven_failure_code "$REPORT_DIR/build.log")"
  if [[ -d delaymesh-server ]]; then
    architecture_tests_ran
  fi
}

# A changed filter of the tests must not silently leave out the rules for the modules.
architecture_tests_ran() {
  local test reports=delaymesh-server/target/surefire-reports
  for test in ArchitectureTest ModuleRulesTest; do
    [[ -f $reports/TEST-com.delaymesh.server.architecture.$test.xml ]] ||
      die "$EXIT_FAILED" "$test did not run"
  done
}

# only_documents_since <commit>: also false if nothing has changed, because that is unexpected.
only_documents_since() {
  local base file count=0 changes=$REPORT_DIR/changes
  base=$(git merge-base "$1" HEAD) ||
    die "$EXIT_ENVIRONMENT" "No common commit with $1"
  list_changes "$base" >"$changes" || die "$EXIT_ENVIRONMENT" 'The changes cannot be determined'
  while IFS= read -r -d '' file; do
    matches_any "$file" "${DOCUMENTS[@]}" || return 1
    count=$((count + 1))
  done <"$changes"
  [[ $count -gt 0 ]]
}

# in_part <index>: whether this run is responsible for the item, counted from 0. Every item belongs
# to exactly one part, also one that is added later.
in_part() {
  [[ $(($1 % part_count + 1)) -eq $part_number ]]
}

# Builds everything, but tests only the modules of this part.
build_part() {
  local module modules='' index=0 repository=$root/target/acceptance/repository
  local maven=(./mvnw -B -ntp "-Dmaven.repo.local=$repository"
    "-Dmaven.repo.local.tail=${MAVEN_LOCAL_REPOSITORY:-$HOME/.m2/repository}")
  while read -r module; do
    if in_part "$index"; then
      modules+="${modules:+,}$module"
    fi
    index=$((index + 1))
  done < <(printf '.\n' && yq -p xml -o yaml '.project.modules.module[]' pom.xml)
  # Fewer than two means that the modules could not be read.
  [[ $index -ge 2 ]] || die "$EXIT_FAILED" 'No modules in pom.xml'
  [[ -n $modules ]] || die "$EXIT_ENVIRONMENT" "There are fewer modules than parts: $index"
  printf 'Testing %s\n' "$modules"
  # The modules of the other parts are only installed below target, and used from there.
  { "${maven[@]}" install -DskipTests -Djacoco.skip -Ddelaymesh.coverage.skip=true \
    -Dspotless.check.skip=true &&
    "${maven[@]}" -pl "$modules" verify; } ||
    return "$(maven_failure_code "$REPORT_DIR/build.log")"
  if [[ ,$modules, == *,delaymesh-server,* ]]; then
    architecture_tests_ran
  fi
}

# acceptance <script>
acceptance() {
  local code=0
  if [[ ! -f $1 ]]; then
    printf 'Not found: %s\n' "$1"
    return "$EXIT_FAILED"
  fi
  bash "$1" || code=$?
  case $code in
    0 | "$EXIT_ENVIRONMENT") return "$code" ;;
    *) return "$EXIT_FAILED" ;;
  esac
}

# Old class files and reports could hide a problem.
rm -rf target delaymesh-*/target
mkdir -p "$REPORT_DIR"
trap write_result EXIT
trap 'exit 130' INT TERM

printf '==> environment\n'
check_environment
if [[ $target =~ ^[0-9] ]]; then
  run_step scope check_scope
fi
run_step manifest scripts/check-loop.sh

target_acceptance=''
if [[ $target == m* ]]; then
  target_acceptance=$(ID=$target yq '.milestones[] | select(.id == strenv(ID)) | .acceptance' loop.yaml)
  open=$(ID=$target yq '.iterations[] | select(.milestone == strenv(ID) and .status != "done") | .id' \
    loop.yaml)
  [[ -z $open ]] ||
    die "$EXIT_ENVIRONMENT" "Milestone $target still has unfinished iterations: ${open//$'\n'/ }"
elif [[ -n $target ]]; then
  target_acceptance=$(ID=$target yq '.iterations[] | select(.id == strenv(ID)) | .acceptance' loop.yaml)
fi
if [[ -n $target && -z $target_acceptance ]]; then
  die "$EXIT_ENVIRONMENT" "Not in loop.yaml: $target"
fi

# An iteration or a milestone is always verified completely.
if [[ -n $since && -z $target ]] && only_documents_since "$since"; then
  documents_only=true
  printf 'Only documents have changed since %s.\n' "$since"
  [[ $part_of != build ]] || exit 0
  part_of=acceptance
fi

case $part_of in
  '') run_step build build ;;
  build)
    run_step build build_part
    exit 0
    ;;
esac

# Acceptances of this run share the JARs that the first of them installs below target.
export DELAYMESH_REUSE_JARS=true

case $level in
  pr) levels='^pr$' ;;
  daily) levels='^(pr|daily)$' ;;
  release) levels='^(pr|daily|release)$' ;;
esac
finished=$(LEVELS=$levels yq '.iterations[] |
  select(.status == "done" and (.regression | test(strenv(LEVELS)))) |
  .id + " " + .acceptance' loop.yaml)
index=0
while read -r id script; do
  if [[ -n $id ]]; then
    if in_part "$index" &&
      [[ $documents_only == false || $DOCUMENT_ACCEPTANCES == *" $id "* ]]; then
      run_step "acceptance-$id" acceptance "$script"
    fi
    index=$((index + 1))
  fi
  if [[ $script == "$target_acceptance" ]]; then
    target_acceptance='' # M0 uses the acceptance of its only iteration.
  fi
done <<<"$finished"
if [[ -n $target_acceptance ]] && in_part "$index"; then
  run_step "acceptance-$target" acceptance "$target_acceptance"
fi
