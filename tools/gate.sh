#!/usr/bin/env bash
# The gate: every command a pull request must pass, each written here and nowhere else.
#   tools/gate.sh                  every step, in the order of --list; stops at the first that fails
#   tools/gate.sh <step> [step]    those steps alone; each hosted job runs the step of its own name
#   tools/gate.sh --list           the steps
#   tools/gate.sh --plan <step>    the versions a hosted job sets up, as name=value lines
#   tools/gate.sh --docs-only      true where a hosted job has nothing to build, else false; a job
#                                  asks the copy its pull request is to merge into, not its own
#   tools/gate.sh --gate-changed   true where a pull request changes the gate itself, else false;
#                                  asked of the same copy
# It needs git, python3, rustup, and for `worker` Node and npm. The other tools are installed at the
# versions below into GATE_TOOLS (an absolute path; default: gate-tools in the target directory),
# never into ~/.cargo.
set -euo pipefail

# The pinned versions: a change here moves the desk, the hosted jobs and their caches together.
RUST=1.95.0
NODE=22 # the hosted jobs' Node; at a desk, this or a later one
NEXTEST=0.9.150
WORKER_BUILD=0.7.5 # goes with the worker crate in Cargo.lock
MINIFLARE=4.20260426.0

STEPS=(scrub fmt clippy test wasm32 worker)

# The documents: a pull request to the default branch that changes nothing else builds nothing. An
# allow list, so a file it does not name builds. No test and no build reads one of these. A change
# of this list, or of docs_only below, counts once it is on the default branch.
DOCS='^(README|CHANGELOG|NORTH-STAR)\.md$|^docs/[^/]+\.md$'

# The gate's own files: a pull request that changes one says so in every job, for a person to read
# (a quote opens a name that git had to escape). A change of this list counts once it is merged.
GATE='^"?(tools/gate\.sh$|\.github/|\.config/nextest\.toml$|\.gitmodules$)'

# Every test, once: whatever the repository's nextest configuration leaves out or tries again.
EVERY_TEST_ONCE=(--ignore-default-filter --retries 0)

# The steps. In one of several commands each command but the last ends in `|| return`, so that the
# first failure is the step's own, however the step is called.

# The tree, and the lines added since the base: a pull request's or a push's base (BASE_SHA), the
# previous release on a tag, origin/main at a desk; the whole history where that base is not here.
step_scrub() {
  local base=${BASE_SHA-origin/main}
  if [ "${REF_TYPE:-}" = tag ]; then
    base=--tag
  elif [ -z "$base" ] || ! git cat-file -e "$base^{commit}" 2>/dev/null; then
    base=--all
  fi
  tools/scrub.sh "$base"
}

step_fmt() {
  cargo fmt --all -- --check
}

# The host's build covers all targets; wasm32's covers the library, as the tests are native.
step_clippy() {
  cargo clippy --locked --all-targets --all-features -- -D warnings || return
  cargo clippy --locked --all-features --target wasm32-unknown-unknown --lib -- -D warnings
}

step_test() {
  install_nextest || return
  "$TOOLS/bin/cargo-nextest" nextest run --locked --no-fail-fast "${EVERY_TEST_ONCE[@]}" || return
  cargo test --locked --doc
}

step_wasm32() {
  build_worker
}

# This repository's own: the compiled Worker under miniflare, with the recorded chain events.
step_worker() {
  build_worker || return
  install_nextest || return
  install_miniflare || return
  local witness=$CARGO_TARGET_DIR/chain-events.json feed script
  rm -f "$witness" || return
  LANE32_WITNESS_FILE=$witness "$TOOLS/bin/cargo-nextest" nextest run --locked --no-fail-fast --lib \
    "${EVERY_TEST_ONCE[@]}" \
    -E 'test(=chain_event_tests::scenario_announced_nobody_hears_has_a_versioned_reorg)' || return
  test -s "$witness" || return
  export MINIFLARE_MODULE=$TOOLS/node/node_modules/miniflare/dist/src/index.js
  # worker_events.mjs runs both chain-event feeds itself; the others run under each.
  node tests/worker_events.mjs "$witness" || return
  for feed in 1 2; do
    for script in tests/worker_*.mjs; do
      [ "$script" = tests/worker_events.mjs ] && continue
      CHAIN_EVENT_FEED=$feed node "$script" || return
    done
  done
}

# What the steps share.

# The release build, which must leave tracked files alone. In a hosted job (GitHub sets
# GITHUB_ACTIONS=true in every one) no tracked file may differ from the commit afterwards; at a desk
# each must be as the build found it, so a person may have edits in hand.
build_worker() {
  local before after
  before=$(git diff --ignore-submodules=none HEAD | git hash-object --stdin) || return
  install_worker_build || return
  "$TOOLS/bin/worker-build" --release --locked || return
  if [ "${GITHUB_ACTIONS:-}" = true ]; then
    git diff --exit-code --ignore-submodules=none HEAD
    return
  fi
  after=$(git diff --ignore-submodules=none HEAD | git hash-object --stdin) || return
  if [ "$before" != "$after" ]; then
    git diff --ignore-submodules=none HEAD
    echo 'gate: the build changed a tracked file' >&2
    return 1
  fi
}

# Each tool is installed where its version is missing, then asked its version before it is used.
# cargo install does nothing where its record already names the version asked for.
install_nextest() {
  cargo install --locked --root "$TOOLS" "cargo-nextest@$NEXTEST" || return
  check_version cargo-nextest "$NEXTEST" "$TOOLS/bin/cargo-nextest" nextest --version
}
install_worker_build() {
  cargo install --locked --root "$TOOLS" "worker-build@$WORKER_BUILD" || return
  check_version worker-build "$WORKER_BUILD" "$TOOLS/bin/worker-build" --version
}
install_miniflare() {
  if [ "$(miniflare_version 2>/dev/null)" != "$MINIFLARE" ]; then
    npm install --prefix "$TOOLS/node" --no-save --package-lock=false "miniflare@$MINIFLARE" || return
  fi
  check_version miniflare "$MINIFLARE" miniflare_version
}
miniflare_version() {
  node -p 'require(process.argv[1]).version' "$TOOLS/node/node_modules/miniflare/package.json"
}

# check_version <tool> <pinned version> <command that prints the tool's own>: the answer is that
# version alone, or holds it on a line `release: <version>`, as nextest's does.
check_version() {
  local tool=$1 pin=$2 have
  shift 2
  have=$("$@") || have=
  have=${have##*release: }
  have=${have%%$'\n'*}
  if [ "$have" != "$pin" ]; then
    echo "gate: $tool in $TOOLS says it is '$have', not $pin; remove it there, or its cache entry" >&2
    return 1
  fi
  echo "gate: $tool is $have"
}

# For a hosted job: the versions its setup installs and the key of its tools' cache (their names and
# versions).
plan() {
  local tools=
  case $1 in
    test) tools=-nextest-$NEXTEST ;;
    wasm32) tools=-worker-build-$WORKER_BUILD ;;
    worker) tools=-nextest-$NEXTEST-worker-build-$WORKER_BUILD-miniflare-$MINIFLARE ;;
  esac
  echo "rust=$RUST"
  echo "node=$NODE"
  echo "tools=gate-tools-$(uname -s)-$(uname -m)$tools"
}

# The files a pull request changes, from its merge commit: a rename as both its names, a submodule
# as its folder. It fails on anything else.
changed_files() {
  [ "${GITHUB_EVENT_NAME:-}" = pull_request ] || return 1
  git rev-parse --quiet --verify 'HEAD^2' >/dev/null || return 1
  git diff --name-only --no-renames --ignore-submodules=none 'HEAD^1' HEAD
}

# True only for the merge commit of a pull request to the default branch (DEFAULT_BRANCH, which the
# workflow takes from the event) whose every changed file is a document. Whatever is missing
# or cannot be read counts as a change that builds.
docs_only() {
  local changed other=0
  [ -n "${DEFAULT_BRANCH:-}" ] || return 1
  [ "${GITHUB_BASE_REF:-}" = "$DEFAULT_BRANCH" ] || return 1
  changed=$(changed_files) || return 1
  [ -n "$changed" ] || return 1
  grep -qvE "$DOCS" <<<"$changed" || other=$?
  [ "$other" -eq 1 ] # 1: no line outside the list; 0: there is one; 2: grep failed
}

# Prints true or false; fails, printing neither, where it cannot tell.
gate_changed() {
  local changed found=0
  changed=$(changed_files) || return 1
  grep -qE "$GATE" <<<"$changed" || found=$?
  case $found in
    0) echo true ;;
    1) echo false ;;
    *) return 1 ;;
  esac
}

known() {
  case " ${STEPS[*]} " in
    *" ${1:-none} "*) ;;
    *) echo "gate: no step '${1:-}'; the steps are: ${STEPS[*]}" >&2; exit 64 ;;
  esac
}

# Before the cd: a hosted job runs these two from a copy that is in no folder.
case ${1:-} in
  --docs-only) if docs_only; then echo true; else echo false; fi; exit ;;
  --gate-changed) gate_changed; exit ;;
esac

cd "$(dirname "$0")/.."
case ${1:-} in
  --list) printf '%s\n' "${STEPS[@]}"; exit ;;
  --plan) known "${2:-}"; plan "$2"; exit ;;
esac
[ $# -gt 0 ] || set -- "${STEPS[@]}"
for step in "$@"; do known "$step"; done

export RUSTUP_TOOLCHAIN=$RUST
mkdir -p "${CARGO_TARGET_DIR:=target}"
CARGO_TARGET_DIR=$(cd "$CARGO_TARGET_DIR" && pwd)
export CARGO_TARGET_DIR
TOOLS=${GATE_TOOLS:-$CARGO_TARGET_DIR/gate-tools}

for step in "$@"; do
  echo "gate: $step"
  SECONDS=0
  # Plainly: bash forgets `set -e` inside a function called in an `if` or beside `&&` or `||`.
  "step_$step"
  echo "gate: $step passed in ${SECONDS}s"
done
