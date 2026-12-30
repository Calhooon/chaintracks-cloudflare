#!/usr/bin/env bash
# The gate: every command a pull request must pass, each written here and nowhere else.
#   tools/gate.sh                  every step, in the order of --list; stops at the first that fails
#   tools/gate.sh <step> [step]    those steps alone; each hosted job runs the step of its own name
#   tools/gate.sh advisories       the check that a release alone must pass, before it publishes
#   tools/gate.sh --list           the steps
#   tools/gate.sh --plan <step>    the versions a hosted job sets up, as name=value lines
#   tools/gate.sh --docs-only      true where a hosted job has nothing to build, else false; a job
#                                  asks the copy its pull request is to merge into, not its own
#   tools/gate.sh --gate-changed   true where a pull request changes the gate itself, then the files
#                                  it changes there, one a line; else false; asked of the same copy
# It needs git, python3 (3.11 or later), rustup, for `worker` Node and npm, for `deny`, `semver` and `reference-client`
# curl and shasum.
# The other tools are installed at the versions below into GATE_TOOLS (an absolute path; default:
# gate-tools in the target directory), never into ~/.cargo.
set -euo pipefail

# The crate's name on crates.io, and its library's.
CRATE=bsv-chaintracks-cloudflare
LIBRARY=rust_chaintracks

# The members of the workspace, every one by its name: `deny` fails on one that is not here, and on a name
# here that is no member. So a folder becomes a member by a change of this file.
MEMBERS=("$CRATE")

# The pinned versions: a change here moves the desk, the hosted jobs and their caches together.
RUST=1.95.0
NODE=22 # the hosted jobs' Node, its newest release; at a desk 22.19 (miniflare's least) or a later one
NEXTEST=0.9.150
CARGO_DENY=0.20.2 # its archives' hashes stand in install_cargo_deny
SEMVER_CHECKS=0.52.0
WORKER_BUILD=0.7.5 # goes with the worker crate in Cargo.lock
MINIFLARE=5.20261217.1 # its lock, of every package beneath it, stands in tools/miniflare
BUN=1.5.0 # its archives' hashes stand in install_bun

# The most a Worker may weigh, in bytes: 64 MiB of modules before compression, on the paid plan (this
# Worker's) and the free one alike. The platform sets no bound on the compressed size.
# https://developers.cloudflare.com/workers/platform/limits/#worker-size (read 2026-12-30)
WORKER_BOUND=67108864

STEPS=(scrub fmt deny clippy semver test package wasm32 reference-client worker)

# The documents: a pull request to the default branch that changes nothing else builds nothing. An
# allow list, so a file it does not name builds. No test and no build reads what one of these says;
# the package holds some of them, so one taken away builds, and so does a link. (CHANGELOG.md is not
# one: `package` reads it.) A change of this list, or of docs_only below, counts once it is on the
# default branch.
DOCS='^(README|NORTH-STAR|RELEASING)\.md$|^(docs|changelog\.d)/[^/]+\.md$'

# The gate's own files: a pull request that changes one names it in every job, for a person to read.
# The rule that makes the list: every file whose change can alter what the steps run or how they
# judge, and that is not itself built and tested by them. So the manifests, the lock, build.rs, src/,
# tests/, migrations/ and wrangler.toml are not on it: they are always built whole. A folder is named
# whole, also where a link or a submodule stands in its place; a file that its tool looks for in
# every folder is named in every folder. (A quote opens and closes a name that git had to escape.)
# The settings of Bun (bunfig.toml, .env and its kinds, tsconfig.json, jsconfig.json) and of rustup are
# here too, and the dependency policy (deny.toml) with the other names cargo-deny knows. cargo-semver-checks has its settings in a manifest, and reads none where it is given two files.
# A change of this list counts once it is merged.
GATE='^"?((tools|\.github|\.config|\.cargo)(/|"?$)|(\.gitmodules|bunfig\.toml|\.?deny(\.exceptions)?\.toml|\.env(\.[^/]*)?|rust-toolchain(\.toml)?)"?$|(.*/)?(\.gitattributes|\.?(rustfmt|clippy)\.toml|[jt]sconfig\.json)"?$)'

# The steps. In one of several commands each command but the last ends in `|| return`, so that the
# first failure is the step's own, whatever the shell's options and however the step is called.
# python3 is called with -I, so that it takes no module from the tree.

# The tree, and the lines added since the base: a pull request's, a merge group's or a push's base
# (BASE_SHA), the previous release on a tag, origin/main at a desk; the whole history where that base
# is not here.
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

# The dependency policy: where the packages come from, then deny.toml: which crates, licences and sources
# the lock may hold.
step_deny() {
  check_origins || return
  check_policy bans licenses sources
}

# Not one of STEPS: its answer changes with the advisories published, not with the tree. So it blocks a
# release (release.yml), and no pull request. It fails too where the registry's index or the database of
# advisories cannot be read.
step_advisories() {
  check_policy --deny index-failure advisories
}

# The host's build covers all targets; wasm32's covers the library, as the tests are native.
step_clippy() {
  cargo clippy --locked --all-targets --all-features -- -D warnings || return
  cargo clippy --locked --all-features --target wasm32-unknown-unknown --lib -- -D warnings
}

# The crate's public API against the version last published on crates.io, which the log names: a change
# that breaks a caller fails until the version in Cargo.toml says so. Each side's API is described with
# its own lock, the published one's from its package. The log says how many public items each side holds.
step_semver() {
  local published=$CARGO_TARGET_DIR/published before now
  install_semver_checks || return
  fetch_published "$published" || return
  describe_api "$published/Cargo.toml" "$CARGO_TARGET_DIR/api-published.json" || return
  describe_api Cargo.toml "$CARGO_TARGET_DIR/api.json" || return
  before=$(public_items "$CARGO_TARGET_DIR/api-published.json") || return
  now=$(public_items "$CARGO_TARGET_DIR/api.json") || return
  echo "gate: public items: $before in the published version, $now here"
  [ "$before $now" != '0 0' ] || echo 'gate: this crate exports nothing, so the comparison is empty'
  "$TOOLS/bin/cargo-semver-checks" semver-checks \
    --baseline-rustdoc "$CARGO_TARGET_DIR/api-published.json" --current-rustdoc "$CARGO_TARGET_DIR/api.json"
}

step_test() {
  install_nextest || return
  run_nextest || return
  cargo test --locked --doc
}

# What a release would publish, read before its tag: the version's section of CHANGELOG.md, which must
# say something, the publish dry run and the size of the package it makes. At a desk a person may have
# edits in hand; a hosted job's tree is the commit.
step_package() {
  local version crate dirty=--allow-dirty
  [ "${GITHUB_ACTIONS:-}" != true ] || dirty=
  version=$(cargo pkgid --locked) || return
  version=${version##*[#@]}
  tools/changelog.py section "$version" || return
  cargo publish --dry-run --locked $dirty || return
  # The dry run keeps no package; this writes the same one, which it has just verified.
  cargo package --locked --no-verify $dirty || return
  crate=$(echo "$CARGO_TARGET_DIR"/package/*-"$version".crate)
  echo "gate: ${crate##*/} is $(($(wc -c <"$crate"))) bytes" || return
  test -s "$crate"
}

step_wasm32() {
  build_worker || return
  check_worker_size
}

WITNESS=tests/reference_witness.json

# The reference's own event-feed client, at the commit that tests/reference_client.ts pins, reads the
# events this service writes: the witness file, which `worker` holds to what the program writes now.
# Once with mainnet headers, once with regtest's. Bun is given an empty configuration in place of the
# repository's bunfig.toml, and reads no .env file.
step_reference-client() {
  local bun
  install_bun || return
  install_reference || return
  export TS_STACK_REPO=$TOOLS/ts-stack
  bun=("$TOOLS/bin/bun" --config=/dev/null --no-env-file)
  "${bun[@]}" tests/reference_client.ts "$WITNESS" || return
  "${bun[@]}" tests/reference_client.ts "$WITNESS" --regtest
}

# This repository's own: the compiled Worker under miniflare, with the recorded chain events.
step_worker() {
  build_worker || return
  install_nextest || return
  install_miniflare || return
  local witness=$CARGO_TARGET_DIR/chain-events.json feed script
  rm -f "$witness" || return
  LANE32_WITNESS_FILE=$witness run_nextest --lib \
    -E 'test(=chain_event_tests::scenario_announced_nobody_hears_has_a_versioned_reorg)' || return
  test -s "$witness" || return
  # What the reference's client reads of them, in the form the repository keeps.
  python3 -I - "$witness" >"$witness.kept" <<'PY' || return
import json, sys
def kept(o):
    o.pop('chainWork', None)
    return o
print(json.dumps(json.load(open(sys.argv[1]), object_hook=kept), indent=1, sort_keys=True))
PY
  if ! diff "$WITNESS" "$witness.kept"; then
    echo "gate: the program writes other events than $WITNESS holds; if that is meant, copy $witness.kept there" >&2
    return 1
  fi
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

# Every nextest run. A default filter leaves no test out and a failing test is not retried. nextest
# is given an empty configuration file in place of the repository's .config/nextest.toml; a change
# of that one is still a change of the gate's own files (GATE) and carries the warning.
run_nextest() {
  local config=$CARGO_TARGET_DIR/nextest-empty.toml
  : >"$config" || return
  "$TOOLS/bin/cargo-nextest" nextest run --locked --no-fail-fast --config-file "$config" \
    --ignore-default-filter --retries 0 "$@"
}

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

# Every package comes from a registry or is a member of the workspace, over every feature and every target:
# none from a folder outside it. The members are those that MEMBERS names, no more and no fewer, and no
# manifest holds a [patch] or a [replace] table. (Which registry, and that none comes from git, is
# deny.toml's `sources`.) It names all it refuses.
check_origins() {
  local graph=$CARGO_TARGET_DIR/metadata.json
  cargo metadata --format-version 1 --locked --all-features >"$graph" || return
  python3 -I - "$graph" "${MEMBERS[@]}" <<'PY'
import json, os, sys, tomllib
graph = json.load(open(sys.argv[1]))
members = set(graph['workspace_members'])
manifests = {os.path.join(graph['workspace_root'], 'Cargo.toml')}
named, held = set(sys.argv[2:]), set()
refused = []
for package in graph['packages']:
    if package['id'] in members:
        manifests.add(package['manifest_path'])
        held.add(package['name'])
        if package['name'] not in named:
            refused.append(f"{package['name']} in {os.path.dirname(package['manifest_path'])} is a member of the workspace "
                           "that MEMBERS in tools/gate.sh does not name")
    elif package['source'] is None:
        refused.append(f"{package['name']} {package['version']} comes from {os.path.dirname(package['manifest_path'])}: "
                       "a package comes from the registry or is a member of the workspace")
refused += [f'{name} is no member of the workspace, and MEMBERS in tools/gate.sh names it' for name in sorted(named - held)]
for manifest in sorted(manifests):
    with open(manifest, 'rb') as file:
        tables = tomllib.load(file)
    refused += [f'{manifest} holds a [{name}] table: no package is replaced' for name in ('patch', 'replace') if name in tables]
for line in refused:
    print('gate:', line, file=sys.stderr)
if refused:
    sys.exit(1)
print(f"gate: {len(graph['packages'])} packages: {len(members)} of the workspace, the others from outside it")
PY
}

# check_policy [--deny <finding>] <check> [<check>]: cargo-deny's checks of the lock by deny.toml, over every feature and every
# member of a workspace. The file is given by name, so no other is read in its place. A file of licence
# exceptions the tool would still add to it, so none may be there: an exception stands in deny.toml.
check_policy() {
  local file
  for file in deny.exceptions.toml .deny.exceptions.toml .cargo/deny.exceptions.toml; do
    if [ -e "$file" ] || [ -L "$file" ]; then
      echo "gate: $file would add to the policy; an exception stands in deny.toml, with its reason" >&2
      return 1
    fi
  done
  install_cargo_deny || return
  "$TOOLS/bin/cargo-deny" --locked --all-features --workspace --config deny.toml check "$@"
}

# fetch_published <folder>: the source of the highest version of the crate on crates.io, withdrawn ones
# and pre-releases aside, held to the hash the registry's index gives.
fetch_published() {
  local index version hash
  index=$(curl -fsSL --retry 3 "https://index.crates.io/${CRATE:0:2}/${CRATE:2:2}/$CRATE") || return
  index=$(python3 -I -c '
import json, sys
rows = [r for r in map(json.loads, sys.stdin) if not r["yanked"] and "-" not in r["vers"]]
last = max(rows, key=lambda r: [int(n) for n in r["vers"].split("+")[0].split(".")])
print(last["vers"], last["cksum"])' <<<"$index") || return
  read -r version hash <<<"$index" || return
  curl -fsSL --retry 3 -o "$1.crate" "https://static.crates.io/crates/$CRATE/$CRATE-$version.crate" || return
  shasum -a 256 -c - <<<"$hash  $1.crate" || return
  rm -rf "$1" || return
  mkdir "$1" || return
  tar -xzf "$1.crate" -C "$1" --strip-components 1 || return
  echo "gate: the version last published is $CRATE $version"
}

# describe_api <manifest> <file>: rustdoc's JSON of the library, with the flags cargo-semver-checks gives.
# The format is unstable, which RUSTC_BOOTSTRAP lets the pinned compiler write.
describe_api() {
  RUSTC_BOOTSTRAP=1 cargo rustdoc --locked --lib --manifest-path "$1" -- -Z unstable-options \
    --output-format json --document-private-items --document-hidden-items --cap-lints allow || return
  mv "$CARGO_TARGET_DIR/doc/$LIBRARY.json" "$2"
}

# public_items <file>: how many items a caller can name in the API that the file describes: modules,
# types, functions, traits, constants and macros, each once, those hidden from the documentation aside.
public_items() {
  python3 -I - "$1" <<'PY'
import json, sys
api = json.load(open(sys.argv[1]))
index, found, opened, modules = api['index'], set(), set(), [api['root']]
while modules:
    module = modules.pop()
    if module in opened:
        continue
    opened.add(module)
    for item in index[str(module)]['inner']['module']['items']:
        item = index[str(item)]
        if item['visibility'] != 'public' or 'doc(hidden)' in json.dumps(item['attrs']):
            continue
        use = item['inner'].get('use')
        if use and str(use['id']) in index: # a re-export of the crate's own; another crate's counts as itself
            item = index[str(use['id'])]
        if 'module' in item['inner']:
            modules.append(item['id'])
        if not (use and use['is_glob'] and 'module' in item['inner']):
            found.add(item['id'])
print(len(found))
PY
}

# The built Worker's modules, all that a deploy uploads, against WORKER_BOUND.
check_worker_size() {
  local size gzip
  size=$(worker_modules | wc -c) || return
  gzip=$(worker_modules | gzip -c | wc -c) || return
  echo "gate: the Worker is $((size)) bytes, of the platform's bound of $WORKER_BOUND; compressed, $((gzip))"
  [ "$size" -gt 0 ] && [ "$size" -le "$WORKER_BOUND" ]
}
worker_modules() {
  find build -type f \( -name '*.js' -o -name '*.mjs' -o -name '*.wasm' \) -exec cat {} +
}

# Each tool is asked its version before it is used. One that comes as a release archive (cargo-deny, Bun):
# the archive is what is kept, held to its hash and unpacked anew at every use, so the tool that runs is
# the one the hash names. The others are installed where their version is missing: cargo builds each from
# the registry by the lock in its own package, and does nothing where its record already names the version
# asked for; npm installs miniflare and all beneath it by the lock in tools/miniflare.
install_nextest() {
  cargo install --locked --root "$TOOLS" "cargo-nextest@$NEXTEST" || return
  check_version cargo-nextest "$NEXTEST" "$TOOLS/bin/cargo-nextest" nextest --version
}
# From cargo-deny's own releases.
install_cargo_deny() {
  local name hash archive=$TOOLS/cargo-deny.tar.gz
  case $(uname -s)-$(uname -m) in
    Linux-x86_64) name=x86_64-unknown-linux-musl hash=9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f ;;
    Linux-aarch64) name=aarch64-unknown-linux-musl hash=995c82be0defc7a025cae49a2aa2644ce8245c9a3318fc4103907c6a285e8c7d ;;
    Darwin-arm64) name=aarch64-apple-darwin hash=fe67d82a10d8597a3549364cb733a3f9cc1bfff9031b7ae46384a9f2a72090c3 ;;
    *) echo "gate: no hash of cargo-deny for $(uname -s)-$(uname -m)" >&2; return 1 ;;
  esac
  name=cargo-deny-$CARGO_DENY-$name
  mkdir -p "$TOOLS/bin" || return
  hold_archive "$hash" "$archive" \
    "https://github.com/EmbarkStudios/cargo-deny/releases/download/$CARGO_DENY/$name.tar.gz" || return
  tar -xzf "$archive" -C "$TOOLS/bin" --strip-components 1 "$name/cargo-deny" || return
  check_version cargo-deny "$CARGO_DENY" "$TOOLS/bin/cargo-deny" --version
}
install_semver_checks() {
  cargo install --locked --root "$TOOLS" "cargo-semver-checks@$SEMVER_CHECKS" || return
  check_version cargo-semver-checks "$SEMVER_CHECKS" "$TOOLS/bin/cargo-semver-checks" semver-checks --version
}
install_worker_build() {
  cargo install --locked --root "$TOOLS" "worker-build@$WORKER_BUILD" || return
  check_version worker-build "$WORKER_BUILD" "$TOOLS/bin/worker-build" --version
}
# `npm ci` installs what the lock names and nothing else, and fails where the lock and its package.json
# differ. The lock it went by is kept in node_modules, which npm empties first: it is there only after an
# install that ended well, and another lock installs anew.
install_miniflare() {
  local lock=tools/miniflare/package-lock.json home=$TOOLS/node
  if ! cmp -s "$lock" "$home/node_modules/installed-lock.json"; then
    mkdir -p "$home" || return
    cp tools/miniflare/package.json "$lock" "$home" || return
    npm ci --prefix "$home" || return
    cp "$lock" "$home/node_modules/installed-lock.json" || return
  fi
  check_version miniflare "$MINIFLARE" miniflare_version
}
# From Bun's own releases.
install_bun() {
  local name hash archive=$TOOLS/bun.zip
  case $(uname -s)-$(uname -m) in
    Linux-x86_64) name=bun-linux-x64 hash=a88270d43012c3dd0bf41f1977af753851c383b179c889ae1dba822c43533b8e ;;
    Linux-aarch64) name=bun-linux-aarch64 hash=24f0230bcb70747cf48920197a22ba4e057d67636381a3a764b6a77f7062f159 ;;
    Darwin-arm64) name=bun-darwin-aarch64 hash=f194c2c97c18cf3b1e55b5be86bcc6f31d8fb614e196da266986df44027e6e67 ;;
    *) echo "gate: no hash of Bun for $(uname -s)-$(uname -m)" >&2; return 1 ;;
  esac
  mkdir -p "$TOOLS/bin" || return
  hold_archive "$hash" "$archive" \
    "https://github.com/oven-sh/bun/releases/download/bun-v$BUN/$name.zip" || return
  rm -rf "${TOOLS:?}/$name" "$TOOLS/bin/bun" || return
  python3 -I -m zipfile -e "$archive" "$TOOLS" || return
  mv "$TOOLS/$name/bun" "$TOOLS/bin/bun" || return
  chmod +x "$TOOLS/bin/bun" || return
  rm -r "${TOOLS:?}/$name" || return
  check_version bun "$BUN" "$TOOLS/bin/bun" --version
}
# hold_archive <hash> <file> <url>: the file, fetched where it is not there or is another, held to its hash.
hold_archive() {
  shasum -a 256 -c - <<<"$1  $2" >/dev/null 2>&1 || curl -fsSL --retry 3 -o "$2" "$3" || return
  shasum -a 256 -c - <<<"$1  $2"
}
# The reference's repository, at the one commit its client is pinned at.
install_reference() {
  local pin repo=$TOOLS/ts-stack
  pin=$(reference_pin) || return
  git -C "$repo" cat-file -e "$pin^{commit}" 2>/dev/null && return
  git init -q "$repo" || return
  git -C "$repo" fetch -q --depth 1 https://github.com/bsv-blockchain/ts-stack "$pin"
}
reference_pin() {
  sed -n "s/^const pin = '\([0-9a-f]\{40\}\)'$/\1/p" tests/reference_client.ts | grep .
}
miniflare_version() {
  node -p 'require(process.argv[1]).version' "$TOOLS/node/node_modules/miniflare/package.json"
}

# check_version <tool> <pinned version> <command that prints the tool's own>: the answer is that
# version alone, or last on its first line, or on a line `release: <version>`, as nextest's is.
check_version() {
  local tool=$1 pin=$2 have
  shift 2
  have=$("$@") || have=
  have=${have##*release: }
  have=${have%%$'\n'*}
  have=${have##* }
  if [ "$have" != "$pin" ]; then
    echo "gate: $tool in $TOOLS says it is '$have', not $pin; remove it there, or its cache entry" >&2
    return 1
  fi
  echo "gate: $tool is $have"
}

# For a hosted job: the versions its setup installs and the key of its tools' cache (their names and
# versions, and the hash of miniflare's lock).
plan() {
  local tools= lock
  case $1 in
    deny | advisories) tools=-cargo-deny-$CARGO_DENY ;;
    semver) tools=-semver-checks-$SEMVER_CHECKS ;;
    test) tools=-nextest-$NEXTEST ;;
    wasm32) tools=-worker-build-$WORKER_BUILD ;;
    reference-client) tools=-bun-archive-$BUN-ts-stack-$(reference_pin) || return ;;
    worker)
      lock=$(shasum -a 256 tools/miniflare/package-lock.json) || return
      tools=-nextest-$NEXTEST-worker-build-$WORKER_BUILD-miniflare-$MINIFLARE-lock-${lock%% *} ;;
  esac
  echo "rust=$RUST"
  echo "node=$NODE"
  echo "tools=gate-tools-$(uname -s)-$(uname -m)$tools"
}

# The files a pull request changes, from its merge commit: a rename as both its names, a submodule
# as its folder; in the form asked for (--name-only, --raw). It fails on anything else.
changed_files() {
  [ "${GITHUB_EVENT_NAME:-}" = pull_request ] || return 1
  git rev-parse --quiet --verify 'HEAD^2' >/dev/null || return 1
  git diff "$1" --no-renames --ignore-submodules=none 'HEAD^1' HEAD
}

# True only for the merge commit of a pull request to the default branch (DEFAULT_BRANCH, which the
# workflow takes from the event) whose every changed file is a document, and a regular file before
# (where it was there) and after: none is taken away, and none is or was a link. Whatever is missing or
# cannot be read counts as a change that builds.
docs_only() {
  local changed kinds other=0
  [ -n "${DEFAULT_BRANCH:-}" ] || return 1
  [ "${GITHUB_BASE_REF:-}" = "$DEFAULT_BRANCH" ] || return 1
  changed=$(changed_files --name-only) || return 1
  kinds=$(changed_files --raw) || return 1
  [ -n "$changed" ] || return 1
  grep -qvE "$DOCS" <<<"$changed" || other=$?
  [ "$other" -eq 1 ] || return 1 # 1: no line outside the list; 0: there is one; 2: grep failed
  other=0
  grep -qvE '^:(000000|100[0-7]{3}) 100[0-7]{3} ' <<<"$kinds" || other=$?
  [ "$other" -eq 1 ]
}

# Prints false, or true and the changed files of GATE; fails, printing neither, where it cannot tell.
gate_changed() {
  local changed files found=0
  changed=$(changed_files --name-only) || return 1
  files=$(grep -E "$GATE" <<<"$changed") || found=$?
  case $found in
    0) printf 'true\n%s\n' "$files" ;;
    1) echo false ;;
    *) return 1 ;;
  esac
}

known() {
  case " ${STEPS[*]} advisories " in
    *" ${1:-none} "*) ;;
    *) echo "gate: no step '${1:-}'; the steps are: ${STEPS[*]}; and advisories, a release's" >&2; exit 64 ;;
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
  # The step answers for itself, and its failure is the script's: this does not lean on `set -e`.
  "step_$step" || exit
  echo "gate: $step passed in ${SECONDS}s"
done
