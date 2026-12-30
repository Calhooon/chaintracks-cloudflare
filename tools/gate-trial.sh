#!/usr/bin/env bash
# A trial of the gate without a build: what a hosted job decides before it builds, and that a command
# which fails in a step fails the script.
#   tools/gate-trial.sh        prints one line a case; exit 1 where an answer is not the one wanted
# IT CANNOT TOUCH THE REPOSITORY IT IS CALLED FROM. It reads the commit checked out here once, to clone
# it, and then works only inside a folder of its own making, which it removes. Before its first use of
# git it clears every GIT_* variable, whatever a hook or a shell has set, and turns off the caller's
# own git settings and hooks.
# Run it after a change of the lists or the rules in tools/gate.sh, or of the deciding steps in ci.yml.
# It tries what is committed. It needs git, python3 (3.11 or later) and shasum, no package.
set -euo pipefail
unset "${!GIT_@}"
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
cd "$(dirname "$0")/.."
SRC=$PWD
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
git clone -q "$SRC" "$W/clone"
cd "$W/clone"
git config user.name trial
git config user.email trial@example.invalid
git config commit.gpgsign false
KIT=$(git rev-parse HEAD)
FAIL=0

# The text of ci.yml's own two steps. Every job must hold the same text of each, the documents step
# first after the checkout in all but scrub, and every later step of those must wait on its answer.
# The file is read by its layout (jobs at two spaces, their steps at four); another layout stops here.
python3 -I - "$W" <<'PY'
import re, sys, textwrap
text = open('.github/workflows/ci.yml').read().split('\njobs:\n')[1]
jobs = re.split(r'^  ([\w-]+):\n', text, flags=re.M)[1:]
jobs = dict(zip(jobs[::2], jobs[1::2]))
steps = {name: re.split(r'^    - ', job.split('\n    steps:\n')[1], flags=re.M)[1:] for name, job in jobs.items()}
assert len(jobs) == text.count('\n    steps:\n') == text.count('    runs-on: '), 'the jobs are not all read'
anchors = {}
for step in sum(steps.values(), []):
    if step.startswith('&'):
        name, body = step[1:].split('\n', 1)
        assert name not in anchors, f'{name}: two texts'
        anchors[name] = body
whole = lambda step: anchors[step.split()[0][1:]] if step.startswith('*') else step.split('\n', 1)[1] if step.startswith('&') else step
def run(step):
    lines = step.split('      run: |\n')[1].split('\n')
    end = next((i for i, line in enumerate(lines) if line and not line.startswith(' ' * 8)), len(lines))
    return textwrap.dedent('\n'.join(lines[:end])).rstrip('\n') + '\n'
docs, gate = set(), set()
for name, job in steps.items():
    job = [whole(step) for step in job]
    assert 'uses: actions/checkout@' in job.pop(0), f'{name}: the checkout is not first'
    if name != 'scrub':
        assert '      id: docs\n' in job[0], f'{name}: the documents step is not first'
        docs.add(run(job.pop(0)))
        for step in job[1:]:
            assert "\n      if: steps.docs.outputs.only != 'true'\n" in '\n' + step, f'{name}: a step does not wait'
    assert '--gate-changed' in job[0], f'{name}: no step says whether the gate changed'
    gate.add(run(job[0]))
assert len(docs) == len(gate) == 1, 'the jobs differ'
open(sys.argv[1] + '/docs.sh', 'w').write(docs.pop())
open(sys.argv[1] + '/gate.sh', 'w').write(gate.pop())
PY

# trial <label> <wanted> <the pull request's change> [<a change of its base>] [<base>] [<event>]
# wanted: builds or nothing, then the gate's answer: same, unknown, or how many of its own files are
# changed and which.
trial() {
  local base only gate got out
  git checkout -q -f --detach "$KIT" && git clean -fdq
  if [ -n "${4:-}" ]; then eval "$4"; git add -A; git commit -qm base; fi
  base=$(git rev-parse HEAD)
  eval "$3"
  git add -A
  git commit -qm change --allow-empty
  git checkout -q -f --detach "$(git commit-tree -p "$base" -p HEAD -m merge 'HEAD^{tree}')"
  export GITHUB_OUTPUT=$W/out DEFAULT_BRANCH=main GITHUB_BASE_REF=${5-main} GITHUB_EVENT_NAME=${6-pull_request}
  : >"$W/out"
  bash --noprofile --norc -eo pipefail "$W/docs.sh" >/dev/null 2>&1 || true
  if grep -qx 'only=true' "$W/out"; then only=nothing; else only=builds; fi
  out=$(bash --noprofile --norc -eo pipefail "$W/gate.sh" 2>/dev/null) || out='the step failed'
  case $out in
    '::warning title=This pull request changes the gate::'*)
      gate=${out#*that it changes: }
      gate=${gate/. Read each change line by line:/} ;;
    '::warning title=This pull request may change the gate::'*) gate=unknown ;;
    'The gate is unchanged.') gate=same ;;
    *) gate=$out ;;
  esac
  answer "$1" "$2" "$only $gate"
}

answer() {
  printf '%-44s %s\n' "$1" "$3"
  [ "$3" = "$2" ] || { echo "  wanted: $2"; FAIL=1; }
}

readme='echo line >>README.md'
trial 'the README' 'nothing same' "$readme"
trial 'a page of docs/' 'nothing same' 'mkdir -p docs; echo line >docs/page.md'
trial 'a note of changelog.d/' 'nothing same' 'echo "- line" >changelog.d/1.md'
trial 'a page of docs/ that is a dangling link' 'builds same' 'ln -s nowhere docs/page.md'
trial 'a link retargeted' 'builds same' 'ln -sfn elsewhere docs/page.md' 'ln -s nowhere docs/page.md'
trial 'a link taken away' 'builds same' 'rm docs/page.md' 'ln -s nowhere docs/page.md'
trial 'a link made a page' 'builds same' 'rm docs/page.md; echo line >docs/page.md' 'ln -s nowhere docs/page.md'
trial 'a page made a link' 'builds same' 'ln -sf nowhere docs/BETA.md'
trial 'the README taken away' 'builds same' 'git rm -q README.md'
trial 'the changelog' 'builds same' 'echo line >>CHANGELOG.md'
trial 'the README, to another branch' 'builds same' "$readme" '' other
trial 'the README and a source file' 'builds same' "$readme; echo // >>src/lib.rs"
trial 'a source file moved into docs/' 'builds same' 'mkdir -p docs; git mv src/lib.rs docs/lib.md'
trial 'the manifest, the lock and build.rs' 'builds same' 'for f in Cargo.toml Cargo.lock build.rs; do echo >>$f; done'
trial 'no change at all' 'builds same' ':'
trial 'the script' 'builds 1 tools/gate.sh' 'echo "# line" >>tools/gate.sh'
trial 'the list of documents, and the README' 'builds 1 tools/gate.sh' "sed -i.bak \"s/^DOCS=.*/DOCS='.'/\" tools/gate.sh; rm tools/gate.sh.bak; $readme"
trial 'the scrub, and the README' 'builds 1 tools/scrub.sh' "echo '# line' >>tools/scrub.sh; $readme"
trial 'the workflow' 'builds 1 .github/workflows/ci.yml' 'echo "# line" >>.github/workflows/ci.yml'
trial 'the workflow moved away' 'builds 1 .github/workflows/ci.yml' 'git mv .github/workflows/ci.yml docs/ci.md'
trial 'a name git escapes, under .github/' 'builds 1 ".github/\303\251.md"' 'echo line >.github/é.md'
trial 'a percent sign in a name' 'builds 1 .github/a%250Ab' 'echo line >.github/a%0Ab'
trial 'a nextest configuration' 'builds 1 .config/nextest.toml' 'mkdir -p .config; echo "[profile.default]" >.config/nextest.toml'
trial 'a Cargo configuration' 'builds 1 .cargo/config.toml' 'mkdir -p .cargo; echo "[term]" >.cargo/config.toml'
trial 'a link in the place of a folder' 'builds 1 .config' 'ln -s docs .config'
trial 'a .gitmodules' 'builds 1 .gitmodules' ': >.gitmodules'
trial 'two .gitattributes' 'builds 2 .gitattributes, src/.gitattributes' ': >.gitattributes; : >src/.gitattributes'
trial 'the settings of rustfmt, in two folders' 'builds 2 rustfmt.toml, src/.rustfmt.toml' ': >rustfmt.toml; : >src/.rustfmt.toml'
trial 'the settings of Clippy, in two folders' 'builds 2 .clippy.toml, src/clippy.toml' ': >.clippy.toml; : >src/clippy.toml'
trial 'the settings of Bun' 'builds 4 .env, .env.local, bunfig.toml, tests/tsconfig.json' 'for f in .env .env.local bunfig.toml tests/tsconfig.json; do : >$f; done'
trial 'the dependency policy' 'builds 1 deny.toml' 'echo "# line" >>deny.toml'
trial 'other names of the policy' 'builds 3 .cargo/deny.toml, .deny.toml, deny.exceptions.toml' 'mkdir -p .cargo; for f in .cargo/deny.toml .deny.toml deny.exceptions.toml; do : >$f; done'
trial 'the lock of miniflare' 'builds 1 tools/miniflare/package-lock.json' 'echo >>tools/miniflare/package-lock.json'
trial 'a toolchain file' 'builds 1 rust-toolchain.toml' ': >rust-toolchain.toml'
trial 'a page named like a setting' 'nothing same' 'echo line >docs/rustfmt.toml.md'
trial 'the README, a base without the script' 'builds unknown' "$readme" 'git rm -q tools/gate.sh'
trial 'the README, a base whose script fails' 'builds unknown' "$readme" 'echo "exit 3" >tools/gate.sh'
trial 'the README, on a push' 'builds unknown' "$readme" '' '' push
trial 'the README, in a merge queue' 'builds unknown' "$readme" '' '' merge_group

# folds <label> <wanted> <version> <date> <the notes>: the fold of a release, then its section read back.
# wanted: folded, or what the refusal says; a refusal changes no file.
folds() {
  local got
  git checkout -q -f --detach "$KIT" && git clean -fdq
  eval "$5"
  git add -A
  git commit -qm notes --allow-empty
  if tools/changelog.py fold "$3" "$4" >"$W/log" 2>&1; then
    got='folded, not read back'
    if tools/changelog.py section "$3" | grep -qx -- '- line'; then got=folded; fi
  else
    got=$(tail -n 1 "$W/log")
    got=${got#changelog: }
    [ -z "$(git status --porcelain)" ] || got='refused, with files changed'
  fi
  answer "$1" "$2" "$got"
}

note='echo "- line" >changelog.d/1.md'
nothing='is empty, or holds a heading of the changelog'"'"'s own'
no_note='is not a note: a note is a file whose name ends in .md'
folds 'a note' folded 99.0.0 2026-01-02 "$note"
folds 'a note, for a pre-release' folded 99.0.0-rc.1 2026-01-02 "$note"
folds 'a date without its dashes' '20260102 is not a date in the form YYYY-MM-DD' 99.0.0 20260102 "$note"
folds 'a date by its week' '2026-W01-5 is not a date in the form YYYY-MM-DD' 99.0.0 2026-W01-5 "$note"
folds 'a day that no month has' '2026-02-30 is not a date in the form YYYY-MM-DD' 99.0.0 2026-02-30 "$note"
folds 'a version of two numbers' '99.0 is not a version' 99.0 2026-01-02 "$note"
folds 'a version with a v' 'v99.0.0 is not a version' v99.0.0 2026-01-02 "$note"
folds 'a version that ends in a dot' '99.0.0-rc. is not a version' 99.0.0-rc. 2026-01-02 "$note"
folds 'a note of blanks' "2.md $nothing" 99.0.0 2026-01-02 "$note; echo ' ' >changelog.d/2.md"
folds 'a note of a comment alone' "2.md $nothing" 99.0.0 2026-01-02 "$note; echo '<!-- line -->' >changelog.d/2.md"
folds 'a note of a heading alone' "2.md $nothing" 99.0.0 2026-01-02 "$note; echo '### Added' >changelog.d/2.md"
folds 'a note of another extension' "changelog.d/2.txt $no_note" 99.0.0 2026-01-02 "$note; echo '- line' >changelog.d/2.txt"
folds 'a note in a subfolder' "changelog.d/more $no_note" 99.0.0 2026-01-02 "$note; mkdir changelog.d/more; echo '- line' >changelog.d/more/2.md"

# The steps, with stand-ins for every tool (of git's, only the calls on the reference's repository): each
# fails in turn, and its failure must be the script's exit, under the script's own shell options and
# without `-e`.
git checkout -q -f --detach "$KIT" && git clean -fdq
mkdir -p "$W/bin" "$W/tools/bin"
cat >"$W/stand-in" <<'SH'
#!/usr/bin/env bash
fails() { [ "$BROKEN" != "$1" ] || exit "$2"; }
case "${0##*/} $*" in
  'cargo fmt '*) fails fmt 1 ;;
  'cargo clippy '*) fails clippy 101 ;;
  'cargo test '*--doc*) fails doc-test 101 ;;
  'cargo pkgid '*)
    case $BROKEN in
      comment-section) printf '\n## [0.0.1] - 2026-01-01\n\n<!-- line -->\n' >>CHANGELOG.md; echo 'file:///crate#0.0.1' ;;
      no-section) echo 'file:///crate#0.0.1' ;;
      empty-section) printf '\n## [0.0.1] - 2026-01-01\n\n' >>CHANGELOG.md; echo 'file:///crate#0.0.1' ;;
      *) echo "file:///folder#crate@$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)" ;;
    esac ;;
  'cargo publish --dry-run '*)
    fails publish 101 ;;
  'cargo package '*)
    fails package 101
    mkdir -p "$CARGO_TARGET_DIR/package"
    echo crate >"$CARGO_TARGET_DIR/package/crate-$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml).crate" ;;
  'cargo metadata --format-version 1 --locked --all-features')
    fails metadata 101
    # The crate here and one in a folder, both members of the workspace, and one from the registry.
    kept='{"id":"kept","name":"kept","version":"0.1.0","source":null,"manifest_path":"'"$PWD"'/kept/Cargo.toml"}'
    members='"here","kept"' more=,$kept
    case $BROKEN in
      path-crate) more+=,${kept//kept/loose} ;;
      new-member) more+=,${kept//kept/loose} members+=',"loose"' ;;
      lost-member) more='' members='"here"' ;;
    esac
    echo '{"workspace_root":"'"$PWD"'","workspace_members":['"$members"'],"packages":[
      {"id":"here","name":"here","version":"0.1.0","source":null,"manifest_path":"'"$PWD"'/Cargo.toml"},
      {"id":"registry","name":"other","version":"0.1.0","source":"registry+https://github.com/rust-lang/crates.io-index","manifest_path":"/other/Cargo.toml"}'"$more"']}'
    mkdir -p kept loose
    : >loose/Cargo.toml
    [ "$BROKEN" != member-replace ] || printf '[replace]\n' >kept/Cargo.toml
    [ -e kept/Cargo.toml ] || : >kept/Cargo.toml ;;
  'cargo-deny --version') echo "cargo-deny $CARGO_DENY" ;;
  'cargo-deny --locked --all-features --workspace --config deny.toml check bans licenses sources') fails deny 4 ;;
  'cargo-deny --locked --all-features --workspace --config deny.toml check --deny index-failure advisories') fails advisories 1 ;;
  'cargo install '*) [ "$BROKEN" != tree-module ] || echo 'raise SystemExit(1)' | tee json.py >zipfile.py ;;
  'cargo-nextest nextest --version') echo "release: $NEXTEST" ;;
  'cargo-semver-checks semver-checks --version') echo "cargo-semver-checks $SEMVER_CHECKS" ;;
  'bun --version') echo "$BUN" ;;
  'bun --config=/dev/null --no-env-file tests/reference_client.ts tests/reference_witness.json') fails reference 1 ;;
  'bun --config=/dev/null --no-env-file tests/reference_client.ts tests/reference_witness.json --regtest') fails reference-regtest 1 ;;
  'worker-build --version') echo "$WORKER_BUILD" ;;
  'curl '*index.crates.io/*) echo '{"vers":"0.1.0","yanked":false,"cksum":"'"$CRATE_HASH"'"}' ;;
  'curl '*/cargo-deny-*.tar.gz) if [ "$BROKEN" = archive ]; then echo >"$5"; else cp "$DENY_FILE" "$5"; fi ;;
  'curl '*/bun-*.zip) if [ "$BROKEN" = bun-archive ]; then echo >"$5"; else cp "$BUN_FILE" "$5"; fi ;;
  'curl '*-0.1.0.crate) if [ "$BROKEN" = published ]; then echo >"$5"; else cp "$CRATE_FILE" "$5"; fi ;;
  'cargo rustdoc '*)
    fails rustdoc 101
    mkdir -p "$CARGO_TARGET_DIR/doc"
    if [ "$BROKEN" = no-api ]; then sed 's/"public"/"crate"/' "$API"; else cat "$API"; fi >"$CARGO_TARGET_DIR/doc/$LIBRARY.json" ;;
  'cargo-semver-checks semver-checks --baseline-rustdoc '*) fails semver-checks 100 ;;
  'cargo-nextest nextest run '*)
    fails nextest 100
    [ -z "${LANE32_WITNESS_FILE:-}" ] || cat tests/reference_witness.json >"$LANE32_WITNESS_FILE"
    [ "$BROKEN" != witness ] || echo {} >"$LANE32_WITNESS_FILE" ;;
  'worker-build '*)
    fails worker-build 1
    [ "$BROKEN" != tracked-file ] || echo >>Cargo.lock
    mkdir -p build
    echo worker >build/index.js
    [ "$BROKEN" != too-big ] || head -c "$WORKER_BOUND" /dev/zero >>build/index.js ;;
  'npm ci --prefix '*)
    fails npm 1
    fails another-lock 1
    cmp -s tools/miniflare/package-lock.json "$3/package-lock.json" || exit 70
    mkdir -p "$3/node_modules" ;;
  'git -C '*/ts-stack' '*) ;;
  'git '*) exec "$REAL_GIT" "$@" ;;
  'node -p '*) if [ "$BROKEN" = miniflare ]; then echo 0; else echo "$MINIFLARE"; fi ;;
  'node tests/'*) fails node 1 ;;
  *) echo "no stand-in for: ${0##*/} $*" >&2; exit 70 ;;
esac
SH
chmod +x "$W/stand-in"
REAL_GIT=$(command -v git)
export REAL_GIT
for tool in cargo node npm curl git; do cp "$W/stand-in" "$W/bin/$tool"; done
for tool in cargo-nextest cargo-semver-checks worker-build; do cp "$W/stand-in" "$W/tools/bin/$tool"; done
eval "$(grep -E '^(LIBRARY|NEXTEST|CARGO_DENY|SEMVER_CHECKS|WORKER_BUILD|MINIFLARE|BUN|WORKER_BOUND)=' tools/gate.sh)"
export LIBRARY NEXTEST CARGO_DENY SEMVER_CHECKS WORKER_BUILD MINIFLARE BUN WORKER_BOUND

# cargo-deny and Bun each come from an archive held to its hash: the stand-in's own archives, for the stand-in
# of curl, and their hashes in the script that is tried; there too the names of the stand-in's members.
for name in $(sed -n '/^install_cargo_deny()/,/^}/s/.* name=\([^ ]*\) hash=.*/\1/p' tools/gate.sh); do
  mkdir -p "$W/deny/cargo-deny-$CARGO_DENY-$name"
  cp "$W/stand-in" "$W/deny/cargo-deny-$CARGO_DENY-$name/cargo-deny"
done
DENY_FILE=$W/deny.tar.gz
export DENY_FILE
(cd "$W/deny" && tar -czf "$DENY_FILE" cargo-deny-*)
for name in $(sed -n '/^install_bun()/,/^}/s/.* name=\([^ ]*\) hash=.*/\1/p' tools/gate.sh); do
  mkdir -p "$W/bun/$name"
  cp "$W/stand-in" "$W/bun/$name/bun"
done
BUN_FILE=$W/bun.zip
export BUN_FILE
(cd "$W/bun" && python3 -I -m zipfile -c "$BUN_FILE" bun-*)
sed -e "/^install_cargo_deny()/,/^}/s/hash=[0-9a-f]\{64\}/hash=$(shasum -a 256 "$DENY_FILE" | cut -d' ' -f1)/" \
  -e "/^install_bun()/,/^}/s/hash=[0-9a-f]\{64\}/hash=$(shasum -a 256 "$BUN_FILE" | cut -d' ' -f1)/" \
  -e 's/^MEMBERS=.*/MEMBERS=(here kept)/' tools/gate.sh >"$W/edited"
cat "$W/edited" >tools/gate.sh
git commit -qam 'the hashes and the names of the stand-ins'
KIT=$(git rev-parse HEAD)

# A published package, for the stand-in of curl.
mkdir -p "$W/crate-0.1.0"
echo '[package]' >"$W/crate-0.1.0/Cargo.toml"
tar -czf "$W/published.crate" -C "$W" crate-0.1.0
CRATE_FILE=$W/published.crate
CRATE_HASH=$(shasum -a 256 "$CRATE_FILE" | cut -d' ' -f1)
export CRATE_FILE CRATE_HASH

# A library's API, for the stand-in of rustdoc: three items a caller can name (`open`, `open::one`, and
# `two` by a re-export of all that a private module holds), one private and one hidden.
API=$W/api.json
python3 -I - >"$API" <<'PY'
import json
def item(id, visibility, inner, attrs=()):
    return str(id), {'id': id, 'visibility': visibility, 'attrs': list(attrs), 'inner': inner}
module = lambda *items: {'module': {'items': items}}
print(json.dumps({'root': 0, 'index': dict([
    item(0, 'public', module(1, 3, 5, 6, 7)),
    item(1, 'public', module(2)), item(2, 'public', {'function': {}}),
    item(3, 'crate', module(4)), item(4, 'public', {'function': {}}),
    item(5, 'public', {'use': {'id': 3, 'is_glob': True}}),
    item(6, 'crate', {'function': {}}),
    item(7, 'public', {'function': {}}, [{'other': '#[doc(hidden)]'}]),
])}, indent=0))
PY
export API

# breaks <what fails> <wanted exit> <step> [<step>]
breaks() {
  local options code file
  for options in -euo -uo; do
    git checkout -q -f "$KIT" -- .
    if [ "$options" = -uo ]; then
      sed 's/^set -euo pipefail$/set -uo pipefail/' tools/gate.sh >"$W/edited"
      cat "$W/edited" >tools/gate.sh
      git commit -qam options
    fi
    case $1 in
      *' is there') file=${1#nothing, but }; mkdir -p .cargo; : >"${file% is there}" ;;
      patch-table) printf '\n[patch.crates-io]\n' >>Cargo.toml ;;
      patch-key) { echo 'patch.crates-io.kept.path = "kept"'; git show HEAD:Cargo.toml; } >Cargo.toml ;;
      replace-table) printf '\n[replace]\n' >>Cargo.toml ;;
      archive) echo >"$W/tools/cargo-deny.tar.gz" ;;
      bun-archive) echo >"$W/tools/bun.zip" ;;
      npm) rm -rf "$W/tools/node" ;;
      another-lock) mkdir -p "$W/tools/node/node_modules"; echo {} >"$W/tools/node/node_modules/installed-lock.json" ;;
      'nothing, but another Bun is cached')
        printf '#!/bin/sh\n[ "$1" = --version ] || exit 70\necho %s\n' "$BUN" >"$W/tools/bin/bun" ;;
      'nothing, but another tool is cached')
        printf '#!/bin/sh\n[ "$1" = --version ] || exit 70\necho cargo-deny %s\n' "$CARGO_DENY" >"$W/tools/bin/cargo-deny" ;;
    esac
    code=0
    BROKEN=$1 PATH=$W/bin:$PATH GITHUB_ACTIONS=true GATE_TOOLS=$W/tools CARGO_TARGET_DIR=$W/target \
      tools/gate.sh "${@:3}" >"$W/log" 2>&1 || code=$?
    answer "set $options, fails: $1" "exit $2" "exit $code"
    git checkout -q -f --detach "$KIT" && git clean -fdq
  done
}

# says <case> <step> <line>: the step passes and its log holds the line.
says() {
  local line
  BROKEN=$1 PATH=$W/bin:$PATH GITHUB_ACTIONS=true GATE_TOOLS=$W/tools CARGO_TARGET_DIR=$W/target \
    tools/gate.sh "$2" >"$W/log" 2>&1 || echo 'the step failed' >"$W/log"
  line=$(grep -xF -- "$3" "$W/log") || line='not said'
  answer "$2 says, $1" "$3" "$line"
}

says nothing semver 'gate: public items: 3 in the published version, 3 here'
says no-api semver 'gate: public items: 0 in the published version, 0 here'
says no-api semver 'gate: this crate exports nothing, so the comparison is empty'

says nothing deny 'gate: 3 packages: 2 of the workspace, the others from outside it'

# The advisories are a release's: called by name, and no step of a pull request.
answer 'advisories among the steps' 0 "$(tools/gate.sh --list | grep -cx advisories || true)"

# The key of the worker job's cache holds the hash of miniflare's lock.
hash=$(shasum -a 256 tools/miniflare/package-lock.json)
answer 'keys that name the lock of miniflare' 1 "$(tools/gate.sh --plan worker | grep -c "^tools=.*${hash%% *}" || true)"

breaks nextest 100 test
breaks clippy 101 clippy
breaks fmt 1 fmt
breaks deny 4 deny
breaks advisories 1 advisories
for file in deny.exceptions.toml .deny.exceptions.toml .cargo/deny.exceptions.toml; do
  breaks "nothing, but $file is there" 1 deny
done
breaks metadata 101 deny
breaks path-crate 1 deny
breaks new-member 1 deny
breaks lost-member 1 deny
breaks patch-table 1 deny
breaks patch-key 1 deny
breaks replace-table 1 deny
breaks member-replace 1 deny
breaks archive 1 deny
breaks 'nothing, but another tool is cached' 0 deny advisories
breaks published 1 semver
breaks rustdoc 101 semver
breaks semver-checks 100 semver
breaks doc-test 101 test
breaks no-section 1 package
breaks empty-section 1 package
breaks comment-section 1 package
breaks publish 101 package
breaks package 101 package
breaks worker-build 1 wasm32
breaks reference 1 reference-client
breaks reference-regtest 1 reference-client
breaks bun-archive 1 reference-client
breaks 'nothing, but another Bun is cached' 0 reference-client
breaks witness 1 worker
breaks node 1 worker
breaks miniflare 1 worker
breaks npm 1 worker
breaks another-lock 1 worker
breaks tracked-file 1 wasm32
breaks too-big 1 wasm32
breaks tree-module 0 semver worker
breaks nothing 0 fmt deny advisories clippy semver test package wasm32 reference-client worker
exit "$FAIL"
