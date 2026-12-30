#!/usr/bin/env bash
# A trial of what a hosted job decides before it builds: the text of ci.yml's own steps, run on merge
# commits made in a throwaway clone of the commit checked out here. It builds nothing.
#   tools/gate-trial.sh        prints one line a case; exit 1 where an answer is not the one wanted
# Run it after a change of the lists or the rules in tools/gate.sh, or of those steps in ci.yml.
# It needs git and python3 with PyYAML.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=$PWD
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT

# Every job must hold the same text of each step, the documents step first after the checkout in all
# but scrub, and every later step of those must wait on its answer.
python3 - "$W" <<'PY'
import sys, yaml
jobs = yaml.safe_load(open('.github/workflows/ci.yml'))['jobs']
docs, gate = set(), set()
for name, job in jobs.items():
    steps = job['steps'][1:]
    if name != 'scrub':
        assert steps[0].get('id') == 'docs', f'{name}: the documents step is not first'
        docs.add(steps.pop(0)['run'])
        for step in steps[1:]:
            assert step.get('if') == "steps.docs.outputs.only != 'true'", f'{name}: a step does not wait'
    assert '--gate-changed' in steps[0]['run'], f'{name}: no step says whether the gate changed'
    gate.add(steps[0]['run'])
assert len(docs) == len(gate) == 1, 'the jobs differ'
open(sys.argv[1] + '/docs.sh', 'w').write(docs.pop())
open(sys.argv[1] + '/gate.sh', 'w').write(gate.pop())
PY

git clone -q "$SRC" "$W/clone"
cd "$W/clone"
git config user.name trial
git config user.email trial@example.invalid
git config commit.gpgsign false
KIT=$(git rev-parse HEAD)
FAIL=0

# trial <label> <wanted> <the pull request's change> [<a change of its base>] [<base>] [<event>]
# wanted: builds or nothing, then the gate's answer: same, changed or unknown.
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
    *'changes the gate::'*) gate=changed ;;
    *'may change the gate::'*) gate=unknown ;;
    'The gate is unchanged.') gate=same ;;
    *) gate=$out ;;
  esac
  got="$only $gate"
  printf '%-44s %s\n' "$1" "$got"
  [ "$got" = "$2" ] || { echo "  wanted: $2"; FAIL=1; }
}

readme='echo line >>README.md'
trial 'the README' 'nothing same' "$readme"
trial 'a page of docs/' 'nothing same' 'mkdir -p docs; echo line >docs/page.md'
trial 'the README, to another branch' 'builds same' "$readme" '' other
trial 'the README and a source file' 'builds same' "$readme; echo // >>src/lib.rs"
trial 'a source file moved into docs/' 'builds same' 'mkdir -p docs; git mv src/lib.rs docs/lib.md'
trial 'no change at all' 'builds same' ':'
trial 'the script' 'builds changed' 'echo "# line" >>tools/gate.sh'
trial 'the list of documents, and the README' 'builds changed' "sed -i.bak \"s/^DOCS=.*/DOCS='.'/\" tools/gate.sh; rm tools/gate.sh.bak; $readme"
trial 'the workflow' 'builds changed' 'echo "# line" >>.github/workflows/ci.yml'
trial 'the workflow moved away' 'builds changed' 'git mv .github/workflows/ci.yml docs/ci.md'
trial 'a name git escapes, under .github/' 'builds changed' 'echo line >.github/é.md'
trial 'a nextest configuration' 'builds changed' 'mkdir -p .config; echo "[profile.default]" >.config/nextest.toml'
trial 'a .gitmodules' 'builds changed' ': >.gitmodules'
trial 'the README, a base without the script' 'builds unknown' "$readme" 'git rm -q tools/gate.sh'
trial 'the README, a base whose script fails' 'builds unknown' "$readme" 'echo "exit 3" >tools/gate.sh'
trial 'the README, on a push' 'builds unknown' "$readme" '' '' push
exit "$FAIL"
