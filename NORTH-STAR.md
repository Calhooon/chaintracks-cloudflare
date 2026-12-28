# NORTH STAR: chaintracks-cloudflare

## The sentence
For every wallet and app that must know whether a payment is really in a block: a source of block headers that serves only the valid chain with the most work it has seen, tells its readers when that chain changes, and says so when it is behind or unsure.

## Who it must never fail
- The one paid: never told a payment is proven by a block that is not on the chain served.
- The payer: never has a good proof refused as false because this service has not reached the proof's height yet; "cannot verify yet" is a different answer.
- The app's author: never misses a reorg (a block replaced by another) without being told their place in the feed is lost.
- The new wallet or node copying the whole chain: never handed a run of headers with a hole in it.
- The operator: never has a stall, or a hole near the tip, that the service's own status page does not show.
- The operator during a chain split, or with a source that sends bad headers: never has to guess which branch is served, and never has a header stored past the rules.

## What it is held to
- For the chain's own rules (proof of work, difficulty), the node's rules in `Calhooon/bsv-script-lean`.
- The routes and answers of the reference header service, Chaintracks, in the wallet toolbox of `bsv-blockchain/ts-stack`.
- Its own contracts for what the reference lacks: `docs/CHAIN-EVENTS.md` (the feed of changes), `docs/RANGES.md` (copying the chain), `docs/SPLITS.md` and `docs/BUDGET.md` (what each act may cost).
- Differences are rows of `docs/REFERENCE-DIFFERENCES.md`, each ours on purpose.

## The tests a change must pass
1. A header with bad work, wrong difficulty or an unknown parent is never served as the active chain: `cargo test --lib -- pow_tests retarget_tests canonicalize_tests`.
2. A range is a linked run from its start and never carries a hole: `cargo test a_range_is_a_linked_run_from_its_start_and_never_carries_a_hole`.
3. A reorg reaches a reader of the feed as an event, and a reader whose place has expired is told so: `tests/worker_events.mjs`.
4. A root at a height above the chain held is answered "unable to verify", never false: `tests/worker_rule28.mjs`.
5. The two header lookups and the header range read their parameters as the reference does: `tests/worker_find_header.mjs` and `tests/worker_get_headers.mjs`.

## What winning looks like, read from outside
Where this repository is going, each line to be read from outside:
- It builds on the current line of `bsv-rs`, the key library. Production runs the newest release, read from `GET /health`.
- Its answers are compared with the reference's in the hosted checks. A small change lands in minutes, read from its pull request's times.
- Time from a block being found to its header being served: the feed's `tip` event against the sources' own tips.
- Blocks behind, time of the last completed pass, and whether the chain is linked near its tip: `liveLagBlocks`, `lastPassAt` and `linkState` on `/getInfo`.
- Time to answer one header by height: timed from outside against production.
- Cost that grows with blocks and readers and not with the clock.

## What it never does
- It never takes a source's word for which chain is right; a source supplies bytes, and the work decides.
- It never accepts a header from the public.
- It never looks up a transaction, an address or a coin.
- Once its store is validated, it never scans the whole of it on a timer.
