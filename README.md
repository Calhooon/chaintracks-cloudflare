# chaintracks-cloudflare

A BSV block-header service on Cloudflare Workers, with D1 header storage, R2
bulk export and a Durable Object for tip-stream ingestion. **0.9.1** is the
version in [Cargo.toml](Cargo.toml); the crate is `bsv-chaintracks-cloudflare`
and its library keeps the name `rust_chaintracks`. The header frame, compact
target, proof-of-work check, chain work and the difficulty rule come from
`bsv-rs` 0.12.1 (`default-features = false`, the `block` feature alone); the checkpoints and the store's ancestry window are in
[src/consensus.rs](src/consensus.rs).

## Headers, proofs and events

Headers pass proof-of-work, difficulty, checkpoint and ancestry checks before
they can be served as the active chain. Merkle-root queries use that verified
header view. During revalidation, the served tip is limited to the validated
cursor. [src/storage.rs](src/storage.rs) owns insertion and chain selection;
[src/routes.rs](src/routes.rs) owns the query and admin routes.

The E5 push source is the `TipStream` Durable Object in
[src/tip_stream.rs](src/tip_stream.rs). It reads a peer's tip stream, checks
announced headers through [src/push.rs](src/push.rs), and retrieves missing
parents through the courier ladder in [src/couriers.rs](src/couriers.rs).
The minute cron wakes the object and polls when push coverage is absent or
quiet. A courier supplies bytes, not authority over chain selection.

Consumers can read the persisted chain-event feed through polling and SSE;
[docs/CHAIN-EVENTS.md](docs/CHAIN-EVENTS.md) defines the envelopes, cursor and
reconnect behavior; [docs/SPLITS.md](docs/SPLITS.md) defines the version-2
`split` and `splitResolved` events. The service also provides header/root
queries (`/findHeaderHexForHeight`, `/isValidRootForHeight` and the
`/chaintracks/v2` and `/v2` views), bulk sync, link checks and controlled
repair routes under `/admin/`. It does not require clients to poll the whole
chain. `POST /findHeaderHexForHeights` with `{"heights":[...]}`, 1 to 1,000
heights in any order, answers `{"status":"success","value":[{"height":...,"hex":"..."}]}`:
the 80-byte header of each height the best chain holds, once each, ascending,
and nothing for a height it does not hold. One call counts once, as one
`/findHeaderHexForHeight` does. Heights at most 6 above the tip are read through
once for the call, on `READ_THROUGH_BUDGET`; past that budget, or where no
courier holds the header, such a height is absent and the call is answered. A
body of another shape, of no height, of more than 1,000 or longer than 65,536
bytes is 400 `ERR_INVALID_HEIGHTS`.
[docs/RANGES.md](docs/RANGES.md) is the contract of the range routes
(`/getHeaders`, `/v2/headers`) a consumer copies the chain through. `/getInfo` carries `rungTips`, each configured courier's latest tip.

## Checked and claimed on `/getInfo`

| field | says |
|---|---|
| `servedHeight` | the height of the tip this service serves, the height `/currentHeight` answers; absent while it serves nothing |
| `heightLive` | the height of the stored tip, the reference's meaning; above `servedHeight` only while the stored chain is re-validated (`validationComplete: false`) |
| `rungTips[]`, `chainWork` `null` | the row's `hash` and `height` are that courier's claim alone: this service holds no header with that hash at that height, or holds it above the checked height, or holds it off the active chain with no link to a stored parent. With `hash` and `height` `null` too, the row holds no tip from that courier |
| `rungTips[]`, `isActive` `true` | the header is on this service's active chain, at or below the checked height |
| `rungTips[]`, `chainWork` present and `isActive` `false` | this service holds the header, off its checked active chain |
| `lastSeenHeight` | the highest height any courier answered in the last poll that got an answer, a claim, or the height of a header pushed and stored since, when that is higher. It is not an all-time maximum: it goes down when a later poll answers lower. `liveLagBlocks` is how far it is above `heightLive`, 0 when it is not above |

The checked height is `validatedHeight` while the stored chain is
re-validated, and while that is absent no header counts as checked; once
`validationComplete` is `true` it is no limit.

## Freshness on `/getInfo`

Three times answer three questions, each from the single `sync_state` row:

| field | moves when | means |
|---|---|---|
| `lastSyncedAt` | a new tip's claim (audit M6) | the last advance |
| `lastSeenAt` | a cron with work; an idle cron only when the record is behind the couriers' answer | the couriers' highest answer |
| `lastPassAt` | the end of every completed sync pass, idle passes and ticks the push covers included (migration 0013) | the liveness signal: a pass ran |

On a quiet chain `lastSyncedAt` ages while `lastPassAt` stays a minute old; a
stalled tracker ages both. A pass no courier answered, or one that failed,
records `lastSyncError` and `lastSyncErrorAt` and leaves `lastPassAt`; so
does a pass whose writer lease lapsed under it (#34), with the lapse as
its fault.

The load: one `UPDATE` of the `sync_state` row a pass, 1,440 D1 writes a day
at the minute cron, bounded by the cron and not by the chain. It is the one
deliberate exception to "the idle cron writes nothing" (round 5, LOW-4), which
still holds for the courier record and the tip announce; the minute's age
writes of the chain-event feed are separate. `/getInfo` reads the stamp with
one more read of the same row; before migration 0013 it omits `lastPassAt`
and names the missing column in `syncSchemaFault`, and the cron still syncs.

## The link state on `/getInfo`

Every pass (idle passes and ticks the push covers included) checks the links
of the top 400 heights of the active chain: each active row must be the
parent the active row above it names. `/getInfo` carries the answer as
`linkState` (migration 0014): `from`, `to`, `linked`, `broken` (the first 32
heights whose active row the next height does not name) and `brokenCount`.
`linked: false` is a served chain with a hole, a read and not a stall a
consumer finds (#30, the stall of 2026-11-02).

A poll that finds the chain broken heals it with no operator: from the row
above each broken link, from the highest break down, it walks back by hash to
the parent that row names, through the store where the rows are held and
through the courier ladder where they are not (at most 100 courier reads a
pass), until it stands on an active row, and hands the run to the path
`POST /admin/ingest` runs, which activates it under the child that names
it, whatever is active at its heights (rival rows, or none; #34: before,
the walk went forward from the row under the lowest break, and a hole two
or more heights deep, or a band of rival rows, stalled it, #37). A parent
no courier serves is recorded as `lastSyncError` and `linkState` stays
`linked: false`. A tick the push covers heals the same way through the
same ladder (#31); a linked chain asks no courier there. A heal costs at
most one courier request a rung a missing height (three on main), at most
300 a pass. A heal stays inside the writer lease's term (#34): before
every 10 courier reads it reads the lease's remaining term, goes on while
half the term and twice its longest step are left, and otherwise keeps the
rows it read (inactive, never served) and stops; the next pass walks them
from the store and goes on from there. A run that reaches no active row
within 400 heights stops with that reason in `lastSyncError`. A break more
than 400 heights under the tip is seen by no pass, only by
`/admin/linkcheck` (a slow full pass is issue #33 of this repository).

## One writer at a time

The cron's pass, a tick the push covers, a push through the tip stream's
door, `/admin/bulk-sync`, `POST /admin/ingest` and `/admin/backfill` are
the writers of one chain state; on 2026-11-02 18:48Z a reorg sync and a
push of the same headers interleaved (#32). Each takes the writer lease
(migration 0015: `sync_state.lease_owner`, `lease_until`) with one
`UPDATE` before it writes and gives it back after; a writer that finds it
held writes nothing, and a holder that died frees it after 120 s. Every
write of the `headers` table a holder makes carries the fence in its own
transaction (#34: one guard statement, `sync::FENCE_SQL`, which fails the
transaction once the lease is no longer the holder's or its term has
passed), so a holder past its term writes nothing more: it logs one line,
records the fault in `lastSyncError` and stops, and the rows it wrote
stand for the next writer. A pass turned away waits for the next tick and
is no poll (the quiet interval is not restarted by it, nor by a pass that
ends in an error); a push turned away answers `busy` and the object asks
again, 15 times 2 s apart, then drops it with one line naming the header
(`tip stream: DROPPED the push of ...`, kept as `last_fault` on the
object's `/status`; `busy` counts events, not asks). The operator's
`/admin/bulk-sync`, `POST /admin/ingest` and `/admin/backfill` turned away
answer 503 with the reason and write nothing; run them again (the
backfill's courier reads are made before it asks for the lease).

The public read-through (a request up to six blocks above the tip) holds
no lease across its own life (#34): it reads the blocks through the
ladder, judges them by the node's rules on the stored chain without a
write, answers from the judged header, and hands the run to the push's
door after its answer (the Worker's `waitUntil`), where each header takes
the lease for its own write, a busy door is asked again 2 s apart (9 times
over the run), and a run still turned away is dropped with its line
(`read-through: DROPPED ...`) and recorded in `lastSyncError`. The run
holds one budget (#38): 20 s for its asks, waits and sends together,
inside `waitUntil`'s 30 s, each courier read and webhook POST cut at 5 s;
what it leaves the poll lands. The door gives the lease back before it
sends the tip's webhooks. The run handed stands on a stored row, so
no courier is read while the door holds the lease. A caller that goes
away (a client's deadline) cancels a request that holds nothing. A block
that does not stand on the stored tip (the network reorged) answers
"unable to verify" for now and is not handed; the cron's pass or the push
lands it.

A push turned away through its asks, or refused because its ancestry could
not be had, is a hint to poll and never the store's height: the object
keeps its height (`hintHeight` on `/status`), and the behind rule counts it
from the next tick until a poll runs; `lastSeenHeight` and
`/getPresentHeight` move only by the couriers' answer and the pushes that
landed. The load: two `sync_state` writes per pass, per tick, per
operator write, per header a push or a read-through lands and per push
that is not `known`; one guard statement in each transaction that writes
the `headers` table; and one read per 10 courier reads a heal makes.
Before migration 0015 every writer logs the missing column and writes
unserialized and unfenced, as before.

Behind a live push the cron still polls when the stream is down, when no
push that advanced the active chain and no poll landed in the quiet
interval (a re-sent tip the store keeps inactive is not heard), or when the
store's tip sat below `lastSeenHeight` for more than one tick.

The load: four reads a pass (three bounded by the window, about 1,200 rows,
and the stored state), and a write of the `sync_state` row only when the answer changed (a new tip), so an
idle pass on a linked chain writes `lastPassAt` and the writer lease's two
writes (its take and its give-back) alone. Before migration
0014 the leg logs, the cron still syncs, and `/getInfo` names the column in
`syncSchemaFault`.

## Vars

The deploy's `[vars]` and secrets that shape the feed and the header routes
(the rest are in [wrangler.toml](wrangler.toml)):

| name | kind | unset | set |
|---|---|---|---|
| `CHAIN_EVENT_FEED` | var | the 0.6.0 feed | `"2"`: no minute `tipAge`, one query a stream wake and a clean end at 900, the 90-day retention and 410 `cursorExpired`, the outbox's one head read ([docs/CHAIN-EVENTS.md](docs/CHAIN-EVENTS.md)) |
| `HEADER_EDGE_DEPTH` | var | no cache; 0.6.0 lifetimes more than 400 below the tip, `no-cache` within | the settled line (at least 400): settled answers from `caches.default` for a day, tagged |
| `HEADER_EDGE_ZONE_ID` | var | no zone purge (the colo's `cache.delete` only) | the zone whose tags a purge names |
| `HEADER_EDGE_PURGE_TOKEN` | secret | as above | the purge token, read by `env.secret` alone |
| `CHAIN_EVENT_WEBHOOK_URLS`, `CHAIN_EVENT_WEBHOOK_TOKEN` | var, secret | no outbox | the outbox targets and their bearer |
| `CHAIN_EVENT_STREAM_BOUND` | var | 900 | a test hook: a lower stream bound, never a higher one |
| `CALLER_BUDGET` | rate limiting binding | not counted; a warning names the binding, once an isolate | requests a minute for one caller, on every route open to anyone (3,000 in the example) |
| `BULK_BUDGET` | rate limiting binding | as above | ranges of more than 100 headers, stream openings and bulk files a minute for one caller (20) |
| `READ_THROUGH_BUDGET` | rate limiting binding | as above | read-throughs above the tip a minute for one caller, the calls that carry no caller address together (300) |
| `SHARED_BUDGET` | rate limiting binding | as above | calls a minute that carry no caller address, all together (6,000) |

A caller from another zone's Worker is counted by its zone's name (`CF-Worker`).
The four budgets, their keys and the 429 past one are
[docs/BUDGET.md](docs/BUDGET.md), "The request budgets". The bindings are read
by Wrangler 4.36 or later.

## Health and beta

`GET /health` returns the service status plus `build.lib_rev`, `build.dirty`,
`build.built_at` and `build.crates` (the package version under the key
`rust-chaintracks`, and `bsv-rs`), plus the `checks.rungSpan` configuration
check. It does no database or outbound work. It identifies the compiled artifact;
`/getInfo` supplies readiness, validation and lag information.

[wrangler.toml](wrangler.toml) includes a separate beta environment with its own
D1, R2 and Durable Object bindings. [docs/BETA.md](docs/BETA.md) covers private
configuration, migrations, bootstrap, readiness and the public-tag build.
Build and deploy from a clean public release checkout, configure resources
privately, apply migrations, seed the header store and check validation and
lag before treating beta as ready. Deployments remain operator actions.

## Build and gate

[tools/gate.sh](tools/gate.sh) is the gate: it holds every command a pull
request must pass and the version of every tool those commands use.

```sh
tools/gate.sh           # every step
tools/gate.sh --list    # the steps
tools/gate.sh clippy    # one step
```

It needs git, python3 (3.11 or later) and rustup, with the Rust version named at the top of the
script, its wasm32 target, rustfmt and Clippy; the `worker` step also needs Node
(22.19 or later) and npm, `deny`, `semver` and `reference-client` curl and shasum. It installs the other
tools itself, under the target directory. cargo-deny and Bun come as release archives:
the archive is kept, held to the hash in the script and unpacked at every use.
nextest, cargo-semver-checks and worker-build are built by `cargo install --locked` at
the version in the script, by the lock each one's own package holds. npm installs
miniflare, and every package beneath it, by the lock in
[tools/miniflare](tools/miniflare/package-lock.json). The three tools cargo builds, and the
reference's repository at its pinned commit, are installed only where that version or commit
is missing: a hosted job keeps them in a cache, which main's own runs write, and a pull
request for itself alone.

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs the same steps, one job
each, on pull requests, on a merge queue's groups, on main and on a release tag. A
pull request to main that changes only documents (this page,
[RELEASING.md](RELEASING.md), the north star, the pages of `docs/` and
`changelog.d/`), takes none away and touches no link, builds nothing, and every check
still reports; everything else builds whole. Main's own copy of the script decides which
files are documents, so a change of that list holds once it is merged. `scrub`,
which looks for identifiers, keys and tokens, runs on all of them.

A default filter leaves no test out, and a failing test is not retried: the gate
gives nextest an empty configuration in place of `.config/nextest.toml`, and Bun
one in place of `bunfig.toml`, with no `.env` file read. A pull request that changes one of the gate's own files carries a warning in every check
that names the files it changes, to be read line by line. Those files are all of
`tools/`, `.github/`, `.config/` and `.cargo/`, `.gitmodules`, `bunfig.toml`, `deny.toml`, the
`.env` files and a Rust toolchain file, and in any folder `.gitattributes`,
`tsconfig.json`, `jsconfig.json` and the settings of rustfmt and Clippy. The sources, the tests,
the manifests and the lock are not among them: they are always built whole.

The checks of a pull request ran on the base it had then: after its base is
changed, push to it again before it is merged.

[tools/gate-trial.sh](tools/gate-trial.sh) shows, without a build, what a hosted
job decides for each kind of change and that a failed command fails its step. It
needs git, python3 and shasum, no package, and works only in a folder it makes.

The `worker` step writes the chain-event witness, then runs every script of
[tests](tests) against the compiled Worker. The scripts cover bootstrap, link
repair, E5 push, event/SSE delivery, health and the outbound fallback rules. The
event test requires the generated witness; the bootstrap test downloads bulk
header fixtures. Host tests alone do not establish the compiled Worker's
behavior.

The `deny` step holds the lock to the dependency policy, [deny.toml](deny.toml):
which crates may be used and by whom, which licences, which sources. It judges
every feature and every member of a workspace. Every package comes from the registry
or is a member of the workspace, and the script holds the members' names: the step names
a package that comes from a folder outside the workspace and a member that is not on
that list, and refuses a `[patch]` or `[replace]` table in a manifest. An exception to
the policy stands in `deny.toml` with its reason; the step refuses a `deny.exceptions.toml`.
`tools/gate.sh advisories` holds the lock to the published security advisories, and
fails where it cannot read them or the registry's index. It runs before a release
publishes, which it blocks, and on no pull request.

The `semver` step compares the crate's public API with the version last published
on crates.io, each side built with its own lock: a change that would break a
caller fails until the version in `Cargo.toml` says so. The `package`
step reads what a release would publish: the version's section of the changelog,
which must say something, the publish dry run, and the package's size. The
`wasm32` step prints the built Worker's size and fails past the platform's bound.

The `reference-client` step runs the reference service's own event-feed client, at
the commit [tests/reference_client.ts](tests/reference_client.ts) pins, over the
events of [tests/reference_witness.json](tests/reference_witness.json), with
mainnet and with regtest headers. The `worker` step holds that file to what the
program writes: a change of the events copies the new file there.

## Releases

[RELEASING.md](RELEASING.md) lists the steps.

A pull request puts its notes in a file of its own under
[changelog.d](changelog.d/README.md), not in the changelog. A release folds them
into one section, headed by the version and the date, and removes the files:

```sh
tools/changelog.py fold 1.2.3
```

The tag (`v0.4.3` and on) is the release of record. From this release on, the
crate `bsv-chaintracks-cloudflare` on crates.io carries the same version as the
tag: [.github/workflows/release.yml](.github/workflows/release.yml) checks the
tag against `Cargo.toml`, the version's section of the changelog and the tag's
ancestry on `main`, runs the CI gate and the advisories check, then publishes through crates.io trusted
publishing. The Worker in production is deployed from the tag by the stack's
infra, not by this workflow. There are no earlier crates.io entries under this
name or the old `rust-chaintracks`.

## Records and license

[CHANGELOG.md](CHANGELOG.md) records changes, [docs/A3-32-REPORT.md](docs/A3-32-REPORT.md)
records event-feed witnesses, and [src/testdata/README.md](src/testdata/README.md)
describes header fixtures. See [LICENSE](LICENSE).
