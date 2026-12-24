# The service's budget

What starts each act of this service, what bounds it in D1 statements, rows
and outbound calls, and what it must never become. A change to a bound here
is a change of this page and is named in the changelog. The constants are
named so a reader can find them in `src/`.

The rule over all of it: the service's cost grows with blocks and with its
readers' own reads, never with the clock alone, never with a peer's history,
and never as a request per transaction.

## The scheduled tick (once a minute, `wrangler.toml` `crons`)

One pass a minute (`sync::poll_for_new_blocks`). Every write of the pass is
made under the writer lease (`LEASE_S`, 120 s) and its fence, so two passes
never write at once and a pass whose lease lapsed writes nothing more.

| act | what starts it | its bound | it must never become |
|---|---|---|---|
| wake the push source | every tick | one call to the push source's object | a second timer |
| ask the couriers for their tip | the push source is down, the store was behind on the last tick, or no push or poll landed within `TIP_STREAM_QUIET_S` | one request to each configured courier (three on main) | a poll of an explorer for every row the service holds |
| live catch-up | the couriers' tip is at most 10 above the store's | at most 10 headers by height; at most `BACKFILL_LIMIT` (36) missing parents walked back for one header | a walk of a peer's whole history |
| bulk catch-up | the couriers' tip is more than 10 above the store's | at most 5,000 headers a tick, 1,000 a request to the upstream peer; written in D1 batches of at most 100 statements | an unbounded copy in one tick |
| the dual-height sweep | a catch-up wrote headers | at most `DEDUPE_HEIGHTS_PER_SWEEP` (1,000) heights | a scan per tick of an idle store |
| re-validation | until the stored chain is re-validated | `REVALIDATE_CHUNK` (2,000) rows a tick; one read once complete | work that never completes |
| the link check | every pass | `LINK_WINDOW` (400) heights under the tip; a write only when the state changed | a check of the whole chain a tick |
| the heal | the link check found a broken link | `HEAL_SPAN` (100) courier reads a pass, at most `MAX_ACTIVATION` (400) headers a run | a heal that follows a peer's fork without end |
| the work repair | every pass that ends | the top 144 heights; writes only rows whose work is wrong | a recount of the chain's work |
| the tip announce | a new served tip, or a target still owed it after `CLAIM_IN_FLIGHT_S` (45 s) | one request to each configured target | a request per transaction |
| the courier record | every tick that asked the couriers | one batch of at most 8 statements; the split check walks at most `ANCESTRY_LIMIT` (400) ancestors a courier | a history per courier |
| the chain-event journal | every tick | feed 1: one `tipAge` row a minute; feed 2: rows with blocks only | rows with the clock under feed 2 |
| the event outbox | configured targets owed events | at most 32 events a tick over all targets | a fan-out per reader |
| retention (feed 2) | every tick | at most 1,000 rows deleted a tick; chain rows kept 90 days, `tipAge` rows 24 hours | a delete of a row a reader's cursor can still name without the 410 |
| the pass stamp (`lastPassAt`) | every completed pass | one write | a write per row the pass reads |

## The push source (one object)

One Durable Object holds one stream from the peer's tip stream
(`tip_stream.rs`). A session lasts `SESSION_S` (600 s); a silent stream is
dead after `HEARTBEAT_S` (45 s) and reconnects with a backoff from 1 s to
60 s. A pushed header the store holds costs two reads and no write; a new one
is written through the same door as the cron's headers, its missing parents
walked back at most `PARENT_WALK_LIMIT` (36). It must never become a second
stream or an object per reader.

## The requests

| request | its bound | it must never become |
|---|---|---|
| `/getInfo` | 11 statements; the header count is two seeks of one row (`SQL_COUNT_HEADERS`) | a scan of the header table |
| `/currentHeight`, `/findChainTipHashHex`, `/findChainTipHeaderHex`, `/v2/tip` | 2 statements (3 while re-validation is below the tip) | a request to another service |
| `/getPresentHeight` | 3 statements; no outbound call | a request to another service |
| `/findHeaderHexForHeight`, `/v2/header/height/<h>`, `/isValidRootForHeight`, `/findHeaderHexForBlockHash`, `/v2/header/hash/<hash>` | 2 statements of one row each | more than one row read for one header |
| `POST /findHeaderHexForHeights`, 1 to `HEIGHTS_CAP` (1,000) heights | 1 statement (`SQL_ACTIVE_HEADERS_AT`), one seek of the active-height index a distinct height; at most `HEIGHTS_AT_EDGE` (36) reads of the edge where it is on, none for a call of more distinct heights; a body of at most `HEIGHTS_BODY` (65,536) bytes. Where a height asked is above every one held: 1 read of the tip, and for heights at most `GRACE_BLOCKS` (6) above it 1 read-through for the call (the next row) and the statement once more | a statement a height, or a read-through a height |
| the read-through, for a height at most `GRACE_BLOCKS` (6) above the tip | for one request: the heights from the tip to the one asked (the highest such height of a call for many), at most `GRACE_BLOCKS` (6), each asked of the configured couriers in turn until one serves it; a courier that faults `RUNG_FAULT_CAP` (3) times is asked no more in that request; the write handed off after the answer, inside `HAND_OVER_BUDGET_MS` (20 s) | a read-through for a height further from the tip |
| `/getHeaders`, `/v2/headers` | 2 statements, at most 10,000 rows ([RANGES.md](RANGES.md)) | a range above the cap |
| `/events` | one page of at most `PAGE_SIZE` (100) events | a page with a hole ([CHAIN-EVENTS.md](CHAIN-EVENTS.md)) |
| `/headers/*` | one R2 read; no D1 statement | a D1 read |
| `/admin/*` | the operator's, token gated; each bounded by its route (backfill 800 heights, bulk-sync 100,000 headers, revalidate 50 chunks, edge-purge 1,000 heights) | open to a caller without the token |

Where `HEADER_EDGE_DEPTH` is set, a settled height or range is answered from
the edge with no statement (CHAIN-EVENTS.md, "The header routes'
lifetimes").

## The request budgets

How many requests a minute one caller may make, counted at the service's own
door on the platform's rate limiting bindings (`budget.rs`). Each count is
made before the work it bounds: `CALLER_BUDGET`, `BULK_BUDGET` and
`SHARED_BUDGET` before any statement to the store, `READ_THROUGH_BUDGET` after
the tip is read and before any courier is asked. The figure is the deploy's:
the `limit` of the binding in `wrangler.toml` (`[[ratelimits]]`), here as the
example configuration sets it.

| budget (the binding's name) | what it bounds | counted by | the figure |
|---|---|---|---|
| `CALLER_BUDGET` | every route open to anyone | the caller's address | 3,000 a minute |
| `BULK_BUDGET` | ranges of more than 100 headers (`/getHeaders`, `/v2/headers`), the opening of a stream (`/events/stream`, `/v2/tip/stream`, `/v2/reorg/stream`) and the files under `/headers/`; each draws on `CALLER_BUDGET` too | the caller's address | 20 a minute |
| `READ_THROUGH_BUDGET` | the read-through for a height at most `GRACE_BLOCKS` (6) above the tip; the store's tip says whether a height is one, so it is counted after that read and before any courier is asked | the caller's address; the calls that carry none, all together | 300 a minute |
| `SHARED_BUDGET` | the calls that carry no caller address, such as another Worker's through a service binding, whatever they ask; they draw on neither of the first two, and a read-through of theirs draws on `READ_THROUGH_BUDGET` too | all such calls together | 6,000 a minute |

- **The caller's address** is `CF-Connecting-IP` as the platform gives it: an
  IPv4 address itself, an IPv6 address by its /64. A value that is no address
  counts as none.
- **A caller from another zone's Worker** is counted by its zone's name, on each
  budget above that counts by the caller's address. The name is `CF-Worker` as
  the platform gives it
  ([HTTP headers](https://developers.cloudflare.com/fundamentals/reference/http-headers/)),
  read in lower case, at most 253 letters, digits, hyphens and dots, and only on
  a request the platform marks as a Worker's. Its key is `zone:` and the name, a
  form no address's key and no shared key has.
- **One call for many heights** (`POST /findHeaderHexForHeights`) counts once,
  on the budget one `/findHeaderHexForHeight` of that caller counts on. Where it
  asks heights at most `GRACE_BLOCKS` (6) above the tip, its one read-through
  counts once on `READ_THROUGH_BUDGET`; past that budget those heights are
  absent from the answer and the call is answered 200. A height absent from the
  answer is one the best chain this service holds does not have, or one just
  above the tip that was not read through (the budget spent, no courier holding
  it, or a header that could not be verified yet), so a caller reads absence as
  "not answered", never as a denial. A call that reads through waits for the
  couriers before any of it is answered, the heights already held among them, as
  `/findHeaderHexForHeight` waits for its own read-through.
- **Past a budget**, that one case apart, a caller is answered 429 with
  `Retry-After: 60` and
  `{"status":"error","code":"ERR_RATE_LIMIT","description":"The request rate limit has been exceeded."}`,
  on every route, and one warning in the log names the budget and the kind of
  request, never the caller. It waits and asks again: a 429 says nothing about
  a header or a root.
- **The counts are the platform's**: kept per Cloudflare location, and
  approximate.
- **Not counted**: a CORS preflight, and the operator's `/admin/*`, which its
  token gates.
- **A budget whose binding a deploy does not configure**, or whose binding does
  not answer within 250 ms (`ANSWER_MS`), counts nothing: the request is
  served, and a warning names the binding, an absent one once an isolate.

A budget must never become a wrong answer about the chain, or a request to
another service.

## A held stream (`/events/stream`, `/v2/tip/stream`, `/v2/reorg/stream`)

A stream wakes every 15 seconds when it is caught up and reads once a wake:
under feed 2 one statement a wake, 4 a minute; under feed 1 two a wake, 8 a
minute. Under feed 2 a stream spends at most `STREAM_QUERY_BOUND` (900)
statements, its opening included, then writes `retry: 1000` and ends, and
the reader reconnects with its cursor (a caught-up stream lasts about 3 hours
45 minutes). Each held stream is bounded by its own reads: one statement a
wake under feed 2, at most `STREAM_QUERY_BOUND` (900) before it ends. The
consumers' road is the page read (`/events?since=`), about one read a block;
a held stream must never become a stream per process.
