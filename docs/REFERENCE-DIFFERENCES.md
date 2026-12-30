# Where this service differs from the reference header service

The reference is the header service of the wallet toolbox in
[bsv-blockchain/ts-stack](https://github.com/bsv-blockchain/ts-stack) at
`57c5f13055b555b83c1ef368fff3650abd21b6ef`, under
`packages/wallet/wallet-toolbox/src/services/chaintracker/chaintracks/`:
`ChaintracksService.ts` (its routes and their parameters), `Chaintracks.ts`
(what they answer) and `Api/ChaintracksClientApi.ts` (the `/getInfo` type).
A route of the reference this page does not name answers here as it does
there: the same path, the same parameters, the same envelope
(`{"status":"success","value":...}`).

Each row is a place this service differs on purpose. A new difference is a
new row, named in the changelog.

## The reference's routes and members

| where | the reference | this service | why |
|---|---|---|---|
| `POST /addHeaderHex` | takes a header from any caller, rate limited per minute | not served (404) | headers come only from the service's own couriers, its push source and its operator, each checked against the node's rules; a public write door is a new surface on the store every reader trusts |
| `GET /getFiatExchangeRates` | the exchange rates of the toolbox's services | not served (404) | a header service answers about headers and makes no outbound call for a reader |
| `/getInfo`, `heightBulk` | the height below which the store keeps headers in bulk files (`liveRange.minHeight - 1`) | `0` | every height is served from the one store (D1); the bulk files under `/headers/` are the operator's export, not a tier served from (see [RANGES.md](RANGES.md), "The bulk files") |
| `/getInfo`, `storage`, `bulkIngestors`, `liveIngestors` | the class names of the reference's store and ingestors | `"d1"`; `["upstream-chaintracks"]` when an upstream peer is configured, else `[]`; the configured couriers (`woc`, `arcade`, `bitails` on main, `woc` on test) and `tip-stream` when the push source is bound | the names of this service's own store and sources |
| `/getInfo`, `packages` | `[]` | this crate and bsv-rs at the versions built (as `/health`'s `build.crates`) | the same type, filled |
| `/getInfo`, `sources` and `bulkData` (optional) | each source's last state; the bulk files' read counters | absent | the reference allows their absence; the couriers' state is `rungTips`, `lastSeenHeight` and `lastSyncError` |
| `/getInfo`, `?wait=` | waits up to its maximum before answering | ignored | no request waits |
| `/getHeaders`, the cap | 10,000 by default, set by the operator up to 100,000 | 10,000, fixed | one bound for every deploy |
| `/getHeaders`, the body | the store's headers from `height` | a linked run: it ends before the first height the active chain lacks or whose header does not name the one below it ([RANGES.md](RANGES.md)) | a batch the reference's client accepts (it refuses an unlinked one) |
| `/findChainTipHashHex` on an empty store | `""` | 404 `ERR_NOT_FOUND` | the reference's client reads both as an error |
| `/findHeaderHexForHeight`, `/findHeaderHexForBlockHash` for a header the store does not serve | 200 with no `value` | 404 `ERR_NOT_FOUND` | the reference's client reads a 404 as no header, the same meaning |
| `/findHeaderHexForBlockHash`, what it finds | a header of the live store only | the active header with that hash, at any height | every height is served from the one store |
| `/findHeaderHexForHeight` just above the tip | what the store holds | up to 6 heights above the served tip, the header fetched from the couriers and checked by the node's rules before it is served | a proof of a block mined in the last minute is answered |
| `/getPresentHeight` | from the toolbox's services | the larger of the served tip and the highest tip the couriers answered on the last tick; no outbound call | a reader's request never becomes a request to another service |
| request limits | a rate limit per client address and minute, counted inside the service at an operator's setting (3,000 by default), answered 429 `ERR_RATE_LIMIT` with the seconds left in `Retry-After`; a cap on concurrent requests | the same figure, status, code and words, counted by address (an IPv6 address by its /64) on the platform's rate limiting binding, per Cloudflare location and approximate, with `Retry-After: 60`; a second budget for ranges, streams and bulk files, one for the read-through above the tip and one for calls with no address ([BUDGET.md](BUDGET.md), "The request budgets"); each request bounded in statements and rows | a Worker runs as many instances, so the count is the platform's; a request's cost is its own reads |

## Members and routes that are this service's own

The reference has none of these; a reference client never asks for them.

- `/getInfo` members: `headerCount`, `isSyncing`, `storageType`,
  `lastSyncedAt`, `lastSyncedHeight`, `rungTips`, and, when present,
  `lastPassAt`, `linkState`, `tipAnnounceFailures`, `tipAnnounceStuckTotal`,
  `tipAnnounceSchemaFault`, `liveLagBlocks`, `lastSeenHeight`, `lastSeenAt`,
  `lastSyncError`, `lastSyncErrorAt`, `syncSchemaFault`, `validatedHeight`,
  `validationComplete`, `validationFault`, `servedHeight` (the height the
  routes serve; `heightLive` is the stored tip's). `headerCount` is the span
  of the row ids, equal to the number of header rows while no row is removed.
- Routes: `/health`, `/currentHeight`, `/isValidRootForHeight`; the `/v2/`
  and `/chaintracks/v2/` views (`/network`, `/tip`, `/header/height/<h>`,
  `/header/hash/<hash>`, `/headers`, each with `.bin` where it applies, and
  the streams `/tip/stream`, `/reorg/stream`); the chain-event feed
  (`/events`, `/events/stream`; [CHAIN-EVENTS.md](CHAIN-EVENTS.md)); the bulk
  files under `/headers/`; the operator's `/admin/` routes (token gated).

| a route of this service's own | what it answers | its bound | how it is counted |
|---|---|---|---|
| `POST /findHeaderHexForHeights`, body `{"heights":[...]}` | `{"status":"success","value":[{"height":...,"hex":"..."}]}`, ascending: the 80-byte header of each height the best chain holds, and no element for a height it does not hold | 1 to 1,000 heights and 65,536 bytes a body, else 400 `ERR_INVALID_HEIGHTS`; heights at most 6 above the tip are read through once for the call, up to the highest of them | once a call, as one `/findHeaderHexForHeight`; the read-through once on `READ_THROUGH_BUDGET`, past which those heights are absent and the call is answered ([BUDGET.md](BUDGET.md), "The request budgets") |

- The v2 range path keeps its own parameters ([RANGES.md](RANGES.md)): a
  count above 10,000 is answered as 10,000; a missing or non-numeric height,
  or a count that is missing, non-numeric or below 1, is 400
  `ERR_INVALID_PARAMS`.
