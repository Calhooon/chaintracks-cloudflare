# The range routes: the contract

A consumer that keeps its own copy of the chain reads it here by height, a
range at a time, then follows the chain-event feed by page
([CHAIN-EVENTS.md](CHAIN-EVENTS.md), "Feed 2: retention and the floor").
This page is what the range routes answer. A change to any line of it is a
change of the contract and is named in the changelog.

## The routes

| route | answer |
|---|---|
| `GET /chaintracks/v2/headers?height=H&count=N` (also `/v2/headers`, and either with `.bin`) | the bytes, `Content-Type: application/octet-stream`, with `X-Start-Height` and `X-Header-Count` |
| `GET /getHeaders?height=H&count=N` | `{"status":"success","value":"<hex>"}`: the same bytes as hex (the reference service's route and shape) |

Both read the same rows the same way; only the wrapping differs. The v2 path
answers bytes whether or not it ends in `.bin`.

## What the body is

1. **80 bytes a header**, the block header's own serialization, nothing
   between headers and nothing after the last.
2. **Consecutive heights from `H`**, in height order: the first header is at
   `H`, the k-th at `H + k - 1`.
3. **The active chain only**: at each height the header the height routes
   serve (`/v2/header/height/<h>`, `/findHeaderHexForHeight`), and before the
   store's re-validation is complete, nothing above the height it has passed.
4. **A linked run**: each header names the one before it as its parent. The
   run ends before the first height the active chain does not hold, or whose
   served header does not name the header below it. A range never carries a
   hole; a short answer means the run ended there, and `/getInfo`'s
   `linkState` names the heights whose link is broken.

## The limits

- **The cap is 10,000 headers.** On the v2 path a `count` above it is
  answered as 10,000. `/getHeaders` reads its parameters as the reference
  service does: `height` 0 through 2147483647, `count` 1 through 10,000, each
  given once in plain decimal, the last height asked within 2147483647;
  anything else is 400 `ERR_INVALID_PARAMETER`.
- **A count past the tip ends at the tip.** `X-Header-Count` says how many
  headers came, always `body length / 80`; it is at most the count asked.
- **A start above the tip** answers 200 with an empty body and
  `X-Header-Count: 0` (`"value": ""` on `/getHeaders`).
- **A range of more than 100 headers draws on a budget**: 20 a minute for one
  caller address in the example configuration. Past it the answer is 429
  `ERR_RATE_LIMIT` with `Retry-After: 60`, on every range route; a copy of the
  chain waits and asks again ([BUDGET.md](BUDGET.md), "The request budgets").
- On the v2 path a missing or non-numeric `height`, or a `count` that is
  missing, non-numeric or below 1, answers 400 `ERR_INVALID_PARAMS`.
- **Lifetimes** are CHAIN-EVENTS.md's, "The header routes' lifetimes": a
  range that reaches within 400 heights of the served tip is never answered
  with a cacheable lifetime. A range is settled, and may be kept at the edge,
  only when it is whole (`X-Header-Count` equal to the count asked, after the 10,000 cap) and its
  last height is below that line.

## Its cost

Two D1 queries a call: the served ceiling with the tip (one row), and the
active rows in `[H, H + count)` through the `(is_active, height)` index,
about `count` rows. Copying the chain at the cap is one call per 10,000 heights,
once; after it a consumer asks only above its own tip, a few rows a block.
The bulk files under `/headers/` (100,000 headers a file, written by the
operator's export, which refuses a file with a hole) are served from R2 and
read no D1 row.

## The bulk files

The bulk files are not a contract a consumer may take history from: the
operator writes them when it runs the export, so they may end anywhere below
the tip, and nothing this service answers says where they end
(`/getInfo`'s `heightBulk` is 0, every height being served from the one
store). A consumer takes its history from the range routes above.
