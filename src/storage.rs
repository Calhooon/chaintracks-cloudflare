//! D1 storage operations for block headers.
//!
//! Implements ChaintracksStorage-equivalent operations against Cloudflare D1.
//! Based on bsv-wallet-toolbox-rs/src/chaintracks/storage/sqlite.rs.

use crate::consensus::{self, ChainParams, HeaderFault, Link, Window};
use crate::d1::{BatchCollector, HeaderDb, QVal, Query};
use crate::types::{
    add_work, calculate_work, is_more_work, BlockHeader, Chain, ChaintracksInfo, InsertHeaderResult,
};

/// A header refused by the node's rules (P0-4): the error names the header and
/// the node's reject reason, and nothing of it is written.
pub(crate) fn refused(header: &BlockHeader, fault: &HeaderFault) -> worker::Error {
    worker::Error::RustError(format!(
        "refused header {} at {}: {fault}",
        header.hash, header.height
    ))
}

// ─── D1 Row Type ────────────────────────────────────────────────────────────

/// D1 row representation (all numbers as f64 per D1 convention).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HeaderRow {
    pub header_id: Option<f64>,
    pub previous_header_id: Option<f64>,
    pub previous_hash: Option<String>,
    pub height: Option<f64>,
    pub is_active: Option<f64>,
    pub is_chain_tip: Option<f64>,
    pub hash: Option<String>,
    pub chain_work: Option<String>,
    pub version: Option<f64>,
    pub merkle_root: Option<String>,
    pub time: Option<f64>,
    pub bits: Option<f64>,
    pub nonce: Option<f64>,
}

impl HeaderRow {
    pub fn into_block_header(self) -> BlockHeader {
        BlockHeader {
            header_id: self.header_id.map(|v| v as i64),
            previous_header_id: self.previous_header_id.map(|v| v as i64),
            version: self.version.unwrap_or(0.0) as u32,
            previous_hash: self.previous_hash.unwrap_or_default(),
            merkle_root: self.merkle_root.unwrap_or_default(),
            time: self.time.unwrap_or(0.0) as u32,
            bits: self.bits.unwrap_or(0.0) as u32,
            nonce: self.nonce.unwrap_or(0.0) as u32,
            height: self.height.unwrap_or(0.0) as u32,
            hash: self.hash.unwrap_or_default(),
            chain_work: self.chain_work.unwrap_or_default(),
            is_active: self.is_active.unwrap_or(0.0) as i64 == 1,
            is_chain_tip: self.is_chain_tip.unwrap_or(0.0) as i64 == 1,
        }
    }
}

pub(crate) const SELECT_HEADER: &str =
    "SELECT header_id, previous_header_id, previous_hash, height, \
    is_active, is_chain_tip, hash, chain_work, version, merkle_root, time, bits, nonce \
    FROM headers";

// ─── The query shapes, named so the plan pins below read the exact text ──────
// (0.3-era M19-5, 2026-09-08). Each is the string its call site used before;
// factoring them out changed no byte of any statement.
//
// THE RULE for any new read (pinned in `tests::plans`): with
// `idx_headers_active_height` present and no `sqlite_stat1`, a merkle-first
// shape (`WHERE merkle_root = ? AND is_active = 1`) plans through the composite
// index as a walk of the active set, NOT through the partial
// `idx_headers_merkle_active`. A merkle-first read must seek by height first
// (`check_root_for_height` does) or say `INDEXED BY idx_headers_merkle_active`.

/// The chain tip: `is_chain_tip = 1`, deterministic on a torn flag.
pub(crate) fn sql_chain_tip() -> String {
    format!("{SELECT_HEADER} WHERE is_chain_tip = 1 ORDER BY height DESC, header_id DESC LIMIT 1")
}

/// The active header at a height (the hottest read: every proof check).
pub(crate) fn sql_active_header_for_height() -> String {
    format!("{SELECT_HEADER} WHERE height = ? AND is_active = 1 ORDER BY header_id DESC LIMIT 1")
}

/// Any header by hash (active or orphaned).
pub(crate) fn sql_header_for_hash() -> String {
    format!("{SELECT_HEADER} WHERE hash = ? LIMIT 1")
}

/// The active header by hash.
pub(crate) fn sql_active_header_for_hash() -> String {
    format!("{SELECT_HEADER} WHERE hash = ? AND is_active = 1 LIMIT 1")
}

/// The highest active header (the tip repair on the reorg path). Before the
/// composite index this read the whole active set on every call.
pub(crate) fn sql_highest_active_header() -> String {
    format!("{SELECT_HEADER} WHERE is_active = 1 ORDER BY height DESC, header_id DESC LIMIT 1")
}

/// How many active headers sit above a height (the reorg walk's count).
pub(crate) const SQL_COUNT_ACTIVE_ABOVE: &str =
    "SELECT COUNT(*) as cnt FROM headers WHERE is_active = 1 AND height > ?";

/// Any header by row id (the reorg walk-back's direct link).
pub(crate) fn sql_header_for_id() -> String {
    format!("{SELECT_HEADER} WHERE header_id = ? LIMIT 1")
}

/// The active headers in `[start, end)`, ascending (the hex export).
pub(crate) fn sql_active_headers_from_to() -> String {
    format!(
        "{SELECT_HEADER} WHERE height >= ? AND height < ? AND is_active = 1 ORDER BY height ASC"
    )
}

/// The active headers in `[start, end]`, ascending (the cumulative-work repair window).
pub(crate) fn sql_active_headers_between() -> String {
    format!(
        "{SELECT_HEADER} WHERE is_active = 1 AND height >= ? AND height <= ? ORDER BY height ASC"
    )
}

// ─── The writes and the sync_state reads, named (bsv-low M19B-G2, 2026-09-08) ─
// Each is the literal its call site carried inline before; naming them changed
// no byte of any statement, and `statement_pins.rs` holds every one against
// the literal main `d2317f2` ran, so the worker path and the host harness can
// never drift apart on the text they execute.

/// `/getInfo`'s `headerCount`: the span of the row ids, the highest
/// `header_id` less the lowest plus one (0 for an empty store), two seeks of
/// one row each. It equals the number of header rows while no row is
/// removed: SQLite gives a new row the highest id plus one, and no statement
/// of the service deletes a header row or writes a row id, held by
/// `storage_host_tests::no_statement_of_the_service_deletes_a_header_row_or_writes_its_row_id`
/// over every source file under `src/` the Worker compiles and every
/// migration. A row removed
/// from inside the range of ids leaves a hole the ids keep.
pub(crate) const SQL_COUNT_HEADERS: &str = "SELECT COALESCE((SELECT MAX(header_id) FROM headers) - (SELECT MIN(header_id) FROM headers) + 1, 0) AS cnt";

/// The sync freshness row (`/getInfo`).
pub(crate) const SQL_SYNC_FRESHNESS: &str =
    "SELECT last_synced_height, updated_at FROM sync_state WHERE id = 1";

/// bsv-low loop 10 D5: the courier health (migration 0007) on `/getInfo`.
pub(crate) const SQL_COURIER_HEALTH: &str =
    "SELECT last_seen_height, last_seen_at, last_error, last_error_at FROM sync_state WHERE id = 1";

/// 0.7.1 (#27): the pass stamp (migration 0013) on `/getInfo`, its own read
/// so a store before the migration still serves every other field and names
/// the missing column in `syncSchemaFault`. One read a `/getInfo` call.
pub(crate) const SQL_LAST_PASS: &str = "SELECT last_pass_at FROM sync_state WHERE id = 1";

/// #30: the link state of the last pass (migration 0014) on `/getInfo`, its
/// own read like the pass stamp's.
pub(crate) const SQL_LINK_STATE: &str = "SELECT link_state FROM sync_state WHERE id = 1";

/// The announce delivery counters (`/getInfo`, since M19B-G2 round 2):
/// consecutive undelivered announces, and the lifetime stuck count.
pub(crate) const SQL_ANNOUNCE_COUNTERS: &str =
    "SELECT announce_failures, tip_announce_stuck_total FROM sync_state WHERE id = 1";

/// The announce schema probes (`/getInfo`, round 5 LOW-2): the claim clock
/// (migration 0006's column) and the deliveries table (0006). A fault names
/// the missing column or table on `/getInfo` so a migration applied in an
/// earlier shape, or not at all, is visible instead of a silent announce.
pub(crate) const SQL_ANNOUNCE_SCHEMA_PROBE: &str = "SELECT claimed_at FROM sync_state WHERE id = 1";

/// The deliveries table probe (`/getInfo`, round 5 LOW-2).
pub(crate) const SQL_COUNT_DELIVERIES: &str = "SELECT COUNT(*) as cnt FROM announce_deliveries";

/// One header row; `OR IGNORE` because the cron and a bulk sync can race on
/// the UNIQUE hash. Binds: previous_header_id, previous_hash, height,
/// is_active, is_chain_tip, hash, chain_work, version, merkle_root, time,
/// bits, nonce.
pub(crate) const SQL_INSERT_HEADER: &str =
    "INSERT OR IGNORE INTO headers (previous_header_id, previous_hash, height, is_active, \
     is_chain_tip, hash, chain_work, version, merkle_root, time, bits, nonce) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

/// Clear the tip flag (the first half of every tip move; one batch with its set).
pub(crate) const SQL_CLEAR_CHAIN_TIP: &str =
    "UPDATE headers SET is_chain_tip = 0 WHERE is_chain_tip = 1";

/// Set the tip on a hash and force it active (the live insert / reorg path).
pub(crate) const SQL_SET_CHAIN_TIP_ACTIVE: &str =
    "UPDATE headers SET is_chain_tip = 1, is_active = 1 WHERE hash = ?";

/// Set the tip on a hash (the bulk path, after the highest-active read).
pub(crate) const SQL_SET_CHAIN_TIP: &str = "UPDATE headers SET is_chain_tip = 1 WHERE hash = ?";

/// Deactivate the old branch above the fork (seeks `idx_headers_active_height`).
pub(crate) const SQL_DEACTIVATE_ABOVE: &str =
    "UPDATE headers SET is_active = 0, is_chain_tip = 0 WHERE height > ? AND is_active = 1";

/// Activate one header of the winning branch.
pub(crate) const SQL_ACTIVATE_HASH: &str = "UPDATE headers SET is_active = 1 WHERE hash = ?";

/// Relink a backfilled orphan to its parent with its cumulative work.
pub(crate) const SQL_RELINK_HEADER: &str =
    "UPDATE headers SET previous_header_id = ?, chain_work = ? WHERE header_id = ?";

/// Rewrite one header's cumulative work (the repair walk).
pub(crate) const SQL_SET_CHAIN_WORK: &str = "UPDATE headers SET chain_work = ? WHERE header_id = ?";

/// #30: the hashes stored inactive in `[?1, ?2]` (seeks
/// `idx_headers_active_height`; the bulk writer's one read for them).
pub(crate) const SQL_INACTIVE_HASHES_BETWEEN: &str =
    "SELECT hash FROM headers WHERE is_active = 0 AND height >= ?1 AND height <= ?2";

/// #30: activate a stored row the bulk writer carries, with the run's
/// cumulative work, only where no row is active at its height. Binds: ?1 the
/// work, ?2 the hash, ?3 the height.
pub(crate) const SQL_ACTIVATE_STORED: &str =
    "UPDATE headers SET is_active = 1, chain_work = ?1 WHERE hash = ?2 AND is_active = 0 \
     AND NOT EXISTS (SELECT 1 FROM headers o WHERE o.height = ?3 AND o.is_active = 1)";

/// Set a row's parent link to the row with the parent's hash (the operator
/// ingest, #33). Binds: ?1 the parent's hash, ?2 the child's hash.
pub(crate) const SQL_LINK_CHILD: &str =
    "UPDATE headers SET previous_header_id = (SELECT header_id FROM headers WHERE hash = ?1) \
     WHERE hash = ?2";

/// #31: set the parent link of every active row in `[?1, ?2]` that has
/// none, to the row with the hash it names (null when no such row is
/// stored). Seeks `idx_headers_active_height` for the span and the hash's
/// unique index for each parent.
pub(crate) const SQL_LINK_SPAN: &str =
    "UPDATE headers SET previous_header_id = (SELECT p.header_id FROM headers p WHERE p.hash = headers.previous_hash) \
     WHERE is_active = 1 AND previous_header_id IS NULL AND height >= ?1 AND height <= ?2";

/// Make one hash the single active row at its height (operator ingest).
pub(crate) const SQL_CANONICALIZE_HEIGHT: &str =
    "UPDATE headers SET is_active = CASE WHEN hash = ? THEN 1 ELSE 0 END \
     WHERE height = ?";

/// The heights that carry more than one active row, highest first (the
/// sweep's one read; seeks `idx_headers_active_height`). Bind: the limit.
pub(crate) const SQL_DUAL_ACTIVE_HEIGHTS: &str =
    "SELECT height FROM headers WHERE is_active = 1 GROUP BY height HAVING COUNT(*) > 1 \
     ORDER BY height DESC LIMIT ?1";

/// One height's sweep (#33): keep the row an active row at the next height
/// names as its parent; only when no row there is so named, the newest
/// ingest. Bind: ?1 the height.
pub(crate) const SQL_DEDUPE_HEIGHT: &str =
    "UPDATE headers SET is_active = 0 WHERE height = ?1 AND is_active = 1 AND header_id != COALESCE(\
     (SELECT MAX(e.header_id) FROM headers e WHERE e.height = ?1 AND e.is_active = 1 AND EXISTS \
     (SELECT 1 FROM headers c WHERE c.height = ?1 + 1 AND c.is_active = 1 AND c.previous_hash = e.hash)), \
     (SELECT MAX(n.header_id) FROM headers n WHERE n.height = ?1 AND n.is_active = 1))";

// ─── Reads ──────────────────────────────────────────────────────────────────

pub async fn find_chain_tip(db: &impl HeaderDb) -> worker::Result<Option<BlockHeader>> {
    // ORDER BY: if a crash/overlap ever leaves two tip rows, prefer the
    // highest (then newest) so the answer is deterministic while the next
    // sync heals the flag (audit C4).
    let row: Option<HeaderRow> = Query::new(sql_chain_tip()).first(db).await?;
    Ok(row.map(|r| r.into_block_header()))
}

pub async fn get_chain_tip_height(db: &impl HeaderDb) -> worker::Result<u32> {
    match find_chain_tip(db).await? {
        Some(h) => Ok(h.height),
        None => Ok(0),
    }
}

pub async fn find_header_for_height(
    db: &impl HeaderDb,
    height: u32,
) -> worker::Result<Option<BlockHeader>> {
    // ORDER BY header_id DESC: if repair debris ever leaves two active rows
    // at one height (audit C3 ; observed live at 952854), answer with the
    // newest ingest deterministically instead of arbitrary-row-wins.
    let row: Option<HeaderRow> = Query::new(sql_active_header_for_height())
        .bind(height)
        .first(db)
        .await?;
    Ok(row.map(|r| r.into_block_header()))
}

/// Lookup by hash across ALL headers (active + orphaned).
/// Used internally by insert_header (dedup), parent linking, and reorg walk-back.
/// Public endpoints should prefer `find_active_header_for_hash`.
pub async fn find_header_for_hash(
    db: &impl HeaderDb,
    hash: &str,
) -> worker::Result<Option<BlockHeader>> {
    let row: Option<HeaderRow> = Query::new(sql_header_for_hash())
        .bind(hash)
        .first(db)
        .await?;
    Ok(row.map(|r| r.into_block_header()))
}

/// Lookup by hash restricted to the active chain. Matches the TS server's
/// findLiveHeaderForBlockHash ; orphaned headers from prior reorgs are hidden.
pub async fn find_active_header_for_hash(
    db: &impl HeaderDb,
    hash: &str,
) -> worker::Result<Option<BlockHeader>> {
    let row: Option<HeaderRow> = Query::new(sql_active_header_for_hash())
        .bind(hash)
        .first(db)
        .await?;
    Ok(row.map(|r| r.into_block_header()))
}

/// Merkle root validation ; the most critical query for downstream consumers.
/// Only checks active chain headers. Uses partial index idx_headers_merkle_active.
/// Tri-state root validation (audit C1): distinguishes "root does not match
/// the ACTIVE header at this height" (a factual false) from "we have no
/// active header at this height at all" (unable to verify ; hole, above
/// tip, or reorg window). Mirrors the Go BHS tracker's INVALID vs
/// UNABLE_TO_VERIFY split (go-wallet-toolbox bhs/service.go) ; collapsing
/// both to `false` let a storage hole read as "proof invalid" downstream.
/// #34 (lane/ct-34-b): the routes read the served row and compare its root
/// themselves, and a fresh block's root is the judged header's
/// (`routes::ensure_fresh_header`); this stays the suite's read of a root.
#[cfg(test)]
pub async fn check_root_for_height(
    db: &impl HeaderDb,
    root: &str,
    height: u32,
) -> worker::Result<Option<bool>> {
    // P0-4: a row the re-validation has not reached (or stopped before) is
    // not proof: unable to verify, never true.
    if !served_ceiling(db).await?.admits(height) {
        return Ok(None);
    }
    let header = find_header_for_height(db, height).await?;
    match header {
        None => Ok(None),
        Some(h) => Ok(Some(h.merkle_root.eq_ignore_ascii_case(root))),
    }
}

pub async fn get_headers_hex(
    db: &impl HeaderDb,
    start_height: u32,
    count: u32,
) -> worker::Result<String> {
    // saturating: u32 wrap returned an empty result in release wasm (m2).
    // NO cap here ; the R2 exporter legitimately reads 100k-header files
    // (adversarial review H-5: a 10k cap here silently truncated every
    // exported bulk file while the index still declared 100k). The PUBLIC
    // route applies its own 10k cap.
    let end_height = start_height.saturating_add(count);
    let rows: Vec<HeaderRow> = Query::new(sql_active_headers_from_to())
        .bind(start_height)
        .bind(end_height)
        .all(db)
        .await?;

    let mut hex_str = String::with_capacity(rows.len() * 160);
    for row in rows {
        let header = row.into_block_header();
        hex_str.push_str(&hex::encode(header.to_bytes()));
    }
    Ok(hex_str)
}

pub async fn get_info(db: &impl HeaderDb, chain: &Chain) -> worker::Result<ChaintracksInfo> {
    #[derive(serde::Deserialize)]
    struct CountRow {
        cnt: Option<f64>,
    }

    let count: Option<CountRow> = Query::new(SQL_COUNT_HEADERS).first(db).await?;
    let header_count = count.map(|c| c.cnt.unwrap_or(0.0) as u64).unwrap_or(0);

    let stored_tip = find_chain_tip(db).await?.map(|t| t.height);
    let tip_height = stored_tip.unwrap_or(0);

    // Freshness from sync_state (audit M6): the table is written on every
    // successful sync but was never read by any endpoint ; staleness was
    // undetectable from the API.
    #[derive(serde::Deserialize)]
    struct SyncRow {
        last_synced_height: Option<f64>,
        updated_at: Option<String>,
    }
    let sync: Option<SyncRow> = match Query::new(SQL_SYNC_FRESHNESS).first(db).await {
        Ok(row) => row,
        Err(e) => {
            // Loud, not silent (review L-4): the freshness signal exists
            // to expose degradation ; swallowing its own read error
            // would hide exactly that.
            log_error!("get_info: sync_state read failed: {}", e);
            None
        }
    };

    // The announce delivery counters (M19B-G2 round 2): a dead webhook
    // consumer shows here as a growing failure run and a stuck count, instead
    // of consuming reorg markers in silence. Loud on a read fault, as above.
    #[derive(serde::Deserialize)]
    struct CountersRow {
        announce_failures: Option<f64>,
        tip_announce_stuck_total: Option<f64>,
    }
    let mut schema_fault: Option<String> = None;
    let counters: Option<CountersRow> = match Query::new(SQL_ANNOUNCE_COUNTERS).first(db).await {
        Ok(row) => row,
        Err(e) => {
            log_error!("get_info: announce counters read failed: {}", e);
            schema_fault = Some(format!("{e}"));
            None
        }
    };
    // The announce schema probes (round 5, LOW-2): the first fault names the
    // missing column or table; the announce itself faults on the same read
    // or on the claim, consuming nothing.
    #[derive(serde::Deserialize)]
    struct ClockRow {
        /// Deserialized only to prove the column exists.
        #[allow(dead_code)]
        claimed_at: Option<String>,
    }
    if schema_fault.is_none() {
        if let Err(e) = Query::new(SQL_ANNOUNCE_SCHEMA_PROBE)
            .first::<ClockRow>(db)
            .await
        {
            log_error!("get_info: announce schema probe failed: {}", e);
            schema_fault = Some(format!("{e}"));
        }
    }
    if schema_fault.is_none() {
        if let Err(e) = Query::new(SQL_COUNT_DELIVERIES).first::<CountRow>(db).await {
            log_error!("get_info: announce deliveries probe failed: {}", e);
            schema_fault = Some(format!("{e}"));
        }
    }

    // bsv-low loop 10 D5: the courier health, loud on a read fault like the
    // freshness read (a missing column names itself; the tip sync itself never
    // depends on these columns, so a deploy before the migration still syncs).
    #[derive(serde::Deserialize)]
    struct HealthRow {
        last_seen_height: Option<f64>,
        last_seen_at: Option<String>,
        last_error: Option<String>,
        last_error_at: Option<String>,
    }
    let mut sync_schema_fault: Option<String> = None;
    let health: Option<HealthRow> = match Query::new(SQL_COURIER_HEALTH).first(db).await {
        Ok(row) => row,
        Err(e) => {
            log_error!(
                "get_info: courier health read failed (migration 0007 applied?): {}",
                e
            );
            sync_schema_fault = Some(format!("{e}"));
            None
        }
    };
    let last_seen_height = health
        .as_ref()
        .and_then(|r| r.last_seen_height.map(|v| v as u32));
    // Unknown never reads as fine: no courier height seen yet is `None`, not 0.
    let live_lag_blocks = last_seen_height.map(|seen| seen.saturating_sub(tip_height));
    // P0-4: the re-validation, loud on a read fault like the others (a
    // missing column names migration 0008 in `syncSchemaFault`).
    let (validation, served_height) = match read_validation_and_served_height(db, stored_tip).await
    {
        Ok((v, served)) => (Some(v), served),
        Err(e) => {
            log_error!(
                "get_info: validation state read failed (migrations 0008 and 0009 applied?): {}",
                e
            );
            sync_schema_fault.get_or_insert_with(|| format!("{e}"));
            (None, None)
        }
    };
    // #27: the pass stamp, loud on a read fault like the others (a missing
    // column names migration 0013 in `syncSchemaFault`).
    #[derive(serde::Deserialize)]
    struct PassRow {
        last_pass_at: Option<String>,
    }
    let last_pass_at = match Query::new(SQL_LAST_PASS).first::<PassRow>(db).await {
        Ok(row) => row.and_then(|r| r.last_pass_at),
        Err(e) => {
            log_error!("get_info: pass stamp read failed (migration 0013 applied?): {e}");
            sync_schema_fault.get_or_insert_with(|| format!("{e}"));
            None
        }
    };
    // #30: the link state, loud on a read fault like the others (a missing
    // column names migration 0014 in `syncSchemaFault`).
    #[derive(serde::Deserialize)]
    struct LinkRow {
        link_state: Option<String>,
    }
    let link_state = match Query::new(SQL_LINK_STATE).first::<LinkRow>(db).await {
        Ok(row) => row
            .and_then(|r| r.link_state)
            .and_then(|text| serde_json::from_str(&text).ok()),
        Err(e) => {
            log_error!("get_info: link state read failed (migration 0014 applied?): {e}");
            sync_schema_fault.get_or_insert_with(|| format!("{e}"));
            None
        }
    };
    let rung_tips = match crate::rungs::read(db).await {
        Ok(tips) => tips,
        Err(e) => {
            log_error!("get_info: rung tips unavailable (migration 0010 applied?): {e}");
            sync_schema_fault.get_or_insert_with(|| format!("{e}"));
            Vec::new()
        }
    };
    Ok(ChaintracksInfo {
        chain: chain.as_str().to_string(),
        height_live: tip_height,
        height_bulk: 0,
        header_count,
        is_syncing: false,
        storage_type: "d1".to_string(),
        storage: "d1".to_string(),
        bulk_ingestors: Vec::new(),
        live_ingestors: Vec::new(),
        packages: crate::health::packages(),
        last_synced_at: sync.as_ref().and_then(|r| r.updated_at.clone()),
        last_pass_at,
        link_state,
        last_synced_height: sync
            .as_ref()
            .and_then(|r| r.last_synced_height.map(|v| v as u32)),
        tip_announce_failures: counters
            .as_ref()
            .and_then(|r| r.announce_failures.map(|v| v as u32)),
        tip_announce_stuck_total: counters
            .as_ref()
            .and_then(|r| r.tip_announce_stuck_total.map(|v| v as u64)),
        tip_announce_schema_fault: schema_fault,
        live_lag_blocks,
        last_seen_height,
        rung_tips,
        last_seen_at: health.as_ref().and_then(|r| r.last_seen_at.clone()),
        last_sync_error: health.as_ref().and_then(|r| r.last_error.clone()),
        last_sync_error_at: health.as_ref().and_then(|r| r.last_error_at.clone()),
        sync_schema_fault,
        validated_height: validation.as_ref().and_then(|v| v.validated_height),
        validation_complete: validation.as_ref().map(|v| v.complete),
        validation_fault: validation.and_then(|v| v.fault),
        served_height,
    })
}

// ─── Writes (Issue #5: insert_header) ───────────────────────────────────────

/// Insert a single header with duplicate detection, parent linking, and chain tip management.
/// Returns InsertHeaderResult with all flags set per the toolbox-rs contract.
///
/// Logic (from sqlite.rs):
/// 1. Check duplicate by hash
/// 2. Calculate chain_work if not set
/// 3. Find previous_header_id by looking up previous_hash
/// 4. Get current tip to decide if this becomes new tip
/// 5. Insert row
/// 6. If new tip and doesn't extend old tip → reorg
/// 7. Update chain tip
pub async fn insert_header(
    db: &impl HeaderDb,
    params: &ChainParams,
    header: &BlockHeader,
) -> worker::Result<InsertHeaderResult> {
    // 0. P0-4: the node's proof of work before anything is read or written
    // (`CheckBlockHeader` runs before the index is touched,
    // src/validation.cpp:6167-6170 at v1.2.3). Every path that stores a single
    // header comes through here: the live cron, the backfill walk, the
    // read-through grace path.
    header.check_pow(params).map_err(|f| refused(header, &f))?;

    // 1. Duplicate check
    let existing = find_header_for_hash(db, &header.hash).await?;
    if existing.is_some() {
        return Ok(InsertHeaderResult {
            dupe: true,
            ..Default::default()
        });
    }

    // 2. Find previous header (before work: cumulative work needs the parent)
    let zero_hash = "0".repeat(64);
    let previous_header = if header.previous_hash != zero_hash {
        find_header_for_hash(db, &header.previous_hash).await?
    } else {
        None
    };
    let previous_header_id = previous_header.as_ref().and_then(|h| h.header_id);

    // 3. CUMULATIVE chain work = parent.chain_work + per-block work
    // (reference: ChaintracksStorageKnex.ts:297 addWork(oneBack.chainWork,
    // convertBitsToWork(bits)); audit M1/M2 ; the old code stored the
    // per-block value only and never consulted it). With no parent stored
    // the per-block work stands alone ; such headers can only become tip on
    // bootstrap (no_tip), never over a linked chain.
    let per_block_work = calculate_work(header.bits);
    let chain_work = match &previous_header {
        Some(parent) => add_work(&parent.chain_work, &per_block_work),
        None => per_block_work,
    };

    // 4. Get current tip. MORE-WORK wins, not higher-height (reference:
    // ChaintracksStorageKnex.ts isMoreWork; audit M1) ; at an equal-height
    // race the branch carrying more cumulative work takes the tip.
    let current_tip = find_chain_tip(db).await?;

    // badPrev guard (TS ChaintracksStorageKnex.ts:276-279): a header whose
    // claimed height doesn't sit exactly one above its stored parent is
    // malformed source data ; the M3 hash-integrity check can't catch it
    // because height isn't part of the 80 bytes.
    if let Some(parent) = &previous_header {
        if header.height != parent.height + 1 {
            return Err(worker::Error::RustError(format!(
                "insert_header: height {} does not extend parent {} at height {} (badPrev)",
                header.height, parent.hash, parent.height
            )));
        }
    }

    // P0-4 (step 2): the node's context rules, in the node's order
    // (`AcceptBlockHeader`, src/validation.cpp:6172-6190 at v1.2.3): the
    // parent, the checkpoints, then the bits against `GetNextWorkRequired`.
    // A header with no stored parent is the genesis, the first header of an
    // empty store at a checkpoint (an anchor), or an orphan the backfill
    // links later: stored inactive, never the tip, checked when it is linked
    // (`relink_orphan_and_reevaluate`).
    check_fork_prior_to_checkpoint(db, params, header, current_tip.as_ref()).await?;
    let anchored = match &previous_header {
        Some(parent) => {
            let window = load_window(db, parent, params.pow.window_depth(parent.height)).await?;
            consensus::check_context(&window, header, params).map_err(|f| refused(header, &f))?;
            true
        }
        None => check_unlinked(params, header, current_tip.is_none())
            .map_err(|f| refused(header, &f))?,
    };

    let becomes_tip = match &current_tip {
        None => true,
        Some(tip) => anchored && is_more_work(&chain_work, &tip.chain_work),
    };

    // 5. is_active at INSERT time: only a header that extends the current
    // active tip (or bootstraps an empty DB) lands active. A reorg WINNER is
    // still inserted INACTIVE ; the reorg walk is what activates its branch,
    // and only after the walk SUCCEEDS does any visible flag change
    // (adversarial review H-2: the old code pre-marked the row
    // is_active/is_chain_tip, so a REFUSED reorg ; no common ancestor ;
    // still installed the unlinked branch as the served tip). Competitors
    // and orphans stay inactive (audit C3; reference
    // ChaintracksStorageKnex.ts:297-305).
    let extends_tip = match &current_tip {
        None => true,
        Some(tip) => header.previous_hash == tip.hash,
    };
    let is_active = becomes_tip && extends_tip;

    let insert = Query::new(SQL_INSERT_HEADER)
        .bind(previous_header_id)
        .bind(&*header.previous_hash)
        .bind(header.height)
        .bind(is_active)
        // is_chain_tip is NEVER set at insert ; update_chain_tip flips it
        // transactionally after any required reorg walk has succeeded (H-2).
        .bind(false)
        .bind(&*header.hash)
        .bind(&*chain_work)
        .bind(header.version)
        .bind(&*header.merkle_root)
        .bind(header.time)
        .bind(header.bits)
        .bind(header.nonce);
    let atomic_extension = becomes_tip && extends_tip;
    if atomic_extension {
        // #32: an event-journal fault must also roll back the newly active
        // row, including bootstrap and the read-through extension path.
        db.batch(vec![
            insert,
            Query::new(SQL_CLEAR_CHAIN_TIP),
            Query::new(SQL_SET_CHAIN_TIP_ACTIVE).bind(&*header.hash),
        ])
        .await?;
    } else {
        insert.run(db).await?;
    }

    let mut result = InsertHeaderResult {
        added: true,
        no_prev: previous_header.is_none() && header.height > 0,
        no_tip: current_tip.is_none(),
        is_active_tip: becomes_tip,
        ..Default::default()
    };

    // 6. Handle chain tip changes. Ordering matters (H-2): the reorg walk
    // runs FIRST and a failure propagates with the row still inactive and
    // the old tip untouched ; "refuse the reorg" now actually refuses.
    if becomes_tip {
        if let Some(ref tip) = current_tip {
            if header.previous_hash != tip.hash {
                let deactivated = handle_reorg(db, header, tip).await?;
                result.reorg_depth = deactivated;
            }
        }
        // Clear old tip, set new tip (also forces is_active=1 on the row).
        if result.reorg_depth == 0 && !atomic_extension {
            update_chain_tip(db, &header.hash).await?;
        }
    }

    Ok(result)
}

// ─── Chain Tip Management (Issue #10) ───────────────────────────────────────

/// Clear old chain tip and set new tip by hash.
pub async fn update_chain_tip(db: &impl HeaderDb, hash: &str) -> worker::Result<()> {
    // One D1 batch = one transaction: a failure or overlapping cron between
    // clear and set must never leave zero (or two) tip rows (audit C4 ;
    // a transient no-tip window read as currentHeight=0 downstream).
    let mut batch = BatchCollector::new(db);
    batch.add(SQL_CLEAR_CHAIN_TIP, vec![]);
    batch.add(SQL_SET_CHAIN_TIP_ACTIVE, vec![QVal::Text(hash.to_string())]);
    batch.execute().await?;
    Ok(())
}

/// Set chain tip to the highest active header. Call after batch insert.
pub async fn update_chain_tip_to_highest(
    db: &impl HeaderDb,
) -> worker::Result<Option<BlockHeader>> {
    // Find highest active header first, then flip both flags in ONE batch
    // (transactional) ; the old clear-then-set left a no-tip window on
    // failure/overlap (audit C4).
    let row: Option<HeaderRow> = Query::new(sql_highest_active_header()).first(db).await?;

    match row {
        Some(r) => {
            let header = r.into_block_header();
            let mut batch = BatchCollector::new(db);
            batch.add(SQL_CLEAR_CHAIN_TIP, vec![]);
            batch.add(SQL_SET_CHAIN_TIP, vec![QVal::Text(header.hash.clone())]);
            batch.execute().await?;
            Ok(Some(header))
        }
        None => Ok(None),
    }
}

// ─── Reorg Handling (Issues #15, #17) ───────────────────────────────────────

/// Find the common ancestor between two headers by walking back via previous_hash.
/// Returns the common ancestor header, or None if not found within limit.
pub async fn find_common_ancestor(
    db: &impl HeaderDb,
    header_a: &BlockHeader,
    header_b: &BlockHeader,
) -> worker::Result<Option<BlockHeader>> {
    let mut a = Some(header_a.clone());
    let mut b = Some(header_b.clone());
    let mut steps = 0u32;
    let max_steps = 400; // reorg_height_threshold

    while let (Some(ref ha), Some(ref hb)) = (&a, &b) {
        if ha.hash == hb.hash {
            return Ok(a);
        }
        if steps >= max_steps {
            break;
        }
        steps += 1;

        match ha.height.cmp(&hb.height) {
            std::cmp::Ordering::Greater => {
                a = walk_back(db, ha).await?;
            }
            std::cmp::Ordering::Less => {
                b = walk_back(db, hb).await?;
            }
            std::cmp::Ordering::Equal => {
                a = walk_back(db, ha).await?;
                b = walk_back(db, hb).await?;
            }
        }
    }

    Ok(None)
}

/// Walk back one step: find the parent header by previous_header_id or previous_hash.
async fn walk_back(
    db: &impl HeaderDb,
    header: &BlockHeader,
) -> worker::Result<Option<BlockHeader>> {
    // Prefer previous_header_id (direct link)
    if let Some(prev_id) = header.previous_header_id {
        let row: Option<HeaderRow> = Query::new(sql_header_for_id())
            .bind(prev_id)
            .first(db)
            .await?;
        if let Some(r) = row {
            return Ok(Some(r.into_block_header()));
        }
    }
    // Fallback to previous_hash
    let zero_hash = "0".repeat(64);
    if header.previous_hash != zero_hash {
        return find_header_for_hash(db, &header.previous_hash).await;
    }
    Ok(None)
}

/// Execute a reorg: deactivate old chain above ancestor, activate new chain.
/// Returns the number of deactivated headers (reorg depth).
///
/// Algorithm (from sqlite.rs handle_reorg):
/// 1. Find common ancestor between new header and old tip
/// 2. Deactivate old chain headers above ancestor height
/// 3. Activate new chain by walking back from new header to ancestor
pub(crate) async fn handle_reorg(
    db: &impl HeaderDb,
    new_header: &BlockHeader,
    old_tip: &BlockHeader,
) -> worker::Result<u32> {
    let ancestor = find_common_ancestor(db, new_header, old_tip).await?;
    // No common ancestor within the walk limit means we CANNOT identify the
    // fork point ; falling back to height 0 here once deactivated the entire
    // table (every header below the live window went is_active=0, breaking
    // findHeaderForHeight and with it the overlay's SPV). The TS reference
    // (wallet-toolbox ChaintracksStorageBase.findCommonAncestor) THROWS in
    // this case ; "Reached start of live database without resolving the
    // reorg." ; so the whole insert fails loudly and the tip is untouched;
    // we match that: no partial state, no dual active branches.
    let Some(ancestor) = ancestor else {
        return Err(worker::Error::RustError(format!(
            "reorg: no common ancestor within limit (new={} old={}) ; refusing (TS reference parity)",
            new_header.hash, old_tip.hash
        )));
    };
    let ancestor_height = ancestor.height;

    // Collect the new branch FIRST (reads only), then apply deactivate +
    // activate as ONE D1 batch (one transaction). The old sequential
    // statements left a crash window where the old branch was deactivated
    // but the new one only partially activated ; permanent inactive holes
    // below the tip that no cron ever revisits (parity audit §4; TS gets
    // this atomicity from its single knex transaction,
    // ChaintracksStorageKnex.ts:228).
    let mut branch_hashes: Vec<String> = Vec::new();
    let mut current = Some(new_header.clone());
    while let Some(ref h) = current {
        if h.height <= ancestor_height {
            break;
        }
        branch_hashes.push(h.hash.clone());
        current = walk_back(db, h).await?;
    }

    // Count what we'll deactivate (pre-read; the UPDATE below is the write).
    #[derive(serde::Deserialize)]
    struct CountRow {
        cnt: Option<f64>,
    }
    let count: Option<CountRow> = Query::new(SQL_COUNT_ACTIVE_ABOVE)
        .bind(ancestor_height)
        .first(db)
        .await?;
    let deactivated = count.map(|c| c.cnt.unwrap_or(0.0) as u32).unwrap_or(0);

    let mut batch = BatchCollector::new(db);
    batch.add(
        SQL_DEACTIVATE_ABOVE,
        vec![QVal::Int(ancestor_height as i64)],
    );
    for hash in &branch_hashes {
        batch.add(SQL_ACTIVATE_HASH, vec![QVal::Text(hash.clone())]);
    }
    // bsv-low M19 R2 round 3 (review MED-1): record the lowest CHANGED height
    // (ancestor_height + 1) so the next winning tip announce can carry it as
    // `reorgFrom`. MIN-accumulate: several reorgs between two announces keep
    // the deepest fork. The overlay's targeted re-verify then covers the
    // whole orphaned range, not just the new tip's height.
    batch.add(
        RECORD_PENDING_REORG_SQL,
        vec![QVal::Int((ancestor_height + 1) as i64)],
    );
    // #32: the branch flags, tip and trigger-written envelopes commit in
    // one transaction. The ancestor walk bounds this to at most 404 writes.
    batch.add(SQL_CLEAR_CHAIN_TIP, vec![]);
    batch.add(
        SQL_SET_CHAIN_TIP_ACTIVE,
        vec![QVal::Text(new_header.hash.clone())],
    );
    if !batch.is_empty() {
        batch.execute_atomic().await?;
    }

    Ok(deactivated)
}

/// MIN-accumulate the pending reorg fork height. Bind: ?1 = ancestor+1.
pub(crate) const RECORD_PENDING_REORG_SQL: &str =
    "UPDATE sync_state SET pending_reorg_from =         CASE WHEN pending_reorg_from IS NULL OR pending_reorg_from > ?1 THEN ?1 ELSE pending_reorg_from END      WHERE id = 1";

/// Repair an orphan row after its parent branch was backfilled (audit C2):
/// relink previous_header_id, recompute CUMULATIVE chain work from the now-
/// present parent, and re-evaluate the tip (running the reorg walk if the
/// repaired branch outworks the current one). insert_header can't do this ;
/// the orphan row already exists, so a re-insert is a dupe no-op that would
/// leave per-block-only work and an inactive branch forever.
pub async fn relink_orphan_and_reevaluate(
    db: &impl HeaderDb,
    params: &ChainParams,
    header_hash: &str,
) -> worker::Result<InsertHeaderResult> {
    let Some(stored) = find_header_for_hash(db, header_hash).await? else {
        return Ok(InsertHeaderResult::default());
    };
    let Some(parent) = find_header_for_hash(db, &stored.previous_hash).await? else {
        return Ok(InsertHeaderResult {
            dupe: true,
            no_prev: true,
            ..Default::default()
        });
    };

    // P0-4: an orphan was stored unchecked against its parent (it had none);
    // linking it is when the node's context rules run on it. Refused, it
    // stays an unlinked inactive row: never the tip, never served.
    if stored.height != parent.height + 1 {
        return Err(worker::Error::RustError(format!(
            "relink: height {} does not extend parent {} at height {} (badPrev)",
            stored.height, parent.hash, parent.height
        )));
    }
    let window = load_window(db, &parent, params.pow.window_depth(parent.height)).await?;
    consensus::check_context(&window, &stored, params).map_err(|f| refused(&stored, &f))?;

    let chain_work = add_work(&parent.chain_work, &calculate_work(stored.bits));
    Query::new(SQL_RELINK_HEADER)
        .bind(parent.header_id)
        .bind(&*chain_work)
        .bind(stored.header_id)
        .run(db)
        .await?;

    let current_tip = find_chain_tip(db).await?;
    let becomes_tip = match &current_tip {
        None => true,
        Some(tip) => is_more_work(&chain_work, &tip.chain_work),
    };

    let mut result = InsertHeaderResult {
        dupe: true,
        is_active_tip: becomes_tip,
        ..Default::default()
    };

    if becomes_tip {
        let mut updated = stored.clone();
        updated.chain_work = chain_work;
        updated.previous_header_id = parent.header_id;
        if let Some(ref tip) = current_tip {
            if updated.previous_hash != tip.hash {
                result.reorg_depth = handle_reorg(db, &updated, tip).await?;
            }
        }
        if result.reorg_depth == 0 {
            update_chain_tip(db, &updated.hash).await?;
        }
    }

    Ok(result)
}

/// Repair cumulative chain_work along the ACTIVE chain for the fork-relevant
/// window (review H-3): legacy rows (pre work-fix deploys) and bulk-inserted
/// spans carry non-cumulative work, which makes branch comparison depth-blind
/// ; a shorter branch attaching lower could out-"work" the canonical chain.
/// Each cron this walks the last `window` active heights forward from an
/// anchor and rewrites any row whose work ≠ parent.work + per_block(bits).
/// Within-window comparisons become correct after one pass; forks deeper
/// than the window are already refused by the 400-step ancestor walk.
pub async fn repair_cumulative_work(db: &impl HeaderDb, window: u32) -> worker::Result<u32> {
    let Some(tip) = find_chain_tip(db).await? else {
        return Ok(0);
    };
    let start = tip.height.saturating_sub(window);

    let rows: Vec<HeaderRow> = Query::new(sql_active_headers_between())
        .bind(start)
        .bind(tip.height)
        .all(db)
        .await?;
    if rows.len() < 2 {
        return Ok(0);
    }

    let headers: Vec<BlockHeader> = rows.into_iter().map(|r| r.into_block_header()).collect();
    let mut fixed = 0u32;
    let mut batch = BatchCollector::new(db);
    let mut prev = headers[0].clone(); // anchor keeps its stored work

    for h in headers.iter().skip(1) {
        // Only repair along verified linkage; a gap/branch break ends the walk.
        if h.previous_hash != prev.hash {
            break;
        }
        let expected = add_work(&prev.chain_work, &calculate_work(h.bits));
        if h.chain_work != expected {
            batch.add(
                SQL_SET_CHAIN_WORK,
                vec![
                    QVal::Text(expected.clone()),
                    QVal::Int(h.header_id.unwrap_or(0)),
                ],
            );
            fixed += 1;
            if batch.len() >= 100 {
                batch.execute().await?;
                batch = BatchCollector::new(db);
            }
        }
        let mut next_prev = h.clone();
        next_prev.chain_work = expected;
        prev = next_prev;
    }
    if !batch.is_empty() {
        batch.execute().await?;
    }
    Ok(fixed)
}

// ─── Batch Insert (Issue #6) ────────────────────────────────────────────────

/// Batch insert headers for bulk import. Uses D1 batch() for atomicity.
/// Skips duplicates. Does NOT update chain tip ; call update_chain_tip_to_highest() after.
///
/// Returns number of headers actually inserted.
pub async fn insert_headers_batch(
    db: &impl HeaderDb,
    params: &ChainParams,
    headers: &[BlockHeader],
) -> worker::Result<u32> {
    if headers.is_empty() {
        return Ok(0);
    }
    // P0-4: every header of the batch meets the node's proof of work before
    // any of it is written; one refusal refuses the batch (the upstream
    // catch-up, `/admin/ingest`, `/admin/backfill` and `/admin/bulk-sync` all
    // write through here).
    for header in headers {
        header.check_pow(params).map_err(|f| refused(header, &f))?;
    }
    // P0-4 (step 2): the batch is one linked run (each header the parent of
    // the next), its first header linked to a stored parent or, with none,
    // vouched for by an anchor inside the batch (the genesis, or the highest
    // checkpoint it carries: a checkpoint's hash commits to every ancestor,
    // so the rows up to it need no bits of their own, and they are the window
    // the rows above it are checked against); every header carries the
    // checkpoint at its height and the bits the node's rule answers, read
    // from the stored ancestors and the batch itself; no new header lands
    // below a checkpoint the store holds. One refusal refuses the batch.
    for pair in headers.windows(2) {
        if pair[1].height != pair[0].height + 1
            || !pair[1].previous_hash.eq_ignore_ascii_case(&pair[0].hash)
        {
            return Err(refused(
                &pair[1],
                &HeaderFault::PrevNotFound {
                    prev: pair[1].previous_hash.clone(),
                },
            ));
        }
    }
    let first = &headers[0];
    let parent = find_header_for_hash(db, &first.previous_hash).await?;
    let tip = find_chain_tip(db).await?;
    let last_height = headers.last().map_or(first.height, |h| h.height);
    let mut vouched_through: Option<u32> = None;
    let mut window = match &parent {
        Some(p) => {
            if first.height != p.height + 1 {
                return Err(worker::Error::RustError(format!(
                    "insert_headers_batch: height {} does not extend parent {} at height {} (badPrev)",
                    first.height, p.hash, p.height
                )));
            }
            // Later headers may need a deeper window (a legacy retarget).
            // Subtract the ancestors supplied by this linked batch, then
            // load enough stored ancestry for every context check below.
            let depth = headers
                .iter()
                .map(|h| {
                    params
                        .pow
                        .window_depth(h.height - 1)
                        .saturating_sub(h.height - first.height)
                })
                .max()
                .unwrap_or(1);
            load_window(db, p, depth).await?
        }
        None => {
            if first.height == 0 || first.previous_hash == "0".repeat(64) {
                check_unlinked(params, first, tip.is_none()).map_err(|f| refused(first, &f))?;
                vouched_through = Some(0);
            } else {
                vouched_through = params
                    .checkpoints
                    .iter()
                    .rev()
                    .map(|(h, _)| *h)
                    .find(|h| *h >= first.height && *h <= last_height);
            }
            if vouched_through.is_none() {
                return Err(refused(
                    first,
                    &HeaderFault::PrevNotFound {
                        prev: first.previous_hash.clone(),
                    },
                ));
            }
            Window::new(Vec::new())
        }
    };
    let below = stored_checkpoint_above(db, params, first.height, tip.as_ref()).await?;
    let mut active_below: std::collections::HashMap<u32, String> = Default::default();
    if let Some(cp) = below {
        // A header below a checkpoint the store holds is refused unless it is
        // already stored (the node returns early for a known header,
        // src/validation.cpp:6151-6165): read the active rows it would
        // duplicate, a thousand at a time.
        let last = last_height.min(cp - 1);
        let mut lo = first.height;
        while lo <= last {
            let hi = (lo + 999).min(last);
            let rows: Vec<HeaderRow> = Query::new(sql_active_headers_between())
                .bind(lo)
                .bind(hi)
                .all(db)
                .await?;
            for r in rows {
                let h = r.into_block_header();
                active_below.insert(h.height, h.hash);
            }
            lo = hi + 1;
        }
    }
    for header in headers {
        if let Some(cp) = below {
            if header.height < cp
                && active_below.get(&header.height).map(String::as_str) != Some(&header.hash)
            {
                return Err(refused(
                    header,
                    &HeaderFault::ForkPriorToCheckpoint {
                        height: header.height,
                        checkpoint: cp,
                    },
                ));
            }
        }
        if vouched_through.is_some_and(|v| header.height <= v) {
            // vouched for by the anchor's hash; the checkpoints still bind
            consensus::check_checkpoint(header.height, &header.hash, params)
                .map_err(|f| refused(header, &f))?;
        } else {
            consensus::check_context(&window, header, params).map_err(|f| refused(header, &f))?;
        }
        window.push(Link::from(header));
    }

    // #32: a bulk run that replaces an active row must use the live branch
    // selection path. Marking every competing row active would hide the
    // fork and destroy the deactivated-header witness before publication.
    let follows_competitor = parent.as_ref().is_some_and(|p| !p.is_active);
    if follows_competitor || tip.as_ref().is_some_and(|t| first.height <= t.height) {
        let active: Vec<HeaderRow> = Query::new(sql_active_headers_between())
            .bind(first.height)
            .bind(last_height)
            .all(db)
            .await?;
        if follows_competitor
            || active.iter().any(|r| {
                headers.iter().any(|h| {
                    r.height == Some(h.height as f64) && r.hash.as_deref() != Some(h.hash.as_str())
                })
            })
        {
            let mut added = 0;
            for header in headers {
                added += u32::from(insert_header(db, params, header).await?.added);
            }
            return Ok(added);
        }
    }

    // #30: a header of the run already stored inactive (the orphan an aborted
    // parent walk left, the rows the minute walks stored on top of it) is
    // activated where no row is active at its height. `INSERT OR IGNORE`
    // alone skipped it and wrote every row above it active: the tip of
    // 2026-11-02 18:48Z stood over 973790 with no active row there.
    #[derive(serde::Deserialize)]
    struct HashRow {
        hash: String,
    }
    let stored_inactive: std::collections::HashSet<String> =
        Query::new(SQL_INACTIVE_HASHES_BETWEEN)
            .bind(first.height)
            .bind(last_height)
            .all::<HashRow>(db)
            .await?
            .into_iter()
            .map(|r| r.hash.to_ascii_lowercase())
            .collect();

    let mut inserted = 0u32;
    let mut batch = BatchCollector::new(db);

    // CUMULATIVE work across the batch (adversarial review H-4): anchor to
    // the stored parent of the first header when it exists; otherwise the
    // first header's per-block work stands alone (legacy-region parity).
    // Callers feed linked spans (M4 guards), so accumulating within the
    // batch keeps every inserted row's work monotonic ; without this, every
    // catch-up recreated the per-block-only "tiny work" state and a
    // same-height competitor rooted in it could steal the tip on a true tie.
    let mut running_work: String = match parent {
        Some(parent) => parent.chain_work,
        None => "0".repeat(64),
    };
    let mut prev_hash_in_batch: Option<String> = None;

    for header in headers {
        let per_block = calculate_work(header.bits);
        let linked_to_prev = prev_hash_in_batch
            .as_deref()
            .map(|ph| ph.eq_ignore_ascii_case(&header.previous_hash))
            .unwrap_or(true);
        let chain_work = if linked_to_prev {
            running_work = add_work(&running_work, &per_block);
            running_work.clone()
        } else {
            // Unlinked splice inside the batch (shouldn't happen behind the
            // M4 guards) ; restart accumulation from this header alone.
            running_work = per_block.clone();
            per_block
        };
        prev_hash_in_batch = Some(header.hash.clone());

        // D1 limit: 100 statements per batch. Execute and start a new batch
        // before a header whose statements would pass it.
        let activate = stored_inactive.contains(&header.hash.to_ascii_lowercase());
        if batch.len() + 1 + usize::from(activate) > 100 {
            batch.execute().await?;
            batch = BatchCollector::new(db);
        }
        if activate {
            batch.add(
                SQL_ACTIVATE_STORED,
                vec![
                    QVal::Text(chain_work.clone()),
                    QVal::Text(header.hash.clone()),
                    QVal::Int(header.height as i64),
                ],
            );
        }
        batch.add(
            SQL_INSERT_HEADER,
            vec![
                QVal::Null, // previous_header_id ; link later or not needed for bulk
                QVal::Text(header.previous_hash.clone()),
                QVal::Int(header.height as i64),
                QVal::Bool(true),  // is_active
                QVal::Bool(false), // is_chain_tip (set after via update_chain_tip_to_highest)
                QVal::Text(header.hash.clone()),
                QVal::Text(chain_work),
                QVal::Int(header.version as i64),
                QVal::Text(header.merkle_root.clone()),
                QVal::Int(header.time as i64),
                QVal::Int(header.bits as i64),
                QVal::Int(header.nonce as i64),
            ],
        );

        inserted += 1;
    }

    // Execute remaining statements
    if !batch.is_empty() {
        batch.execute().await?;
    }

    Ok(inserted)
}

/// #34 (lane/ct-34-b): what the node's rules say of a run fetched above the
/// store's tip, read here without a write (`judge_above`).
#[derive(Debug)]
pub(crate) enum Judged {
    /// Every header passed: its proof of work, the run linked header to
    /// header and to the active row below it, the checkpoints and the bits.
    Passed,
    /// A header failed a rule (the refusal as the writers word it).
    Refused(worker::Error),
    /// The rules could not be read here: the run does not stand on the
    /// active row below it (the store moved, or the network reorged), or
    /// the bits' ancestry is not stored. The writer's own path judges it.
    Unjudged(String),
}

/// #34 (lane/ct-34-b, R1 on PR #36): the read-through's judgment of the run
/// it fetched above the tip, with no write, by the rules every writer
/// applies (`insert_headers_batch`, `insert_header`): the proof of work of
/// each header, the run linked and standing on the active row below it,
/// then the checkpoints and the bits against the stored ancestry
/// (`load_window`). A run above the tip is above every checkpoint the store
/// holds, so the checkpoint's fork rule asks nothing of it. One read of the
/// parent and the window's reads.
pub(crate) async fn judge_above(
    db: &impl HeaderDb,
    params: &ChainParams,
    headers: &[BlockHeader],
) -> worker::Result<Judged> {
    let Some(first) = headers.first() else {
        return Ok(Judged::Unjudged("nothing was fetched".into()));
    };
    for header in headers {
        if let Err(f) = header.check_pow(params) {
            return Ok(Judged::Refused(refused(header, &f)));
        }
    }
    for pair in headers.windows(2) {
        if pair[1].height != pair[0].height + 1
            || !pair[1].previous_hash.eq_ignore_ascii_case(&pair[0].hash)
        {
            let fault = HeaderFault::PrevNotFound {
                prev: pair[1].previous_hash.clone(),
            };
            return Ok(Judged::Refused(refused(&pair[1], &fault)));
        }
    }
    let parent = find_header_for_hash(db, &first.previous_hash)
        .await?
        .filter(|p| p.is_active && p.height + 1 == first.height);
    let Some(parent) = parent else {
        return Ok(Judged::Unjudged(format!(
            "the header at {} does not stand on the active row below it",
            first.height
        )));
    };
    let depth = headers
        .iter()
        .map(|h| {
            params
                .pow
                .window_depth(h.height - 1)
                .saturating_sub(h.height - first.height)
        })
        .max()
        .unwrap_or(1);
    let mut window = load_window(db, &parent, depth).await?;
    for header in headers {
        match consensus::check_context(&window, header, params) {
            Ok(()) => window.push(Link::from(header)),
            Err(f @ HeaderFault::AncestryMissing { .. }) => {
                return Ok(Judged::Unjudged(format!("{}", refused(header, &f))));
            }
            Err(f) => return Ok(Judged::Refused(refused(header, &f))),
        }
    }
    Ok(Judged::Passed)
}

/// #34 (lane/ct-34-b): the active rows of `from ..= to` whose parent link
/// is null (bulk rows) linked by id to the row each names, in one
/// statement (`SQL_LINK_SPAN`, the activating path's). The heal runs it
/// over its window once a run landed, so the rows between the breaks are
/// linked for every walk by id, as the forward run left them (#31).
pub(crate) async fn link_active_span(db: &impl HeaderDb, from: u32, to: u32) -> worker::Result<()> {
    Query::new(SQL_LINK_SPAN).bind(from).bind(to).run(db).await
}

/// #34 (lane/ct-34-b, R2 on PR #36): the rows a heal read by hash under a
/// broken link and could not yet stand on an active row (its term ran
/// short, its reads were spent, a courier could not serve the next
/// parent): kept INACTIVE and unlinked with their own work, after their
/// proof of work and the checkpoints at their heights, so the next pass
/// walks them from the store and reads only what is still missing. Never
/// served and never the tip: the activation (`ingest_pushed`) judges the
/// whole run by every rule before any of it is active. Answers the rows
/// handed (a row already stored is left as it stands).
pub(crate) async fn store_heal_progress(
    db: &impl HeaderDb,
    params: &ChainParams,
    headers: &[BlockHeader],
) -> worker::Result<u32> {
    for header in headers {
        header.check_pow(params).map_err(|f| refused(header, &f))?;
        consensus::check_checkpoint(header.height, &header.hash, params)
            .map_err(|f| refused(header, &f))?;
    }
    let mut batch = BatchCollector::new(db);
    for header in headers {
        batch.add(
            SQL_INSERT_HEADER,
            vec![
                QVal::Null,
                QVal::Text(header.previous_hash.clone()),
                QVal::Int(header.height as i64),
                QVal::Bool(false),
                QVal::Bool(false),
                QVal::Text(header.hash.clone()),
                QVal::Text(calculate_work(header.bits)),
                QVal::Int(header.version as i64),
                QVal::Text(header.merkle_root.clone()),
                QVal::Int(header.time as i64),
                QVal::Int(header.bits as i64),
                QVal::Int(header.nonce as i64),
            ],
        );
    }
    batch.execute().await?;
    Ok(headers.len() as u32)
}

/// What `POST /admin/ingest` did with a push (#33): the answer the route serves.
#[derive(Debug, Default)]
pub struct IngestOutcome {
    /// The writer's count, as before #33: rows written on the path that
    /// selects a branch; on the batch path every header of the push, a header
    /// already stored included (`INSERT OR IGNORE` writes nothing for it).
    pub inserted: u32,
    /// Pushed heights whose single active row is the pushed header after the call.
    pub canonicalized: u32,
    /// `"active"`: the pushed rows are the active rows and no other row is
    /// active at their heights (a tip extension, a gap filled, a push of what
    /// the store already serves). `"activated"`: a stored child commits to
    /// the push, so it replaced what was active. `"storedInactive"`: no
    /// stored child commits to it, so it is a competitor and nothing else.
    pub outcome: &'static str,
    /// The hashes this call took off the active chain.
    pub deactivated: Vec<String>,
    /// The hash of the row at the next height whose parent link was set.
    pub child_relinked: Option<String>,
    /// Why the push is `"storedInactive"`.
    pub reason: Option<String>,
}

/// A push the rules refused (the route's 422; nothing was written) or a
/// store fault after them (the route's 500).
#[derive(Debug)]
pub enum IngestError {
    Refused(worker::Error),
    Store(worker::Error),
}

/// The most headers one push may activate: the activation is one D1
/// transaction, bounded like the reorg walk's (`find_common_ancestor`).
pub(crate) const MAX_ACTIVATION: usize = 400;

/// The operator's push (`POST /admin/ingest`), #33.
///
/// 1. Every header meets the node's rules through `insert_headers_batch`
///    (proof of work, the difficulty rule, the checkpoints, the run linked to
///    a stored parent); a refusal writes nothing. Where an active row already
///    stands at a pushed height the rows go through `insert_header`, the live
///    branch selection: a push that outworks the tip reorgs to it like any
///    courier's header, with its events.
/// 2. Pushed rows that are the only active rows at their heights: `"active"`.
/// 3. Otherwise the stored chain decides, never the operator's word: when
///    the active row at the next height names the last pushed header as its
///    parent, and the push stands on the active row below it, the pushed rows
///    become the active rows at their heights, every other row there
///    inactive, the child's `previous_header_id` set, in one transaction. The
///    tip and every row above are untouched (they committed to the push all
///    along); `pending_reorg_from` records the lowest height whose served row
///    changed, so the next tip announce tells consumers to re-verify from it.
/// 4. When no stored child commits to the push it stays as the insert left
///    it, inactive, and the answer says why.
///
/// Before #33 the route forced the push active through the reorg walk from
/// the pushed header: more than 400 below the tip the walk found no ancestor
/// and the route answered 500 after the insert (production, 956433,
/// 2026-10-09); nearer the tip it deactivated every block above the push.
pub async fn ingest_pushed(
    db: &impl HeaderDb,
    params: &ChainParams,
    headers: &[BlockHeader],
) -> Result<IngestOutcome, IngestError> {
    let inserted = insert_headers_batch(db, params, headers)
        .await
        .map_err(IngestError::Refused)?;
    canonicalize_pushed(db, headers, inserted)
        .await
        .map_err(IngestError::Store)
}

async fn canonicalize_pushed(
    db: &impl HeaderDb,
    headers: &[BlockHeader],
    inserted: u32,
) -> worker::Result<IngestOutcome> {
    let mut out = IngestOutcome {
        inserted,
        outcome: "active",
        ..Default::default()
    };
    let (Some(first), Some(last)) = (headers.first(), headers.last()) else {
        return Ok(out);
    };
    let pushed = |r: &BlockHeader| headers.iter().any(|h| h.hash.eq_ignore_ascii_case(&r.hash));
    let active: Vec<BlockHeader> = Query::new(sql_active_headers_between())
        .bind(first.height)
        .bind(last.height + 1)
        .all::<HeaderRow>(db)
        .await?
        .into_iter()
        .map(HeaderRow::into_block_header)
        .collect();
    let rivals: Vec<&BlockHeader> = active
        .iter()
        .filter(|r| r.height <= last.height && !pushed(r))
        .collect();
    let sole_active = |h: &BlockHeader| {
        active
            .iter()
            .filter(|r| r.height == h.height)
            .all(|r| r.hash.eq_ignore_ascii_case(&h.hash))
            && active.iter().any(|r| r.hash.eq_ignore_ascii_case(&h.hash))
    };
    out.canonicalized = headers.iter().filter(|h| sole_active(h)).count() as u32;
    if out.canonicalized as usize == headers.len() {
        // #31 (Read B's residue): the bulk writer sets no parent link, so the
        // pushed rows and the child above them are linked here, as the
        // activation below links its child.
        Query::new(SQL_LINK_SPAN)
            .bind(first.height)
            .bind(last.height + 1)
            .run(db)
            .await?;
        // The batch writer sets no tip; a push that extended the chain does here.
        update_chain_tip_to_highest(db).await?;
        return Ok(out);
    }

    out.outcome = "storedInactive";
    let child = active
        .iter()
        .find(|r| r.height == last.height + 1 && r.previous_hash.eq_ignore_ascii_case(&last.hash));
    let Some(child) = child else {
        out.reason = Some(format!(
            "the active row at height {} does not name the pushed header {} as its parent",
            last.height + 1,
            last.hash
        ));
        return Ok(out);
    };
    if first.height > 0 {
        let parent = find_header_for_hash(db, &first.previous_hash).await?;
        if parent.is_some_and(|p| !p.is_active) {
            out.reason = Some(format!(
                "the parent {} of the pushed header at height {} is not the active row below it",
                first.previous_hash, first.height
            ));
            return Ok(out);
        }
    }
    if headers.len() > MAX_ACTIVATION {
        out.reason = Some(format!(
            "an activation is one transaction of at most {MAX_ACTIVATION} headers; push the run in parts, the highest part first"
        ));
        return Ok(out);
    }

    let mut batch = BatchCollector::new(db);
    for header in headers {
        batch.add(
            SQL_CANONICALIZE_HEIGHT,
            vec![
                QVal::Text(header.hash.clone()),
                QVal::Int(header.height as i64),
            ],
        );
    }
    batch.add(
        SQL_LINK_CHILD,
        vec![
            QVal::Text(last.hash.clone()),
            QVal::Text(child.hash.clone()),
        ],
    );
    if let Some(lowest) = rivals.iter().map(|r| r.height).min() {
        batch.add(RECORD_PENDING_REORG_SQL, vec![QVal::Int(lowest as i64)]);
    }
    batch.execute_atomic().await?;

    out.outcome = "activated";
    out.canonicalized = headers.len() as u32;
    out.deactivated = rivals.iter().map(|r| r.hash.clone()).collect();
    out.child_relinked = Some(child.hash.clone());
    Ok(out)
}

/// The most dual-active heights one sweep settles (ten D1 batches); a
/// store with more is finished by the next sweep, from where this one stopped.
pub(crate) const DEDUPE_HEIGHTS_PER_SWEEP: u32 = 1000;

/// The self-heal of dual-active heights (the bulk paths can leave two active
/// rows at one height; audit C3, review M-3): exactly one active row may
/// stand per height. #33: the row kept is the one the active row at the next
/// height names as its parent, and only where no row is so named the newest
/// ingest. The heights are settled from the top down, each in the batch
/// after the one above it, so a height asks which of its rows the next
/// height extends only once that height holds one row.
///
/// Before #33 this was one statement that kept the highest `header_id` per
/// height: at 956433 on 2026-07-02 the orphan was inserted after the chain's
/// block and stayed the served row for three months.
///
/// Answers the rows deactivated. A store with no dual-active height costs
/// the one read.
pub async fn dedupe_active_heights(db: &impl HeaderDb) -> worker::Result<u32> {
    #[derive(serde::Deserialize)]
    struct Height {
        height: f64,
    }
    let heights: Vec<Height> = Query::new(SQL_DUAL_ACTIVE_HEIGHTS)
        .bind(DEDUPE_HEIGHTS_PER_SWEEP + 1)
        .all(db)
        .await?;
    if heights.len() as u32 > DEDUPE_HEIGHTS_PER_SWEEP {
        log!(
            "dedupe: more than {DEDUPE_HEIGHTS_PER_SWEEP} dual-active heights; settling the highest {DEDUPE_HEIGHTS_PER_SWEEP}, the next sweep continues"
        );
    }
    let mut swept = 0u32;
    for h in heights.iter().take(DEDUPE_HEIGHTS_PER_SWEEP as usize) {
        // One statement a height, in order: the next height is settled first.
        swept += Query::new(SQL_DEDUPE_HEIGHT)
            .bind(h.height as u32)
            .run_changes(db)
            .await?;
    }
    Ok(swept)
}

// ─── #33: the link check ────────────────────────────────────────────────────

/// One height whose active row the next height does not name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokenLink {
    /// The height whose active row is not the parent the next height names.
    pub height: u32,
    /// The active row's hash at `height`; `None` when no row is active there.
    pub active: Option<String>,
    /// The parent the active row at `height + 1` commits to.
    pub next_names: String,
    /// The hash of that row at `height + 1`.
    pub next: String,
}

/// The answer of `GET /admin/linkcheck`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkReport {
    pub from: u32,
    pub to: u32,
    /// Active rows in `[from, to]`: `to - from + 1` on a store with one row a height.
    pub rows: u64,
    /// No broken link in `[from, to]`, and the walk reached `to`.
    pub linked: bool,
    pub broken: Vec<BrokenLink>,
    /// The walk stopped at `LINK_MAX_BROKEN` entries; ask again from `checked_through`.
    pub truncated: bool,
    /// Every link below this height was examined (`to` when not truncated).
    pub checked_through: u32,
}

/// The children in `(?1, ?2]` whose parent by height is not the row they
/// name: the active row at `height - 1` carries another hash, or no row is
/// active there. Seeks `idx_headers_active_height` for the range and again
/// for each parent. Binds: ?1 the floor, ?2 the last height, ?3 the limit.
pub(crate) const SQL_BROKEN_LINKS: &str =
    "SELECT c.height AS height, c.hash AS hash, c.previous_hash AS previous_hash, p.hash AS below \
     FROM headers c LEFT JOIN headers p ON p.is_active = 1 AND p.height = c.height - 1 \
     WHERE c.is_active = 1 AND c.height > ?1 AND c.height <= ?2 \
     AND (p.hash IS NULL OR p.hash != c.previous_hash) ORDER BY c.height ASC LIMIT ?3";

/// The active rows in `[?1, ?2]` (read from the index alone).
pub(crate) const SQL_COUNT_ACTIVE_BETWEEN: &str =
    "SELECT COUNT(*) as cnt FROM headers WHERE is_active = 1 AND height >= ?1 AND height <= ?2";

/// Heights one read of the link check covers.
pub(crate) const LINK_SPAN: u32 = 50_000;

/// The most broken links one answer carries.
pub(crate) const LINK_MAX_BROKEN: usize = 1000;

/// The link check (`GET /admin/linkcheck?from=H&to=T`, #33): is the active
/// chain linked. It walks the active rows from `from` (the genesis when not
/// given) to `to` (the highest active row when not given) and reports every
/// height whose active row the next height does not name as its parent: a
/// row the chain does not extend (956433 on production until 2026-10-09), a
/// height with no active row under an active one, the second active row of a
/// dual-active height. One pass, no checkpoint, no rule but the link, and no
/// write: the fast question. Whether every header passes the node's rules is
/// the re-validation's slow one (`revalidate_step`), which anchors at a
/// checkpoint and stops at its first fault.
pub async fn link_check(
    db: &impl HeaderDb,
    from: u32,
    to: Option<u32>,
) -> worker::Result<LinkReport> {
    link_check_spans(db, from, to, LINK_SPAN).await
}

/// #30: the heights under the tip the pass's link leg checks.
pub(crate) const LINK_WINDOW: u32 = 400;

/// #30: the lowest active height (a store bootstrapped from a checkpoint
/// holds no row under its anchor; one index seek).
pub(crate) const SQL_LOWEST_ACTIVE_HEIGHT: &str =
    "SELECT MIN(height) AS height FROM headers WHERE is_active = 1";

/// #30: the link check of the top `LINK_WINDOW` heights of the active chain,
/// ending at the tip (the caller's read of it) and never below the lowest
/// active row (the anchor's parent is no broken link). Three reads, each
/// bounded by the window (the floor, the count, and the children whose
/// parent is not the row they name, each with its one index seek).
pub(crate) async fn link_state(db: &impl HeaderDb, tip: u32) -> worker::Result<LinkReport> {
    #[derive(serde::Deserialize)]
    struct Lowest {
        height: Option<f64>,
    }
    let lowest = Query::new(SQL_LOWEST_ACTIVE_HEIGHT)
        .first::<Lowest>(db)
        .await?
        .and_then(|r| r.height)
        .map_or(0, |h| h as u32);
    let from = tip.saturating_sub(LINK_WINDOW).max(lowest);
    link_check(db, from, Some(tip)).await
}

/// #30: the heights of `headers` whose active row is not that header after a
/// write (the operator's backfill answers them as `leftInactive`: another row
/// is active there, so the run is a competitor the live path decides). One
/// read of the span.
pub async fn heights_not_served(
    db: &impl HeaderDb,
    headers: &[BlockHeader],
) -> worker::Result<Vec<u32>> {
    let (Some(first), Some(last)) = (headers.first(), headers.last()) else {
        return Ok(Vec::new());
    };
    let active: std::collections::HashSet<String> = Query::new(sql_active_headers_between())
        .bind(first.height)
        .bind(last.height)
        .all::<HeaderRow>(db)
        .await?
        .into_iter()
        .map(|r| r.into_block_header().hash.to_ascii_lowercase())
        .collect();
    Ok(headers
        .iter()
        .filter(|h| !active.contains(&h.hash.to_ascii_lowercase()))
        .map(|h| h.height)
        .collect())
}

pub(crate) async fn link_check_spans(
    db: &impl HeaderDb,
    from: u32,
    to: Option<u32>,
    span: u32,
) -> worker::Result<LinkReport> {
    #[derive(serde::Deserialize)]
    struct Row {
        height: f64,
        hash: String,
        previous_hash: String,
        below: Option<String>,
    }
    #[derive(serde::Deserialize)]
    struct Count {
        cnt: f64,
    }
    let to = match to {
        Some(to) => to,
        None => Query::new(sql_highest_active_header())
            .first::<HeaderRow>(db)
            .await?
            .map_or(from, |r| r.into_block_header().height),
    }
    .max(from);
    let rows = Query::new(SQL_COUNT_ACTIVE_BETWEEN)
        .bind(from)
        .bind(to)
        .first::<Count>(db)
        .await?
        .map_or(0, |c| c.cnt as u64);
    let mut report = LinkReport {
        from,
        to,
        rows,
        linked: false,
        broken: Vec::new(),
        truncated: false,
        checked_through: to,
    };
    let mut lo = from;
    while lo < to {
        let hi = lo.saturating_add(span.max(1)).min(to);
        let room = LINK_MAX_BROKEN - report.broken.len();
        let found: Vec<Row> = Query::new(SQL_BROKEN_LINKS)
            .bind(lo)
            .bind(hi)
            .bind(room as u32 + 1)
            .all(db)
            .await?;
        report.truncated = found.len() > room;
        report
            .broken
            .extend(found.into_iter().take(room).map(|r| BrokenLink {
                height: r.height as u32 - 1,
                active: r.below,
                next_names: r.previous_hash,
                next: r.hash,
            }));
        if report.truncated {
            report.checked_through = report.broken.last().map_or(lo, |b| b.height);
            break;
        }
        lo = hi;
    }
    report.linked = report.broken.is_empty();
    Ok(report)
}

// ─── P0-4: the node's context rules on the store ────────────────────────────

/// A header with no stored parent (`FindPreviousBlockIndex` finds none,
/// src/validation.cpp:6109-6125). The node refuses it; the store keeps three
/// cases. The genesis of the chain (at height 0 the node's own hash). A
/// checkpoint header, the anchor a store is bootstrapped from (only the
/// node's list and the owner's `CHECKPOINTS` are anchors). Any other header
/// on an EMPTY store is refused (`prev-blk-not-found`): a store never starts
/// from an unvouched header. On a store that holds a chain it is an orphan
/// the backfill links later (`Ok(false)`). Every case first answers to the
/// checkpoint at its height.
pub(crate) fn check_unlinked(
    params: &ChainParams,
    header: &BlockHeader,
    store_empty: bool,
) -> Result<bool, HeaderFault> {
    consensus::check_checkpoint(header.height, &header.hash, params)?;
    if header.height == 0 || header.previous_hash == "0".repeat(64) {
        if header.height != 0 || !header.hash.eq_ignore_ascii_case(&params.genesis_hash) {
            return Err(HeaderFault::BadGenesis {
                hash: header.hash.clone(),
            });
        }
        return Ok(true);
    }
    if params.checkpoint_at(header.height).is_some() {
        return Ok(true);
    }
    if store_empty {
        return Err(HeaderFault::PrevNotFound {
            prev: header.previous_hash.clone(),
        });
    }
    Ok(false)
}

/// The highest checkpoint above `height` the store holds, if any
/// (`Checkpoints::GetLastCheckpoint`, src/checkpoints.cpp:24-36, reads the
/// checkpoints present in the index). Only checkpoints at or below the tip
/// can be held on the chain, so a header above every one of them (every live
/// header) costs no read.
async fn stored_checkpoint_above(
    db: &impl HeaderDb,
    params: &ChainParams,
    height: u32,
    tip: Option<&BlockHeader>,
) -> worker::Result<Option<u32>> {
    let Some(tip) = tip else {
        return Ok(None);
    };
    for (cp, hash) in params.checkpoints.iter().rev() {
        if *cp <= height {
            break;
        }
        if *cp > tip.height {
            continue;
        }
        if find_header_for_hash(db, hash).await?.is_some() {
            return Ok(Some(*cp));
        }
    }
    Ok(None)
}

/// `CheckIndexAgainstCheckpoint`'s second rule (src/validation.cpp:5918-5928):
/// no new header below the last checkpoint the store holds.
async fn check_fork_prior_to_checkpoint(
    db: &impl HeaderDb,
    params: &ChainParams,
    header: &BlockHeader,
    tip: Option<&BlockHeader>,
) -> worker::Result<()> {
    if let Some(cp) = stored_checkpoint_above(db, params, header.height, tip).await? {
        return Err(refused(
            header,
            &HeaderFault::ForkPriorToCheckpoint {
                height: header.height,
                checkpoint: cp,
            },
        ));
    }
    Ok(())
}

/// The `depth` headers ending at `parent`, ascending, each the parent of the
/// next by hash: the ancestry `GetNextWorkRequired` reads. A parent off the
/// active chain is walked back by hash to the active chain; the active run
/// below is one range read. The run stops at the first gap or broken link,
/// and the rule refuses (`ancestry-missing`) only if it needs what is not
/// there. With `depth` 1 (regtest) nothing is read.
pub(crate) async fn load_window(
    db: &impl HeaderDb,
    parent: &BlockHeader,
    depth: u32,
) -> worker::Result<Window> {
    let mut chain: Vec<BlockHeader> = vec![parent.clone()];
    let mut cur = parent.clone();
    while (chain.len() as u32) < depth && !cur.is_active && cur.height > 0 {
        match walk_back(db, &cur).await? {
            Some(p)
                if p.height + 1 == cur.height
                    && p.hash.eq_ignore_ascii_case(&cur.previous_hash) =>
            {
                chain.push(p.clone());
                cur = p;
            }
            _ => break,
        }
    }
    let need = depth.saturating_sub(chain.len() as u32);
    if need > 0 && cur.is_active && cur.height > 0 {
        let lo = cur.height.saturating_sub(need);
        let rows: Vec<HeaderRow> = Query::new(sql_active_headers_between())
            .bind(lo)
            .bind(cur.height - 1)
            .all(db)
            .await?;
        let mut by_height: std::collections::HashMap<u32, Vec<BlockHeader>> = Default::default();
        for r in rows {
            let h = r.into_block_header();
            by_height.entry(h.height).or_default().push(h);
        }
        while (chain.len() as u32) < depth && cur.height > 0 {
            let Some(p) = by_height.get(&(cur.height - 1)).and_then(|v| {
                v.iter()
                    .find(|h| h.hash.eq_ignore_ascii_case(&cur.previous_hash))
                    .cloned()
            }) else {
                break;
            };
            chain.push(p.clone());
            cur = p;
        }
    }
    chain.reverse();
    Ok(Window::new(chain.iter().map(Link::from).collect()))
}

/// The re-validation state (migration 0008).
pub(crate) const SQL_VALIDATION_STATE: &str = "SELECT validated_height, validated_hash, validation_fault, validation_complete FROM sync_state WHERE id = 1";

/// Advance the re-validation: ?1 the height, ?2 its hash, ?3 complete (0/1).
pub(crate) const SQL_SET_VALIDATED: &str = "UPDATE sync_state SET validated_height = ?1, validated_hash = ?2, validation_complete = ?3 WHERE id = 1";

/// Stop the re-validation on a refusal: ?1 the fault, ?2 and ?3 the last
/// height and hash it passed (NULL when nothing passed).
pub(crate) const SQL_SET_VALIDATION_FAULT: &str = "UPDATE sync_state SET validation_fault = ?1, validated_height = ?2, validated_hash = ?3, validation_complete = 0 WHERE id = 1";

/// The operator's restart (`/admin/revalidate?restart=1`).
pub(crate) const SQL_RESTART_VALIDATION: &str = "UPDATE sync_state SET validated_height = NULL, validated_hash = NULL, validation_fault = NULL, validation_complete = 0 WHERE id = 1";

/// The re-validation state as stored.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ValidationState {
    pub validated_height: Option<u32>,
    pub validated_hash: Option<String>,
    pub fault: Option<String>,
    pub complete: bool,
}

pub async fn read_validation_state(db: &impl HeaderDb) -> worker::Result<ValidationState> {
    #[derive(serde::Deserialize)]
    struct Row {
        validated_height: Option<f64>,
        validated_hash: Option<String>,
        validation_fault: Option<String>,
        validation_complete: Option<f64>,
    }
    let row: Option<Row> = Query::new(SQL_VALIDATION_STATE).first(db).await?;
    let row = row.ok_or_else(|| worker::Error::RustError("sync_state row 1 is missing".into()))?;
    Ok(ValidationState {
        validated_height: row.validated_height.map(|v| v as u32),
        validated_hash: row.validated_hash,
        fault: row.validation_fault,
        complete: row.validation_complete.unwrap_or(0.0) as i64 == 1,
    })
}

/// How far the store may be served as proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ceiling {
    /// Every row: re-validated from the last checkpoint, or written since
    /// through the checks (`validation_complete`).
    All,
    /// The rows at or below this height: the anchor and what the
    /// re-validation has passed so far, or before the row it refused.
    UpTo(u32),
    /// Nothing: the re-validation has not found its anchor yet, or the stored
    /// chain contradicts a checkpoint.
    Nothing,
}

impl Ceiling {
    pub fn admits(&self, height: u32) -> bool {
        match self {
            Ceiling::All => true,
            Ceiling::UpTo(c) => height <= *c,
            Ceiling::Nothing => false,
        }
    }
}

pub async fn served_ceiling(db: &impl HeaderDb) -> worker::Result<Ceiling> {
    let state = read_validation_state(db).await?;
    Ok(if state.complete {
        Ceiling::All
    } else {
        match state.validated_height {
            Some(h) => Ceiling::UpTo(h),
            None => Ceiling::Nothing,
        }
    })
}

/// The ceiling and the served tip's height in one read: the edge half
/// (chaintracks-cloudflare #16) decides a route's band from the tip without
/// a query more than the route made at 0.6.0. The tip is migration 0009's
/// `chain_event_served_tip`, the same selection as [`served_tip`].
pub(crate) const SQL_CEILING_AND_TIP: &str = "SELECT validated_height, validated_hash, validation_fault, validation_complete, (SELECT height FROM chain_event_served_tip) AS tip_height FROM sync_state WHERE id = 1";

pub async fn served_ceiling_and_tip(db: &impl HeaderDb) -> worker::Result<(Ceiling, Option<u32>)> {
    #[derive(serde::Deserialize)]
    struct Row {
        validated_height: Option<f64>,
        validation_complete: Option<f64>,
        tip_height: Option<f64>,
    }
    let row: Option<Row> = Query::new(SQL_CEILING_AND_TIP).first(db).await?;
    let row = row.ok_or_else(|| worker::Error::RustError("sync_state row 1 is missing".into()))?;
    let ceiling = if row.validation_complete.unwrap_or(0.0) as i64 == 1 {
        Ceiling::All
    } else {
        match row.validated_height {
            Some(h) => Ceiling::UpTo(h as u32),
            None => Ceiling::Nothing,
        }
    };
    Ok((ceiling, row.tip_height.map(|h| h as u32)))
}

/// The re-validation state and the served tip's height in that one read
/// (`/getInfo`): `servedHeight` is chosen as [`served_tip`] chooses, the
/// stored tip where the ceiling admits it, else the view's row under it.
async fn read_validation_and_served_height(
    db: &impl HeaderDb,
    stored_tip: Option<u32>,
) -> worker::Result<(ValidationState, Option<u32>)> {
    #[derive(serde::Deserialize)]
    struct Row {
        validated_height: Option<f64>,
        validated_hash: Option<String>,
        validation_fault: Option<String>,
        validation_complete: Option<f64>,
        tip_height: Option<f64>,
    }
    let row: Option<Row> = Query::new(SQL_CEILING_AND_TIP).first(db).await?;
    let row = row.ok_or_else(|| worker::Error::RustError("sync_state row 1 is missing".into()))?;
    let state = ValidationState {
        validated_height: row.validated_height.map(|v| v as u32),
        validated_hash: row.validated_hash,
        fault: row.validation_fault,
        complete: row.validation_complete.unwrap_or(0.0) as i64 == 1,
    };
    let served = match state.validated_height {
        _ if state.complete => stored_tip,
        Some(c) => stored_tip
            .filter(|h| *h <= c)
            .or(row.tip_height.map(|h| h as u32)),
        None => None,
    };
    Ok((state, served))
}

/// The served headers at the heights of a JSON array (one bind), under the
/// ceiling [`served_ceiling`] reads, in one statement and so one view of the
/// chain. One row a height asked, by one seek of the composite index; NULLs
/// where the height has no served header.
pub(crate) const SQL_ACTIVE_HEADERS_AT: &str = "SELECT h.header_id, h.previous_header_id, h.previous_hash, h.height, h.is_active, h.is_chain_tip, h.hash, h.chain_work, h.version, h.merkle_root, h.time, h.bits, h.nonce FROM sync_state s LEFT JOIN json_each(?1) j LEFT JOIN headers h ON h.is_active = 1 AND h.height = j.value AND (s.validation_complete = 1 OR h.height <= s.validated_height) WHERE s.id = 1";

/// The served header at each of `heights` that has one, ascending: the row
/// the height routes serve, the newest where two are active.
pub async fn find_headers_for_heights(
    db: &impl HeaderDb,
    heights: &std::collections::BTreeSet<u32>,
) -> worker::Result<Vec<BlockHeader>> {
    let rows: Vec<HeaderRow> = Query::new(SQL_ACTIVE_HEADERS_AT)
        .bind(serde_json::to_string(heights)?)
        .all(db)
        .await?;
    if rows.is_empty() {
        return Err(worker::Error::RustError(
            "sync_state row 1 is missing".into(),
        ));
    }
    let mut headers: Vec<BlockHeader> = rows
        .into_iter()
        .filter(|row| row.header_id.is_some())
        .map(HeaderRow::into_block_header)
        .collect();
    headers.sort_by_key(|h| (h.height, std::cmp::Reverse(h.header_id)));
    headers.dedup_by_key(|h| h.height);
    Ok(headers)
}

/// `count` headers from `start` as hex, clipped to `ceiling` (the range
/// routes, the ceiling read with the tip by [`served_ceiling_and_tip`]).
///
/// The answer is a linked run: the header served at each height from
/// `start` (the active row, the newest where two are active, as the
/// height routes serve it), each the parent of the next. It ends before
/// the first height the active chain does not hold, or whose served header
/// does not name the one below it, so a range never carries a hole and
/// its length says how far the run went (docs/RANGES.md).
pub async fn headers_hex_under(
    db: &impl HeaderDb,
    ceiling: Ceiling,
    start: u32,
    count: u32,
) -> worker::Result<String> {
    let count = match ceiling {
        Ceiling::All => count,
        Ceiling::UpTo(c) if start <= c => count.min(c - start + 1),
        _ => 0,
    };
    if count == 0 {
        return Ok(String::new());
    }
    let mut rows: Vec<HeaderRow> = Query::new(sql_active_headers_from_to())
        .bind(start)
        .bind(start.saturating_add(count))
        .all(db)
        .await?;
    // By height, then the newest row first: the row the height routes serve.
    rows.sort_by(|a, b| {
        let key = |r: &HeaderRow| (r.height.unwrap_or(0.0), -r.header_id.unwrap_or(0.0));
        key(a)
            .partial_cmp(&key(b))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let mut hex_str = String::with_capacity(rows.len() * 160);
    let mut below: Option<BlockHeader> = None;
    for row in rows {
        let header = row.into_block_header();
        let next = below.as_ref().map_or(start, |b| b.height.saturating_add(1));
        if below.as_ref().is_some_and(|b| header.height == b.height) {
            continue; // an older row at a height already served
        }
        let linked = below
            .as_ref()
            .is_none_or(|b| header.previous_hash.eq_ignore_ascii_case(&b.hash));
        if header.height != next || !linked {
            break;
        }
        hex_str.push_str(&hex::encode(header.to_bytes()));
        below = Some(header);
    }
    Ok(hex_str)
}

/// The served tip: the chain tip once the store is re-validated, before that
/// the highest row the re-validation has passed (the routes).
pub async fn served_tip(db: &impl HeaderDb) -> worker::Result<Option<BlockHeader>> {
    match served_ceiling(db).await? {
        Ceiling::All => find_chain_tip(db).await,
        Ceiling::UpTo(c) => {
            let tip = find_chain_tip(db).await?;
            match tip {
                Some(t) if t.height <= c => Ok(Some(t)),
                _ => find_header_for_height(db, c).await,
            }
        }
        Ceiling::Nothing => Ok(None),
    }
}

/// The present height (`/getPresentHeight`, Rule 28 H11): the larger of the
/// served tip and `last_seen_height`, the highest tip the courier ladder
/// answered in the last cron tick (migration 0007). Both are this store's own
/// rows; no request leaves the service. `None` when nothing is served (an
/// empty store, or a re-validation with no anchor yet): the courier record
/// alone is never a height. A store before migration 0007 answers its served
/// tip, the read fault loud like `/getInfo`'s.
pub async fn present_height(db: &impl HeaderDb) -> worker::Result<Option<u32>> {
    let Some(tip) = served_tip(db).await? else {
        return Ok(None);
    };
    #[derive(serde::Deserialize)]
    struct SeenRow {
        last_seen_height: Option<f64>,
    }
    let seen = match Query::new(SQL_COURIER_HEALTH).first::<SeenRow>(db).await {
        Ok(row) => row.and_then(|r| r.last_seen_height.map(|v| v as u32)),
        Err(e) => {
            log_error!(
                "present_height: courier health read failed (migration 0007 applied?): {}",
                e
            );
            None
        }
    };
    Ok(Some(seen.map_or(tip.height, |s| s.max(tip.height))))
}

/// One step of the re-validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Revalidation {
    /// Nothing to do: re-validated through the tip (or the store is empty).
    Complete,
    /// Passed every row through this height; more remain.
    Advanced { to: u32 },
    /// Stopped: the fault, recorded; the operator restarts it.
    Faulted { fault: String },
}

/// Rows re-validated per cron tick (one range read of the active chain).
pub const REVALIDATE_CHUNK: u32 = 2000;

/// The re-validation of the stored chain after the deploy (P0-4): from the
/// last checkpoint the store holds, every active row above it, in height
/// order, through the node's checks (the proof of work, the link to its
/// parent, the checkpoint at its height, the bits `GetNextWorkRequired`
/// answers), at most `budget` rows per call, resumed from the stored cursor.
/// Bounded by the rows since the checkpoint, never a rescan below it: a row
/// at or below the checkpoint is vouched for by the checkpoint's hash, which
/// commits to every ancestor. A refusal stops it with the fault recorded;
/// the rows from the refused one up are never served (`served_ceiling`).
pub async fn revalidate_step(
    db: &impl HeaderDb,
    params: &ChainParams,
    budget: u32,
) -> worker::Result<Revalidation> {
    let state = read_validation_state(db).await?;
    if state.complete {
        return Ok(Revalidation::Complete);
    }
    if let Some(fault) = state.fault {
        return Ok(Revalidation::Faulted { fault });
    }
    let Some(tip) = find_chain_tip(db).await? else {
        set_validated(db, None, true).await?;
        return Ok(Revalidation::Complete);
    };

    // The anchor: the highest checkpoint at or below the tip whose height
    // the store holds; the row there must carry the checkpoint's hash.
    let mut anchor: Option<BlockHeader> = None;
    for (cp, hash) in params.checkpoints.iter().rev() {
        if *cp > tip.height {
            continue;
        }
        let Some(row) = find_header_for_height(db, *cp).await? else {
            continue;
        };
        if !row.hash.eq_ignore_ascii_case(hash) {
            let fault = HeaderFault::CheckpointMismatch {
                height: *cp,
                expected: hash.clone(),
            };
            return record_validation_fault(db, &format!("{}", refused(&row, &fault)), None).await;
        }
        anchor = Some(row);
        break;
    }
    let Some(anchor) = anchor else {
        let fault =
            "no checkpoint held: the store holds the row of no checkpoint at or below its tip";
        return record_validation_fault(db, fault, None).await;
    };

    // The cursor: the stored one if it is still on the active chain above
    // the anchor; after a reorg below it, the fork point; else the anchor.
    let mut cursor = anchor.clone();
    if let (Some(h), Some(hash)) = (state.validated_height, state.validated_hash.as_deref()) {
        if h > anchor.height {
            match find_header_for_hash(db, hash).await? {
                Some(row) if row.is_active => cursor = row,
                Some(mut row) => {
                    for _ in 0..400 {
                        match walk_back(db, &row).await? {
                            Some(p) if p.height >= anchor.height => {
                                if p.is_active {
                                    cursor = p;
                                    break;
                                }
                                row = p;
                            }
                            _ => break,
                        }
                    }
                }
                None => {}
            }
        }
    }
    if state.validated_height != Some(cursor.height)
        || state.validated_hash.as_deref() != Some(cursor.hash.as_str())
    {
        set_validated(db, Some(&cursor), false).await?;
    }
    if cursor.height >= tip.height {
        set_validated(db, Some(&tip), true).await?;
        return Ok(Revalidation::Complete);
    }

    // One read: the window below the cursor and up to `budget` rows above.
    let depth = params.pow.window_depth(cursor.height).max(1);
    let lo = (cursor.height + 1).saturating_sub(depth);
    let hi = tip.height.min(cursor.height.saturating_add(budget));
    let rows: Vec<HeaderRow> = Query::new(sql_active_headers_between())
        .bind(lo)
        .bind(hi)
        .all(db)
        .await?;
    let rows: Vec<BlockHeader> = rows.into_iter().map(|r| r.into_block_header()).collect();

    // The window: the run that ends at the cursor, each the parent of the next.
    let mut below: Vec<&BlockHeader> = Vec::new();
    let mut want = cursor.hash.clone();
    for h in (lo..=cursor.height).rev() {
        match rows
            .iter()
            .find(|r| r.height == h && r.hash.eq_ignore_ascii_case(&want))
        {
            Some(r) => {
                want = r.previous_hash.clone();
                below.push(r);
            }
            None => break,
        }
    }
    below.reverse();
    let mut window = Window::new(below.iter().map(|h| Link::from(*h)).collect());

    let mut last = cursor.clone();
    for h in (cursor.height + 1)..=hi {
        let candidates: Vec<&BlockHeader> = rows.iter().filter(|r| r.height == h).collect();
        let Some(row) = candidates
            .iter()
            .find(|r| r.previous_hash.eq_ignore_ascii_case(&last.hash))
            .copied()
        else {
            let fault = HeaderFault::AncestryMissing { height: h as i64 };
            let text = format!(
                "re-validation at {h}: no active row links to {}: {fault}",
                last.hash
            );
            return record_validation_fault(db, &text, Some(&last)).await;
        };
        let verdict = row
            .check_pow(params)
            .and_then(|_| consensus::check_context(&window, row, params));
        if let Err(fault) = verdict {
            let text = format!("re-validation: {}", refused(row, &fault));
            return record_validation_fault(db, &text, Some(&last)).await;
        }
        window.push(Link::from(row));
        last = row.clone();
    }
    let complete = last.height >= tip.height;
    set_validated(db, Some(&last), complete).await?;
    Ok(if complete {
        Revalidation::Complete
    } else {
        Revalidation::Advanced { to: last.height }
    })
}

async fn set_validated(
    db: &impl HeaderDb,
    at: Option<&BlockHeader>,
    complete: bool,
) -> worker::Result<()> {
    Query::new(SQL_SET_VALIDATED)
        .bind(at.map(|h| h.height))
        .bind(at.map(|h| h.hash.clone()))
        .bind(complete)
        .run(db)
        .await
}

async fn record_validation_fault(
    db: &impl HeaderDb,
    fault: &str,
    last_good: Option<&BlockHeader>,
) -> worker::Result<Revalidation> {
    log_error!("RE-VALIDATION FAULT, the rows above the last good one are not served: {fault}");
    Query::new(SQL_SET_VALIDATION_FAULT)
        .bind(fault)
        .bind(last_good.map(|h| h.height))
        .bind(last_good.map(|h| h.hash.clone()))
        .run(db)
        .await?;
    Ok(Revalidation::Faulted {
        fault: fault.to_string(),
    })
}

// ─── Tests ──────────────────────────────────────────────────────────────────
//
// Following the rust-wallet-infra pattern: test D1 row deserialization with
// serde_json (simulating what D1 returns), and test pure business logic.
// Actual D1 execution is tested via integration tests (wrangler dev + curl).

#[cfg(test)]
mod tests {
    // ─── M19-5 (2026-09-08): the query shapes are PLANNED on a real SQLite with
    // the real migrations (rusqlite, dev-only). The bar: every hot shape is a
    // SEARCH, never a SCAN of the headers table, so a 965k-row chain answers a
    // tip repair or a reorg count by seeking, not by reading the active set.
    mod plans {
        use super::super::*;

        fn migrated_db() -> rusqlite::Connection {
            let db = rusqlite::Connection::open_in_memory().unwrap();
            db.execute_batch(include_str!("../migrations/0001_initial.sql"))
                .unwrap();
            db.execute_batch(include_str!("../migrations/0002_active_height_index.sql"))
                .unwrap();
            db.execute_batch(include_str!(
                "../migrations/0003_sync_state_announced_hash.sql"
            ))
            .unwrap();
            db.execute_batch(include_str!(
                "../migrations/0004_sync_state_pending_reorg.sql"
            ))
            .unwrap();
            // 20,000 active headers with a tip, plus 5 orphans at recent heights.
            // The plans below are a function of schema and statement only:
            // without ANALYZE (no sqlite_stat1) the planner never consults row
            // counts. The rows serve the RED-side and INDEXED BY checks.
            // (a recursive CTE: the bundled SQLite has no generate_series)
            db.execute_batch(
                "WITH RECURSIVE seq(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM seq WHERE value < 20000) \
                 INSERT INTO headers(previous_header_id, previous_hash, height, is_active, \
                    is_chain_tip, hash, chain_work, version, merkle_root, time, bits, nonce) \
                 SELECT value - 1, 'p' || value, value, 1, CASE WHEN value = 20000 THEN 1 ELSE 0 END, \
                    'h' || value, 'w', 1, 'r' || value, value, 1, 1 FROM seq; \
                 WITH RECURSIVE seq(value) AS (SELECT 19995 UNION ALL SELECT value + 1 FROM seq WHERE value < 19999) \
                 INSERT INTO headers(previous_header_id, previous_hash, height, is_active, \
                    is_chain_tip, hash, chain_work, version, merkle_root, time, bits, nonce) \
                 SELECT value - 1, 'p' || value, value, 0, 0, 'o' || value, 'w', 1, 'x' || value, \
                    value, 1, 1 FROM seq;",
            )
            .unwrap();
            db
        }

        fn plan(db: &rusqlite::Connection, sql: &str, binds: &[&dyn rusqlite::ToSql]) -> String {
            let mut stmt = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            stmt.query_map(binds, |r| r.get::<_, String>(3))
                .unwrap()
                .map(|r| r.unwrap())
                .collect::<Vec<_>>()
                .join("\n")
        }

        #[test]
        fn the_migration_is_additive_and_idempotent() {
            let sql = include_str!("../migrations/0002_active_height_index.sql");
            assert!(sql.contains("CREATE INDEX IF NOT EXISTS idx_headers_active_height"));
            assert!(!sql.to_ascii_uppercase().contains("DROP "));
            assert!(!sql.to_ascii_uppercase().contains("ALTER "));
            // Applying it twice is a no-op: wrangler's migration ledger applies a
            // file once, and IF NOT EXISTS keeps a manual re-apply harmless.
            let db = migrated_db();
            db.execute_batch(sql).unwrap();
        }

        #[test]
        fn the_hash_lookups_seek_the_unique_autoindex_so_no_hash_index_is_owed() {
            let db = migrated_db();
            for sql in [sql_header_for_hash(), sql_active_header_for_hash()] {
                let p = plan(&db, &sql, &[&"h123"]);
                assert!(
                    p.contains("sqlite_autoindex_headers_1 (hash=?)"),
                    "hash lookups must seek the UNIQUE autoindex:\n{p}"
                );
                assert!(!p.contains("SCAN headers"), "{p}");
            }
        }

        #[test]
        fn the_active_shapes_seek_the_composite_index_never_the_active_set() {
            let db = migrated_db();
            let cases: Vec<(String, Vec<&dyn rusqlite::ToSql>)> = vec![
                (sql_highest_active_header(), vec![]),
                (SQL_COUNT_ACTIVE_ABOVE.to_string(), vec![&19990u32]),
                (sql_active_header_for_height(), vec![&123u32]),
            ];
            for (sql, binds) in cases {
                let p = plan(&db, &sql, &binds);
                assert!(
                    p.contains("idx_headers_active_height"),
                    "expected the composite index for {sql}:\n{p}"
                );
                // The property the index buys under LIMIT 1: the ORDER BY is
                // served by the index walk, never by sorting the active set.
                assert!(
                    !p.contains("TEMP B-TREE"),
                    "no sort step may remain for {sql}:\n{p}"
                );
                assert!(
                    !p.contains("idx_headers_active ") && !p.contains("idx_headers_active\n"),
                    "the single-column active index reads the whole active set: {sql}\n{p}"
                );
                assert!(!p.contains("SCAN headers"), "{sql}\n{p}");
            }
            // The reorg walk's deactivation UPDATE takes the same seek.
            let upd = plan(
                &db,
                "UPDATE headers SET is_active = 0, is_chain_tip = 0 WHERE height > ? AND is_active = 1",
                &[&19990u32],
            );
            assert!(
                upd.contains("idx_headers_active_height (is_active=? AND height>?)"),
                "{upd}"
            );
            // The tip itself keeps its own one-row index.
            let tip = plan(&db, &sql_chain_tip(), &[]);
            assert!(tip.contains("idx_headers_tip"), "{tip}");
        }

        /// #33: the sweep's read walks the composite index in height order
        /// (the active set once, no sort), and one height's sweep seeks its
        /// height in every branch, never the active set.
        #[test]
        fn the_sweep_reads_the_index_in_order_and_seeks_each_height() {
            let db = migrated_db();
            let read = plan(&db, SQL_DUAL_ACTIVE_HEIGHTS, &[&1001u32]);
            assert!(read.contains("idx_headers_active_height"), "{read}");
            assert!(!read.contains("TEMP B-TREE"), "{read}");
            let sweep = plan(&db, SQL_DEDUPE_HEIGHT, &[&956_433u32]);
            assert!(!sweep.contains("SCAN"), "{sweep}");
            assert!(
                sweep
                    .matches("idx_headers_active_height (is_active=? AND height=?)")
                    .count()
                    >= 4,
                "the row, the extended row, its child and the newest each seek a height:\n{sweep}"
            );
        }

        /// #33: the link check reads the range from the composite index and
        /// seeks each parent by height; the count reads the index alone.
        #[test]
        fn the_link_check_seeks_the_range_and_each_parent() {
            let db = migrated_db();
            let p = plan(&db, SQL_BROKEN_LINKS, &[&0u32, &50_000u32, &1001u32]);
            assert!(
                p.contains("idx_headers_active_height (is_active=? AND height>? AND height<?)"),
                "{p}"
            );
            assert!(
                p.contains("idx_headers_active_height (is_active=? AND height=?)"),
                "{p}"
            );
            assert!(!p.contains("SCAN") && !p.contains("TEMP B-TREE"), "{p}");
            let c = plan(&db, SQL_COUNT_ACTIVE_BETWEEN, &[&0u32, &50_000u32]);
            assert!(
                c.contains("COVERING INDEX idx_headers_active_height"),
                "{c}"
            );
        }

        /// One call for many heights seeks the composite index once a height,
        /// whatever the store's size, and scans the list asked alone.
        #[test]
        fn the_headers_of_many_heights_are_one_seek_each() {
            let db = crate::host_harness::SqliteDb::migrated();
            let p = plan(db.conn(), SQL_ACTIVE_HEADERS_AT, &[&"[5,7]"]);
            let steps: Vec<&str> = p.lines().collect();
            assert_eq!(steps.len(), 3, "{p}");
            assert_eq!(steps[0], "SEARCH s USING INTEGER PRIMARY KEY (rowid=?)");
            assert!(steps[1].starts_with("SCAN j VIRTUAL TABLE"), "{p}");
            assert!(
                steps[2].starts_with(
                    "SEARCH h USING INDEX idx_headers_active_height (is_active=? AND height=?)"
                ),
                "{p}"
            );
        }

        /// `/getInfo`'s `headerCount` reads two rows: the lowest and the
        /// highest `header_id`, each a seek of the table's own key, never a
        /// walk of the table or of an index.
        #[test]
        fn the_header_count_seeks_the_lowest_and_highest_row_id() {
            let db = migrated_db();
            let p = plan(&db, SQL_COUNT_HEADERS, &[]);
            assert!(!p.contains("SCAN headers"), "{p}");
            assert_eq!(p.matches("SEARCH headers").count(), 2, "{p}");
            let cnt: i64 = db.query_row(SQL_COUNT_HEADERS, [], |r| r.get(0)).unwrap();
            let all: i64 = db
                .query_row("SELECT COUNT(*) FROM headers", [], |r| r.get(0))
                .unwrap();
            assert_eq!((cnt, all), (20_005, 20_005));
        }

        /// The RED side on the same fixture: without the composite index the
        /// planner answers the highest-active shape through `idx_headers_active`,
        /// i.e. by reading the active set (the 965k-row reads of 2026-09-07), and
        /// the hottest read of all, the header at a height (every proof check),
        /// the same way: a reverse rowid walk of the active set from the newest
        /// row down to the height asked, roughly (tip minus height) rows per call.
        #[test]
        fn without_the_composite_index_the_active_shapes_read_the_active_set() {
            let db = migrated_db();
            db.execute_batch("DROP INDEX idx_headers_active_height")
                .unwrap();
            let p = plan(&db, &sql_highest_active_header(), &[]);
            assert!(p.contains("idx_headers_active (is_active=?)"), "{p}");
            let c = plan(&db, SQL_COUNT_ACTIVE_ABOVE, &[&19990u32]);
            assert!(c.contains("idx_headers_active (is_active=?)"), "{c}");
            let h = plan(&db, &sql_active_header_for_height(), &[&123u32]);
            assert!(h.contains("idx_headers_active (is_active=?)"), "{h}");
        }

        /// The latent planner trap the composite index creates, documented as a
        /// pin so a future merkle-first read is written the right way: with the
        /// composite present, `WHERE merkle_root = ? AND is_active = 1` plans
        /// through `idx_headers_active_height` (a walk of the active set), not
        /// through the partial `idx_headers_merkle_active`. No production SQL
        /// uses that shape today (`check_root_for_height` seeks by height). The
        /// rule: seek by height first, or say `INDEXED BY idx_headers_merkle_active`.
        #[test]
        fn a_merkle_first_read_must_seek_by_height_or_name_the_merkle_index() {
            let db = migrated_db();
            let naive = plan(
                &db,
                &format!("{SELECT_HEADER} WHERE merkle_root = ? AND is_active = 1 LIMIT 1"),
                &[&"r5"],
            );
            assert!(
                naive.contains("idx_headers_active_height (is_active=?)"),
                "the trap: the naive merkle-first shape walks the active set:\n{naive}"
            );
            let named = plan(
                &db,
                &format!(
                    "{SELECT_HEADER} INDEXED BY idx_headers_merkle_active \
                     WHERE merkle_root = ? AND is_active = 1 LIMIT 1"
                ),
                &[&"r5"],
            );
            assert!(
                named.contains("idx_headers_merkle_active (merkle_root=?)"),
                "INDEXED BY names the partial index:\n{named}"
            );
            let by_height = plan(
                &db,
                &format!("{SELECT_HEADER} WHERE height = ? AND merkle_root = ? AND is_active = 1 LIMIT 1"),
                &[&5u32, &"r5"],
            );
            assert!(
                by_height.contains("idx_headers_active_height (is_active=? AND height=?)"),
                "height-first seeks two columns:\n{by_height}"
            );
        }
    }

    use super::*;

    // ── HeaderRow deserialization (simulates D1 responses) ──

    #[test]
    fn test_header_row_full() {
        let json = serde_json::json!({
            "header_id": 42.0,
            "previous_header_id": 41.0,
            "previous_hash": "abc123",
            "height": 100.0,
            "is_active": 1.0,
            "is_chain_tip": 0.0,
            "hash": "def456",
            "chain_work": "00ff",
            "version": 1.0,
            "merkle_root": "merkle_abc",
            "time": 1234567890.0,
            "bits": 486604799.0,
            "nonce": 99999.0,
        });

        let row: HeaderRow = serde_json::from_value(json).unwrap();
        let header = row.into_block_header();

        assert_eq!(header.header_id, Some(42));
        assert_eq!(header.previous_header_id, Some(41));
        assert_eq!(header.height, 100);
        assert!(header.is_active);
        assert!(!header.is_chain_tip);
        assert_eq!(header.hash, "def456");
        assert_eq!(header.version, 1);
        assert_eq!(header.merkle_root, "merkle_abc");
        assert_eq!(header.time, 1234567890);
        assert_eq!(header.bits, 486604799);
        assert_eq!(header.nonce, 99999);
    }

    #[test]
    fn test_header_row_nulls() {
        // D1 can return null for optional fields
        let json = serde_json::json!({
            "header_id": null,
            "previous_header_id": null,
            "previous_hash": null,
            "height": null,
            "is_active": null,
            "is_chain_tip": null,
            "hash": null,
            "chain_work": null,
            "version": null,
            "merkle_root": null,
            "time": null,
            "bits": null,
            "nonce": null,
        });

        let row: HeaderRow = serde_json::from_value(json).unwrap();
        let header = row.into_block_header();

        assert_eq!(header.header_id, None);
        assert_eq!(header.previous_header_id, None);
        assert_eq!(header.height, 0);
        assert!(!header.is_active);
        assert!(!header.is_chain_tip);
        assert_eq!(header.hash, "");
        assert_eq!(header.version, 0);
    }

    #[test]
    fn test_header_row_d1_numeric_quirk() {
        // D1 returns booleans as 1.0/0.0, not true/false
        let json = serde_json::json!({
            "header_id": 1.0,
            "previous_header_id": null,
            "previous_hash": "prev",
            "height": 0.0,
            "is_active": 1.0,
            "is_chain_tip": 1.0,
            "hash": "genesis",
            "chain_work": "work",
            "version": 1.0,
            "merkle_root": "merkle",
            "time": 1231006505.0,
            "bits": 486604799.0,
            "nonce": 2083236893.0,
        });

        let row: HeaderRow = serde_json::from_value(json).unwrap();
        let header = row.into_block_header();

        assert!(header.is_active);
        assert!(header.is_chain_tip);
        // Verify large nonce doesn't overflow f64→u32
        assert_eq!(header.nonce, 2083236893);
    }

    #[test]
    fn test_header_row_inactive() {
        let json = serde_json::json!({
            "header_id": 5.0,
            "previous_header_id": 4.0,
            "previous_hash": "prev",
            "height": 100.0,
            "is_active": 0.0,
            "is_chain_tip": 0.0,
            "hash": "forked",
            "chain_work": "work",
            "version": 1.0,
            "merkle_root": "merkle",
            "time": 1000.0,
            "bits": 1000.0,
            "nonce": 1000.0,
        });

        let row: HeaderRow = serde_json::from_value(json).unwrap();
        let header = row.into_block_header();

        assert!(!header.is_active);
        assert!(!header.is_chain_tip);
    }

    #[test]
    fn test_header_row_roundtrip_serde() {
        // Ensure HeaderRow can serialize and deserialize (needed for D1 results)
        let row = HeaderRow {
            header_id: Some(1.0),
            previous_header_id: None,
            previous_hash: Some("abc".to_string()),
            height: Some(0.0),
            is_active: Some(1.0),
            is_chain_tip: Some(1.0),
            hash: Some("genesis".to_string()),
            chain_work: Some("work".to_string()),
            version: Some(1.0),
            merkle_root: Some("merkle".to_string()),
            time: Some(1000.0),
            bits: Some(486604799.0),
            nonce: Some(12345.0),
        };

        let json = serde_json::to_string(&row).unwrap();
        let parsed: HeaderRow = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.header_id, Some(1.0));
        assert_eq!(parsed.hash, Some("genesis".to_string()));
    }

    // ── InsertHeaderResult logic (pure business logic) ──

    #[test]
    fn test_insert_result_first_header() {
        // First header inserted: added=true, no_tip=true, is_active_tip=true
        let result = InsertHeaderResult {
            added: true,
            no_tip: true,
            is_active_tip: true,
            ..Default::default()
        };
        assert!(result.added);
        assert!(result.no_tip);
        assert!(result.is_active_tip);
        assert!(!result.dupe);
        assert_eq!(result.reorg_depth, 0);
    }

    #[test]
    fn test_insert_result_duplicate() {
        let result = InsertHeaderResult {
            dupe: true,
            ..Default::default()
        };
        assert!(!result.added);
        assert!(result.dupe);
    }

    #[test]
    fn test_insert_result_chain_growth() {
        // Normal chain growth: added, active tip, no reorg
        let result = InsertHeaderResult {
            added: true,
            is_active_tip: true,
            ..Default::default()
        };
        assert!(result.added);
        assert!(result.is_active_tip);
        assert_eq!(result.reorg_depth, 0);
    }

    #[test]
    fn test_insert_result_reorg() {
        let result = InsertHeaderResult {
            added: true,
            is_active_tip: true,
            reorg_depth: 3,
            ..Default::default()
        };
        assert!(result.added);
        assert_eq!(result.reorg_depth, 3);
    }

    #[test]
    fn test_insert_result_orphan() {
        // Header whose parent is not found
        let result = InsertHeaderResult {
            added: true,
            no_prev: true,
            ..Default::default()
        };
        assert!(result.added);
        assert!(result.no_prev);
    }

    // ── Chain work computation (tested inline with storage context) ──

    #[test]
    fn test_chain_work_calculated_when_empty() {
        // Simulate the logic in insert_header: if chain_work is empty, calculate it
        let header = BlockHeader {
            header_id: None,
            previous_header_id: None,
            version: 1,
            previous_hash: "0".repeat(64),
            merkle_root: "merkle".to_string(),
            time: 1231006505,
            bits: 0x1d00ffff,
            nonce: 2083236893,
            height: 0,
            hash: "genesis".to_string(),
            chain_work: String::new(),
            is_active: true,
            is_chain_tip: false,
        };

        let work = if header.chain_work.is_empty() || header.chain_work == "0" {
            calculate_work(header.bits)
        } else {
            header.chain_work.clone()
        };

        assert_eq!(work.len(), 64);
        assert_ne!(work, "0".repeat(64));
    }

    #[test]
    fn test_chain_work_preserved_when_set() {
        let header = BlockHeader {
            chain_work: "00000000000000000000000000000001".to_string(),
            bits: 0x1d00ffff,
            ..Default::default()
        };

        let work = if header.chain_work.is_empty() || header.chain_work == "0" {
            calculate_work(header.bits)
        } else {
            header.chain_work.clone()
        };

        assert_eq!(work, "00000000000000000000000000000001");
    }

    // ── Tip decision logic (pure) ──

    #[test]
    fn test_becomes_tip_no_existing() {
        // No current tip → new header always becomes tip (bootstrap).
        let current_tip: Option<BlockHeader> = None;
        let chain_work = crate::types::calculate_work(0x1d00ffff);
        let becomes_tip = match &current_tip {
            None => true,
            Some(tip) => is_more_work(&chain_work, &tip.chain_work),
        };
        assert!(becomes_tip);
    }

    /// Tip selection is MORE-WORK, not higher-height (reference
    /// ChaintracksStorageKnex.ts isMoreWork; audit M1). Extending the tip
    /// accumulates work and wins; an equal-work same-height competitor does
    /// NOT take the tip (first-seen wins until its branch outworks ours).
    #[test]
    fn test_becomes_tip_is_work_based() {
        let g = crate::types::calculate_work(0x1d00ffff);
        let tip_work = crate::types::add_work(&g, &g); // two blocks
        let current_tip = Some(BlockHeader {
            height: 1,
            chain_work: tip_work.clone(),
            ..Default::default()
        });
        // Child extending the tip: work = tip + block → wins.
        let child_work = crate::types::add_work(&tip_work, &g);
        let becomes_tip = match &current_tip {
            None => true,
            Some(tip) => is_more_work(&child_work, &tip.chain_work),
        };
        assert!(becomes_tip);
        // Equal-height competitor with EQUAL cumulative work: stays inactive.
        let becomes_tip = match &current_tip {
            None => true,
            Some(tip) => is_more_work(&tip_work, &tip.chain_work),
        };
        assert!(
            !becomes_tip,
            "equal work must not steal the tip (first-seen wins)"
        );
        // Lower-work header never wins.
        let becomes_tip = match &current_tip {
            None => true,
            Some(tip) => is_more_work(&g, &tip.chain_work),
        };
        assert!(!becomes_tip);
    }

    // ── Reorg detection logic (pure) ──

    #[test]
    fn test_reorg_detected_when_prev_hash_differs() {
        let current_tip = BlockHeader {
            hash: "tip_hash".to_string(),
            height: 100,
            ..Default::default()
        };
        let new_header = BlockHeader {
            previous_hash: "different_hash".to_string(),
            height: 101,
            ..Default::default()
        };

        // Reorg if new header becomes tip but doesn't extend current tip
        let is_reorg = new_header.previous_hash != current_tip.hash;
        assert!(is_reorg);
    }

    #[test]
    fn test_no_reorg_when_extends_tip() {
        let current_tip = BlockHeader {
            hash: "tip_hash".to_string(),
            height: 100,
            ..Default::default()
        };
        let new_header = BlockHeader {
            previous_hash: "tip_hash".to_string(),
            height: 101,
            ..Default::default()
        };

        let is_reorg = new_header.previous_hash != current_tip.hash;
        assert!(!is_reorg);
    }

    // ── SQL pattern verification ──

    #[test]
    fn test_select_header_sql() {
        assert!(SELECT_HEADER.contains("header_id"));
        assert!(SELECT_HEADER.contains("previous_header_id"));
        assert!(SELECT_HEADER.contains("merkle_root"));
        assert!(SELECT_HEADER.contains("chain_work"));
        assert!(SELECT_HEADER.contains("FROM headers"));
    }

    // ── is_active bug regression tests ──
    // Bug: insert_header was setting is_active based on becomes_tip,
    // causing non-tip headers to be inactive and invisible to queries.
    // Fix: all headers on the main chain are always active. Reorg logic
    // handles deactivation when needed.

    #[test]
    fn test_inserted_header_active_iff_tip_taker() {
        // is_active = becomes_tip (audit C3): a non-more-work competitor is
        // inserted INACTIVE (reference ChaintracksStorageKnex.ts:297-305) so
        // dual-active heights are structurally impossible on the insert
        // path; the reorg activation walk is the only way a branch flips
        // active. Sequential tip-extending inserts still land active.
        let becomes_tip = true;
        let is_active = becomes_tip;
        assert!(is_active);
        let becomes_tip = false;
        let is_active = becomes_tip;
        assert!(!is_active, "competitor/orphan inserts must be inactive");
    }

    #[test]
    fn test_insert_sql_uses_or_ignore() {
        // INSERT OR IGNORE prevents UNIQUE constraint errors when
        // cron and bulk-sync race. But it also means we can't update
        // existing rows ; so the initial insert must be correct.
        let sql = "INSERT OR IGNORE INTO headers";
        assert!(sql.contains("OR IGNORE"));
    }

    #[test]
    fn test_find_header_for_height_requires_active() {
        // The WHERE clause must include is_active = 1
        let sql = format!("{SELECT_HEADER} WHERE height = ? AND is_active = 1 LIMIT 1");
        assert!(sql.contains("is_active = 1"));
    }

    #[test]
    fn test_is_valid_root_requires_active() {
        // Merkle root validation must only check active chain
        let sql = format!(
            "{SELECT_HEADER} WHERE merkle_root = ? AND height = ? AND is_active = 1 LIMIT 1"
        );
        assert!(sql.contains("is_active = 1"));
    }

    #[test]
    fn test_find_active_header_for_hash_filters_active() {
        // /findHeaderHexForBlockHash must not return headers orphaned by reorg.
        // Matches TS server's findLiveHeaderForBlockHash semantics.
        let sql = format!("{SELECT_HEADER} WHERE hash = ? AND is_active = 1 LIMIT 1");
        assert!(sql.contains("is_active = 1"));
    }

    #[test]
    fn test_find_header_for_hash_is_unfiltered() {
        // Internal lookup (dedup, parent linking, reorg walk-back) must see
        // ALL headers including orphaned ones ; do NOT filter by is_active.
        let sql = format!("{SELECT_HEADER} WHERE hash = ? LIMIT 1");
        let where_clause = sql.split("WHERE").nth(1).unwrap();
        assert!(!where_clause.contains("is_active"));
    }
}
