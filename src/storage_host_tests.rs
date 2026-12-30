//! The unit tier of the host harness (bsv-low M19B-G2, 2026-09-08): one test
//! per `HeaderDb` method on the rusqlite implementation, then one per storage
//! and announce behavior the reorg producer stands on, each driven through the
//! REAL function (`insert_header`, `handle_reorg`, `find_chain_tip`,
//! `read_pending_reorg` / `clear_pending_reorg`, `notify_if_tip_advanced`) on
//! a real SQLite carrying the real migrations. Every test names, in its doc,
//! the one line that reds it.

use crate::d1::{HeaderDb, Query};
use crate::host_harness::{
    announce_counters, announced, block_hash, flags, header, header_at, header_id, heavy_root,
    min_difficulty_rule, pending, regtest, Handed, RecordedWebhooks, Recorder, SqliteDb,
    EQUAL_WORK_BITS, HEAVY_BITS,
};
use crate::storage::{
    find_chain_tip, find_header_for_height, get_info, handle_reorg, insert_header,
    sql_active_headers_between, sql_chain_tip, sql_header_for_hash, HeaderRow,
    RECORD_PENDING_REORG_SQL, SELECT_HEADER, SQL_ACTIVATE_HASH, SQL_CLEAR_CHAIN_TIP,
    SQL_COUNT_ACTIVE_ABOVE, SQL_DEACTIVATE_ABOVE, SQL_SET_CHAIN_TIP_ACTIVE,
};
use crate::sync::{
    clear_pending_reorg, finish_sync, notify_if_tip_advanced, read_pending_reorg,
    tip_is_unannounced, ANNOUNCED_TIP_SQL, CLEAR_PENDING_REORG_SQL, READ_PENDING_REORG_SQL,
    TIP_ANNOUNCE_SQL,
};
use crate::types::{add_work, calculate_work, BlockHeader, Chain};

const HOOK: &str =
    "APP_LAYER_BETA=https://your-worker.your-account.workers.dev/internal/tip-changed";

/// The incident height.
const H: u32 = 965_771;

/// X at H-2 (the bootstrap row, its parent unknown to the store), Y at H-1.
fn x_and_y() -> (BlockHeader, BlockHeader) {
    let x = header(H - 2, "x", &block_hash("the block below x"));
    let y = header(H - 1, "y", &x.hash);
    (x, y)
}

/// X, Y and A at H, inserted through the real path: A is the active tip.
async fn chain_to_a(db: &impl HeaderDb) -> (BlockHeader, BlockHeader, BlockHeader) {
    let (x, y) = x_and_y();
    let a = header(H, "a", &y.hash);
    for h in [&x, &y, &a] {
        let r = insert_header(db, regtest(), h).await.unwrap();
        assert!(r.added && r.is_active_tip && r.reorg_depth == 0, "{r:?}");
    }
    (x, y, a)
}

/// `chain_to_a`, then A' (equal work, inactive) and B' (flips the tip): the
/// pending fork is H.
async fn chain_reorged(db: &impl HeaderDb) -> (BlockHeader, BlockHeader) {
    let (_x, y, _a) = chain_to_a(db).await;
    let a2 = header(H, "a prime", &y.hash);
    insert_header(db, regtest(), &a2).await.unwrap();
    let b2 = header(H + 1, "b prime", &a2.hash);
    let r = insert_header(db, regtest(), &b2).await.unwrap();
    assert_eq!(r.reorg_depth, 1, "{r:?}");
    (a2, b2)
}

#[derive(serde::Deserialize)]
struct CountRow {
    cnt: Option<f64>,
}

// ─── One test per HeaderDb method ───────────────────────────────────────────

/// `first` answers the FIRST row of the read in statement order, `None` when
/// the read answers nothing. To red: `SqliteDb::first`, `.next()` to `.last()`.
#[tokio::test]
async fn first_answers_the_first_row_in_statement_order_or_none() {
    let db = SqliteDb::migrated();
    let none: Option<HeaderRow> = Query::new(sql_header_for_hash())
        .bind("nothing")
        .first(&db)
        .await
        .unwrap();
    assert!(none.is_none());
    chain_to_a(&db).await;
    let lowest: Option<HeaderRow> = Query::new(format!("{SELECT_HEADER} ORDER BY height ASC"))
        .first(&db)
        .await
        .unwrap();
    assert_eq!(lowest.unwrap().height, Some(f64::from(H - 2)));
    let highest: Option<HeaderRow> = Query::new(format!("{SELECT_HEADER} ORDER BY height DESC"))
        .first(&db)
        .await
        .unwrap();
    assert_eq!(highest.unwrap().height, Some(f64::from(H)));
    let count: Option<CountRow> = Query::new(SQL_COUNT_ACTIVE_ABOVE)
        .bind(H - 2)
        .first(&db)
        .await
        .unwrap();
    assert_eq!(count.unwrap().cnt, Some(2.0));
}

/// `all` answers every row in statement order. To red: `SqliteDb::all`,
/// `.collect()` after a `.take(1)`.
#[tokio::test]
async fn all_answers_every_row_in_statement_order() {
    let db = SqliteDb::migrated();
    let empty: Vec<HeaderRow> = Query::new(format!("{SELECT_HEADER} ORDER BY height ASC"))
        .all(&db)
        .await
        .unwrap();
    assert!(empty.is_empty());
    let (x, y, a) = chain_to_a(&db).await;
    let rows: Vec<HeaderRow> = Query::new(format!("{SELECT_HEADER} ORDER BY height DESC"))
        .all(&db)
        .await
        .unwrap();
    let hashes: Vec<String> = rows.into_iter().map(|r| r.hash.unwrap()).collect();
    assert_eq!(hashes, vec![a.hash, y.hash, x.hash]);
}

/// `execute` answers the rows a write changed, the number the announce
/// record is built on. To red: `SqliteDb::execute`, `changed as u32` to `0`.
#[tokio::test]
async fn execute_answers_the_rows_it_changed() {
    let db = SqliteDb::migrated();
    let (x, _y, _a) = chain_to_a(&db).await;
    let none = Query::new(SQL_ACTIVATE_HASH)
        .bind("no such hash")
        .run_changes(&db)
        .await
        .unwrap();
    assert_eq!(none, 0);
    let two = Query::new(SQL_DEACTIVATE_ABOVE)
        .bind(H - 2)
        .run_changes(&db)
        .await
        .unwrap();
    assert_eq!(two, 2, "Y and A sit above X");
    let one = Query::new(SQL_ACTIVATE_HASH)
        .bind(x.hash.as_str())
        .run_changes(&db)
        .await
        .unwrap();
    assert_eq!(
        one, 1,
        "an UPDATE that changes no value still counts its matched row"
    );
}

/// `batch` applies every statement, in order, as one transaction: the tip
/// move's clear-then-set lands as a whole. To red: `SqliteDb::batch`, drop
/// the `tx.commit()` (the transaction rolls back on drop).
#[tokio::test]
async fn batch_applies_every_statement_in_order_as_one_transaction() {
    let db = SqliteDb::migrated();
    let (x, _y, a) = chain_to_a(&db).await;
    db.batch(vec![
        Query::new(SQL_CLEAR_CHAIN_TIP),
        Query::new(SQL_SET_CHAIN_TIP_ACTIVE).bind(x.hash.as_str()),
    ])
    .await
    .unwrap();
    assert_eq!(
        flags(&db, &a.hash),
        (true, false),
        "the old tip flag cleared"
    );
    assert_eq!(
        flags(&db, &x.hash),
        (true, true),
        "the new tip set, in the same transaction"
    );
}

// ─── One test per storage behavior the producer stands on ───────────────────

/// A header extending the tip lands active, linked to its parent by row id,
/// with CUMULATIVE work, and takes the tip. To red: `insert_header`, delete
/// the `update_chain_tip(db, &header.hash)` call.
#[tokio::test]
async fn insert_header_lands_a_tip_extension_active_linked_and_cumulative() {
    let db = SqliteDb::migrated();
    let (x, y) = x_and_y();
    let r = insert_header(&db, regtest(), &x).await.unwrap();
    assert!(r.added && r.no_tip && r.no_prev && r.is_active_tip, "{r:?}");
    let r = insert_header(&db, regtest(), &y).await.unwrap();
    assert!(
        r.added && !r.no_tip && !r.no_prev && r.is_active_tip,
        "{r:?}"
    );
    assert_eq!(r.reorg_depth, 0);
    assert_eq!(flags(&db, &x.hash), (true, false));
    assert_eq!(flags(&db, &y.hash), (true, true));
    let stored_y = find_header_for_height(&db, H - 1).await.unwrap().unwrap();
    assert_eq!(stored_y.hash, y.hash);
    assert_eq!(stored_y.previous_header_id, Some(header_id(&db, &x.hash)));
    let g = calculate_work(EQUAL_WORK_BITS);
    assert_eq!(
        stored_y.chain_work,
        add_work(&g, &g),
        "parent work plus this block's"
    );
    let dupe = insert_header(&db, regtest(), &y).await.unwrap();
    assert!(dupe.dupe && !dupe.added, "{dupe:?}");
}

/// An equal-work sibling at the tip's height lands INACTIVE: the tip stays,
/// the served header at that height stays, no fork is recorded. This is the
/// 2026-09-07 shape and exactly why the child has to carry the fork. To red:
/// `insert_header`, `is_more_work(&chain_work, &tip.chain_work)` to
/// `!is_more_work(&tip.chain_work, &chain_work)` (equal work would win).
#[tokio::test]
async fn insert_header_lands_an_equal_work_sibling_inactive() {
    let db = SqliteDb::migrated();
    let (_x, y, a) = chain_to_a(&db).await;
    let a2 = header(H, "a prime", &y.hash);
    let r = insert_header(&db, regtest(), &a2).await.unwrap();
    assert!(r.added && !r.is_active_tip && !r.no_prev, "{r:?}");
    assert_eq!(r.reorg_depth, 0);
    assert_eq!(flags(&db, &a2.hash), (false, false));
    assert_eq!(flags(&db, &a.hash), (true, true));
    assert_eq!(
        find_header_for_height(&db, H).await.unwrap().unwrap().hash,
        a.hash
    );
    assert_eq!(find_chain_tip(&db).await.unwrap().unwrap().hash, a.hash);
    assert_eq!(pending(&db), None);
}

/// More cumulative work activates a branch: the child of the inactive
/// sibling flips the tip, the old branch above the fork goes inactive, the
/// new one active, the served header at the fork height changes, and the
/// fork is recorded. To red: `handle_reorg`, delete the
/// `batch.add(SQL_ACTIVATE_HASH, ...)` line (A' stays inactive).
#[tokio::test]
async fn insert_header_activates_a_branch_on_more_work() {
    let db = SqliteDb::migrated();
    let (x, y, a) = chain_to_a(&db).await;
    let a2 = header(H, "a prime", &y.hash);
    insert_header(&db, regtest(), &a2).await.unwrap();
    let b2 = header(H + 1, "b prime", &a2.hash);
    let r = insert_header(&db, regtest(), &b2).await.unwrap();
    assert!(r.added && r.is_active_tip && !r.no_prev, "{r:?}");
    assert_eq!(r.reorg_depth, 1, "A alone was orphaned");
    assert_eq!(flags(&db, &x.hash), (true, false));
    assert_eq!(flags(&db, &y.hash), (true, false));
    assert_eq!(flags(&db, &a.hash), (false, false));
    assert_eq!(flags(&db, &a2.hash), (true, false));
    assert_eq!(flags(&db, &b2.hash), (true, true));
    assert_eq!(
        find_header_for_height(&db, H).await.unwrap().unwrap().hash,
        a2.hash
    );
    assert_eq!(find_chain_tip(&db).await.unwrap().unwrap().hash, b2.hash);
    assert_eq!(pending(&db), Some(i64::from(H)));
}

/// A heavier competitor at the SAME height as the tip takes it at once (more
/// work, not more height), with a one-deep reorg recorded at that height.
/// Under the node's minimum-difficulty rule (`min_difficulty_rule`): Y, 21
/// minutes after X, carries the limit's bits; its sibling, a minute after X,
/// carries X's heavier bits. To red: the same `is_more_work` line as the
/// sibling test.
#[tokio::test]
async fn insert_header_activates_a_heavier_same_height_competitor() {
    let db = SqliteDb::migrated();
    let rule = min_difficulty_rule();
    let x = heavy_root();
    let y = header_at(H - 1, "y, late", &x.hash, EQUAL_WORK_BITS, x.time + 21 * 60);
    insert_header(&db, rule, &x).await.unwrap();
    insert_header(&db, rule, &y).await.unwrap();
    let heavy = header_at(H - 1, "y heavy, prompt", &x.hash, HEAVY_BITS, x.time + 60);
    let r = insert_header(&db, rule, &heavy).await.unwrap();
    assert!(r.added && r.is_active_tip, "{r:?}");
    assert_eq!(r.reorg_depth, 1, "Y orphaned");
    assert_eq!(flags(&db, &y.hash), (false, false));
    assert_eq!(flags(&db, &heavy.hash), (true, true));
    assert_eq!(pending(&db), Some(i64::from(H - 1)));
}

/// The rule the test above runs under is the node's, not a free pass: a
/// prompt Y at the limit's bits, or a late Y at X's, is refused.
#[tokio::test]
async fn under_the_minimum_difficulty_rule_the_bits_still_bind() {
    let db = SqliteDb::migrated();
    let rule = min_difficulty_rule();
    let x = heavy_root();
    insert_header(&db, rule, &x).await.unwrap();
    let prompt_light = header_at(
        H - 1,
        "prompt at the limit",
        &x.hash,
        EQUAL_WORK_BITS,
        x.time + 60,
    );
    let e = insert_header(&db, rule, &prompt_light).await.unwrap_err();
    assert!(format!("{e}").contains("bad-diffbits"), "{e}");
    let late_heavy = header_at(
        H - 1,
        "late at x's bits",
        &x.hash,
        HEAVY_BITS,
        x.time + 21 * 60,
    );
    let e = insert_header(&db, rule, &late_heavy).await.unwrap_err();
    assert!(format!("{e}").contains("bad-diffbits"), "{e}");
}

/// `find_chain_tip` reads the tip row, `None` on an empty store, and on a
/// torn state (two tip rows, audit C4) the higher one. To red:
/// `sql_chain_tip`, `height DESC` to `height ASC`.
#[tokio::test]
async fn find_chain_tip_reads_the_tip_none_when_empty_and_the_higher_of_a_torn_pair() {
    let db = SqliteDb::migrated();
    assert!(find_chain_tip(&db).await.unwrap().is_none());
    let (x, y, a) = chain_to_a(&db).await;
    let tip = find_chain_tip(&db).await.unwrap().unwrap();
    assert_eq!(
        (
            tip.height,
            tip.hash.as_str(),
            tip.is_chain_tip,
            tip.is_active
        ),
        (H, a.hash.as_str(), true, true)
    );
    assert_eq!(tip.previous_header_id, Some(header_id(&db, &y.hash)));
    db.conn()
        .execute(
            "UPDATE headers SET is_chain_tip = 1 WHERE hash = ?1",
            [&x.hash],
        )
        .unwrap();
    assert_eq!(
        find_chain_tip(&db).await.unwrap().unwrap().hash,
        a.hash,
        "the higher tip row wins"
    );
    assert_eq!(Query::new(sql_chain_tip()).sql(), sql_chain_tip());
}

/// `handle_reorg` deactivates the old branch above the common ancestor,
/// activates the new one, answers the count it deactivated, and records
/// `ancestor + 1` as the pending fork; it moves no tip flag (the caller
/// does). To red: `handle_reorg`, `(ancestor_height + 1)` to `ancestor_height`.
#[tokio::test]
async fn handle_reorg_deactivates_above_the_ancestor_activates_the_branch_and_records_ancestor_plus_one(
) {
    let db = SqliteDb::migrated();
    let (_x, y, a) = chain_to_a(&db).await;
    let a2 = header(H, "a prime", &y.hash);
    insert_header(&db, regtest(), &a2).await.unwrap();
    let b2 = header(H + 1, "b prime", &a2.hash);
    let tip = find_chain_tip(&db).await.unwrap().unwrap();
    assert_eq!(tip.hash, a.hash);
    let deactivated = handle_reorg(&db, &b2, &tip).await.unwrap();
    assert_eq!(deactivated, 1);
    assert_eq!(
        flags(&db, &a.hash),
        (false, false),
        "the orphan lost both flags"
    );
    assert_eq!(
        flags(&db, &a2.hash),
        (true, false),
        "activated, no tip flag from handle_reorg"
    );
    assert!(
        find_chain_tip(&db).await.unwrap().is_none(),
        "the tip move is the caller's"
    );
    assert_eq!(pending(&db), Some(i64::from(y.height + 1)));
    // no common ancestor within the walk: refused, nothing changed
    let stranger = header(H + 1, "a stranger", &block_hash("an unknown parent"));
    let orphan_tip = BlockHeader {
        hash: block_hash("another unknown"),
        height: H,
        ..Default::default()
    };
    let err = handle_reorg(&db, &stranger, &orphan_tip).await.unwrap_err();
    assert!(format!("{err}").contains("no common ancestor"), "{err}");
}

/// `read_pending_reorg` answers the fork WITHOUT consuming it (the POST now
/// sits between the read and the clear), and `clear_pending_reorg` is a CAS
/// on the height carried: a stale height is a no-op, the matching one clears.
/// To red: `clear_pending_reorg`, `.bind(carried as i64)` to `.bind(0i64)`.
#[tokio::test]
async fn read_pending_reorg_does_not_consume_and_clear_pending_reorg_is_a_cas() {
    let db = SqliteDb::migrated();
    assert_eq!(read_pending_reorg(&db).await, None);
    chain_reorged(&db).await;
    assert_eq!(read_pending_reorg(&db).await, Some(u64::from(H)));
    assert_eq!(
        read_pending_reorg(&db).await,
        Some(u64::from(H)),
        "a read consumes nothing"
    );
    clear_pending_reorg(&db, u64::from(H + 1)).await;
    assert_eq!(pending(&db), Some(i64::from(H)), "a stale clear is a no-op");
    clear_pending_reorg(&db, u64::from(H)).await;
    assert_eq!(pending(&db), None);
    assert_eq!(read_pending_reorg(&db).await, None);
}

/// Two reorgs between announces MIN-accumulate: the deeper fork is kept, a
/// shallower later one does not raise it. To red: `RECORD_PENDING_REORG_SQL`,
/// `pending_reorg_from > ?1` to `pending_reorg_from < ?1`.
#[tokio::test]
async fn the_pending_fork_min_accumulates_across_reorgs() {
    let db = SqliteDb::migrated();
    let (x, y, _a) = chain_to_a(&db).await;
    let a2 = header(H, "a prime", &y.hash);
    insert_header(&db, regtest(), &a2).await.unwrap();
    let b2 = header(H + 1, "b prime", &a2.hash);
    insert_header(&db, regtest(), &b2).await.unwrap();
    assert_eq!(pending(&db), Some(i64::from(H)));
    // deeper: a branch off X that outworks B' only at H+2
    let c = header(H - 1, "c", &x.hash);
    let d = header(H, "d", &c.hash);
    let e = header(H + 1, "e", &d.hash);
    let f = header(H + 2, "f", &e.hash);
    for h in [&c, &d, &e] {
        let r = insert_header(&db, regtest(), h).await.unwrap();
        assert!(!r.is_active_tip, "{r:?}");
    }
    let r = insert_header(&db, regtest(), &f).await.unwrap();
    assert_eq!(r.reorg_depth, 3, "Y, A prime, B prime");
    assert_eq!(pending(&db), Some(i64::from(H - 1)), "the deeper fork");
    // shallower: a sibling of F and its child
    let g = header(H + 2, "g", &e.hash);
    let g2 = header(H + 3, "g two", &g.hash);
    insert_header(&db, regtest(), &g).await.unwrap();
    let r = insert_header(&db, regtest(), &g2).await.unwrap();
    assert_eq!(r.reorg_depth, 1, "F");
    assert_eq!(
        pending(&db),
        Some(i64::from(H - 1)),
        "a shallower fork does not raise it"
    );
    // the statement alone, the way another isolate's batch runs it
    Query::new(RECORD_PENDING_REORG_SQL)
        .bind(i64::from(H - 3))
        .run(&db)
        .await
        .unwrap();
    assert_eq!(pending(&db), Some(i64::from(H - 3)));
    Query::new(RECORD_PENDING_REORG_SQL)
        .bind(i64::from(H))
        .run(&db)
        .await
        .unwrap();
    assert_eq!(pending(&db), Some(i64::from(H - 3)));
}

/// The clear is a CAS on the height read: a deeper fork recorded between the
/// read and the clear survives to the next announce, a matching height is
/// cleared, a stale height is a no-op. To red: `CLEAR_PENDING_REORG_SQL`,
/// delete ` AND pending_reorg_from = ?1`.
#[tokio::test]
async fn the_cas_clear_clears_a_matching_height_and_never_a_deeper_one_written_after_the_read() {
    let db = SqliteDb::migrated();
    let rec = Recorder::new(&db);
    chain_reorged(&rec).await;
    assert_eq!(pending(&db), Some(i64::from(H)));
    // another isolate's handle_reorg lands a deeper fork right after the read
    rec.after_first_of(READ_PENDING_REORG_SQL, |db| async move {
        Query::new(RECORD_PENDING_REORG_SQL)
            .bind(i64::from(H - 1))
            .run(db)
            .await
            .unwrap();
    });
    assert_eq!(read_pending_reorg(&rec).await, Some(u64::from(H)));
    clear_pending_reorg(&rec, u64::from(H)).await;
    assert_eq!(
        pending(&db),
        Some(i64::from(H - 1)),
        "the deeper fork survived the clear"
    );
    // a stale clear is a no-op
    let changed = Query::new(CLEAR_PENDING_REORG_SQL)
        .bind(i64::from(H))
        .run_changes(&db)
        .await
        .unwrap();
    assert_eq!(changed, 0);
    assert_eq!(pending(&db), Some(i64::from(H - 1)));
    // the matching height clears
    clear_pending_reorg(&rec, u64::from(H - 1)).await;
    assert_eq!(pending(&db), None);
}

/// The pre-check that runs before the POST (`tip_is_unannounced`) and the
/// record written after it (`TIP_ANNOUNCE_SQL`'s WHERE) decide the same on
/// every case: a fresh row, the same tip, a new height, a same-height other
/// hash, a lower height, a NULL hash. To red: `tip_is_unannounced`,
/// `last_height < height` to `last_height <= height`.
#[tokio::test]
async fn the_pre_check_and_the_announce_record_agree() {
    let db = SqliteDb::migrated();
    let cases: [(u32, Option<&str>, u32, &str, bool); 6] = [
        (0, None, H, "a", true),
        (H, Some("a"), H, "a", false),
        (H, Some("a"), H + 1, "b", true),
        (H, Some("a"), H, "b", true),
        (H + 5, Some("x"), H, "a", false),
        (H, None, H, "a", true),
    ];
    for (last_height, last_hash, height, hash, expected) in cases {
        db.conn()
            .execute(
                "UPDATE sync_state SET last_synced_height = ?1, last_announced_hash = ?2 WHERE id = 1",
                rusqlite::params![i64::from(last_height), last_hash],
            )
            .unwrap();
        let by_code = tip_is_unannounced(last_height, last_hash, height, hash);
        let by_statement = Query::new(TIP_ANNOUNCE_SQL)
            .bind(height)
            .bind(hash)
            .run_changes(&db)
            .await
            .unwrap()
            == 1;
        assert_eq!(
            by_code, expected,
            "the pre-check: {last_height} {last_hash:?} to {height} {hash}"
        );
        assert_eq!(
            by_statement, expected,
            "the record: {last_height} {last_hash:?} to {height} {hash}"
        );
    }
}

/// The announce records `(last_synced_height, last_announced_hash)` after a
/// delivery and fires on ANY tip change, height or hash: a new height, a
/// same-height replacement (a heavier competitor), never the same tip again,
/// never a height going backwards; the failure run stays 0 throughout. To
/// red: `TIP_ANNOUNCE_SQL`, `last_announced_hash <> ?2` to
/// `last_announced_hash = ?2`.
#[tokio::test]
async fn the_announce_records_the_hash_and_fires_on_any_tip_change_never_on_the_same_tip() {
    let db = SqliteDb::migrated();
    let hooks = RecordedWebhooks::new(HOOK, "bearer");
    // the node's minimum-difficulty rule: Y late (the limit's bits), its
    // heavier sibling prompt (X's bits); see `min_difficulty_rule`
    let rule = min_difficulty_rule();
    let x = heavy_root();
    let y = header_at(H - 1, "y, late", &x.hash, EQUAL_WORK_BITS, x.time + 21 * 60);
    assert_eq!(announced(&db), (0, None), "a fresh row: never announced");
    insert_header(&db, rule, &x).await.unwrap();
    notify_if_tip_advanced(&db, &hooks).await.unwrap();
    assert_eq!(hooks.take().len(), 1);
    assert_eq!(announced(&db), (i64::from(H - 2), Some(x.hash.clone())));
    notify_if_tip_advanced(&db, &hooks).await.unwrap();
    assert!(hooks.take().is_empty(), "the same tip again");
    insert_header(&db, rule, &y).await.unwrap();
    notify_if_tip_advanced(&db, &hooks).await.unwrap();
    assert_eq!(hooks.take().len(), 1, "a new height");
    assert_eq!(announced(&db), (i64::from(H - 1), Some(y.hash.clone())));
    // a heavier competitor at the SAME height: the hash changed, the height did not
    let heavy = header_at(H - 1, "y heavy, prompt", &x.hash, HEAVY_BITS, x.time + 60);
    insert_header(&db, rule, &heavy).await.unwrap();
    notify_if_tip_advanced(&db, &hooks).await.unwrap();
    let posts = hooks.take();
    assert_eq!(posts.len(), 1, "a same-height replacement fires");
    assert_eq!(
        posts[0].body,
        format!(
            r#"{{"height":{},"hash":"{}","reorgFrom":{}}}"#,
            H - 1,
            heavy.hash,
            H - 1
        )
    );
    assert_eq!(announced(&db), (i64::from(H - 1), Some(heavy.hash.clone())));
    // the row ahead of the tip (a stale isolate, an operator repair): silent, not moved backwards
    db.conn()
        .execute(
            "UPDATE sync_state SET last_synced_height = ?1, last_announced_hash = 'ahead' WHERE id = 1",
            [i64::from(H + 5)],
        )
        .unwrap();
    notify_if_tip_advanced(&db, &hooks).await.unwrap();
    assert!(hooks.take().is_empty(), "a lower height never fires");
    assert_eq!(
        announced(&db),
        (i64::from(H + 5), Some("ahead".to_string()))
    );
    assert_eq!(
        announce_counters(&db),
        (0, 0),
        "every delivery accepted: no failure run"
    );
}

/// The cron's tail: a D1 fault on the announce path is logged and the
/// cumulative-work repair still runs (round 3, LOW-2). The fault is injected
/// on the announce row read, before any POST; a corrupted legacy work value
/// on Y is repaired all the same. To red: `finish_sync`, the
/// `if let Err(e) = notify_if_tip_advanced(..)` back to a `?` / `unwrap`.
#[tokio::test]
async fn finish_sync_repairs_work_even_when_the_announce_faults() {
    let db = SqliteDb::migrated();
    let rec = Recorder::new(&db);
    let hooks = RecordedWebhooks::new(HOOK, "bearer");
    let (_x, y, _a) = chain_to_a(&rec).await;
    db.conn()
        .execute(
            "UPDATE headers SET chain_work = ?1 WHERE hash = ?2",
            rusqlite::params!["ff".repeat(32), y.hash],
        )
        .unwrap();
    rec.fault_first_of(ANNOUNCED_TIP_SQL);
    finish_sync(&rec, &hooks, None).await;
    assert!(
        hooks.take().is_empty(),
        "the announce faulted before any POST"
    );
    let g = calculate_work(EQUAL_WORK_BITS);
    let repaired: String = db
        .conn()
        .query_row(
            "SELECT chain_work FROM headers WHERE hash = ?1",
            [&y.hash],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        repaired,
        add_work(&g, &g),
        "Y's work repaired from its parent"
    );
    let handed = rec.handed();
    let faulted_at = handed
        .iter()
        .position(|h| matches!(h, Handed::First(q) if q.sql() == ANNOUNCED_TIP_SQL))
        .unwrap();
    assert!(
        handed[faulted_at + 1..]
            .iter()
            .any(|h| matches!(h, Handed::All(q) if q.sql() == sql_active_headers_between())),
        "the repair's window read ran after the faulted announce read"
    );
}

/// Round 5 (LOW-2): a migration applied in an earlier shape, or not at all,
/// is LOUD and visible: `/getInfo` names the missing column or table in
/// `tipAnnounceSchemaFault`, and the announce faults on that read or on the
/// claim with NOTHING consumed (no post, the marker, the row and the run
/// untouched). Three shapes: 0006's claim clock missing, 0006's deliveries
/// table missing, 0005's counters missing. To red: `get_info`, the
/// `schema_fault = Some(..)` assignments dropped.
#[tokio::test]
async fn a_missing_announce_column_or_table_is_named_on_get_info_and_the_announce_consumes_nothing()
{
    for (drop, names) in [
        (
            "ALTER TABLE sync_state DROP COLUMN claimed_at",
            "claimed_at",
        ),
        ("DROP TABLE announce_deliveries", "announce_deliveries"),
        (
            "ALTER TABLE sync_state DROP COLUMN announce_failures",
            "announce_failures",
        ),
    ] {
        let db = SqliteDb::migrated();
        let hooks = RecordedWebhooks::new(HOOK, "bearer");
        let (a2, b2) = chain_reorged(&db).await;
        let _ = a2;
        db.conn().execute(drop, []).unwrap();
        let row_before = announced(&db);
        let info = get_info(&db, &Chain::Main).await.unwrap();
        let fault = info.tip_announce_schema_fault.unwrap_or_default();
        assert!(fault.contains(names), "{drop}: /getInfo names it: {fault}");
        let err = notify_if_tip_advanced(&db, &hooks).await.unwrap_err();
        assert!(
            format!("{err}").contains(names),
            "{drop}: the announce fault names it: {err}"
        );
        assert!(hooks.take().is_empty(), "{drop}: nothing posted");
        assert_eq!(
            pending(&db),
            Some(i64::from(H)),
            "{drop}: the marker untouched"
        );
        assert_eq!(
            announced(&db),
            row_before,
            "{drop}: the claim did not land, the row untouched"
        );
        assert_ne!(row_before.1.as_deref(), Some(b2.hash.as_str()));
        finish_sync(&db, &hooks, None).await;
        assert!(
            hooks.take().is_empty(),
            "{drop}: the cron's tail logs the fault and consumes nothing"
        );
    }
    let healthy = get_info(&SqliteDb::migrated(), &Chain::Main).await.unwrap();
    assert_eq!(
        healthy.tip_announce_schema_fault, None,
        "absent when healthy"
    );
}

// ─── `/getInfo`'s `headerCount`: two rows read, the table's own count ──────

/// `headerCount` as `/getInfo` answers it, against `COUNT(*)` of the table.
async fn count_is_the_table_count(db: &SqliteDb, state: &str) -> u64 {
    let info = get_info(db, &Chain::Main).await.unwrap();
    let all: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM headers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(info.header_count, all as u64, "{state}");
    info.header_count
}

/// A row the bulk writer's statement lands as given (`SQL_INSERT_HEADER`),
/// active or not, with no check: the states no path refuses at the table.
fn land(db: &SqliteDb, h: &BlockHeader, active: bool) {
    db.conn()
        .execute(
            crate::storage::SQL_INSERT_HEADER,
            rusqlite::params![
                None::<i64>,
                h.previous_hash,
                h.height,
                active,
                false,
                h.hash,
                calculate_work(h.bits),
                h.version,
                h.merkle_root,
                h.time,
                h.bits,
                h.nonce
            ],
        )
        .unwrap();
}

/// `headerCount` equals the table's count in every state the service's
/// writes leave: an empty store; a store whose lowest row is a checkpoint
/// (nothing below it); a fork stored inactive; a reorg that moves the tip
/// to it; a header offered twice (the second insert ignored); a batch that
/// carries rows already stored; two active rows at one height and the sweep
/// that clears one; an active row above a hole in the active heights; a
/// batch rolled back by a failing statement. To red: count `MAX(header_id)`
/// alone (the store's lowest row id is not 1 once a store starts past one),
/// or count from one SELECT that names both MIN and MAX (a walk of the table).
#[tokio::test]
async fn the_header_count_equals_the_table_count_in_every_state_the_writes_leave() {
    let db = SqliteDb::migrated();
    assert_eq!(count_is_the_table_count(&db, "an empty store").await, 0);

    // The floor: the store starts at a checkpoint, nothing below it.
    let (_x, y, a) = chain_to_a(&db).await;
    assert_eq!(count_is_the_table_count(&db, "x, y, a").await, 3);

    // A fork stored inactive, then the reorg onto it.
    let a2 = header(H, "a prime", &y.hash);
    insert_header(&db, regtest(), &a2).await.unwrap();
    assert_eq!(count_is_the_table_count(&db, "a fork").await, 4);
    let b2 = header(H + 1, "b prime", &a2.hash);
    let r = insert_header(&db, regtest(), &b2).await.unwrap();
    assert_eq!(r.reorg_depth, 1, "{r:?}");
    assert_eq!(count_is_the_table_count(&db, "the reorg").await, 5);

    // A header offered again writes no row and spends no row id.
    let again = insert_header(&db, regtest(), &a).await.unwrap();
    assert!(again.dupe, "{again:?}");
    let c2 = header(H + 2, "c prime", &b2.hash);
    insert_header(&db, regtest(), &c2).await.unwrap();
    assert_eq!(
        count_is_the_table_count(&db, "a header offered twice").await,
        6
    );

    // A batch that carries rows already stored, and new ones above them.
    let d2 = header(H + 3, "d prime", &c2.hash);
    let e2 = header(H + 4, "e prime", &d2.hash);
    let batch = [b2.clone(), c2.clone(), d2.clone(), e2.clone()];
    crate::storage::insert_headers_batch(&db, regtest(), &batch)
        .await
        .unwrap();
    assert_eq!(
        count_is_the_table_count(&db, "a batch over stored rows").await,
        8
    );

    // Two active rows at one height, then the sweep that leaves one.
    let twin = header(H + 3, "a twin of d prime", &c2.hash);
    land(&db, &twin, true);
    assert_eq!(
        count_is_the_table_count(&db, "two active at one height").await,
        9
    );
    crate::storage::dedupe_active_heights(&db).await.unwrap();
    assert_eq!(count_is_the_table_count(&db, "after the sweep").await, 9);

    // An active row above a hole in the active heights.
    let far = header(H + 40, "far above", &block_hash("a block not stored"));
    land(&db, &far, true);
    assert_eq!(
        count_is_the_table_count(&db, "a hole in the active heights").await,
        10
    );

    // A batch one of whose statements fails lands nothing and spends no id.
    let lost = header(H + 41, "rolled back", &far.hash);
    let failing = db
        .batch(vec![
            Query::new(crate::storage::SQL_INSERT_HEADER)
                .bind(None::<i64>)
                .bind(lost.previous_hash.as_str())
                .bind(lost.height)
                .bind(false)
                .bind(false)
                .bind(lost.hash.as_str())
                .bind(calculate_work(lost.bits))
                .bind(lost.version)
                .bind(lost.merkle_root.as_str())
                .bind(lost.time)
                .bind(lost.bits)
                .bind(lost.nonce),
            Query::new("INSERT INTO headers (hash) VALUES ('a row the schema refuses')"),
        ])
        .await;
    assert!(failing.is_err(), "{failing:?}");
    let after = header(H + 41, "after the rollback", &far.hash);
    land(&db, &after, false);
    assert_eq!(
        count_is_the_table_count(&db, "after a rolled-back batch").await,
        11
    );
}

/// The count is the row ids' span, equal to the number of rows while no row
/// is removed, so it holds while no statement of the service removes a
/// header row, replaces one, or writes a row id. Every source file under
/// `src/` is read (found by walking the folder: a module added later is read
/// with no change here), but the test-only modules `lib.rs` declares under
/// `#[cfg(test)]`, and every migration. Each file is read whole but its unit
/// test modules, and flattened (`flat_sql`), so a statement split over
/// lines, over a string continuation or over quotes is read as one. The writer classifier in
/// `sync.rs` names the DELETE head as text, and is the one list passed.
#[test]
fn no_statement_of_the_service_deletes_a_header_row_or_writes_its_row_id() {
    let sources = worker_sources();
    for must in ["lib.rs", "storage.rs", "sync.rs", "routes.rs"] {
        assert!(
            sources.iter().any(|(name, _)| name == must),
            "the walk of src/ did not find {must}"
        );
    }
    let migrations = crate::host_harness::migrations();
    assert!(migrations.len() >= 15);
    for (name, text) in sources.into_iter().chain(migrations) {
        if let Some(refused) = refused_header_statement(&name, &text) {
            panic!("{name}: a statement that removes a header row or writes a row id ({refused})");
        }
    }
}

/// The guard's reader refuses each form a statement can take in a source:
/// on one line, split over lines, over a Rust string continuation, over
/// quotes, or with its table computed.
#[test]
fn the_count_guard_reads_a_statement_split_over_lines() {
    for planted in [
        "const X: &str = \"DELETE FROM headers WHERE height < ?1\";",
        "const X: &str = \"DELETE FROM \\\n    headers WHERE height < ?1\";",
        "const X: &str = \"DELETE\n FROM headers WHERE height < ?1\";",
        "const X: &str = \"delete from \\\"headers\\\" where height < ?1\";",
        "let q = format!(\"DELETE FROM {} WHERE height < ?1\", table);",
        "const X: &str = \"INSERT OR REPLACE INTO headers (hash) VALUES (?1)\";",
        "const X: &str = \"UPDATE OR REPLACE headers SET is_active = 1\";",
        "const X: &str = \"INSERT INTO headers (header_id, hash) VALUES (?1, ?2)\";",
        "const X: &str = \"UPDATE headers SET header_id = ?1\";",
        "const X: &str = \"DROP TABLE headers\";",
    ] {
        assert!(
            refused_header_statement("planted.rs", planted).is_some(),
            "not refused: {planted}"
        );
    }
    assert_eq!(
        refused_header_statement(
            "planted.rs",
            "const X: &str = \"UPDATE headers SET is_active = 0 WHERE height > ?1\";"
        ),
        None
    );
    // A unit-test module is passed; the source after it is read.
    let tests =
        "fn a() {}\n#[cfg(test)]\nmod tests {\n    const T: &str = \"DELETE FROM headers\";\n}\n";
    assert_eq!(
        refused_header_statement("planted.rs", &without_test_modules(tests)),
        None
    );
    let after =
        format!("{tests}const X: &str = \"DELETE FROM \\\n    headers WHERE height < ?1\";\n");
    assert!(refused_header_statement("planted.rs", &without_test_modules(&after)).is_some());
}

/// The guard refuses every form of a row-id write or a removal: a row id
/// in any column of an insert into the headers table, through each of its
/// names (`header_id`, `rowid`, `_rowid_`, `oid`), after `SET` and in a
/// `SET (...)` list; an `INSERT ... SELECT` into the table; a statement with
/// SQL comments in it; and a `DELETE FROM` followed by anything but a named
/// table other than the headers table (a statement assembled from parts).
/// To red: let any one of these through.
#[test]
fn the_count_guard_refuses_every_form_of_a_row_id_write_or_a_removal() {
    let planted = [
        "const X: &str = \"INSERT INTO headers (hash, header_id) VALUES (?1, ?2)\";",
        "const X: &str = \"INSERT INTO headers (rowid, hash) VALUES (?1, ?2)\";",
        "const X: &str = \"INSERT INTO headers (hash, _rowid_) VALUES (?1, ?2)\";",
        "const X: &str = \"INSERT INTO headers (hash, oid) VALUES (?1, ?2)\";",
        "const X: &str = \"UPDATE headers SET rowid = ?1\";",
        "const X: &str = \"UPDATE headers SET _rowid_ = ?1\";",
        "const X: &str = \"UPDATE headers SET hash = ?1, oid = ?2\";",
        "const X: &str = \"UPDATE headers SET (header_id, hash) = (?1, ?2)\";",
        "const X: &str = \"UPDATE headers SET (hash, rowid) = (?1, ?2)\";",
        "const X: &str = \"INSERT INTO headers SELECT * FROM headers_old\";",
        "const X: &str = \"INSERT INTO headers (hash) SELECT hash FROM headers_old\";",
        "const X: &str = \"DELETE /* prune */ FROM headers WHERE height < ?1\";",
        "const X: &str = \"DELETE -- prune\n FROM headers WHERE height < ?1\";",
        "const X: &str = concat!(\"DELETE FROM \", \"headers\");",
        "let q = [\"DELETE FROM\", \"headers\"].join(\" \");",
    ];
    let passed: Vec<&str> = planted
        .into_iter()
        .filter(|p| refused_header_statement("planted.rs", p).is_none())
        .collect();
    assert!(passed.is_empty(), "not refused: {passed:#?}");
    for kept in [
        "const X: &str = \"DELETE FROM chain_events WHERE id < ?1\";",
        "const X: &str = \"INSERT INTO headers (previous_hash, height) VALUES (?1, ?2)\";",
        "const X: &str = \"UPDATE headers SET is_active = 0 WHERE height > ?1\";",
    ] {
        assert_eq!(refused_header_statement("planted.rs", kept), None, "{kept}");
    }
}

/// The Worker's sources: every `*.rs` under `src/` but the modules `lib.rs`
/// declares under `#[cfg(test)]`, each without its `#[cfg(test)]` modules.
fn worker_sources() -> Vec<(String, String)> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let lib = std::fs::read_to_string(root.join("lib.rs")).unwrap();
    let lines: Vec<&str> = lib.lines().map(str::trim).collect();
    let test_only: Vec<String> = lines
        .windows(2)
        .filter(|w| w[0] == "#[cfg(test)]")
        .filter_map(|w| w[1].strip_prefix("mod ")?.strip_suffix(';'))
        .map(|m| m.to_string())
        .collect();
    assert!(test_only.iter().any(|m| m == "storage_host_tests"));
    let mut found = Vec::new();
    let mut dirs = vec![root.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let file = entry.unwrap().path();
            if file.is_dir() {
                dirs.push(file);
                continue;
            }
            if file.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let relative = file.strip_prefix(&root).unwrap();
            let module = relative
                .components()
                .next()
                .unwrap()
                .as_os_str()
                .to_string_lossy()
                .trim_end_matches(".rs")
                .to_string();
            if test_only.contains(&module) {
                continue;
            }
            let text = std::fs::read_to_string(&file).unwrap();
            // The unit-test modules (`#[cfg(test)] mod .. {` to their closing
            // brace at the line's start) are not the Worker's; all else is.
            let text = without_test_modules(&text);
            found.push((relative.to_string_lossy().into_owned(), text.to_string()));
        }
    }
    found.sort();
    found
}

/// `text` without its inline `#[cfg(test)]` modules, each from its
/// attribute to the first closing brace at a line's start after it (the
/// form `cargo fmt` gives a module at a file's top level).
fn without_test_modules(text: &str) -> String {
    let mut kept = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("\n#[cfg(test)]\nmod ") {
        let module = &rest[at..];
        // The end of the `mod` line.
        let line = "\n#[cfg(test)]\n".len();
        let Some(head) = module[line..].find('\n').map(|n| line + n) else {
            break;
        };
        if !module[..head].ends_with('{') {
            kept.push_str(&rest[..at + head]);
            rest = &rest[at + head..];
            continue;
        }
        kept.push_str(&rest[..at]);
        match module.find("\n}\n") {
            Some(close) => rest = &module[close + 2..],
            None => {
                rest = "";
                break;
            }
        }
    }
    kept.push_str(rest);
    kept
}

/// A source flattened for the guard: upper case, without whitespace, string
/// continuations, quotes or brackets, so a statement reads as one run.
fn flat_sql(text: &str) -> String {
    text.to_ascii_uppercase()
        .chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '\\' | '"' | '`' | '[' | ']'))
        .collect()
}

/// Each list of names in `flat` after `head` (an insert's columns, a
/// `SET (...)`'s targets), to its closing bracket, and the text after it.
fn names_after<'a>(flat: &'a str, head: &str) -> Vec<(&'a str, &'a str)> {
    flat.match_indices(head)
        .map(|(at, _)| {
            let list = &flat[at + head.len()..];
            let close = list.find(')').unwrap_or(list.len());
            (&list[..close], &list[close..])
        })
        .collect()
}

/// `text` without its SQL comments: `--` to the line's end, `/* ... */`.
fn without_sql_comments(text: &str) -> String {
    let mut kept = String::new();
    let mut rest = text;
    loop {
        let line = rest.find("--");
        let block = rest.find("/*");
        let (at, end) = match (line, block) {
            (Some(l), Some(b)) if b < l => (b, rest[b..].find("*/").map(|e| b + e + 2)),
            (Some(l), _) => (l, rest[l..].find('\n').map(|e| l + e)),
            (None, Some(b)) => (b, rest[b..].find("*/").map(|e| b + e + 2)),
            (None, None) => break,
        };
        kept.push_str(&rest[..at]);
        match end {
            Some(end) => rest = &rest[end..],
            None => {
                rest = "";
                break;
            }
        }
    }
    kept.push_str(rest);
    kept
}

/// The names of a header row's id: the table's `INTEGER PRIMARY KEY` and
/// SQLite's three names for the row id.
const ROW_ID_NAMES: [&str; 4] = ["HEADER_ID", "ROWID", "_ROWID_", "OID"];

/// The first form in `text` of a statement that removes a header row,
/// replaces one, or writes a row id; the classifier list in `sync.rs`
/// (`Fenced::writes_headers`) is passed by its whole text. The text is read
/// as written and again without its SQL comments.
fn refused_header_statement(name: &str, text: &str) -> Option<&'static str> {
    [flat_sql(text), flat_sql(&without_sql_comments(text))]
        .into_iter()
        .find_map(|mut flat| {
            if name == "sync.rs" {
                flat = flat.replacen(
                    "INSERTORIGNOREINTOHEADERS,INSERTINTOHEADERS,UPDATEHEADERS,DELETEFROMHEADERS,",
                    "",
                    1,
                );
            }
            refused_in_flat(&flat)
        })
}

/// The first refused form in a flattened text (`flat_sql`).
fn refused_in_flat(flat: &str) -> Option<&'static str> {
    if let Some(refused) = [
        "REPLACEINTOHEADERS",
        "REPLACEINTO{",
        "ORREPLACEHEADERS",
        "INTOHEADERSVALUES",
        "INTOHEADERSSELECT",
        "INTOMAIN.HEADERSVALUES",
        "INTOMAIN.HEADERSSELECT",
        "SETHEADER_ID",
        ",HEADER_ID=",
        "SETROWID=",
        ",ROWID=",
        "SET_ROWID_=",
        ",_ROWID_=",
        "SETOID=",
        ",OID=",
        "DROPTABLEHEADERS",
        "DROPTABLEIFEXISTSHEADERS",
    ]
    .into_iter()
    .find(|refused| flat.contains(refused))
    {
        return Some(refused);
    }
    for head in ["INTOHEADERS(", "INTOMAIN.HEADERS("] {
        for (columns, after) in names_after(flat, head) {
            if columns.split(',').any(|c| ROW_ID_NAMES.contains(&c)) {
                return Some("a row id in an insert's columns");
            }
            if after.starts_with(")SELECT") {
                return Some("INSERT ... SELECT into the headers table");
            }
        }
    }
    for (targets, _) in names_after(flat, "SET(") {
        if targets.split(',').any(|c| ROW_ID_NAMES.contains(&c)) {
            return Some("a row id in a SET list");
        }
    }
    // A removal names its table, and never the headers table.
    for (at, _) in flat.match_indices("DELETEFROM") {
        let rest = &flat[at + "DELETEFROM".len()..];
        let rest = rest.strip_prefix("MAIN.").unwrap_or(rest);
        let named = rest
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
        let headers = rest.starts_with("HEADERS") && !rest["HEADERS".len()..].starts_with('_');
        if !named || headers {
            return Some("a DELETE FROM not naming a table other than headers");
        }
    }
    None
}

// ─── `/getInfo` carries the reference's members ─────────────────────────────

/// `/getInfo` answers the reference's required members (ts-stack
/// `ChaintracksClientApi.ts`, `ChaintracksInfoApi`) with this service's own
/// values: `storage` is the store's kind, `"d1"`; `packages` names this crate
/// and bsv-rs at the versions built, as `/health`'s `build.crates` does; the
/// two ingestor lists are the route's (`routes::info_ingestors`), empty from
/// the store. Every member served before keeps its value. To red: drop or
/// rename one of the four, or serve `storage` as anything but the store's.
#[tokio::test]
async fn get_info_answers_the_reference_members_with_this_services_values() {
    let db = SqliteDb::migrated();
    let (_x, _y, a) = chain_to_a(&db).await;
    let info = serde_json::to_value(get_info(&db, &Chain::Main).await.unwrap()).unwrap();
    assert_eq!(info["storage"], "d1", "{info}");
    assert_eq!(info["bulkIngestors"], serde_json::json!([]), "{info}");
    assert_eq!(info["liveIngestors"], serde_json::json!([]), "{info}");
    assert_eq!(
        info["packages"],
        serde_json::json!([
            {"name": "rust-chaintracks", "version": env!("CARGO_PKG_VERSION")},
            {"name": "bsv-rs", "version": "0.12.1"},
        ]),
        "{info}"
    );
    let health = crate::health::health(&[]);
    for package in info["packages"].as_array().unwrap() {
        let name = package["name"].as_str().unwrap();
        assert_eq!(
            health["build"]["crates"][name], package["version"],
            "{name}"
        );
    }
    // The values served before, unchanged.
    assert_eq!(info["chain"], "main");
    assert_eq!(info["heightLive"], a.height);
    assert_eq!(info["heightBulk"], 0);
    assert_eq!(info["headerCount"], 3);
    assert_eq!(info["isSyncing"], false);
    assert_eq!(info["storageType"], "d1");
}

/// `heightBulk` is 0 (docs/REFERENCE-DIFFERENCES.md): every height is served
/// from the one store, so there is no bulk tier below it, even where the
/// store starts at a checkpoint (the reference answers the live range's
/// lowest height less one). The bulk files under `/headers/` are the
/// operator's export and no D1 row says where they end. To red: serve the
/// store's lowest height, or the export's top, as `heightBulk`.
#[tokio::test]
async fn height_bulk_is_0_every_height_is_served_from_the_one_store() {
    let db = SqliteDb::migrated();
    let (x, _y, a) = chain_to_a(&db).await;
    assert!(x.height > 0);
    let info = serde_json::to_value(get_info(&db, &Chain::Main).await.unwrap()).unwrap();
    assert_eq!(info["heightBulk"], 0, "{info}");
    assert_eq!(info["heightLive"], a.height);
    assert_eq!(
        find_header_for_height(&db, x.height)
            .await
            .unwrap()
            .map(|h| h.hash),
        Some(x.hash)
    );
}

/// Every member `/getInfo` served at v0.7.7, with its JSON type, written out
/// so a change that drops, renames or retypes one fails here; then the
/// reference's members and `servedHeight`. The optional ones are absent until
/// their record exists and keep their type when present.
const GET_INFO_MEMBERS: [(&str, &str); 28] = [
    // Served at v0.7.7 on every answer.
    ("chain", "string"),
    ("heightLive", "number"),
    ("heightBulk", "number"),
    ("headerCount", "number"),
    ("isSyncing", "boolean"),
    ("storageType", "string"),
    ("lastSyncedAt", "string"),
    ("lastSyncedHeight", "number"),
    ("rungTips", "array"),
    // Served at v0.7.7 when present.
    ("lastPassAt", "string"),
    ("linkState", "object"),
    ("tipAnnounceFailures", "number"),
    ("tipAnnounceStuckTotal", "number"),
    ("tipAnnounceSchemaFault", "string"),
    ("liveLagBlocks", "number"),
    ("lastSeenHeight", "number"),
    ("lastSeenAt", "string"),
    ("lastSyncError", "string"),
    ("lastSyncErrorAt", "string"),
    ("syncSchemaFault", "string"),
    ("validatedHeight", "number"),
    ("validationComplete", "boolean"),
    ("validationFault", "string"),
    // The reference's (`ChaintracksInfoApi`), from 0.8.0.
    ("storage", "string"),
    ("bulkIngestors", "array"),
    ("liveIngestors", "array"),
    ("packages", "array"),
    // This service's own: the height it serves.
    ("servedHeight", "number"),
];

fn json_type(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// `/getInfo` keeps every member it served at v0.7.7 with the same name and
/// JSON type, beside the reference's: with every optional record present the
/// answer is exactly `GET_INFO_MEMBERS`; from a fresh store, every member
/// served on every answer is there (the two that read a sync record may be
/// `null`, as at v0.7.7). To red: drop, rename or retype a member.
#[tokio::test]
async fn get_info_keeps_every_member_it_served_at_v0_7_7_with_its_type() {
    let full = crate::types::ChaintracksInfo {
        chain: "main".into(),
        height_live: 3,
        height_bulk: 0,
        header_count: 3,
        is_syncing: false,
        storage_type: "d1".into(),
        storage: "d1".into(),
        bulk_ingestors: vec!["upstream-chaintracks".into()],
        live_ingestors: vec!["woc".into()],
        packages: crate::health::packages(),
        last_synced_at: Some("2026-12-08T00:00:00Z".into()),
        last_pass_at: Some("2026-12-08T00:00:00Z".into()),
        link_state: Some(serde_json::json!({"linked": true})),
        last_synced_height: Some(3),
        tip_announce_failures: Some(0),
        tip_announce_stuck_total: Some(0),
        tip_announce_schema_fault: Some("fault".into()),
        live_lag_blocks: Some(0),
        last_seen_height: Some(3),
        rung_tips: Vec::new(),
        last_seen_at: Some("2026-12-08T00:00:00Z".into()),
        last_sync_error: Some("fault".into()),
        last_sync_error_at: Some("2026-12-08T00:00:00Z".into()),
        sync_schema_fault: Some("fault".into()),
        validated_height: Some(3),
        validation_complete: Some(true),
        validation_fault: Some("fault".into()),
        served_height: Some(3),
    };
    let full = serde_json::to_value(&full).unwrap();
    let served: Vec<(&str, &str)> = full
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| (name.as_str(), json_type(value)))
        .collect();
    let mut want = GET_INFO_MEMBERS.to_vec();
    want.sort();
    let mut served = served;
    served.sort();
    assert_eq!(served, want);

    let db = SqliteDb::migrated();
    chain_to_a(&db).await;
    let info = serde_json::to_value(get_info(&db, &Chain::Main).await.unwrap()).unwrap();
    for (member, kind) in &GET_INFO_MEMBERS[..9] {
        let got = json_type(&info[*member]);
        let nullable = matches!(*member, "lastSyncedAt" | "lastSyncedHeight");
        assert!(
            got == *kind || (nullable && got == "null"),
            "{member}: {got}, not {kind}: {info}"
        );
    }
    for (member, kind) in &GET_INFO_MEMBERS[23..] {
        assert_eq!(json_type(&info[*member]), *kind, "{member}: {info}");
    }
}

// ─── The range routes: a linked run from the start (docs/RANGES.md) ─────────

/// The heights of a range answer, read back from its bytes.
async fn range(db: &SqliteDb, start: u32, count: u32) -> Vec<(u32, String)> {
    let hex = crate::storage::headers_hex_under(db, crate::storage::Ceiling::All, start, count)
        .await
        .unwrap();
    let bytes = hex::decode(&hex).unwrap();
    assert_eq!(bytes.len() % 80, 0, "80 bytes a header");
    bytes
        .chunks(80)
        .enumerate()
        .map(|(i, c)| {
            let h = BlockHeader::from_bytes(c, start + i as u32).unwrap();
            (h.height, h.hash)
        })
        .collect()
}

/// The range answers the headers served at consecutive heights from its
/// start, each the parent of the next: a count past the tip ends at the
/// tip, a start above the tip answers nothing, a height the active chain
/// lacks ends the run before it, and at a height with two active rows the
/// run carries the newest (the one the height routes serve) and ends where
/// the next height does not name it. To red: answer every active row in
/// the span (the run with a hole), or the oldest row at a doubled height.
#[tokio::test]
async fn a_range_is_a_linked_run_from_its_start_and_never_carries_a_hole() {
    let db = SqliteDb::migrated();
    let (x, y, a) = chain_to_a(&db).await;
    let b = header(H + 1, "b", &a.hash);
    insert_header(&db, regtest(), &b).await.unwrap();
    let whole = vec![
        (x.height, x.hash.clone()),
        (y.height, y.hash.clone()),
        (a.height, a.hash.clone()),
        (b.height, b.hash.clone()),
    ];
    assert_eq!(range(&db, H - 2, 4).await, whole, "the run");
    assert_eq!(
        range(&db, H - 2, 10_000).await,
        whole,
        "past the tip: to the tip"
    );
    assert_eq!(range(&db, H - 1, 2).await, whole[1..3], "a span inside");
    assert!(
        range(&db, H + 2, 5).await.is_empty(),
        "above the tip: nothing"
    );
    assert!(
        range(&db, H - 3, 5).await.is_empty(),
        "a start the chain lacks"
    );

    // A hole: an active row above a height the active chain lacks.
    let far = header(H + 3, "far above", &block_hash("a block not stored"));
    land(&db, &far, true);
    assert_eq!(
        range(&db, H - 2, 10).await,
        whole,
        "the run ends at the hole"
    );
    assert_eq!(
        range(&db, H + 3, 1).await,
        vec![(far.height, far.hash.clone())]
    );

    // Two active rows at H: the newest is served, and b does not name it.
    let twin = header(H, "a twin", &y.hash);
    land(&db, &twin, true);
    assert_eq!(
        range(&db, H - 2, 10).await,
        vec![
            whole[0].clone(),
            whole[1].clone(),
            (twin.height, twin.hash.clone())
        ],
        "the newest row at a doubled height, and the run ends above it"
    );
    let served = crate::storage::find_header_for_height(&db, H)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(served.hash, twin.hash, "the row the height routes serve");
}

// ─── One call for the headers of many heights ───────────────────────────────

/// The one read answers what the height routes serve: the newest of two
/// active rows, nothing for a height the active chain lacks, and nothing
/// above the re-validated height while the store is re-validated.
#[tokio::test]
async fn the_headers_of_many_heights_are_those_the_height_routes_serve() {
    let db = SqliteDb::migrated();
    let (x, y, a) = chain_to_a(&db).await;
    let twin = header(H, "a twin", &y.hash);
    land(&db, &twin, true);
    let ask = async |heights: &[u32]| -> Vec<String> {
        let heights = heights.iter().copied().collect();
        crate::storage::find_headers_for_heights(&db, &heights)
            .await
            .unwrap()
            .into_iter()
            .map(|h| h.hash)
            .collect()
    };
    let sync = |set: &str| {
        db.conn()
            .execute(&format!("UPDATE sync_state SET {set} WHERE id = 1"), [])
            .unwrap()
    };
    let all = [H + 1, H, H - 1, H - 2];
    sync("validation_complete = 1");
    assert_ne!(a.hash, twin.hash);
    assert_eq!(
        ask(&all).await,
        [x.hash.clone(), y.hash.clone(), twin.hash.clone()]
    );
    assert!(ask(&[H + 1]).await.is_empty());
    sync(&format!(
        "validation_complete = 0, validated_height = {}",
        H - 1
    ));
    assert_eq!(ask(&all).await, [x.hash.clone(), y.hash.clone()]);
    sync("validated_height = NULL");
    assert!(ask(&all).await.is_empty());
}
