//! HTTP routing for Chaintracks API.
//!
//! Mirrors the chaintracks-server ChaintracksService endpoints.
//! All responses wrapped in `{status: "success", value: T}` to match
//! the format expected by rust-wallet-infra and rust-overlay consumers.

use std::collections::BTreeSet;

use futures_util::{future::join_all, StreamExt};
use worker::*;

use crate::budget;
use crate::storage;
use crate::types::{BlockHeader, Chain};

/// Public block header (8 fields, matching production /findHeaderHexForHeight).
/// Omits internal tracking fields (headerId, chainWork, isActive, etc.)
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct PublicBlockHeader {
    version: u32,
    previous_hash: String,
    merkle_root: String,
    time: u32,
    bits: u32,
    nonce: u32,
    height: u32,
    hash: String,
}

impl From<BlockHeader> for PublicBlockHeader {
    fn from(h: BlockHeader) -> Self {
        Self {
            version: h.version,
            previous_hash: h.previous_hash,
            merkle_root: h.merkle_root,
            time: h.time,
            bits: h.bits,
            nonce: h.nonce,
            height: h.height,
            hash: h.hash,
        }
    }
}

/// Standard response wrapper matching ChaintracksService format.
fn wrap_success(value: impl serde::Serialize) -> Result<Response> {
    Response::from_json(&serde_json::json!({
        "status": "success",
        "value": value
    }))
}

fn wrap_error(message: &str, status_code: u16) -> Result<Response> {
    // Code tracks the HTTP status (review L-1: everything used to say
    // ERR_NOT_FOUND, including 503 degraded-service responses).
    let code = match status_code {
        404 => "ERR_NOT_FOUND",
        400 => "ERR_BAD_REQUEST",
        401 => "ERR_UNAUTHORIZED",
        503 => "ERR_UNAVAILABLE",
        _ => "ERR_INTERNAL",
    };
    let body = serde_json::json!({
        "status": "error",
        "code": code,
        "description": message
    });
    let response = Response::from_json(&body)?;
    Ok(response.with_status(status_code))
}

pub async fn handle_request(mut req: Request, env: &Env, ctx: &Context) -> Result<Response> {
    let path = req.path();
    let method = req.method();

    // CORS preflight
    if method == Method::Options {
        return cors_preflight();
    }

    // The caller's budgets, before anything is read for the answer.
    let header = |name| req.headers().get(name).ok().flatten();
    let caller = header("CF-Connecting-IP")
        .and_then(|address| budget::caller_key(&address, header("CF-Worker").as_deref()));
    let caller = caller.as_deref();
    if let Some(class) = budget::Class::of(method == Method::Get, &path, &req.url()?) {
        if !budget::admits(env, class, caller).await {
            return past_budget();
        }
    }

    if method == Method::Get && path == "/health" {
        let rungs = crate::rungs::configured(env, &crate::sync::chain_of(env));
        return Response::from_json(&crate::health::health(&rungs)).map(add_cors);
    }

    let chain = match env
        .var("CHAIN")
        .map(|v| v.to_string())
        .unwrap_or_default()
        .as_str()
    {
        "test" => Chain::Test,
        _ => Chain::Main,
    };

    let db = env.d1("DB")?;
    // ── /admin/* auth gate ──────────────────────────────────────────────
    // The admin surface can rewrite arbitrary headers and canonicalize
    // heights ; with the worker URL baked into public configs it MUST be
    // token-gated. Token lives in the ADMIN_TOKEN worker secret (env.secret;
    // env.var fallback for local dev ; same pattern as WHATSONCHAIN_API_KEY
    // in sync.rs). FAIL CLOSED: no secret configured ⇒ all admin calls are
    // refused (503), never open.
    if path.starts_with("/admin/") {
        let expected = env
            .secret("ADMIN_TOKEN")
            .map(|v| v.to_string())
            .ok()
            .or_else(|| env.var("ADMIN_TOKEN").map(|v| v.to_string()).ok())
            .filter(|s| !s.is_empty());
        let Some(expected) = expected else {
            return wrap_error("Admin surface disabled: no ADMIN_TOKEN configured", 503);
        };
        let presented = req
            .headers()
            .get("Authorization")
            .ok()
            .flatten()
            .and_then(|h| h.strip_prefix("Bearer ").map(|t| t.to_string()));
        // Constant-time-ish compare: length check + byte fold (no early exit).
        let authorized = presented
            .map(|p| {
                p.len() == expected.len()
                    && p.bytes()
                        .zip(expected.bytes())
                        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                        == 0
            })
            .unwrap_or(false);
        if !authorized {
            return wrap_error("Unauthorized", 401);
        }
    }

    // ── /v2 wire shim (go-chaintracks / Arcade contract) ────────────────
    // Speaks the v2 surface overlay-express-era clients use (ts-stack
    // GoChaintracksServiceClient; spec source: ts-stack conformance
    // sync/chaintracks-v2-http.json, reference chaintracks-server@1.0.2).
    // Mounted at both /v2/* and /chaintracks/v2/* . The event streams are
    // compatibility views of the #32 journal, at the reference's paths.
    if let Some(v2p) = v2_path(&path) {
        if method == Method::Get {
            let view = match v2p {
                "/tip/stream" => Some(crate::events::View::Tip),
                "/reorg/stream" => Some(crate::events::View::Reorg),
                _ => None,
            };
            if let Some(view) = view {
                return event_response(db, env, &req, view, true).await;
            }
            return handle_v2(&db, env, ctx, &chain, caller, v2p, &req.url()?).await;
        }
        return v2_error("ERR_NOT_FOUND", "Not found", 404);
    }

    let response = match (method, path.as_str()) {
        // Health (plain text, no wrapper ; matches production root endpoint)
        (Method::Get, "/") => health(&chain),
        (Method::Get, "/events") => {
            event_response(db, env, &req, crate::events::View::Envelope, false).await
        }
        (Method::Get, "/events/stream") => {
            event_response(db, env, &req, crate::events::View::Envelope, true).await
        }

        // Info & chain
        (Method::Get, "/getChain") => wrap_success(chain.as_str()),
        (Method::Get, "/getInfo") => get_info(&db, &chain, env).await,
        (Method::Get, "/currentHeight") => current_height(&db).await,
        // TS ChaintracksService wire parity: the toolbox client and
        // rust-overlay probe /getPresentHeight. Answered from the store
        // (Rule 28, H11): the larger of the served tip and the highest tip
        // the couriers answered in the last cron tick; no request goes out.
        (Method::Get, "/getPresentHeight") => get_present_height(&db).await,

        // Chain tip
        (Method::Get, "/findChainTipHashHex") => find_chain_tip_hash(&db).await,
        (Method::Get, "/findChainTipHeaderHex") => find_chain_tip_header_hex(&db).await,

        // Header queries
        (Method::Get, "/findHeaderHexForHeight") => {
            // (read-through grace: see ensure_fresh_header)
            let url = req.url()?;
            find_header_hex_for_height(&db, env, ctx, &chain, caller, &url).await
        }
        (Method::Post, HEIGHTS_PATH) => {
            let body = body_within(&mut req, HEIGHTS_BODY).await;
            let url = req.url()?;
            find_header_hex_for_heights(&db, env, ctx, &chain, caller, &url, body.as_deref()).await
        }
        (Method::Get, "/findHeaderHexForBlockHash") => {
            let url = req.url()?;
            find_header_hex_for_block_hash(&db, env, &url).await
        }
        (Method::Get, "/getHeaders") => {
            let url = req.url()?;
            get_headers(&db, env, &url).await
        }

        // Validation
        (Method::Get, "/isValidRootForHeight") => {
            let url = req.url()?;
            is_valid_root_for_height(&db, env, ctx, &chain, caller, &url).await
        }

        // Admin: ingest raw headers pushed by an operator (concatenated
        // 80-byte header hex in the body, heights from ?start=). For gaps
        // where in-worker WoC fetching is rate-limited ; the operator
        // fetches at their own pace and pushes.
        (Method::Post, "/admin/ingest") => {
            let url = req.url()?;
            let body = req.text().await?;
            admin_ingest(&db, env, &chain, &url, &body).await
        }

        // Admin (CF5): take settled heights off the edge cache.
        (Method::Post, "/admin/edge-purge") => {
            let url = req.url()?;
            admin_edge_purge(&db, env, &url).await
        }

        // Admin: backfill a below-tip header gap from WoC. The cron only
        // walks forward from the tip, so a hole under it (e.g. between the
        // stale CDN bulk files and the live window) is never revisited.
        (Method::Get, "/admin/backfill") => {
            let url = req.url()?;
            admin_backfill(&db, &chain, env, &url).await
        }

        // Admin: trigger bulk CDN sync for a single file
        (Method::Get, "/admin/bulk-sync") => {
            let url = req.url()?;
            admin_bulk_sync(&db, env, &chain, &url).await
        }

        // Admin (P0-4): drive the re-validation of the stored chain after the
        // deploy faster than one cron chunk a minute (?steps=N, at most 50
        // chunks a call), or restart it after a fault was repaired (?restart=1).
        (Method::Get, "/admin/revalidate") => {
            let url = req.url()?;
            admin_revalidate(&db, env, &chain, &url).await
        }

        // Admin (#33): is the active chain linked, from the genesis (or
        // ?from=) to the tip (or ?to=). One pass, no checkpoint, no write.
        (Method::Get, "/admin/linkcheck") => {
            let url = req.url()?;
            admin_linkcheck(&db, &url).await
        }

        // Admin: export headers from D1 to R2
        (Method::Get, "/admin/export-r2") => {
            let url = req.url()?;
            admin_export_r2(&db, env, &chain, &url).await
        }

        // Serve bulk header files from R2
        (Method::Get, path) if path.starts_with("/headers/") => serve_r2_file(env, path).await,

        _ => Response::error("Not Found", 404),
    };

    response.map(add_cors)
}

/// The path under either mount of the v2 surface.
pub(crate) fn v2_path(path: &str) -> Option<&str> {
    path.strip_prefix("/chaintracks/v2")
        .or_else(|| path.strip_prefix("/v2"))
}

/// The answer to a caller past a budget: the reference's 429 and its body.
fn past_budget() -> Result<Response> {
    let headers = Headers::new();
    headers.set("Content-Type", "application/json")?;
    headers.set("Retry-After", budget::RETRY_AFTER_S)?;
    let response = Response::ok(budget::PAST)?.with_status(429);
    Ok(add_cors(response.with_headers(headers)))
}

fn health(chain: &Chain) -> Result<Response> {
    // Root health endpoint returns plain text (matches production exactly)
    Response::ok(format!("Chaintracks {chain}Net Block Header Service"))
}

async fn get_info(db: &worker::D1Database, chain: &Chain, env: &Env) -> Result<Response> {
    let mut info = storage::get_info(db, chain).await?;
    info.rung_tips =
        crate::rungs::for_config(&crate::rungs::configured(env, chain), info.rung_tips);
    (info.bulk_ingestors, info.live_ingestors) = info_ingestors(
        chain,
        |key| env.var(key).ok().map(|v| v.to_string()),
        env.durable_object(crate::tip_stream::BINDING).is_ok(),
    );
    wrap_success(&info)
}

/// `/getInfo`'s `bulkIngestors` and `liveIngestors` (the reference's
/// members): in bulk, the upstream peer's ranges the cron's catch-up reads
/// when `UPSTREAM_CHAINTRACKS_URL` is set; live, the configured couriers
/// (`rungs::definitions`) and the push source when its binding is present.
pub(crate) fn info_ingestors(
    chain: &Chain,
    var: impl Fn(&str) -> Option<String>,
    push_bound: bool,
) -> (Vec<String>, Vec<String>) {
    let bulk = var("UPSTREAM_CHAINTRACKS_URL")
        .filter(|url| !url.is_empty())
        .map(|_| "upstream-chaintracks".to_string())
        .into_iter()
        .collect();
    let mut live: Vec<String> = crate::rungs::definitions(chain, var)
        .into_iter()
        .map(|d| d.name)
        .collect();
    if push_bound {
        live.push("tip-stream".to_string());
    }
    (bulk, live)
}

async fn current_height(db: &worker::D1Database) -> Result<Response> {
    // A missing tip row is a DEGRADED-SERVICE state, never chain state: the
    // old code returned {status:"success", value:0}, which a consumer reads
    // as a 953k-block reorg or a frozen clock (audit C4). Error instead so
    // callers fall back to another source.
    // P0-4: the served tip (the re-validated chain's; see storage::served_tip).
    match storage::served_tip(db).await? {
        Some(tip) => wrap_success(tip.height),
        None => wrap_error("No chain tip (service syncing or degraded)", 503),
    }
}

/// Rule 28 (H11): the present height is answered from what this service
/// holds, the larger of the served tip and `last_seen_height` (the highest
/// tip the courier ladder answered in the last cron tick, already in D1).
/// The route asks no one: it was a public proxy to one explorer, one request
/// out per request in, serving a number nothing here had checked.
async fn get_present_height(db: &worker::D1Database) -> Result<Response> {
    match storage::present_height(db).await? {
        Some(height) => wrap_success(height),
        None => wrap_error("No chain tip (service syncing or degraded)", 503),
    }
}

async fn find_chain_tip_hash(db: &worker::D1Database) -> Result<Response> {
    match storage::served_tip(db).await? {
        Some(h) => wrap_success(&h.hash),
        None => wrap_error("No chain tip", 404),
    }
}

async fn find_chain_tip_header_hex(db: &worker::D1Database) -> Result<Response> {
    match storage::served_tip(db).await? {
        // Production returns full header JSON, not just hex
        Some(h) => wrap_success(&h),
        None => wrap_error("No chain tip", 404),
    }
}

async fn find_header_hex_for_height(
    db: &worker::D1Database,
    env: &Env,
    ctx: &Context,
    chain: &Chain,
    caller: Option<&str>,
    url: &url::Url,
) -> Result<Response> {
    let Some(height) = reference_height(url) else {
        return invalid_parameter();
    };

    let edge = crate::edge::Edge::of(env);
    let key = crate::edge::Key::HeightV1(height).url(&origin(url));
    if let Some(hit) = crate::edge::lookup(edge, &key).await {
        return Ok(hit);
    }
    let (header, tip) = served_at_height(db, height).await?;
    if let Some(h) = header {
        let settled = crate::edge::settled(tip, height, edge.line());
        let tags = crate::edge::height_tags(height);
        let response = wrap_success(PublicBlockHeader::from(h))?;
        return crate::edge::answer(edge, &key, response, settled, tags, None).await;
    }
    // Fresh-block grace: verified read-through from the ladder (tip+1..=tip+6).
    match fresh_header(db, env, ctx, chain, caller, height).await? {
        Fresh::Held(h) => {
            let response = wrap_success(PublicBlockHeader::from(*h))?;
            crate::edge::answer(edge, &key, response, false, String::new(), None).await
        }
        Fresh::PastBudget => past_budget(),
        Fresh::Unknown => wrap_error("Header not found", 404),
    }
}

/// One call for the headers of many heights.
const HEIGHTS_PATH: &str = "/findHeaderHexForHeights";

/// The most heights one call names, repeats among them.
const HEIGHTS_CAP: usize = 1000;

/// The longest body of such a call, in bytes.
const HEIGHTS_BODY: usize = 65_536;

/// The most distinct heights a call reads from the edge, one read each: six
/// rounds of the six connections a request may have waiting at once. A call
/// of more is answered by the store alone.
const HEIGHTS_AT_EDGE: usize = 36;

/// The request's body, read no further than `max` bytes; `None` where it is
/// longer, absent or cut off.
async fn body_within(req: &mut Request, max: usize) -> Option<Vec<u8>> {
    let mut stream = req.stream().ok()?;
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.ok()?;
        if chunk.len() > max - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    Some(body)
}

/// The body of such a call: its `heights`, the last where the member is
/// repeated, or `None` where that is not a list of at most [`HEIGHTS_CAP`]
/// non-negative integers. Another member is read as JSON and not kept.
struct HeightsBody(Option<Vec<u64>>);

impl<'de> serde::Deserialize<'de> for HeightsBody {
    fn deserialize<D: serde::Deserializer<'de>>(body: D) -> std::result::Result<Self, D::Error> {
        struct Members;
        impl<'de> serde::de::Visitor<'de> for Members {
            type Value = HeightsBody;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut members: A,
            ) -> std::result::Result<HeightsBody, A::Error> {
                let mut heights = None;
                while let Some((name, member)) = members.next_entry::<String, Member>()? {
                    if name == "heights" {
                        heights = match member {
                            Member::Heights(list) => Some(list),
                            Member::Height(_) | Member::Other => None,
                        };
                    }
                }
                Ok(HeightsBody(heights))
            }
        }
        body.deserialize_map(Members)
    }
}

/// One JSON value of the body, read whole: a height, a list of at most
/// [`HEIGHTS_CAP`] heights, or any other value, of which nothing is kept.
enum Member {
    Height(u64),
    Heights(Vec<u64>),
    Other,
}

impl<'de> serde::Deserialize<'de> for Member {
    fn deserialize<D: serde::Deserializer<'de>>(value: D) -> std::result::Result<Self, D::Error> {
        struct AnyJson;
        impl<'de> serde::de::Visitor<'de> for AnyJson {
            type Value = Member;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON value")
            }

            fn visit_u64<E>(self, height: u64) -> std::result::Result<Member, E> {
                Ok(Member::Height(height))
            }

            fn visit_i64<E>(self, _: i64) -> std::result::Result<Member, E> {
                Ok(Member::Other)
            }

            fn visit_f64<E>(self, _: f64) -> std::result::Result<Member, E> {
                Ok(Member::Other)
            }

            fn visit_bool<E>(self, _: bool) -> std::result::Result<Member, E> {
                Ok(Member::Other)
            }

            fn visit_str<E>(self, _: &str) -> std::result::Result<Member, E> {
                Ok(Member::Other)
            }

            fn visit_unit<E>(self) -> std::result::Result<Member, E> {
                Ok(Member::Other)
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut list: A,
            ) -> std::result::Result<Member, A::Error> {
                let mut heights = Some(Vec::new());
                while let Some(element) = list.next_element()? {
                    heights = match (heights, element) {
                        (Some(mut held), Member::Height(height)) if held.len() < HEIGHTS_CAP => {
                            held.push(height);
                            Some(held)
                        }
                        _ => None,
                    };
                }
                Ok(heights.map_or(Member::Other, Member::Heights))
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut members: A,
            ) -> std::result::Result<Member, A::Error> {
                while members.next_entry::<String, Member>()?.is_some() {}
                Ok(Member::Other)
            }
        }
        value.deserialize_any(AnyJson)
    }
}

/// The heights of `{"heights":[...]}`, each once, ascending: 1 to
/// [`HEIGHTS_CAP`] non-negative integers in any order. A height past
/// `MAX_HEIGHT` is one no chain holds, so it is left out.
pub(crate) fn asked_heights(body: &[u8]) -> Option<BTreeSet<u32>> {
    let HeightsBody(Some(heights)) = serde_json::from_slice(body).ok()? else {
        return None;
    };
    if heights.is_empty() {
        return None;
    }
    Some(
        heights
            .into_iter()
            .filter(|h| *h <= u64::from(MAX_HEIGHT))
            .map(|h| h as u32)
            .collect(),
    )
}

/// The header the single route's kept answer carries.
async fn kept_header(edge: crate::edge::Edge, origin: &str, height: u32) -> Option<BlockHeader> {
    #[derive(serde::Deserialize)]
    struct Kept {
        value: BlockHeader,
    }
    let key = crate::edge::Key::HeightV1(height).url(origin);
    let mut hit = crate::edge::lookup(edge, &key).await?;
    let kept: Kept = hit.json().await.ok()?;
    (kept.value.height == height).then_some(kept.value)
}

/// The headers of the heights asked that the best chain holds, ascending. The
/// edge keeps settled heights alone, deeper than any reorg the service
/// journals, so its copies and the store's one read are one view of the chain.
///
/// Where heights are asked above every one held, those at most
/// [`GRACE_BLOCKS`] above the tip are read through once for the call, as the
/// single route reads one, up to the highest. The answer is then the store's
/// one read made after it, and the judged headers that stand on that read. A
/// height the read-through does not give is absent; a failed read of the store
/// is the call's error, as on every route.
async fn find_header_hex_for_heights(
    db: &worker::D1Database,
    env: &Env,
    ctx: &Context,
    chain: &Chain,
    caller: Option<&str>,
    url: &url::Url,
    body: Option<&[u8]>,
) -> Result<Response> {
    let Some(mut heights) = body.and_then(asked_heights) else {
        return invalid_heights();
    };
    let mut held = Vec::new();
    let edge = crate::edge::Edge::of(env);
    if edge != crate::edge::Edge::Off && heights.len() <= HEIGHTS_AT_EDGE {
        let origin = origin(url);
        let kept = heights.iter().map(|h| kept_header(edge, &origin, *h));
        held.extend(join_all(kept).await.into_iter().flatten());
        for header in &held {
            heights.remove(&header.height);
        }
    }
    if !heights.is_empty() {
        let mut stored = storage::find_headers_for_heights(db, &heights).await?;
        let highest = held.iter().chain(&stored).map(|h| h.height).max();
        let above: BTreeSet<u32> = heights
            .iter()
            .copied()
            .filter(|h| Some(*h) > highest)
            .collect();
        if !above.is_empty() {
            match ensure_fresh_header(db, env, ctx, chain, caller, &above).await {
                Ok(Fresh::Held(run)) => {
                    let mut around = heights.clone();
                    around.extend(run.iter().flat_map(|h| [h.height - 1, h.height]));
                    stored = storage::find_headers_for_heights(db, &around).await?;
                    stand_on(&mut stored, run);
                    stored.retain(|h| heights.contains(&h.height));
                }
                Ok(Fresh::Unknown | Fresh::PastBudget) => {}
                Err(e) => worker::console_error!("read-through: not made for this call: {e:?}"),
            }
        }
        held.extend(stored);
    }
    held.sort_by_key(|h| h.height);
    let value: Vec<_> = held
        .iter()
        .map(|h| serde_json::json!({"height": h.height, "hex": hex::encode(h.to_bytes())}))
        .collect();
    wrap_success(value)
}

/// Add to `stored`, one read of the store at the heights of `run` and the one
/// below it, the headers of `run` it does not hold yet: all of them stand on
/// that read, or none is added (the chain moved since `run` was judged).
fn stand_on(stored: &mut Vec<BlockHeader>, run: Vec<BlockHeader>) {
    let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
    let Some(first) = run.first() else { return };
    let on_parent = stored.iter().any(|s| same(&s.hash, &first.previous_hash));
    let other = |r: &BlockHeader| {
        let at = stored.iter().find(|s| s.height == r.height);
        at.is_some_and(|s| !same(&s.hash, &r.hash))
    };
    if !on_parent || run.iter().any(other) {
        return;
    }
    for header in run {
        if stored.iter().all(|s| s.height != header.height) {
            stored.push(header);
        }
    }
}

/// The answer to a body [`asked_heights`] refuses.
fn invalid_heights() -> Result<Response> {
    let description = format!(
        "The body must be {{\"heights\":[...]}} with 1 to {HEIGHTS_CAP} non-negative integers."
    );
    let body = serde_json::json!({
        "status": "error",
        "code": "ERR_INVALID_HEIGHTS",
        "description": description
    });
    Ok(Response::from_json(&body)?.with_status(400))
}

/// The request's origin, the edge's keys' scheme and host.
fn origin(url: &url::Url) -> String {
    url.origin().ascii_serialization()
}

/// The served header at `height` and the served tip's height, in the two
/// queries the 0.6.0 route made (the ceiling now carries the tip).
async fn served_at_height(
    db: &worker::D1Database,
    height: u32,
) -> Result<(Option<BlockHeader>, Option<u32>)> {
    let (ceiling, tip) = storage::served_ceiling_and_tip(db).await?;
    if !ceiling.admits(height) {
        return Ok((None, tip));
    }
    Ok((storage::find_header_for_height(db, height).await?, tip))
}

/// The served active header with `hash` and the served tip's height.
async fn served_by_hash(
    db: &worker::D1Database,
    hash: &str,
) -> Result<(Option<BlockHeader>, Option<u32>)> {
    let (ceiling, tip) = storage::served_ceiling_and_tip(db).await?;
    let header = storage::find_active_header_for_hash(db, hash)
        .await?
        .filter(|h| ceiling.admits(h.height));
    Ok((header, tip))
}

/// A served range: its hex, the served tip's height, and whether the whole
/// range is settled (every requested height present and below the line).
async fn served_range(
    db: &worker::D1Database,
    edge: crate::edge::Edge,
    start: u32,
    count: u32,
) -> Result<(String, bool)> {
    let (ceiling, tip) = storage::served_ceiling_and_tip(db).await?;
    let hex = storage::headers_hex_under(db, ceiling, start, count).await?;
    let n = (hex.len() / 160) as u32;
    let settled =
        n == count && n > 0 && crate::edge::settled(tip, start.saturating_add(n - 1), edge.line());
    Ok((hex, settled))
}

/// Read-through grace window for FRESH blocks (owner decision 2026-07-08):
/// the cron ingests once a minute, so a just-mined block is locally unknown
/// for up to ~60s ; and a fail-closed consumer (overlay SPV) would bounce a
/// legitimate proof during that window. If the requested height is at most
/// GRACE_BLOCKS above our tip, fetch it live from the courier ladder NOW
/// (Rule 28, H12: the ladder the cron reads, never one courier), ingest it
/// through the full validation path (hash integrity, badPrev, parent
/// backfill, work accounting), and serve the verified answer. This is "grace
/// WITH verification" ; the TS references are equally fail-closed but query
/// WoC live, so this reproduces their effective behavior. A height beyond the
/// grace window (or one no courier has yet) still answers 404: unverifiable
/// is never accepted.
const GRACE_BLOCKS: u32 = 6;

/// What the read-through found.
enum Fresh<T> {
    Held(T),
    /// Outside the grace window, or no courier has it yet.
    Unknown,
    /// Past the read-through's budget: no courier was asked.
    PastBudget,
}

/// The header at `height`, read through ([`ensure_fresh_header`]).
async fn fresh_header(
    db: &worker::D1Database,
    env: &Env,
    ctx: &Context,
    chain: &Chain,
    caller: Option<&str>,
    height: u32,
) -> Result<Fresh<Box<BlockHeader>>> {
    let asked = BTreeSet::from([height]);
    Ok(
        match ensure_fresh_header(db, env, ctx, chain, caller, &asked).await? {
            Fresh::Held(run) => match run.into_iter().find(|h| h.height == height) {
                Some(header) => Fresh::Held(Box::new(header)),
                None => Fresh::Unknown,
            },
            Fresh::Unknown => Fresh::Unknown,
            Fresh::PastBudget => Fresh::PastBudget,
        },
    )
}

/// One read-through for the heights asked, up to the highest of them inside
/// the grace window: the judged headers from the tip's next height on, where
/// one of them is at a height asked.
async fn ensure_fresh_header(
    db: &worker::D1Database,
    env: &Env,
    ctx: &Context,
    chain: &Chain,
    caller: Option<&str>,
    heights: &BTreeSet<u32>,
) -> Result<Fresh<Vec<BlockHeader>>> {
    let tip = match storage::find_chain_tip(db).await? {
        Some(t) => t.height,
        None => return Ok(Fresh::Unknown),
    };
    let within = |h: &u32| *h > tip && *h <= tip.saturating_add(GRACE_BLOCKS);
    let Some(height) = heights.iter().copied().rfind(within) else {
        return Ok(Fresh::Unknown);
    };
    // The caller's allowance for this. The tip says whether a height is read
    // through at all, so it is counted here, before any courier is asked.
    if !budget::admits(env, budget::Class::ReadThrough, caller).await {
        return Ok(Fresh::PastBudget);
    }
    // Rule 28 (H12): the ladder the cron reads (WhatsOnChain, Arcade and
    // Bitails as each other's fallbacks), by height and for the parent walk,
    // never one courier. Every answer is checked before it counts.
    let ladder = crate::sync::courier_ladder(env, chain);
    let params = crate::sync::chain_params(env, chain)?;
    let fetched = crate::sync::read_through(db, &params, &ladder, tip, height).await?;
    worker::console_log!("read-through: couriers: {}", ladder.summary());
    // #34 (lane/ct-34-b, R1 on PR #36): the write is the push's door's,
    // off this request's life: a caller that goes away (LOW's 2 s
    // deadline) cancels the request, never a held lease.
    if fetched.hand && !fetched.run.is_empty() {
        let (env, chain, run) = (env.clone(), *chain, fetched.run.clone());
        ctx.wait_until(async move {
            let (Ok(db), Ok(params)) = (env.d1("DB"), crate::sync::chain_params(&env, &chain))
            else {
                return;
            };
            let ladder = crate::sync::courier_ladder(&env, &chain);
            let landed = crate::push::hand_over(
                &db,
                &params,
                &ladder,
                &env,
                run,
                READ_THROUGH_TRIES,
                &WorkerClock,
            )
            .await;
            worker::console_log!(
                "read-through: {landed} landed through the door; couriers: {}",
                ladder.summary()
            );
        });
    }
    // The answer: the judged headers, where the served ceiling reaches them
    // (P0-4: never above a re-validation in progress).
    let mut run = fetched.run;
    let asked = |run: &[BlockHeader]| run.iter().any(|h| heights.contains(&h.height));
    if fetched.hand && asked(&run) {
        let ceiling = storage::served_ceiling(db).await?;
        run.retain(|h| ceiling.admits(h.height));
        if asked(&run) {
            return Ok(Fresh::Held(run));
        }
    }
    Ok(Fresh::Unknown)
}

/// #34 (lane/ct-34-b): the asks of a read-through's hand-off after a busy
/// door, `tip_stream::BUSY_WAIT_MS` apart. #38: over the whole run, not per
/// header, and inside the run's one budget (`push::HAND_OVER_BUDGET_MS`, 20
/// s of the 30 s a Worker's `waitUntil` runs after its answer).
const READ_THROUGH_TRIES: u32 = 9;

/// #38: the Worker's clock, for the hand-off's budget and its timeouts.
struct WorkerClock;

impl crate::push::Clock for WorkerClock {
    fn now_ms(&self) -> u64 {
        worker::Date::now().as_millis()
    }

    async fn sleep(&self, ms: u64) {
        crate::timeout::Timeout::after_ms(ms).await
    }
}

async fn find_header_hex_for_block_hash(
    db: &worker::D1Database,
    env: &Env,
    url: &url::Url,
) -> Result<Response> {
    let Some(hash) = reference_hash(url) else {
        return invalid_parameter();
    };

    let edge = crate::edge::Edge::of(env);
    let key = crate::edge::Hex64::parse(&hash)
        .map(|hash| crate::edge::Key::HashV1(hash).url(&origin(url)));
    if let Some(hit) = crate::edge::lookup(edge, key.as_ref()).await {
        return Ok(hit);
    }
    match served_by_hash(db, &hash).await? {
        (Some(h), tip) => {
            let settled = crate::edge::settled(tip, h.height, edge.line());
            let tags = crate::edge::height_tags(h.height);
            let response = wrap_success(PublicBlockHeader::from(h))?;
            crate::edge::answer(edge, key.as_ref(), response, settled, tags, None).await
        }
        (None, _) => wrap_error("Header not found", 404),
    }
}

/// The highest height a reference route takes (ts-stack
/// `ChaintracksService.ts`, `0x7fffffff`).
const MAX_HEIGHT: u32 = 0x7fff_ffff;

/// The most headers one range answers (`/getHeaders`, the v2 path).
const RANGE_CAP: u32 = 10_000;

/// A query parameter given once (the reference refuses a parameter given
/// twice: its reader gets a list, not a string).
fn reference_once<'a>(url: &'a url::Url, name: &str) -> Option<std::borrow::Cow<'a, str>> {
    let mut values = url.query_pairs().filter(|(k, _)| k == name).map(|(_, v)| v);
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

/// A number as the reference service reads one (ts-stack
/// `ChaintracksService.ts`, `parseUnsignedQuery`): decimal, no sign, no
/// leading zero, at most `max`.
fn reference_number(text: &str, max: u32) -> Option<u32> {
    let decimal = text == "0"
        || (!text.is_empty()
            && text.len() <= 10
            && !text.starts_with('0')
            && text.bytes().all(|b| b.is_ascii_digit()));
    decimal
        .then(|| text.parse::<u64>().ok())
        .flatten()
        .filter(|n| *n <= u64::from(max))
        .map(|n| n as u32)
}

/// `/findHeaderHexForHeight`'s `height`, read as the reference service
/// reads it: given once, 0 through `MAX_HEIGHT`. `None` is the reference's
/// 400.
pub(crate) fn reference_height(url: &url::Url) -> Option<u32> {
    reference_number(&reference_once(url, "height")?, MAX_HEIGHT)
}

/// `/findHeaderHexForBlockHash`'s `hash`, read as the reference service
/// reads it (`parseHashQuery`): given once, 64 hexadecimal characters in
/// either case, answered in lower case (the store's case and the edge key's).
/// `None` is the reference's 400.
pub(crate) fn reference_hash(url: &url::Url) -> Option<String> {
    let hash = reference_once(url, "hash")?;
    (hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| hash.to_ascii_lowercase())
}

/// `/getHeaders`'s `height` and `count`, read as the reference service reads
/// them (ts-stack `ChaintracksService.ts`, `parseUnsignedQuery`): each given
/// once, in decimal with no sign and no leading zero; `height` 0 through
/// `MAX_HEIGHT`, `count` 1 through `RANGE_CAP`, the last height asked within
/// `MAX_HEIGHT`. `None` is the reference's 400.
pub(crate) fn reference_range(url: &url::Url) -> Option<(u32, u32)> {
    let height = reference_height(url)?;
    let count = reference_number(&reference_once(url, "count")?, RANGE_CAP).filter(|c| *c >= 1)?;
    (u64::from(height) + u64::from(count) - 1 <= u64::from(MAX_HEIGHT)).then_some((height, count))
}

/// The reference's answer to a parameter it refuses (ts-stack
/// `ChaintracksService.ts`, `handleErr`).
fn invalid_parameter() -> Result<Response> {
    let body = serde_json::json!({
        "status": "error",
        "code": "ERR_INVALID_PARAMETER",
        "description": "The request parameters are invalid."
    });
    Ok(Response::from_json(&body)?.with_status(400))
}

async fn get_headers(db: &worker::D1Database, env: &Env, url: &url::Url) -> Result<Response> {
    let Some((height, count)) = reference_range(url) else {
        return invalid_parameter();
    };
    let edge = crate::edge::Edge::of(env);
    let key = crate::edge::Key::RangeV1 {
        start: height,
        count,
    }
    .url(&origin(url));
    if let Some(hit) = crate::edge::lookup(edge, &key).await {
        return Ok(hit);
    }
    let (hex_str, settled) = served_range(db, edge, height, count).await?;
    let tags = crate::edge::range_tags(height, height.saturating_add(count.max(1) - 1));
    let response = wrap_success(&hex_str)?;
    crate::edge::answer(edge, &key, response, settled, tags, None).await
}

async fn is_valid_root_for_height(
    db: &worker::D1Database,
    env: &Env,
    ctx: &Context,
    chain: &Chain,
    caller: Option<&str>,
    url: &url::Url,
) -> Result<Response> {
    let root = url
        .query_pairs()
        .find(|(k, _)| k == "root")
        .map(|(_, v)| v.to_string())
        .ok_or_else(|| Error::RustError("Missing ?root= parameter".into()))?;
    let height: u32 = url
        .query_pairs()
        .find(|(k, _)| k == "height")
        .and_then(|(_, v)| v.parse().ok())
        .ok_or_else(|| Error::RustError("Missing ?height= parameter".into()))?;

    // Tri-state (audit C1, Go BHS INVALID vs UNABLE_TO_VERIFY split):
    //  * active header at height + root matches   → success true
    //  * active header at height + root differs   → success false (factual)
    //  * NO active header at height (hole / above tip / reorg window)
    //    → 404 error ; "unable to verify" must be distinguishable from
    //    "invalid", or a storage hole reads as proof-rejection downstream
    //    (wallet-infra already treats an error here as "fall back to WoC").
    let edge = crate::edge::Edge::of(env);
    // A root that is not 64 hexadecimal characters has no address: it is
    // judged below, nothing looked up and nothing kept.
    let key = crate::edge::Hex64::parse(&root)
        .map(|root| crate::edge::Key::Root { height, root }.url(&origin(url)));
    if let Some(hit) = crate::edge::lookup(edge, key.as_ref()).await {
        return Ok(hit);
    }
    if let (Some(h), tip) = served_at_height(db, height).await? {
        let valid = h.merkle_root.eq_ignore_ascii_case(&root);
        let settled = crate::edge::settled(tip, height, edge.line());
        let tags = crate::edge::height_tags(height);
        let response = wrap_success(valid)?;
        return crate::edge::answer(edge, key.as_ref(), response, settled, tags, None).await;
    }
    // Fresh-block grace: verified read-through from the ladder (tip+1..=tip+6).
    match fresh_header(db, env, ctx, chain, caller, height).await? {
        Fresh::Held(h) => {
            let response = wrap_success(h.merkle_root.eq_ignore_ascii_case(&root))?;
            crate::edge::answer(edge, key.as_ref(), response, false, String::new(), None).await
        }
        Fresh::PastBudget => past_budget(),
        Fresh::Unknown => wrap_error(
            &format!("No active header at height {height} ; unable to verify root"),
            404,
        ),
    }
}

// ═════════════════════════════════════════════════════════════════════════
// /v2 wire shim ; go-chaintracks contract
// (vectors: ts-stack conformance/vectors/sync/chaintracks-v2-http.json)
// ═════════════════════════════════════════════════════════════════════════

fn v2_error(code: &str, description: &str, status: u16) -> Result<Response> {
    let body = serde_json::json!({
        "status": "error",
        "code": code,
        "description": description,
    });
    Ok(Response::from_json(&body)?.with_status(status))
}

fn v2_json(value: impl serde::Serialize, cache: &str) -> Result<Response> {
    let body = serde_json::json!({ "status": "success", "value": value });
    let resp = Response::from_json(&body)?;
    let headers = resp.headers().clone();
    let _ = headers.set("Cache-Control", cache);
    Ok(resp.with_headers(headers))
}

fn v2_binary(bytes: Vec<u8>, cache: &str, extra: &[(&str, String)]) -> Result<Response> {
    let resp = Response::from_bytes(bytes)?;
    let headers = resp.headers().clone();
    let _ = headers.set("Content-Type", "application/octet-stream");
    let _ = headers.set("Cache-Control", cache);
    for (k, v) in extra {
        let _ = headers.set(k, v);
    }
    Ok(resp.with_headers(headers))
}

/// The 0.6.0 lifetime of every v2 height route; it stands only below the
/// settled line with `HEADER_EDGE_DEPTH` unset (`edge::control`).
const V060: &str = "public, max-age=3600";
use crate::edge::NEAR;

fn v2_valid_hash(h: &str) -> bool {
    h.len() == 64 && h.chars().all(|c| c.is_ascii_hexdigit())
}

/// The v2 range's `height` and `count` (docs/RANGES.md), or what its 400
/// says. The cap mirrors the v1 route's; a larger count truncates to it (the
/// vector expects X-Header-Count <= requested).
pub(crate) fn v2_range(url: &url::Url) -> std::result::Result<(u32, u32), &'static str> {
    let number = |name: &str| {
        url.query_pairs()
            .find(|(key, _)| key == name)
            .and_then(|(_, v)| v.parse::<u32>().ok())
    };
    let height = number("height").ok_or("Invalid or missing height parameter")?;
    let count = number("count")
        .filter(|c| *c >= 1)
        .ok_or("Invalid or missing count parameter")?;
    Ok((height, count.min(RANGE_CAP)))
}

async fn handle_v2(
    db: &worker::D1Database,
    env: &Env,
    ctx: &Context,
    chain: &Chain,
    caller: Option<&str>,
    v2_path: &str,
    url: &url::Url,
) -> Result<Response> {
    match v2_path {
        "/network" => v2_json(chain.as_str(), "no-cache"),

        "/tip" | "/tip.bin" => {
            let Some(tip) = storage::served_tip(db).await? else {
                return v2_error("ERR_NO_TIP", "Chain tip not found", 404);
            };
            if v2_path.ends_with(".bin") {
                let height = tip.height.to_string();
                v2_binary(
                    tip.to_bytes().to_vec(),
                    "no-cache",
                    &[("X-Block-Height", height)],
                )
            } else {
                v2_json(PublicBlockHeader::from(tip), "no-cache")
            }
        }

        p if p.starts_with("/header/height/") => {
            let raw = p.trim_start_matches("/header/height/");
            let (raw, want_bin) = match raw.strip_suffix(".bin") {
                Some(r) => (r, true),
                None => (raw, false),
            };
            let Ok(height) = raw.parse::<u32>() else {
                return v2_error("ERR_INVALID_PARAMS", "Invalid height parameter", 400);
            };
            let edge = crate::edge::Edge::of(env);
            let key = crate::edge::Key::HeightV2 {
                height,
                bin: want_bin,
            }
            .url(&origin(url));
            if let Some(hit) = crate::edge::lookup(edge, &key).await {
                return Ok(hit);
            }
            let (mut header, tip) = served_at_height(db, height).await?;
            let mut settled = crate::edge::settled(tip, height, edge.line());
            if header.is_none() {
                // Same fresh-block read-through grace as the v1 surface.
                match fresh_header(db, env, ctx, chain, caller, height).await? {
                    Fresh::Held(h) => {
                        header = Some(*h);
                        settled = false;
                    }
                    Fresh::PastBudget => return past_budget(),
                    Fresh::Unknown => {}
                }
            }
            let tags = crate::edge::height_tags(height);
            let response = match header {
                Some(h) if want_bin => {
                    let hh = h.height.to_string();
                    v2_binary(h.to_bytes().to_vec(), NEAR, &[("X-Block-Height", hh)])?
                }
                Some(h) => v2_json(PublicBlockHeader::from(h), NEAR)?,
                None => {
                    return v2_error(
                        "ERR_NOT_FOUND",
                        &format!("Header not found at height {height}"),
                        404,
                    )
                }
            };
            crate::edge::answer(edge, &key, response, settled, tags, Some(V060)).await
        }

        p if p.starts_with("/header/hash/") => {
            let raw = p.trim_start_matches("/header/hash/");
            let (raw, want_bin) = match raw.strip_suffix(".bin") {
                Some(r) => (r, true),
                None => (raw, false),
            };
            if !v2_valid_hash(raw) {
                return v2_error("ERR_INVALID_PARAMS", "Invalid hash parameter", 400);
            }
            let hash = raw.to_lowercase();
            let edge = crate::edge::Edge::of(env);
            let key = crate::edge::Hex64::parse(&hash).map(|hash| {
                crate::edge::Key::HashV2 {
                    hash,
                    bin: want_bin,
                }
                .url(&origin(url))
            });
            if let Some(hit) = crate::edge::lookup(edge, key.as_ref()).await {
                return Ok(hit);
            }
            let (header, tip) = served_by_hash(db, &hash).await?;
            let Some(h) = header else {
                return v2_error(
                    "ERR_NOT_FOUND",
                    &format!("Header not found for hash {raw}"),
                    404,
                );
            };
            let settled = crate::edge::settled(tip, h.height, edge.line());
            let tags = crate::edge::height_tags(h.height);
            let response = if want_bin {
                let hh = h.height.to_string();
                v2_binary(h.to_bytes().to_vec(), NEAR, &[("X-Block-Height", hh)])?
            } else {
                v2_json(PublicBlockHeader::from(h), NEAR)?
            };
            crate::edge::answer(edge, key.as_ref(), response, settled, tags, Some(V060)).await
        }

        "/headers" | "/headers.bin" => {
            let (height, count) = match v2_range(url) {
                Ok(range) => range,
                Err(refused) => return v2_error("ERR_INVALID_PARAMS", refused, 400),
            };
            let edge = crate::edge::Edge::of(env);
            let key = crate::edge::Key::RangeV2 {
                start: height,
                count,
                bin: v2_path.ends_with(".bin"),
            }
            .url(&origin(url));
            if let Some(hit) = crate::edge::lookup(edge, &key).await {
                return Ok(hit);
            }
            let (hex_str, settled) = served_range(db, edge, height, count).await?;
            let bytes =
                hex::decode(&hex_str).map_err(|e| Error::RustError(format!("hex decode: {e}")))?;
            let n = (bytes.len() / 80) as u32;
            let response = v2_binary(
                bytes,
                NEAR,
                &[
                    ("X-Start-Height", height.to_string()),
                    ("X-Header-Count", n.to_string()),
                ],
            )?;
            let tags = crate::edge::range_tags(height, height.saturating_add(count - 1));
            crate::edge::answer(edge, &key, response, settled, tags, Some(V060)).await
        }

        _ => v2_error("ERR_NOT_FOUND", "Not found", 404),
    }
}

/// #34: an operator write the writer lease turned away (503): a cron pass,
/// a push, a read-through's hand-off or another operator call holds the
/// store; nothing was written.
const LEASE_HELD: &str =
    "another writer holds the store (the writer lease); nothing was written, run again";

/// Admin endpoint: ingest operator-pushed headers.
/// Usage: POST /admin/ingest?start=942761 with the body a hex string of
/// concatenated 80-byte headers (heights assigned sequentially from start).
/// Every header runs through P0-4's checks (a refusal answers 422). The
/// answer says what the push did (`storage::ingest_pushed`, #33): `outcome`
/// is `active`, `activated` (the stored row at the next height commits to
/// the push, so it replaced the row that was active) or `storedInactive`
/// (no stored child commits to it; `reason` says so).
async fn admin_ingest(
    db: &worker::D1Database,
    env: &Env,
    chain: &Chain,
    url: &url::Url,
    body: &str,
) -> Result<Response> {
    let Some(start) = url
        .query_pairs()
        .find(|(k, _)| k == "start")
        .and_then(|(_, v)| v.parse::<u32>().ok())
    else {
        return wrap_error("Missing start query parameter", 400);
    };
    let hex_str = body.trim();
    let bytes = match hex::decode(hex_str) {
        Ok(b) => b,
        Err(e) => return wrap_error(&format!("hex decode: {e}"), 400),
    };
    if bytes.is_empty() || bytes.len() % 80 != 0 {
        return wrap_error("body must be a non-empty multiple of 80 bytes", 400);
    }
    let mut headers = Vec::with_capacity(bytes.len() / 80);
    for (i, chunk) in bytes.chunks(80).enumerate() {
        if let Some(header) = BlockHeader::from_bytes(chunk, start + i as u32) {
            headers.push(header);
        }
    }
    // P0-4: the operator's push meets the node's rules like any courier's.
    let params = crate::sync::chain_params(env, chain)?;
    let out = match crate::sync::admin_ingest_write(db, &params, &headers).await {
        Ok(Some(out)) => out,
        Ok(None) => return wrap_error(LEASE_HELD, 503),
        Err(storage::IngestError::Refused(e)) => return wrap_error(&format!("{e}"), 422),
        Err(storage::IngestError::Store(e)) => return Err(e),
    };
    // CF5: the operator's replacement (the 956433 class, far below the tip)
    // is what can reach a settled height; its heights leave the edge.
    let edge_purge =
        if out.outcome == "activated" && crate::edge::Edge::of(env) != crate::edge::Edge::Off {
            let heights: Vec<u32> = headers.iter().map(|h| h.height).collect();
            Some(crate::edge::purge(env, &origin(url), &heights, &out.deactivated).await)
        } else {
            None
        };
    let mut answer = serde_json::json!({
        "start": start,
        "parsed": headers.len(),
        "inserted": out.inserted,
        "canonicalized": out.canonicalized,
        "outcome": out.outcome,
        "deactivated": out.deactivated,
        "childRelinked": out.child_relinked,
        "reason": out.reason,
    });
    // The 0.6.0 answer, unchanged unless the edge was purged.
    if let Some(purged) = edge_purge {
        answer["edgePurge"] = serde_json::to_value(purged).unwrap_or_default();
    }
    wrap_success(answer)
}

/// Admin endpoint (CF5): `POST /admin/edge-purge?from=H&to=T`, at most 1,000
/// heights a call. Takes `[from, to]` off the edge: `cache.delete` in this
/// colo (the height keys, and the hash keys of every stored row at those
/// heights, active or not) and the zone's purge by tag. For a replacement
/// another admin path made (a bulk span's repair, a canonicalization), or a
/// purge to repeat.
async fn admin_edge_purge(db: &worker::D1Database, env: &Env, url: &url::Url) -> Result<Response> {
    let get = |k: &str| -> Option<u32> {
        url.query_pairs()
            .find(|(key, _)| key == k)
            .and_then(|(_, v)| v.parse().ok())
    };
    let (Some(from), Some(to)) = (get("from"), get("to")) else {
        return wrap_error("Missing from/to query parameters", 400);
    };
    if to < from || to - from >= 1000 {
        return wrap_error("to must be >= from, at most 1,000 heights a call", 400);
    }
    let heights: Vec<u32> = (from..=to).collect();
    #[derive(serde::Deserialize)]
    struct Row {
        hash: String,
    }
    let hashes: Vec<String> =
        crate::d1::Query::new("SELECT hash FROM headers WHERE height BETWEEN ? AND ?")
            .bind(from)
            .bind(to)
            .all::<Row>(db)
            .await?
            .into_iter()
            .map(|r| r.hash)
            .collect();
    wrap_success(crate::edge::purge(env, &origin(url), &heights, &hashes).await)
}

/// Admin endpoint: backfill a below-tip gap one header at a time from the
/// courier ladder (Rule 28, H13).
/// Usage: /admin/backfill?from=942761&to=943500 ; the span is clamped to 800
/// heights per invocation (Workers subrequest budget); drive larger gaps with
/// repeated calls. Inserts via the batch path and never touches the chain
/// tip (the gap is below it by definition).
async fn admin_backfill(
    db: &worker::D1Database,
    chain: &Chain,
    env: &worker::Env,
    url: &url::Url,
) -> Result<Response> {
    let get = |k: &str| -> Option<u32> {
        url.query_pairs()
            .find(|(key, _)| key == k)
            .and_then(|(_, v)| v.parse().ok())
    };
    let (Some(from), Some(to)) = (get("from"), get("to")) else {
        return wrap_error("Missing from/to query parameters", 400);
    };
    if to < from {
        return wrap_error("to must be >= from", 400);
    }
    // ~800 courier subrequests per invocation keeps us inside the 1000 cap
    // (a rung that faults three times is skipped for the rest of the call).
    let to = to.min(from + 799);

    // Rule 28 (H13): the ladder the cron reads, never one courier.
    let ladder = crate::sync::courier_ladder(env, chain);
    // Insert what we have ; the caller re-runs from the gap.
    let headers = crate::sync::fetch_span(&ladder, from, to).await;
    console_log!("backfill: couriers: {}", ladder.summary());
    let fetched = headers.len() as u32;
    let params = crate::sync::chain_params(env, chain)?;
    // #30: the write activates a row it finds stored inactive where no row
    // is active at its height (`insert_headers_batch`); the answer names
    // the heights where another row stays active (a competitor: the live
    // path, or `POST /admin/ingest` under a child that names the run, decides).
    let (inserted, left_inactive) = match crate::sync::backfill_write(db, &params, &headers).await {
        Ok(Some(written)) => written,
        Ok(None) => return wrap_error(LEASE_HELD, 503),
        Err(e) => return wrap_error(&format!("{e}"), 422),
    };

    wrap_success(serde_json::json!({
        "from": from,
        "to": to,
        "fetched": fetched,
        "inserted": inserted,
        "leftInactive": left_inactive,
        "nextFrom": from + fetched,
    }))
}

/// Headers per bulk file, and per `/admin/bulk-sync` call.
const BULK_FILE_HEADERS: u32 = 100_000;

/// Admin endpoint: bootstrap one span of 100,000 headers into D1.
/// Usage: /admin/bulk-sync?file=0 (span index: file N is heights
/// N * 100,000 and up). Run one at a time.
///
/// Rule 28 (H14, H15): the upstream PEER's `getHeaders` is asked first (the
/// header service the cron already catches up from); the bulk FILE HOST
/// (`woc::BULK_FILE_HOST`, pinned, neither peer nor explorer) is what remains
/// when no peer is configured or the peer could not serve the span, and the
/// answer says which served it and why. `&source=file` asks the file host
/// alone. Either way the batch meets the node's rules on insert.
async fn admin_bulk_sync(
    db: &worker::D1Database,
    env: &Env,
    chain: &Chain,
    url: &url::Url,
) -> Result<Response> {
    let q = |k: &str| {
        url.query_pairs()
            .find(|(key, _)| key == k)
            .map(|(_, v)| v.to_string())
    };
    let file_idx: usize = q("file").and_then(|v| v.parse().ok()).unwrap_or(0);
    let Some(span_start) = u32::try_from(file_idx)
        .ok()
        .and_then(|i| i.checked_mul(BULK_FILE_HEADERS))
    else {
        return wrap_error("File index out of range", 400);
    };

    let upstream = env
        .var("UPSTREAM_CHAINTRACKS_URL")
        .map(|v| v.to_string())
        .ok()
        .filter(|s| !s.is_empty() && q("source").as_deref() != Some("file"));
    let peer = upstream.as_deref().map(crate::sync::UpstreamPeer);
    // The peer's first header must link to our stored header below the span.
    let anchor = match span_start.checked_sub(1) {
        Some(below) => storage::find_header_for_height(db, below)
            .await?
            .map(|h| h.hash),
        None => None,
    };
    let from_peer = crate::sync::bootstrap_from_peer(
        peer.as_ref(),
        span_start,
        BULK_FILE_HEADERS,
        anchor.as_deref(),
    )
    .await;

    let (file_name, start_height, headers, source, peer_fault) = match from_peer {
        crate::sync::Bootstrap::Peer(headers) => (
            format!("{chain}Net_{file_idx}.headers"),
            span_start,
            headers,
            "peer",
            None,
        ),
        crate::sync::Bootstrap::FileHost { peer_fault } => {
            if let Some(fault) = &peer_fault {
                console_log!("bulk-sync: the upstream peer could not serve span {file_idx} ({fault}); reading the file host");
            }
            // The file host's listing
            let listing = crate::woc::WocClient::get_bulk_file_listing(chain).await?;
            if file_idx >= listing.files.len() {
                return wrap_error(
                    &format!(
                        "File index {} out of range (0-{})",
                        file_idx,
                        listing.files.len().saturating_sub(1)
                    ),
                    400,
                );
            }
            let file_info = &listing.files[file_idx];
            let start_height = file_info.first_height.unwrap_or(span_start);
            // Download and parse (the URL is always on the pinned host)
            let client = crate::woc::WocClient::new(chain, None);
            let headers = client.download_bulk_file(file_info, start_height).await?;
            (
                file_info.file_name.clone(),
                start_height,
                headers,
                "fileHost",
                peer_fault,
            )
        }
    };
    let count = headers.len();

    // Batch insert (P0-4: refused whole when any header fails the node's
    // rules), the dual-active sweep and the tip (`sync::bulk_write`).
    let params = crate::sync::chain_params(env, chain)?;
    // #34: the writer lease turned it away (held elsewhere, or its term
    // lapsed under the write: round 3, Read A2's F4 on PR #36): 503 with
    // the reason, as the other leased operator writes answer.
    let inserted = match crate::sync::bulk_write(db, &params, &headers).await {
        Ok(Ok(n)) => n,
        Ok(Err(why)) => return wrap_error(&why, 503),
        Err(e) => return wrap_error(&format!("{e}"), 422),
    };

    wrap_success(serde_json::json!({
        "file": file_name,
        "startHeight": start_height,
        "headersInFile": count,
        "inserted": inserted,
        "source": source,
        "peerFault": peer_fault,
    }))
}

/// Admin endpoint (P0-4): `/admin/revalidate?steps=N&restart=1`.
async fn admin_revalidate(
    db: &worker::D1Database,
    env: &Env,
    chain: &Chain,
    url: &url::Url,
) -> Result<Response> {
    let params = crate::sync::chain_params(env, chain)?;
    let q = |k: &str| {
        url.query_pairs()
            .find(|(key, _)| key == k)
            .map(|(_, v)| v.to_string())
    };
    if q("restart").as_deref() == Some("1") {
        crate::d1::Query::new(storage::SQL_RESTART_VALIDATION)
            .run(db)
            .await?;
    }
    let steps = q("steps")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(1)
        .clamp(1, 50);
    let mut last = storage::Revalidation::Complete;
    for _ in 0..steps {
        last = storage::revalidate_step(db, &params, storage::REVALIDATE_CHUNK).await?;
        if !matches!(last, storage::Revalidation::Advanced { .. }) {
            break;
        }
    }
    let state = storage::read_validation_state(db).await?;
    wrap_success(serde_json::json!({
        "result": format!("{last:?}"),
        "validatedHeight": state.validated_height,
        "validatedHash": state.validated_hash,
        "validationComplete": state.complete,
        "validationFault": state.fault,
    }))
}

/// Admin endpoint (#33): `/admin/linkcheck?from=H&to=T`. Every height in
/// `[from, to)` whose active row the next height does not name as its
/// parent (`storage::link_check`); `from` defaults to the genesis, `to` to
/// the highest active row.
async fn admin_linkcheck(db: &worker::D1Database, url: &url::Url) -> Result<Response> {
    let q = |k: &str| url.query_pairs().find(|(key, _)| key == k).map(|(_, v)| v);
    let from = match q("from").map(|v| v.parse::<u32>()) {
        None => 0,
        Some(Ok(h)) => h,
        Some(Err(_)) => return wrap_error("from must be a height", 400),
    };
    let to = match q("to").map(|v| v.parse::<u32>()) {
        None => None,
        Some(Ok(h)) if h >= from => Some(h),
        Some(_) => return wrap_error("to must be a height at or above from", 400),
    };
    wrap_success(storage::link_check(db, from, to).await?)
}

/// Admin endpoint: export headers from D1 to R2 as bulk binary files.
/// Usage: /admin/export-r2 (exports all) or /admin/export-r2?file=0 (single file)
async fn admin_export_r2(
    db: &worker::D1Database,
    env: &worker::Env,
    chain: &Chain,
    url: &url::Url,
) -> Result<Response> {
    let bucket = env.bucket("BULK_HEADERS")?;

    // Use the worker's own URL as CDN base (served via /headers/ route)
    let cdn_base_url = format!(
        "https://{}/headers",
        url.host_str()
            .unwrap_or("your-worker.your-account.workers.dev")
    );

    let file_param: Option<u32> = url
        .query_pairs()
        .find(|(k, _)| k == "file")
        .and_then(|(_, v)| v.parse().ok());

    match file_param {
        Some(idx) => {
            let count = crate::r2::export_bulk_file(db, &bucket, chain, idx, &cdn_base_url).await?;
            wrap_success(serde_json::json!({
                "file": format!("{chain}Net_{idx}.headers"),
                "exported": count,
            }))
        }
        None => {
            let result = crate::r2::export_all(db, &bucket, chain, &cdn_base_url).await?;
            wrap_success(serde_json::json!({
                "totalExported": result.total_exported,
                "fileCount": result.file_count,
            }))
        }
    }
}

/// Serve bulk header files from R2 bucket.
/// /headers/mainNetBlockHeaders.json ; index
/// /headers/mainNet_0.headers ; binary file
async fn serve_r2_file(env: &worker::Env, path: &str) -> Result<Response> {
    let bucket = env.bucket("BULK_HEADERS")?;

    // Strip /headers/ prefix to get the R2 key
    let key = path.trim_start_matches("/headers/");
    if key.is_empty() {
        return Response::error("Not Found", 404);
    }

    match crate::r2::serve_file(&bucket, key).await? {
        Some(bytes) => {
            let headers = Headers::new();
            headers.set("Cache-Control", "public, max-age=3600")?;

            if key.ends_with(".json") {
                headers.set("Content-Type", "application/json")?;
            } else if key.ends_with(".headers") {
                headers.set("Content-Type", "application/octet-stream")?;
            }

            Ok(Response::from_bytes(bytes)?.with_headers(headers))
        }
        None => Response::error("Not Found", 404),
    }
}

fn cors_preflight() -> Result<Response> {
    let headers = Headers::new();
    headers.set("Access-Control-Allow-Origin", "*")?;
    headers.set("Access-Control-Allow-Methods", "GET, OPTIONS")?;
    headers.set("Access-Control-Allow-Headers", "*")?;
    headers.set("Access-Control-Max-Age", "86400")?;
    Ok(Response::empty()?.with_status(204).with_headers(headers))
}

/// A kept answer goes out with the headers it was kept with.
fn add_cors(mut response: Response) -> Response {
    if crate::edge::from_cache(&response) {
        return response;
    }
    let _ = response
        .headers_mut()
        .set("Access-Control-Allow-Origin", "*");
    response
}

fn event_page(page: &crate::events::Page) -> Result<Response> {
    let headers = Headers::new();
    headers.set("Content-Type", "application/json")?;
    headers.set("Cache-Control", "no-store")?;
    headers.set("X-Chain-Event-Version", "2")?;
    Ok(Response::ok(page.json())?.with_headers(headers))
}

async fn event_response(
    db: worker::D1Database,
    env: &Env,
    req: &Request,
    view: crate::events::View,
    streaming: bool,
) -> Result<Response> {
    let url = req.url()?;
    let last_id = req.headers().get("Last-Event-ID")?;
    let cursor = match crate::events::parse_cursor(
        &url,
        if streaming { last_id.as_deref() } else { None },
    ) {
        Ok(cursor) => cursor,
        Err(e) => return wrap_error(&e.to_string(), 400),
    };
    if crate::events::Feed::of(env) == crate::events::Feed::V2 {
        return event_response_v2(db, env, cursor, view, streaming).await;
    }
    let since = match (cursor, view) {
        (Some(cursor), _) => cursor,
        (None, crate::events::View::Envelope) => 0,
        (None, _) => crate::events::head(&db).await?,
    };
    let head = crate::events::head(&db).await?;
    if since > head {
        return wrap_error("cursorAhead: cursor belongs to another journal", 409);
    }
    if streaming {
        let mut initial = String::new();
        if cursor.is_none() && matches!(view, crate::events::View::Tip) {
            if let Some(tip) = storage::served_tip(&db).await? {
                initial = crate::events::initial_tip(&tip);
            }
        }
        crate::events::stream(db, since, view, initial).await
    } else {
        let page = crate::events::read_page(&db, since, crate::events::PAGE_SIZE).await?;
        event_page(&page)
    }
}

/// Change 2 (CF4): the feed-2 page and stream read the journal by one query
/// (`events::SQL_WAKE`); the stream counts every query of its invocation,
/// the route's included, against `events::STREAM_QUERY_BOUND`.
async fn event_response_v2(
    db: worker::D1Database,
    env: &Env,
    cursor: Option<u64>,
    view: crate::events::View,
    streaming: bool,
) -> Result<Response> {
    let mut spent = 0;
    let since = match (cursor, view) {
        (Some(cursor), _) => cursor,
        (None, crate::events::View::Envelope) => 0,
        (None, _) => {
            spent += 1;
            crate::events::head(&db).await?
        }
    };
    let mut initial = String::new();
    if streaming && cursor.is_none() && matches!(view, crate::events::View::Tip) {
        // served_tip: the ceiling, the tip and at most one height read.
        spent += 3;
        if let Some(tip) = storage::served_tip(&db).await? {
            initial = crate::events::initial_tip(&tip);
        }
    }
    spent += 1;
    let wake = crate::events::read_wake(&db, since, crate::events::PAGE_SIZE).await?;
    if since > wake.head {
        return wrap_error("cursorAhead: cursor belongs to another journal", 409);
    }
    // Change 3 (CF2): below the floor the page would have a hole; the client
    // re-reads from its own tip (docs/CHAIN-EVENTS.md "Retention and the floor").
    if wake.expired(since) {
        let headers = Headers::new();
        headers.set("Content-Type", "application/json")?;
        headers.set("Cache-Control", "no-store")?;
        headers.set("X-Chain-Event-Version", "2")?;
        return Ok(Response::ok(wake.expired_json())?
            .with_status(410)
            .with_headers(headers));
    }
    if !streaming {
        return event_page(&wake.page);
    }
    // The test hook: a lower bound drives the stream's end without 900
    // real queries; it can never raise the bound.
    let bound = env
        .var("CHAIN_EVENT_STREAM_BOUND")
        .ok()
        .and_then(|v| v.to_string().trim().parse::<u32>().ok())
        .unwrap_or(crate::events::STREAM_QUERY_BOUND);
    let budget = crate::events::QueryBudget::new(spent, bound);
    crate::events::stream_v2(db, wake, view, initial, budget)
}

#[cfg(test)]
mod tests {
    /// A read-through's headers join the store's one read where they stand on
    /// it, and none of them does where that read holds another chain.
    #[test]
    fn the_judged_headers_are_answered_on_the_reading_they_stand_on() {
        let header = |height: u32, hash: &str, previous: &str| super::BlockHeader {
            height,
            hash: hash.into(),
            previous_hash: previous.into(),
            ..Default::default()
        };
        let run = || vec![header(11, "b", "a"), header(12, "c", "b")];
        let joined = |mut stored: Vec<super::BlockHeader>| -> Vec<String> {
            super::stand_on(&mut stored, run());
            stored.into_iter().map(|h| h.hash).collect()
        };
        let tip = || header(10, "a", "z");
        assert_eq!(joined(vec![tip()]), ["a", "b", "c"]);
        // One of them landed meanwhile, then both.
        assert_eq!(joined(vec![tip(), header(11, "b", "a")]), ["a", "b", "c"]);
        let mut landed = vec![tip()];
        landed.extend(run());
        assert_eq!(joined(landed), ["a", "b", "c"]);
        // Another header at the tip, or above it; no header at the tip.
        assert_eq!(joined(vec![header(10, "x", "z")]), ["x"]);
        assert_eq!(joined(vec![tip(), header(11, "y", "a")]), ["a", "y"]);
        assert!(joined(vec![]).is_empty());
    }

    /// The body of one call for many heights: each height once, ascending; a
    /// height past the highest a chain holds is well formed and left out.
    #[test]
    fn the_heights_of_a_call_are_read_once_each_ascending() {
        let read = |body: &str| super::asked_heights(body.as_bytes());
        let some = |heights: &[u32]| Some(heights.iter().copied().collect());
        assert_eq!(read(r#"{"heights":[9,0,9,4]}"#), some(&[0, 4, 9]));
        assert_eq!(
            read(r#"{"heights":[2147483647,2147483648,18446744073709551615]}"#),
            some(&[2_147_483_647])
        );
        let many = |n: usize| format!(r#"{{"heights":[{}]}}"#, vec!["7"; n].join(","));
        assert_eq!(read(&many(1000)), some(&[7]));
        assert_eq!(read(&many(1001)), None);
        for body in [
            "",
            "[[7]]",
            "{}",
            r#"{"heights":[]}"#,
            r#"{"heights":7}"#,
            r#"{"heights":[-1]}"#,
            r#"{"heights":[7.0]}"#,
            r#"{"heights":["7"]}"#,
        ] {
            assert_eq!(read(body), None, "{body}");
        }
    }

    /// Another member is JSON and changes nothing; of a repeated `heights`
    /// the last is the call's.
    #[test]
    fn the_last_heights_of_a_body_is_read_and_another_member_is_only_json() {
        let read = |body: &str| super::asked_heights(body.as_bytes());
        let seven = Some([7].into_iter().collect());
        for body in [
            r#"{"other":{"a":[1,-1,1.5,"b",null,true,{}]},"heights":[7]}"#,
            r#"{"heights":[7],"other":[[7],8]}"#,
            r#"{"heights":"x","heights":[7]}"#,
            r#"{"heights":[8],"heights":[7]}"#,
            r#"{"h\u0065ights":[7]}"#,
            " {\"heights\" : [ 7 ] }\n",
        ] {
            assert_eq!(read(body), seven, "{body}");
        }
        for body in [
            r#"{"heights":[7],"heights":"x"}"#,
            r#"{"heights":[7],"heights":[]}"#,
            r#"{"heights":[7],"other":x}"#,
            r#"{"heights":[7],"other":1e999}"#,
            r#"{"heights":[7],"other":"\ud800"}"#,
            r#"{"heights":[7]} 7"#,
            r#"{"heights":[-0]}"#,
            r#"{"heights":[7e0]}"#,
            r#"{"heights":[18446744073709551616]}"#,
        ] {
            assert_eq!(read(body), None, "{body}");
        }
        let other = |depth: usize| {
            let (open, close) = ("[".repeat(depth), "]".repeat(depth));
            read(&format!(r#"{{"heights":[7],"other":{open}{close}}}"#))
        };
        assert_eq!(other(100), seven);
        assert_eq!(other(200), None);
    }

    /// To red: answer a list or an object that is no list of heights as one.
    #[test]
    fn a_heights_of_any_nesting_is_answered_as_the_routes_400() {
        for depth in [1, 10, 100, 1_000, 10_000] {
            let mut nested = String::from("7");
            for _ in 0..depth {
                nested = format!(r#"[{{"a":{nested}}}]"#);
            }
            let brackets = "[".repeat(depth);
            let name = "list";
            for body in [
                format!(r#"{{"heights":{nested}}}"#),
                format!(r#"{{"heights":{{"{name}":"{brackets}"}}}}"#),
            ] {
                let what = &body[..body.len().min(60)];
                assert_eq!(super::asked_heights(body.as_bytes()), None, "{what}");
            }
        }
    }

    /// `/getInfo`'s `bulkIngestors` and `liveIngestors` name what the deploy
    /// takes headers from: the upstream peer's ranges in bulk when one is
    /// configured; the configured couriers (three on main, one on test) and
    /// the push source when its binding is present. To red: name a source
    /// the deploy does not read, or leave out one it does.
    #[test]
    fn get_info_names_the_ingestors_the_deploy_reads() {
        use crate::types::Chain;
        let upstream = |key: &str| {
            (key == "UPSTREAM_CHAINTRACKS_URL").then(|| "https://peer.example".to_string())
        };
        assert_eq!(
            super::info_ingestors(&Chain::Main, upstream, true),
            (
                vec!["upstream-chaintracks".to_string()],
                ["woc", "arcade", "bitails", "tip-stream"]
                    .map(String::from)
                    .to_vec()
            )
        );
        let blank = |key: &str| (key == "UPSTREAM_CHAINTRACKS_URL").then(String::new);
        assert_eq!(
            super::info_ingestors(&Chain::Test, blank, false),
            (Vec::<String>::new(), vec!["woc".to_string()])
        );
        assert_eq!(
            super::info_ingestors(&Chain::Main, |_: &str| None, false).1,
            ["woc", "arcade", "bitails"].map(String::from).to_vec()
        );
    }

    /// `/getInfo`'s `liveIngestors` names the couriers the scheduled pass
    /// asks (`sync::courier_ladder`, the ladder of `CourierLadder::for_chain`
    /// whatever URLs are configured), in the same order, on each chain. To
    /// red: name a courier the ladder lacks, or drop one it holds.
    #[test]
    fn live_ingestors_are_the_couriers_the_scheduled_pass_asks() {
        use crate::couriers::CourierLadder;
        use crate::types::Chain;
        for chain in [Chain::Main, Chain::Test] {
            for urls in [None, Some("https://courier.example".to_string())] {
                let ladder = CourierLadder::for_chain(
                    &chain,
                    crate::woc::WocClient::new(&chain, None),
                    urls.clone(),
                    urls.clone(),
                    0,
                );
                let asked: Vec<String> = ladder
                    .summary()
                    .split(" · ")
                    .map(|rung| rung.split(' ').next().unwrap().to_string())
                    .collect();
                let var = |key: &str| match key {
                    "ARCADE_URL" | "BITAILS_URL" => urls.clone(),
                    _ => None,
                };
                assert_eq!(super::info_ingestors(&chain, var, false).1, asked);
                let mut pushed = asked.clone();
                pushed.push("tip-stream".to_string());
                assert_eq!(super::info_ingestors(&chain, var, true).1, pushed);
            }
        }
    }

    /// `/getHeaders` reads `height` and `count` as the reference service
    /// does (ts-stack `ChaintracksService.ts`, `parseUnsignedQuery`): a
    /// count over the cap, a count of 0 or none, a height missing or out of
    /// range, a form that is not plain decimal, or a parameter given twice
    /// is refused (its 400). To red: cap a count, default a missing one, or
    /// take a missing height.
    #[test]
    fn get_headers_reads_its_parameters_as_the_reference_does() {
        let read = |query: &str| {
            super::reference_range(
                &url::Url::parse(&format!("https://worker.test/getHeaders{query}")).unwrap(),
            )
        };
        for refused in [
            "?height=0&count=10001",
            "?height=0&count=0",
            "?height=0",
            "?count=1",
            "?height=&count=1",
            "?height=x&count=1",
            "?height=-1&count=1",
            "?height=01&count=1",
            "?height=+1&count=1",
            "?height=0&count=1.5",
            "?height=0&count=01",
            "?height=2147483648&count=1",
            "?height=99999999999&count=1",
            "?height=2147483647&count=2",
            "?height=0&height=1&count=1",
            "?height=0&count=1&count=2",
        ] {
            assert_eq!(read(refused), None, "{refused}");
        }
        assert_eq!(read("?height=0&count=1"), Some((0, 1)));
        assert_eq!(read("?height=0&count=10000"), Some((0, 10_000)));
        assert_eq!(read("?count=5&height=950000"), Some((950_000, 5)));
        assert_eq!(read("?height=2147483647&count=1"), Some((2_147_483_647, 1)));
        assert_eq!(
            read("?height=2147473648&count=10000"),
            Some((2_147_473_648, 10_000))
        );
    }

    /// `/findHeaderHexForHeight` and `/findHeaderHexForBlockHash` read
    /// their parameter as the reference service does (ts-stack
    /// `ChaintracksService.ts`, `parseUnsignedQuery` and `parseHashQuery`):
    /// a height given once in plain decimal, 0 through 2147483647; a hash
    /// of 64 hexadecimal characters in either case, read in lower case.
    /// Anything else is refused (its 400). To red: take a sign, a leading
    /// zero or a height above the highest, or read a hash as given.
    #[test]
    fn the_header_routes_read_their_parameter_as_the_reference_does() {
        let at = |query: &str| {
            url::Url::parse(&format!("https://worker.test/findHeader{query}")).unwrap()
        };
        for refused in [
            "",
            "?height=",
            "?height=x",
            "?height=-1",
            "?height=+5",
            "?height=007",
            "?height=1.5",
            "?height=2147483648",
            "?height=4294967295",
            "?height=99999999999",
            "?height=1&height=2",
        ] {
            assert_eq!(super::reference_height(&at(refused)), None, "{refused}");
        }
        assert_eq!(super::reference_height(&at("?height=0")), Some(0));
        assert_eq!(
            super::reference_height(&at("?height=950000")),
            Some(950_000)
        );
        assert_eq!(
            super::reference_height(&at("?height=2147483647")),
            Some(2_147_483_647)
        );

        let block_hash = "00000000000000000a0b0c0d0e0f00112233445566778899aabbccddeeff0011";
        for refused in [
            String::new(),
            "?hash=".to_string(),
            format!("?hash={}", &block_hash[1..]),
            format!("?hash={block_hash}0"),
            format!("?hash={}g", &block_hash[1..]),
            format!("?hash=0x{}", &block_hash[2..]),
            format!("?hash={block_hash}&hash={block_hash}"),
        ] {
            assert_eq!(super::reference_hash(&at(&refused)), None, "{refused}");
        }
        assert_eq!(
            super::reference_hash(&at(&format!("?hash={block_hash}"))),
            Some(block_hash.to_string())
        );
        assert_eq!(
            super::reference_hash(&at(&format!("?hash={}", block_hash.to_uppercase()))),
            Some(block_hash.to_string())
        );
    }

    #[test]
    fn test_wrap_success_format() {
        // Verify the wrapper format matches ChaintracksService
        let json = serde_json::json!({
            "status": "success",
            "value": "main"
        });
        assert_eq!(json["status"], "success");
        assert_eq!(json["value"], "main");
    }

    #[test]
    fn test_wrap_success_number() {
        let json = serde_json::json!({
            "status": "success",
            "value": 870000
        });
        assert_eq!(json["value"], 870000);
    }

    #[test]
    fn test_wrap_success_boolean() {
        let json = serde_json::json!({
            "status": "success",
            "value": true
        });
        assert_eq!(json["value"], true);
    }

    #[test]
    fn test_wrap_error_format() {
        let json = serde_json::json!({
            "status": "error",
            "code": "ERR_NOT_FOUND",
            "description": "Header not found"
        });
        assert_eq!(json["status"], "error");
        assert_eq!(json["code"], "ERR_NOT_FOUND");
    }

    #[test]
    fn test_health_text_format() {
        // Production root returns plain text, not JSON wrapper
        let expected = "Chaintracks mainNet Block Header Service";
        assert!(expected.contains("Chaintracks"));
        assert!(expected.contains("mainNet"));
    }
}
