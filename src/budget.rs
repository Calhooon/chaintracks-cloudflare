//! The request budgets: how many requests a minute one caller may make, and
//! how many of each kind, counted on the platform's rate limiting bindings
//! before the work each one bounds.
//!
//! Each figure is the deploy's own (`wrangler.toml`, `[[ratelimits]]`;
//! docs/BUDGET.md). The counts are kept per Cloudflare location and are
//! approximate. A budget whose binding is absent, or does not answer within
//! [`ANSWER_MS`], counts nothing: the request is served and a line names the
//! binding (an absent one once an isolate).

use std::cell::RefCell;
use std::future::Future;
use std::net::{IpAddr, Ipv6Addr};

use futures_util::future::{select, Either};
use worker::Env;

use crate::timeout::Timeout;

/// One budget per caller, for every route open to anyone.
pub const CALLER: &str = "CALLER_BUDGET";
/// A second budget per caller, for ranges, streams and bulk files.
pub const BULK: &str = "BULK_BUDGET";
/// A budget per caller for the read-through above the tip; the calls
/// that carry no address draw on one key of it, [`ALL`].
pub const READ_THROUGH: &str = "READ_THROUGH_BUDGET";
/// One budget for all the calls that carry no caller address.
pub const SHARED: &str = "SHARED_BUDGET";

/// The one key of the calls that carry no caller address.
pub const ALL: &str = "all";

/// A range of more headers than this draws on [`BULK`].
const SMALL_RANGE: u32 = 100;

/// The body of the answer past a budget, the reference's own (ts-stack
/// `ChaintracksService.ts`, `fixedWindowRateLimit`).
pub const PAST: &str = r#"{"status":"error","code":"ERR_RATE_LIMIT","description":"The request rate limit has been exceeded."}"#;

/// The seconds after which every budget has room again: the bindings' period.
pub const RETRY_AFTER_S: &str = "60";

/// How long a count may take. A binding answers from a count its location
/// holds, so this is ample; and a request awaits two counts at most, half a
/// second of the 2 s a caller may give the whole of it.
const ANSWER_MS: u64 = 250;

/// What a request asks for, as far as its budgets go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Any other route open to anyone.
    Read,
    /// More than [`SMALL_RANGE`] headers in one answer.
    Range,
    /// The opening of an event stream.
    Stream,
    /// A bulk file.
    File,
    /// A height just above the tip, asked of the couriers.
    ReadThrough,
}

/// What a budget's binding answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Count {
    Within,
    Past,
    /// The deploy configures no such binding, met for the first time in this
    /// isolate.
    Unbound,
    /// The same, met again: its line is in the log already.
    StillUnbound,
    /// The call to the binding failed, or had no answer within [`ANSWER_MS`].
    Failed,
}

/// One count: the budget's binding and the key counted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draw {
    pub budget: &'static str,
    pub key: String,
}

impl Class {
    /// The class of a request by its method, path and parameters; `None` for
    /// the operator's routes, which draw on no caller's budget. A range its
    /// route refuses is a [`Class::Read`].
    pub fn of(get: bool, path: &str, url: &url::Url) -> Option<Class> {
        if path.starts_with("/admin/") {
            return None;
        }
        if !get {
            return Some(Class::Read);
        }
        let range = |asked: Option<(u32, u32)>| match asked {
            Some((_, count)) if count > SMALL_RANGE => Class::Range,
            _ => Class::Read,
        };
        Some(match crate::routes::v2_path(path) {
            Some("/tip/stream" | "/reorg/stream") => Class::Stream,
            Some("/headers" | "/headers.bin") => range(crate::routes::v2_range(url).ok()),
            Some(_) => Class::Read,
            None => match path {
                "/events/stream" => Class::Stream,
                "/getHeaders" => range(crate::routes::reference_range(url)),
                p if p.starts_with("/headers/") => Class::File,
                _ => Class::Read,
            },
        })
    }

    fn name(self) -> &'static str {
        match self {
            Class::Read => "read",
            Class::Range => "range",
            Class::Stream => "stream",
            Class::File => "file",
            Class::ReadThrough => "read-through",
        }
    }
}

/// The address the platform reports for every Worker's request to another
/// zone (Cloudflare's "HTTP headers" page, `CF-Connecting-IP` in Worker
/// subrequests).
const WORKERS: Ipv6Addr = Ipv6Addr::new(0x2a06, 0x98c0, 0x3600, 0, 0, 0, 0, 0x103);

/// The key a caller is counted by: an IPv4 address itself, an IPv6 address by
/// its /64 (one subscriber's network), and a caller at [`WORKERS`] by the zone
/// `CF-Worker` names where the request carries it, as `zone:` and the name. An
/// address's key begins with a hexadecimal digit or a colon, and [`ALL`] with
/// an `a`, so neither can begin as a zone's does. The zone is read beside that
/// address alone. `None` where the text is no address.
pub fn caller_key(address: &str, zone: Option<&str>) -> Option<String> {
    let ip: IpAddr = address.trim().parse().ok()?;
    if ip == IpAddr::V6(WORKERS) {
        if let Some(name) = zone.and_then(host_name) {
            return Some(format!("zone:{name}"));
        }
    }
    Some(match ip.to_canonical() {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            let [a, b, c, d, ..] = v6.segments();
            format!("{}/64", Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0))
        }
    })
}

/// A host name in lower case: 1 to 253 letters, digits, hyphens and dots.
fn host_name(text: &str) -> Option<String> {
    let named = (1..=253).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.');
    named.then(|| text.to_ascii_lowercase())
}

/// The budgets a request draws on, in the order they are asked, by its
/// caller's key ([`caller_key`]). A call with none (a service binding's)
/// draws on [`SHARED`] alone, and its read-through on the one key such calls
/// have there.
pub fn draws(class: Class, caller: Option<&str>) -> Vec<Draw> {
    let draw = |budget, key: &str| Draw {
        budget,
        key: key.to_string(),
    };
    match (class, caller) {
        (Class::ReadThrough, key) => vec![draw(READ_THROUGH, key.unwrap_or(ALL))],
        (_, None) => vec![draw(SHARED, ALL)],
        (Class::Read, Some(key)) => vec![draw(CALLER, key)],
        (Class::Range | Class::Stream | Class::File, Some(key)) => {
            vec![draw(CALLER, key), draw(BULK, key)]
        }
    }
}

/// Whether every draw is within its budget; the first past one ends it. A
/// line names the budget and the class, never the caller.
pub async fn within<F, C>(
    draws: Vec<Draw>,
    class: Class,
    count: F,
    mut warn: impl FnMut(String),
) -> bool
where
    F: Fn(&'static str, String) -> C,
    C: Future<Output = Count>,
{
    for Draw { budget, key } in draws {
        match count(budget, key).await {
            Count::Within | Count::StillUnbound => {}
            Count::Past => {
                let class = class.name();
                warn(format!("budget {budget}: past its limit, class {class}"));
                return false;
            }
            Count::Unbound => warn(format!("budget {budget}: no such binding; request served")),
            Count::Failed => warn(format!(
                "budget {budget}: the binding did not answer; request served"
            )),
        }
    }
    true
}

/// [`within`] on the deploy's bindings and the Worker's log.
pub async fn admits(env: &Env, class: Class, caller: Option<&str>) -> bool {
    within(
        draws(class, caller),
        class,
        |budget, key| count(env, budget, key),
        |line| {
            log_warn!("{line}");
        },
    )
    .await
}

async fn count(env: &Env, budget: &'static str, key: String) -> Count {
    let Ok(binding) = env.rate_limiter(budget) else {
        return unbound(budget);
    };
    let answer = std::pin::pin!(binding.limit(key));
    let end = std::pin::pin!(Timeout::after_ms(ANSWER_MS));
    // The error's own text is not logged: it can repeat the key.
    match select(answer, end).await {
        Either::Left((Ok(outcome), _)) if outcome.success => Count::Within,
        Either::Left((Ok(_), _)) => Count::Past,
        Either::Left((Err(_), _)) | Either::Right(_) => Count::Failed,
    }
}

/// An absent binding's count: [`Count::Unbound`] the first time an isolate
/// meets it, [`Count::StillUnbound`] after.
pub fn unbound(budget: &'static str) -> Count {
    thread_local! {
        static MET: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
    }
    MET.with_borrow_mut(|met| {
        if met.contains(&budget) {
            return Count::StillUnbound;
        }
        met.push(budget);
        Count::Unbound
    })
}
