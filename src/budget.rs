//! The request budgets: how many requests a minute one caller may make, and
//! how many of each kind, counted on the platform's rate limiting bindings
//! before the request reaches the store, the push source or a courier.
//!
//! Each figure is the deploy's own (`wrangler.toml`, `[[ratelimits]]`;
//! docs/BUDGET.md). The counts are kept per Cloudflare location and are
//! approximate. A budget whose binding is absent, or does not answer, counts
//! nothing: the request is served and one line names the binding.

use std::future::Future;
use std::net::{IpAddr, Ipv6Addr};

use worker::Env;

/// One budget per caller address, for every route open to anyone.
pub const CALLER: &str = "CALLER_BUDGET";
/// A second budget per caller address, for ranges, streams and bulk files.
pub const BULK: &str = "BULK_BUDGET";
/// One budget for all callers together, for the read-through above the tip.
pub const READ_THROUGH: &str = "READ_THROUGH_BUDGET";
/// One budget for all the calls that carry no caller address.
pub const SHARED: &str = "SHARED_BUDGET";

/// The one key of a budget its callers share.
pub const ALL: &str = "all";

/// A range of more headers than this draws on [`BULK`].
const SMALL_RANGE: u32 = 100;

/// The body of the answer past a budget, the reference's own (ts-stack
/// `ChaintracksService.ts`, `fixedWindowRateLimit`).
pub const PAST: &str = r#"{"status":"error","code":"ERR_RATE_LIMIT","description":"The request rate limit has been exceeded."}"#;

/// The seconds after which every budget has room again: the bindings' period.
pub const RETRY_AFTER_S: &str = "60";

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
    /// The deploy configures no such binding.
    Unbound,
    /// The call to the binding failed.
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

/// The key a caller is counted by: an IPv4 address itself, an IPv6 address by
/// its /64 (one subscriber's network). `None` where the text is no address.
pub fn caller_key(address: &str) -> Option<String> {
    let ip: IpAddr = address.trim().parse().ok()?;
    Some(match ip.to_canonical() {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            let [a, b, c, d, ..] = v6.segments();
            format!("{}/64", Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0))
        }
    })
}

/// The budgets a request draws on, in the order they are asked. A call with
/// no caller address (a service binding's) draws on [`SHARED`] alone.
pub fn draws(class: Class, address: Option<&str>) -> Vec<Draw> {
    let draw = |budget, key: &str| Draw {
        budget,
        key: key.to_string(),
    };
    if class == Class::ReadThrough {
        return vec![draw(READ_THROUGH, ALL)];
    }
    let Some(key) = address.and_then(caller_key) else {
        return vec![draw(SHARED, ALL)];
    };
    match class {
        Class::Range | Class::Stream | Class::File => vec![draw(CALLER, &key), draw(BULK, &key)],
        Class::Read | Class::ReadThrough => vec![draw(CALLER, &key)],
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
            Count::Within => {}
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
pub async fn admits(env: &Env, class: Class, address: Option<&str>) -> bool {
    within(
        draws(class, address),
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
        return Count::Unbound;
    };
    // The error's own text is not logged: it can repeat the key.
    match binding.limit(key).await {
        Ok(outcome) if outcome.success => Count::Within,
        Ok(_) => Count::Past,
        Err(_) => Count::Failed,
    }
}
