//! The request budgets: which budget a request draws on, the key it is
//! counted by, what a caller past one is answered, and a budget whose binding
//! is absent or does not answer.

use std::cell::RefCell;

use crate::budget::{caller_key, draws, unbound, within, Class, Count, Draw};
use crate::budget::{ALL, BULK, CALLER, PAST, READ_THROUGH, SHARED};

const V4: &str = "192.0.2.7";

fn class(get: bool, target: &str) -> Option<Class> {
    let url = url::Url::parse(&format!("https://headers.test{target}")).unwrap();
    Class::of(get, url.path(), &url)
}

fn key_of(address: Option<&str>) -> Option<String> {
    address.and_then(|address| caller_key(address, None))
}

fn draw(budget: &'static str, key: &str) -> Draw {
    Draw {
        budget,
        key: key.to_string(),
    }
}

/// Runs the decision against a binding that answers `count` for each budget:
/// whether the request is served, the budgets asked, and the lines logged.
async fn decide(
    class: Class,
    address: Option<&str>,
    count: impl Fn(&str) -> Count,
) -> (bool, Vec<Draw>, Vec<String>) {
    let asked = RefCell::new(Vec::new());
    let mut lines = Vec::new();
    let served = within(
        draws(class, address),
        class,
        |budget, key| {
            asked.borrow_mut().push(Draw { budget, key });
            std::future::ready(count(budget))
        },
        |line| lines.push(line),
    )
    .await;
    (served, asked.into_inner(), lines)
}

#[test]
fn ranges_streams_and_bulk_files_are_classed_by_route_and_count() {
    let hash = "ab".repeat(32);
    for (target, expected) in [
        ("/", Class::Read),
        ("/health", Class::Read),
        ("/getInfo", Class::Read),
        ("/currentHeight", Class::Read),
        ("/events", Class::Read),
        ("/events?since=5", Class::Read),
        ("/findHeaderHexForHeight?height=5", Class::Read),
        ("/isValidRootForHeight?height=5&root=ab", Class::Read),
        ("/v2/tip", Class::Read),
        ("/chaintracks/v2/header/height/5", Class::Read),
        (format!("/v2/header/hash/{hash}").as_str(), Class::Read),
        ("/no-such-route", Class::Read),
        // a range of at most 100 headers, and one its route refuses
        ("/getHeaders?height=0&count=100", Class::Read),
        ("/getHeaders?height=0&count=10001", Class::Read),
        ("/getHeaders?height=0", Class::Read),
        ("/v2/headers?height=0&count=100", Class::Read),
        ("/v2/headers?height=x&count=101", Class::Read),
        // a range of more
        ("/getHeaders?height=0&count=101", Class::Range),
        ("/getHeaders?height=0&count=10000", Class::Range),
        ("/v2/headers?height=0&count=101", Class::Range),
        ("/v2/headers.bin?height=0&count=20000", Class::Range),
        ("/chaintracks/v2/headers?height=0&count=101", Class::Range),
        (
            "/chaintracks/v2/headers.bin?height=0&count=101",
            Class::Range,
        ),
        ("/events/stream", Class::Stream),
        ("/events/stream?since=5", Class::Stream),
        ("/v2/tip/stream", Class::Stream),
        ("/v2/reorg/stream", Class::Stream),
        ("/chaintracks/v2/tip/stream", Class::Stream),
        ("/chaintracks/v2/reorg/stream", Class::Stream),
        ("/headers/mainNet_0.headers", Class::File),
        ("/headers/mainNetBlockHeaders.json", Class::File),
    ] {
        assert_eq!(class(true, target), Some(expected), "{target}");
    }
    // Another method on such a path reads nothing.
    assert_eq!(class(false, "/events/stream"), Some(Class::Read));
}

#[test]
fn the_operators_routes_draw_on_no_callers_budget() {
    for target in ["/admin/linkcheck", "/admin/backfill?from=1&to=2"] {
        assert_eq!(class(true, target), None, "{target}");
    }
    assert_eq!(class(false, "/admin/ingest?start=1"), None);
}

#[test]
fn a_caller_is_counted_by_its_ipv4_address_or_its_ipv6_64() {
    for (address, key) in [
        (V4, V4),
        (" 192.0.2.7 ", V4),
        ("2001:db8:1:2:3:4:5:6", "2001:db8:1:2::/64"),
        ("2001:DB8:1:2::9", "2001:db8:1:2::/64"),
        ("2001:db8:1:3::9", "2001:db8:1:3::/64"),
        ("2001:db8::1", "2001:db8::/64"),
        // an IPv4 address written as IPv6 is the IPv4 caller
        ("::ffff:192.0.2.7", V4),
    ] {
        assert_eq!(caller_key(address, None).as_deref(), Some(key), "{address}");
    }
    for address in ["", "unknown", "192.0.2.7, 192.0.2.8", "192.0.2.7:443"] {
        assert_eq!(caller_key(address, None), None, "{address:?}");
    }
}

/// The zone's name counts beside the one address the platform gives a
/// Worker's request to another zone, and beside no other.
#[test]
fn a_caller_from_another_zones_worker_is_counted_by_its_zone() {
    let workers = "2a06:98c0:3600::103";
    let long = "a".repeat(253);
    let long_key = format!("zone:{long}");
    for (zone, key) in [
        ("one.example", "zone:one.example"),
        ("One.EXAMPLE", "zone:one.example"),
        ("xn--bcher-kva.example", "zone:xn--bcher-kva.example"),
        (long.as_str(), long_key.as_str()),
    ] {
        assert_eq!(caller_key(workers, Some(zone)).as_deref(), Some(key));
    }
    let by_address = Some("2a06:98c0:3600::/64");
    assert_eq!(caller_key(workers, None).as_deref(), by_address);
    let longer = "a".repeat(254);
    for zone in ["", "no host", "a,b.example", "b\u{fc}cher.example", &longer] {
        assert_eq!(
            caller_key(workers, Some(zone)).as_deref(),
            by_address,
            "{zone:?}"
        );
    }
    let zone = Some("one.example");
    for address in [V4, "2001:db8:1:2::9", "2a06:98c0:3600::104", "unknown", ""] {
        assert_eq!(
            caller_key(address, zone),
            caller_key(address, None),
            "{address:?}"
        );
    }
}

/// A zone's name has a key of its own whatever it spells: no address's key
/// and not the shared one, on every budget a caller's key is counted on.
#[test]
fn a_zones_key_has_a_form_no_other_key_has() {
    let of_zone = |zone| caller_key("2a06:98c0:3600::103", Some(zone));
    let like_an_address = of_zone(V4);
    let like_the_shared_key = of_zone(ALL);
    let mut same = Vec::new();
    for class in [Class::Read, Class::Range, Class::ReadThrough] {
        let zone = draws(class, like_an_address.as_deref());
        for other in draws(class, key_of(Some(V4)).as_deref()) {
            if zone.contains(&other) {
                same.push(("a zone named like an address", other));
            }
        }
        let zone = draws(class, like_the_shared_key.as_deref());
        for other in draws(class, None) {
            if zone.contains(&other) {
                same.push(("a zone named like the shared key", other));
            }
        }
    }
    assert!(same.is_empty(), "one key for two callers: {same:?}");
    assert_ne!(like_an_address, like_the_shared_key);
}

#[test]
fn a_request_draws_on_its_callers_budgets() {
    assert_eq!(draws(Class::Read, Some(V4)), [draw(CALLER, V4)]);
    for class in [Class::Range, Class::Stream, Class::File] {
        assert_eq!(
            draws(class, Some(V4)),
            [draw(CALLER, V4), draw(BULK, V4)],
            "{class:?}"
        );
    }
}

#[test]
fn a_call_with_no_address_draws_on_the_one_shared_budget() {
    for class in [Class::Read, Class::Range, Class::Stream, Class::File] {
        for address in [None, Some("unknown")] {
            assert_eq!(
                draws(class, key_of(address).as_deref()),
                [draw(SHARED, ALL)],
                "{class:?} {address:?}"
            );
        }
    }
}

#[test]
fn the_read_through_draws_on_its_callers_own_allowance() {
    for (address, key) in [
        (Some(V4), V4),
        (Some("2001:db8:1:2::9"), "2001:db8:1:2::/64"),
        // the calls that carry no address share one
        (None, ALL),
        (Some("unknown"), ALL),
    ] {
        assert_eq!(
            draws(Class::ReadThrough, key_of(address).as_deref()),
            [draw(READ_THROUGH, key)],
            "{address:?}"
        );
    }
}

#[tokio::test]
async fn a_request_inside_its_budgets_is_served_and_logs_nothing() {
    let (served, asked, lines) = decide(Class::Stream, Some(V4), |_| Count::Within).await;
    assert!(served);
    assert_eq!(asked, [draw(CALLER, V4), draw(BULK, V4)]);
    assert!(lines.is_empty(), "{lines:?}");
}

#[tokio::test]
async fn a_refusal_logs_one_line_with_the_budget_and_the_class_alone() {
    let (served, asked, lines) = decide(Class::Range, Some(V4), |_| Count::Past).await;
    assert!(!served);
    assert_eq!(asked, [draw(CALLER, V4)], "the first refusal ends it");
    assert_eq!(lines, ["budget CALLER_BUDGET: past its limit, class range"]);

    let past_bulk = |budget: &str| match budget {
        BULK => Count::Past,
        _ => Count::Within,
    };
    let (served, _, lines) = decide(Class::File, Some(V4), past_bulk).await;
    assert!(!served);
    assert_eq!(lines, ["budget BULK_BUDGET: past its limit, class file"]);
}

#[tokio::test]
async fn an_absent_or_failing_binding_serves_the_request_and_is_named_once() {
    for (count, said) in [
        (Count::Unbound, "no such binding"),
        (Count::Failed, "the binding did not answer"),
    ] {
        let (served, asked, lines) = decide(Class::Read, Some(V4), |_| count).await;
        assert!(served, "{count:?}");
        assert_eq!(asked, [draw(CALLER, V4)]);
        assert_eq!(
            lines,
            [format!("budget CALLER_BUDGET: {said}; request served")]
        );
    }
    // One absent budget leaves the other standing.
    let (served, _, lines) = decide(Class::Range, Some(V4), |budget| match budget {
        CALLER => Count::Unbound,
        _ => Count::Past,
    })
    .await;
    assert!(!served);
    assert_eq!(
        lines,
        [
            "budget CALLER_BUDGET: no such binding; request served",
            "budget BULK_BUDGET: past its limit, class range",
        ]
    );
}

#[tokio::test]
async fn an_absent_binding_is_named_once_and_the_request_served_each_time() {
    // On a thread of its own, as an isolate is.
    let counts = std::thread::spawn(|| [CALLER, CALLER, BULK, CALLER, BULK].map(unbound));
    assert_eq!(
        counts.join().unwrap(),
        [
            Count::Unbound,
            Count::StillUnbound,
            Count::Unbound,
            Count::StillUnbound,
            Count::StillUnbound,
        ]
    );
    let (served, _, lines) = decide(Class::Range, Some(V4), |_| Count::StillUnbound).await;
    assert!(served);
    assert!(lines.is_empty(), "{lines:?}");
}

#[test]
fn the_answer_past_a_budget_is_the_references_body() {
    // ts-stack ChaintracksService.ts, fixedWindowRateLimit
    assert_eq!(
        PAST,
        r#"{"status":"error","code":"ERR_RATE_LIMIT","description":"The request rate limit has been exceeded."}"#
    );
}

/// The example configuration carries each budget's binding with its figure,
/// at the top level and for beta (rate limiting bindings are not inherited).
#[test]
fn the_example_configuration_sets_every_budget() {
    let toml = include_str!("../wrangler.toml");
    for (budget, id, limit) in [
        (CALLER, "caller", 3_000),
        (BULK, "bulk", 20),
        (READ_THROUGH, "read-through", 300),
        (SHARED, "shared", 6_000),
    ] {
        for (table, beta) in [("ratelimits", ""), ("env.beta.ratelimits", "beta-")] {
            let entry = format!(
                "[[{table}]]\nname = \"{budget}\"\nnamespace_id = \"<your-{beta}{id}-budget-namespace-id>\"\n[{table}.simple]\nlimit = {limit}\nperiod = 60\n"
            );
            assert!(toml.contains(&entry), "wrangler.toml lacks:\n{entry}");
        }
    }
}

#[test]
fn the_example_configuration_names_no_peer() {
    let toml = include_str!("../wrangler.toml");
    let peers: Vec<&str> = toml
        .lines()
        .filter(|l| l.starts_with("UPSTREAM_CHAINTRACKS_URL"))
        .collect();
    assert_eq!(peers, ["UPSTREAM_CHAINTRACKS_URL = \"\""; 2]);
}
