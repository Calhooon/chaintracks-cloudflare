//! CF5, the edge half's bands, tags, keys and purge shape (the route's own
//! cache reads and writes run in the compiled-Worker check,
//! `tests/worker_events.mjs`).

use std::collections::HashMap;

use crate::edge::{self, Edge, Hex64, Key};

#[test]
fn the_depth_var_is_off_unset_and_never_nearer_than_the_reorg_bound() {
    assert_eq!(Edge::parse(None), Edge::Off);
    assert_eq!(Edge::parse(Some("")), Edge::Off);
    assert_eq!(Edge::parse(Some("deep")), Edge::Off);
    assert_eq!(Edge::parse(Some("400")), Edge::Depth(400));
    assert_eq!(Edge::parse(Some(" 1000 ")), Edge::Depth(1000));
    assert_eq!(
        Edge::parse(Some("10")),
        Edge::Depth(400),
        "never inside a journaled reorg"
    );
    assert_eq!(Edge::Off.line(), 400);
}

/// Witness step 8: with the tip at 104, height 102 is within the line
/// (`no-cache` in both modes); a height more than 400 below is settled.
#[test]
fn the_bands_answer_no_cache_within_the_line_and_a_day_below_it() {
    let tip = Some(1_000);
    assert!(!edge::settled(tip, 1_000, 400));
    assert!(!edge::settled(tip, 600, 400), "exactly 400 below is within");
    assert!(edge::settled(tip, 599, 400));
    assert!(!edge::settled(tip, 1_001, 400), "above the tip");
    assert!(
        !edge::settled(None, 0, 400),
        "no served tip, nothing settled"
    );
    let v060 = Some("public, max-age=3600");
    assert_eq!(edge::control(Edge::Off, false, v060), Some("no-cache"));
    assert_eq!(edge::control(Edge::Off, true, v060), v060);
    assert_eq!(
        edge::control(Edge::Off, true, None),
        None,
        "v1 had no lifetime"
    );
    assert_eq!(
        edge::control(Edge::Depth(400), false, v060),
        Some("no-cache")
    );
    assert_eq!(
        edge::control(Edge::Depth(400), true, v060),
        Some("public, max-age=86400")
    );
}

#[test]
fn a_height_carries_its_tag_and_its_thousand_and_a_range_its_thousands() {
    assert_eq!(edge::height_tags(956_433), "h-956433,hb-956");
    assert_eq!(edge::height_tags(2), "h-2,hb-0");
    assert_eq!(edge::range_tags(1_999, 2_000), "hb-1,hb-2");
    assert_eq!(edge::range_tags(5, 900), "hb-0");
}

/// The purge's request shape: `{"tags":[...]}`, at most 100 tags a request,
/// each height's tag and each thousand's once.
#[test]
fn the_purge_names_each_tag_once_and_at_most_100_a_request() {
    let tags = edge::purge_tags(&[956_433, 956_432, 956_433, 957_001]);
    assert_eq!(
        tags,
        vec!["h-956432", "h-956433", "h-957001", "hb-956", "hb-957"]
    );
    let bodies = edge::purge_bodies(&tags);
    assert_eq!(bodies.len(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&bodies[0]).unwrap(),
        serde_json::json!({"tags": ["h-956432", "h-956433", "h-957001", "hb-956", "hb-957"]})
    );
    let span: Vec<u32> = (0..1_000).collect();
    let many = edge::purge_tags(&span);
    assert_eq!(many.len(), 1_001);
    let bodies = edge::purge_bodies(&many);
    assert_eq!(bodies.len(), 11);
    assert!(bodies.iter().all(|b| {
        serde_json::from_str::<serde_json::Value>(b).unwrap()["tags"]
            .as_array()
            .unwrap()
            .len()
            <= 100
    }));
    assert_eq!(
        edge::purge_url("zone"),
        "https://api.cloudflare.com/client/v4/zones/zone/purge_cache"
    );
}

fn hex64(text: &str) -> Hex64 {
    Hex64::parse(text).expect("64 hexadecimal characters")
}

#[test]
fn every_answer_has_one_canonical_key_and_a_replacement_deletes_its_own() {
    let o = "https://worker.test";
    let (lower, upper) = ("ab".repeat(32), "AB".repeat(32));
    let address = |key: Key| key.url(o).as_str().to_string();
    assert_eq!(
        address(Key::HeightV1(2)),
        "https://worker.test/__edge/2/v1/height/2"
    );
    assert_eq!(
        address(Key::HeightV2 {
            height: 2,
            bin: true
        }),
        "https://worker.test/__edge/2/v2/height/2.bin"
    );
    assert_eq!(
        address(Key::Root {
            height: 2,
            root: hex64(&upper)
        }),
        format!("https://worker.test/__edge/2/root/2/{lower}")
    );
    assert_eq!(
        address(Key::RangeV2 {
            start: 1,
            count: 3,
            bin: false
        }),
        "https://worker.test/__edge/2/v2/range/1/3"
    );
    // A hash that is not 64 hexadecimal characters has no key.
    let keys = edge::local_keys(o, &[2], &[upper, "ab".into()]);
    let keys: Vec<&str> = keys.iter().map(|k| k.as_str()).collect();
    assert_eq!(
        keys,
        vec![
            "https://worker.test/__edge/2/v1/height/2".to_string(),
            "https://worker.test/__edge/2/v2/height/2".to_string(),
            "https://worker.test/__edge/2/v2/height/2.bin".to_string(),
            format!("https://worker.test/__edge/2/v1/hash/{lower}"),
            format!("https://worker.test/__edge/2/v2/hash/{lower}"),
            format!("https://worker.test/__edge/2/v2/hash/{lower}.bin"),
        ]
    );
}

#[test]
fn a_root_or_a_hash_in_an_address_is_exactly_64_hexadecimal_characters() {
    let lower = "0123456789abcdef".repeat(4);
    assert_eq!(Hex64::parse(&lower.to_uppercase()), Some(hex64(&lower)));
    for refused in [
        String::new(),
        lower[1..].to_string(),
        format!("{lower}0"),
        "\u{e9}".repeat(32),
        "\u{ff11}".repeat(64),
    ] {
        assert_eq!(Hex64::parse(&refused), None, "{refused:?}");
    }
    // One other character, at every place of the 64.
    for other in [
        '/', '.', '%', '?', '#', ' ', '\\', '\n', '\0', '+', '-', 'g', 'G',
    ] {
        for at in 0..64 {
            let mut text = lower.clone();
            text.replace_range(at..=at, &other.to_string());
            assert_eq!(text.len(), 64);
            assert_eq!(Hex64::parse(&text), None, "{text:?}");
        }
    }
}

/// Every kind of key over the numbers' edges and 2,000 generated inputs.
#[test]
fn a_kept_answers_address_is_canonical_and_its_own_questions_alone() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        // xorshift64: the same inputs on every run
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut inputs = Vec::new();
    for a in [0, 1, 2, 10, 11, 12, 101, 110, 111, u32::MAX] {
        for b in [0, 1, 2, 10, 11, 12, 101, 110, 111, u32::MAX] {
            inputs.push((
                a,
                b,
                format!("{:064x}", u64::from(a) * 1_000 + u64::from(b)),
            ));
        }
    }
    for _ in 0..2_000 {
        let text = format!(
            "{:016x}{:016x}{:016X}{:016X}",
            next(),
            next(),
            next(),
            next()
        );
        inputs.push((next() as u32, next() as u32, text));
    }
    let mut asked: HashMap<String, Key> = HashMap::new();
    for (a, b, text) in inputs {
        let mut keys = vec![
            Key::HeightV1(a),
            Key::HashV1(hex64(&text)),
            Key::Root {
                height: a,
                root: hex64(&text),
            },
            Key::RangeV1 { start: a, count: b },
        ];
        for bin in [false, true] {
            keys.push(Key::HeightV2 { height: a, bin });
            keys.push(Key::HashV2 {
                hash: hex64(&text),
                bin,
            });
            keys.push(Key::RangeV2 {
                start: a,
                count: b,
                bin,
            });
        }
        for key in keys {
            let address = key.url("https://worker.test").as_str().to_string();
            let parsed = url::Url::parse(&address).expect("an address is a URL");
            assert_eq!(parsed.as_str(), address, "its own canonical form");
            if let Some(other) = asked.insert(address.clone(), key.clone()) {
                assert_eq!(other, key, "two questions at {address}");
            }
        }
    }
}

/// Every kind of key: its own address, as it is written, and nothing else.
#[test]
fn a_kept_answer_names_its_own_question() {
    let o = "https://worker.test";
    let hash = hex64(&"ab".repeat(32));
    let mut keys = vec![
        Key::HeightV1(7),
        Key::HeightV1(8),
        Key::HashV1(hash.clone()),
        Key::Root {
            height: 7,
            root: hash.clone(),
        },
        Key::RangeV1 { start: 7, count: 3 },
    ];
    for bin in [false, true] {
        keys.push(Key::HeightV2 { height: 7, bin });
        keys.push(Key::HashV2 {
            hash: hash.clone(),
            bin,
        });
        keys.push(Key::RangeV2 {
            start: 7,
            count: 3,
            bin,
        });
    }
    for key in &keys {
        let address = key.url(o);
        let own = address.as_str();
        for other in &keys {
            let named = other.url(o);
            assert_eq!(edge::names(Some(named.as_str()), &address), other == key);
        }
        assert!(!edge::names(None, &address), "no header");
        for named in [
            String::new(),
            format!("{own}, {own}"),
            format!("{own} "),
            own.to_uppercase(),
            own[..own.len() - 1].to_string(),
            key.url("https://other.test").as_str().to_string(),
        ] {
            assert!(!edge::names(Some(&named), &address), "{named:?}");
        }
    }
}
