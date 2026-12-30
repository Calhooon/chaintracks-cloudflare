#[test]
fn trial_passes_at_the_second_try() {
    assert_eq!(std::env::var("NEXTEST_ATTEMPT").as_deref(), Ok("2"));
}
