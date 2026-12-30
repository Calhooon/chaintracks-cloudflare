//! A trial of the gate: a slow test that fails.

#[test]
fn slow_and_failing() {
    std::thread::sleep(std::time::Duration::from_secs(5));
    panic!("this test fails");
}
