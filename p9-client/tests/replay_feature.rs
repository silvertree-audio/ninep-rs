#[path = "../examples/replay_lifecycle/driver.rs"]
mod driver;
#[test]
fn replay_adapter_calls_real_open_and_observes_literal_published_frame() {
    let mut driver = driver::Driver::new();
    let observed = driver.step("Submit", 1, 0);
    assert_eq!(
        observed.front,
        [12, 0, 0, 0, 112, 0, 0, 1, 0, 0, 0, 2],
        "replay Submit must publish the real ClientCore Topen frame"
    );
    assert_eq!(observed.regular_slots, 1);
    assert!(observed.raw.contains("\"status\":\"Ready\""));
}

#[test]
fn partial_request_and_flush_keep_literal_full_byte_charges() {
    let mut driver = driver::Driver::new();
    driver.step("Submit", 1, 0);
    let partial = driver.step("WriteRequest", 1, 1);
    assert!(partial.raw.contains("\"output_bytes\":12,"));
    let cancel = driver.step("Cancel", 1, 0);
    assert!(cancel.raw.contains("\"output_bytes\":21,"));
    let request_done = driver.step("WriteRequest", 1, 1);
    assert!(request_done.raw.contains("\"output_bytes\":9,"));
    let partial_flush = driver.step("WriteFlush", 1, 1);
    assert!(partial_flush.raw.contains("\"output_bytes\":9,"));
    let flush_done = driver.step("WriteFlush", 1, 1);
    assert!(flush_done.raw.contains("\"output_bytes\":0,"));
}
