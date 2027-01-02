//! Exercise setup failure without connecting to a cluster.
use std::process::Command;

#[test]
fn invalid_endpoint_is_not_a_clean_keyspace_scan() {
    let output = Command::new(env!("CARGO_BIN_EXE_find-stale-test-keyspaces"))
        .env("SCYLLA_URI", "127.0.0.1:invalid-port")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        "Connecting to 127.0.0.1:invalid-port ..."
    );
    assert!(String::from_utf8(output.stderr).unwrap().contains("Error:"));
}
