//! Exercise the built table printer with the error types from this build.
use std::process::Command;

#[test]
fn lists_each_error_once_by_descending_size_with_stable_ties() {
    let output = Command::new(env!("CARGO_BIN_EXE_analyze-errors-size"))
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let mut rows = stdout.lines().filter(|line| line.starts_with('|'));
    let header = rows.next().unwrap();
    assert!(header.contains("type") && header.contains("size (bytes)"));
    let actual: Vec<_> = rows
        .map(|line| {
            let (name, size) = line.trim_matches('|').split_once('|').unwrap();
            (name.trim(), size.trim().parse::<usize>().unwrap())
        })
        .collect();

    let types: &[(&str, usize)] = include!(concat!(env!("OUT_DIR"), "/error_types.rs"));
    let mut expected = types.to_vec();
    expected.sort_by_key(|&(_, size)| std::cmp::Reverse(size));
    assert!(!expected.is_empty());
    assert_eq!(actual, expected);
}
