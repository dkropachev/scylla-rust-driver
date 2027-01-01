//! Run the real generator against a disposable book.
use std::{fs, process::Command};

#[test]
fn check_reports_stale_content_without_overwriting_it() {
    let root = std::env::temp_dir().join(format!(
        "generate-book-tests-{}-{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(root.join("docs/source")).unwrap();
    fs::create_dir_all(root.join("scylla/src")).unwrap();
    fs::write(root.join("docs/source/SUMMARY.md"), "- [Intro](intro.md)\n").unwrap();
    fs::write(
        root.join("docs/source/intro.md"),
        "```rust\nlet x = 1;\n```\n",
    )
    .unwrap();
    let output = root.join("scylla/src/book_tests.rs");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_generate-book-tests"))
            .args(args)
            .current_dir(&root)
            .output()
            .unwrap()
    };

    assert!(run(&[]).status.success());
    let generated = fs::read_to_string(&output).unwrap();
    assert!(generated.contains(r#"include_str!("../../docs/source/intro.md")"#));
    assert!(run(&["--check"]).status.success());
    fs::write(&output, "stale").unwrap();
    let stale = run(&["--check"]);
    assert!(!stale.status.success());
    assert!(
        String::from_utf8(stale.stderr)
            .unwrap()
            .contains("out of date")
    );
    assert_eq!(fs::read_to_string(&output).unwrap(), "stale");
    for args in [
        &["--chek"][..],
        &["--check", "unexpected"],
        &["--check", "--check"],
    ] {
        let invalid = run(args);
        assert_eq!(fs::read_to_string(&output).unwrap(), "stale", "{args:?}");
        assert_eq!(invalid.status.code(), Some(2), "{args:?}");
        assert!(String::from_utf8(invalid.stderr).unwrap().contains("Usage"));
    }
    fs::remove_dir_all(root).unwrap();
}
