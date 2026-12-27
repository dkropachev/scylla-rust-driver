"""Run the actual proxy scenarios against broken copies of the Rust pager."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
TEST = "client::session::paging_tests::"
ORDER = TEST + "opaque_tokens_and_empty_pages_preserve_server_order"
STORE = "self.paging_state = state;\n                        self.stable_coordinator = Some(coordinator);"
INSTALL = "s.current_page = RawRowLendingIterator::new(received_page.rows);"
CONTROLS = {
    "stale": (STORE, STORE.replace("self.paging_state = state;", "drop(state);"),
              ORDER, ("left: Some([0, 255])", "right: Some([98])")),
    "skipped": (INSTALL, INSTALL + "\n        let _ = s.current_page.next();",
                ORDER, ("left: (-9,)", "right: (11,)")),
    "swallowed": ("let _ = sender.send(Err(err)).await;", "drop(err);",
                  TEST + "prefetched_failure_follows_buffered_rows_once",
                  ("assertion failed: matches!", "DbError::Invalid")),
    "detached": ("_worker: worker,", "_worker: { std::mem::forget(worker); "
                  "TaskHandle::untracked(tokio::spawn(async {})) },",
                 TEST + "dropping_unread_stream_aborts_pending_prefetch",
                 ("dropped pager retained its in-flight guard", "Elapsed(())")),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output.resolve()
    out.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        root = Path(tmp)
        files = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode().split("\0")
        for name in [*files[:-1], "Cargo.lock"]:
            (root / name).parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(ROOT / name, root / name)
        source = root / "scylla/src/client/pager.rs"
        baseline = source.read_text()
        for name, (before, after, test, markers) in CONTROLS.items():
            if baseline.count(before) != 1:
                raise ValueError(f"ambiguous {name} mutation")
            source.write_text(baseline.replace(before, after))
            run = subprocess.run(
                ["cargo", "+stable", "test", "--locked", "-p", "scylla", "--lib", test, "--", "--exact"],
                env={**os.environ, "CARGO_PROFILE_DEV_DEBUG": "0"}, cwd=root,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=900, text=True)
            log = out / f"{name}.log"
            log.write_text(run.stdout)
            if (run.returncode != 101 or f"test {test} ... FAILED" not in run.stdout
                    or "0 passed; 1 failed" not in run.stdout or not all(m in run.stdout for m in markers)):
                raise RuntimeError(f"missing {name} counterexample, see {log}")
            print(name, "rejected", flush=True)


if __name__ == "__main__":
    main()
