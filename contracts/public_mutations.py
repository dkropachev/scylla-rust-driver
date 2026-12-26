"""Require independently observed failures of the public Rust regression tests."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
QUERY = "self.do_query_unpaged(&request_token, &statement.into(), values)"
IGNORED = """RunRequestResult::IgnoredWriteError => NonErrorQueryResponse {
                response: NonErrorResponse::Result(result::Result::Void),
                tracing_id: None,
                warnings: Box::default(),"""
CONTROLS = {
    "keyspace": (".store(Some(Arc::new(keyspace_name.clone())));", ".store(None);",
                 "public_query_observations", "expected local store before validation"),
    "ignored": (IGNORED, IGNORED.replace("Box::default()", 'Box::new(["unexpected warning".into()])'),
                "public_query_observations", "ignored errors must discard warnings"),
    "return": ("pub fn is_shutdown(&self) -> bool {\n        self.in_flight.is_closed()",
               "pub fn is_shutdown(&self) -> bool {\n        !self.in_flight.is_closed()",
               "public_query_observations", "assertion failed: session.is_shutdown()"),
    "effect": (QUERY, """let statement = statement.into();
        if statement.contents.starts_with("INSERT") {
            self.do_query_unpaged(&request_token, &statement, ()).await?;
        }
        self.do_query_unpaged(&request_token, &statement, values)""",
               "public_query_observations", "unexpected wire order, expected SELECT"),
    "error": ("return Err(NewSessionError::EmptyKnownNodesList);",
              'return Err(NewSessionError::IllegalConfig("no seeds".into()));',
              "empty_seed_list_is_an_immediate_local_error", "IllegalConfig"),
}


def run(workspace, output, key, test="", diagnostic=None):
    # The command must actually run the integration tests. Compilation errors,
    # timeouts and unrelated fixture failures are not negative witnesses.
    command = ["cargo", "+1.98.1", "test", "--locked", "-p", "scylla", "--test",
               "integration", "session::public_contracts::" + test]
    result = subprocess.run(command, cwd=workspace, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, timeout=900)
    log = output / (key + ".log")
    log.write_text(result.stdout)
    if diagnostic is None:
        accepted = result.returncode == 0 and "2 passed; 0 failed" in result.stdout
    else:
        accepted = (result.returncode == 101 and diagnostic in result.stdout
                    and f"session::public_contracts::{test} ... FAILED" in result.stdout
                    and "0 passed; 1 failed" in result.stdout)
    if not accepted:
        raise RuntimeError(f"unexpected {key} observation, see {log}")
    print(key, "passed" if not diagnostic else "rejected", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    output = parser.parse_args().output.resolve()
    output.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=output) as temp:
        workspace = Path(temp)
        # Copy the tracked source and the prepared lockfile exactly once.
        files = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode().split("\0")
        for filename in [*files[:-1], "Cargo.lock"]:
            (workspace / filename).parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(ROOT / filename, workspace / filename)
        os.environ["CARGO_TARGET_DIR"] = str(workspace / "target")
        source = workspace / "scylla/src/client/session.rs"
        baseline = source.read_text()
        run(workspace, output, "baseline")
        for key, (before, after, test, diagnostic) in CONTROLS.items():
            # Both query and execute synthesize Void for ignored writes.
            if baseline.count(before) != (2 if key == "ignored" else 1):
                raise ValueError(f"ambiguous {key} mutation site")
            source.write_text(baseline.replace(before, after))
            run(workspace, output, key, test, diagnostic)


if __name__ == "__main__":
    main()
