"""Inject a panic inside Registry::push without a production hook or allocator fault."""

import argparse
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
MODULE = "scylla/src/utils/background_tasks.rs"
PUSH = "self.handles.push(handle);"
FAULT = 'if !self.handles.is_empty() { panic!("fault inside Registry::push"); }'


def copy_workspace(root):
    # Let Cargo resolve the test crate and its transitive dependencies.
    # The layout of compiled libraries under the target directory varies.
    tracked = subprocess.check_output(["git", "ls-files", "-z"], cwd=HERE.parent, text=True)
    for name in [*tracked.rstrip("\0").split("\0"), "Cargo.lock"]:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE.parent / name, root / name, follow_symlinks=False)


def mutate(code, before, after):
    if code.count(before) != 1:
        raise ValueError("ambiguous registration mutation " + before)
    return code.replace(before, after)


def check(root, target, code, name, detached):
    test = "utils::background_tasks::registration_unwind"
    source = root / MODULE
    source.write_text(mutate(code, PUSH, FAULT + "\n" + PUSH) + (HERE / "registration_test.rs").read_text())
    result = subprocess.run(
        ["cargo", "+stable", "test", "--locked", "--target-dir", target, "-p", "scylla", "--lib",
         "--features", "metrics", test, "--", "--exact"],
        cwd=root, timeout=900, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    expected = "FAILED" if detached else "ok"
    if (result.returncode != (101 if detached else 0) or f"test {test} ... {expected}" not in result.stdout
            or (detached and "registration detached the task" not in result.stdout)):
        raise RuntimeError(f"unexpected {name} result\n{result.stdout}")
    print(name, "detached" if detached else "aborted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    target = parser.parse_args().target.resolve()
    target.mkdir(parents=True, exist_ok=True)
    code = (HERE.parent / MODULE).read_text()
    late = mutate(code, "AbortOnDropHandle::new(self.tracker.spawn(fut))", "self.tracker.spawn(fut)")
    late = mutate(late, "_handle: Some(handle)", "_handle: Some(AbortOnDropHandle::new(handle))")
    with TemporaryDirectory(dir=target) as tmp:
        copy_workspace(Path(tmp))
        check(Path(tmp), target, code, "guard before registration", False)
        check(Path(tmp), target, late, "guard after registration", True)


if __name__ == "__main__":
    main()
