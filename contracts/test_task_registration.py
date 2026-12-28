"""Inject a panic inside Registry::push without a production hook or allocator fault."""

import argparse
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
MODULE = "scylla/src/utils/background_tasks.rs"
PUSH = "self.handles.push(handle);"
FAULT = 'if !self.handles.is_empty() { panic!("fault inside Registry::push"); }'


def dependencies(target):
    result = subprocess.check_output(
        ["cargo", "+stable", "test", "--locked", "--target-dir", target, "-p", "scylla", "--lib",
         "--features", "metrics", "--no-run", "--message-format=json"], cwd=HERE.parent, text=True)
    artifacts = [json.loads(line) for line in result.splitlines()]
    flags = ["-L", f"dependency={target}/debug/deps"]
    for name in ("tokio", "tokio_util", "futures"):
        library, = [path for a in artifacts if a.get("target", {}).get("name") == name
                    for path in a["filenames"] if path.endswith(".rlib")]
        flags.extend(["--extern", f"{name}={library}"])
    return flags


def mutate(code, before, after):
    if code.count(before) != 1:
        raise ValueError("ambiguous registration mutation " + before)
    return code.replace(before, after)


def check(root, flags, code, name, detached):
    source = root / "background_tasks.rs"
    binary = root / "tasks"
    source.write_text(mutate(code, PUSH, FAULT + "\n" + PUSH) + (HERE / "registration_test.rs").read_text())
    subprocess.run(["rustc", "+stable", "--edition=2024", "--test", source, "-o", binary, *flags], check=True)
    result = subprocess.run([binary, "registration_unwind", "--exact"], timeout=30,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    expected = "FAILED" if detached else "ok"
    if (result.returncode != (101 if detached else 0) or f"test registration_unwind ... {expected}" not in result.stdout
            or (detached and "registration detached the task" not in result.stdout)):
        raise RuntimeError(f"unexpected {name} result\n{result.stdout}")
    print(name, "detached" if detached else "aborted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    target = parser.parse_args().target.resolve()
    flags = dependencies(target)
    code = (HERE.parent / MODULE).read_text()
    late = mutate(code, "AbortOnDropHandle::new(self.tracker.spawn(fut))", "self.tracker.spawn(fut)")
    late = mutate(late, "_handle: Some(handle)", "_handle: Some(AbortOnDropHandle::new(handle))")
    with TemporaryDirectory(dir=target) as tmp:
        check(Path(tmp), flags, code, "guard before registration", False)
        check(Path(tmp), flags, late, "guard after registration", True)


if __name__ == "__main__":
    main()
