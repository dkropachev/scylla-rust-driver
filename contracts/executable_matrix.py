"""Prove selected public entries and account for each driver build and executable gap."""

import argparse
import json
from pathlib import Path
import resource
import statistics
import subprocess
import time

from cpp_contracts.rust_frontend import linked_tag, runtime_link
from cpp_contracts.rust_frontend.extract import _git_state
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import executable_matrix as matrix, loaded_tag
from cpp_contracts.verification.check import file_hash

from async_paths import require
from build_matrix import LOCK, MANIFEST, ROOT, TOOLS, domain
from exit_evidence import CLEANUP_OBSERVERS
from handoff import head
from handoff_sources import SERIAL, serial_law
from operation_ledger import reconcile
from public_api import check_bindings, specification

HERE = ROOT / "contracts"
METRICS = "scylla::client::session::Session::get_metrics"
SHUTDOWN = "    session.shutdown().await;"
METRICS_CHECK = """    let get: fn(&scylla::client::session::Session) -> _ = scylla::client::session::Session::get_metrics;
    let metrics = std::hint::black_box(get)(&session);
    assert!(metrics.get_requests_unpaged_num() >= 3);
    println!("metrics");
"""


def save(path, data):
    path.write_text(json.dumps(data, sort_keys=True) + "\n")


def client(profile, record):
    driver, = [i for i in profile["invocations"].values() if i["crate_name"] == "scylla"]
    features = set(driver["features"])
    source = (HERE / "session.rs").read_text()
    require(source.count("fn main() {") == source.count(SHUTDOWN) == 1, "changed Session fixture")
    source += (HERE / "matrix_probe.rs").read_text()
    source += f'const TAG_BYTES: usize = {record["function"]["size"]};\n'
    calls, observations, extern, required = ["check_serial();"], [], [], [SERIAL]
    if {"openssl-010", "rustls-023", "chrono-04"} <= features:
        source += (HERE / "matrix_features.rs").read_text()
        calls.append("check_features();")
        extern.extend(["openssl", "rustls", "chrono"])
        observations.append("openssl rustls date")
    observations += ["cancelled after dispatch", "success VOID"]
    if "metrics" in features:
        source = source.replace(SHUTDOWN, METRICS_CHECK + SHUTDOWN)
        required.append(METRICS)
        observations.append("metrics")
    observations.append("error SERVER_ERROR")
    return source.replace("fn main() {", "fn main() {\n    " + "\n    ".join(calls)), extern, observations, required


def overhead(image, expected):
    # Compare the same loopback workload with and without the loader trace.
    times = {"plain": [], "trace": []}
    for mode in ("plain", "trace", "trace", "plain"):
        start = time.perf_counter()
        run = subprocess.run(["./session"], cwd=image, env=runtime_link.RUN_ENV if mode == "trace" else {},
                             check=True, capture_output=True, timeout=45)
        times[mode].append(time.perf_counter() - start)
        require(run.stdout == expected, "inconsistent runtime observations")
    return dict(seconds=times, trace_delta_seconds=statistics.mean(times["trace"]) - statistics.mean(times["plain"]))


def link(folder, profile, target):
    folder.mkdir()
    record = linked_tag.provider(profile, SERIAL, target)
    client_source, extern, expected, required = client(profile, record)
    source = folder / "client.rs"
    source.write_text(client_source)
    image = folder / "image"
    runtime = runtime_link.capture(image, source, target, {"tag": record}, profile=profile["id"], extern=extern)
    save(folder / "link.json", runtime)
    observations = (image / "observations.txt").read_bytes()
    require((image / "session.rs").read_text() == client_source and observations.decode().splitlines()[1:] == expected,
            "different client or incomplete loopback exercise")
    return record, runtime, required, overhead(image, observations)


def entry_claim(profile, specs, key, law, proof):
    definition = profile["definitions"][key]
    require(definition["name"] == SERIAL and not definition["boundaries"]["calls"],
            "unexpected call in the loaded serial predicate")
    return dict(law, source_contract="checked", property="serial classification",
                definition=canonical_digest(definition), operation=specs["roots"][key],
                calls=[], callees={}, digest=proof["fingerprint"],
                receipt="proof/report.json", theorem=proof["theorem"])


def check(folder, profile, specs, build, capture, tools):
    record, runtime, required, cost = capture
    key, _, _, unit, _ = linked_tag.predicate(profile, SERIAL)
    law = serial_law(specs["roots"][key], unit["source_receipt"], unit["contract"])
    src = unit["source"]
    body = (ROOT / src["begin"]["file"]).read_bytes()[src["begin"]["offset"]:src["end"]["offset"]]
    proof = loaded_tag.verify_entry(folder, profile, SERIAL, source=body.decode(), record=record, runtime=runtime,
                                    build=build, lock=LOCK, tools=tools)
    entry = matrix.index(profile, folder, runtime, build, proof, required=required)
    save(folder / "entries.json", entry)
    source = {key: [entry_claim(profile, specs, key, law, proof)]}
    ledger = reconcile(profile, specs, source, folder, False)
    require(ledger["roots"] == len(entry["roots"]) and ledger["instances"] == len(entry["instances"]),
            "source and executable inventories differ")
    return dict(build=build, profile=profile["id"], request=build["request"], ledger=ledger, roots=ledger["roots"],
                image=entry["image"], open_sources=sum(ledger["blockers"].values()),
                instances=ledger["instances"], linked_instances=entry["linked_instances"],
                outcomes=entry["outcomes"], premises=entry["premises"], runtime_obligations=entry["runtime_obligations"],
                dynamic=runtime["runtime"]["libraries"], executable=entry["executable"], proof=proof["fingerprint"],
                checked=dict(definition=key, symbol=proof["symbol"], instance=proof["instance"],
                             variants=proof["variants"], text=record["text"], contract=law["covers"]),
                runtime_cost=cost, entries=file_hash(folder / "entries.json"), link=file_hash(folder / "link.json"))


def replay(base, space, request, prime, revision, tools):
    base.mkdir(parents=True)
    started = time.perf_counter()
    captures = {}

    def consume(profile, target):
        p = profile["id"]
        print(base.name, p, "linking same-build archives", flush=True)
        captures[p] = link(base / p, profile, target)

    inventory = matrix.capture(MANIFEST, space, request, prime=prime, predicate=SERIAL, link=consume,
                               cleanup_observers=CLEANUP_OBSERVERS)
    require(inventory["source_revision"] == revision, "different driver checkout")
    specs = specification(inventory)
    check_bindings(specs, inventory)
    save(base / "coverage.json", inventory)
    save(base / "specification.json", specs)
    cells = []
    for profile, laws in zip(inventory["profiles"], specs["profiles"], strict=True):
        p = profile["id"]
        build = dict(profile=p, request=request, revision=revision, verifier=(HERE / "verifier.rev").read_text().strip(),
                     inventory=canonical_digest(profile), workspace=inventory["fingerprint"], specs=canonical_digest(laws),
                     target=space["target"], cache=base.name)
        row = check(base / p, profile, laws, build, captures[p], tools)
        print(base.name, p, row["roots"], "public roots", row["outcomes"], flush=True)
        cells.append(row)
    result = dict(cells=cells, seconds=time.perf_counter() - started,
                  peak_process_kib=max(resource.getrusage(who).ru_maxrss
                                       for who in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN)))
    save(base / "result.json", result)
    return result


def compare(empty, primed):
    require(empty["build"]["cache"] == "empty" and primed["build"]["cache"] == "primed",
            "missing independent incremental replay")
    for key in ("profile", "request", "revision", "verifier", "inventory", "workspace", "specs", "target"):
        require(empty["build"][key] == primed["build"][key], "different replay " + key)
    for key in ("checked", "outcomes", "roots", "instances", "linked_instances", "premises", "dynamic",
                "runtime_obligations", "executable"):
        require(empty[key] == primed[key], "different replay " + key)
    return dict(profile=empty["profile"], entry="conditional", same_image=empty["image"] == primed["image"])


def pinned():
    require(_git_state(LOCK.parents[1]) == ((HERE / "verifier.rev").read_text().strip(), False),
            "missing, dirty or different verifier checkout")
    return head()


def run(output, extra=(), *, tools=TOOLS):
    revision = pinned()
    space = domain()
    requests = [dict(defaults=True, features=axes) for axes in ([], space["axes"])] + list(extra)
    require(len(set(map(canonical_digest, requests))) == len(requests), "duplicate matrix request")
    output.mkdir(parents=True)
    summary = dict(revision=revision, space=space, requests=requests, builds={}, agreement=[])
    selected, files = [], {}
    for request in requests:
        label = canonical_digest(request)
        print("Cargo selection", request, flush=True)
        def phase(cache):
            base = output / label / cache
            try:
                result = replay(base, space, request, cache == "primed", revision, tools)
                for path in base.rglob("*"):
                    require(not path.is_symlink(), "symlink in executable evidence")
                    if path.is_file() and "proof-cache" not in path.parts:
                        files[str(path.relative_to(output))] = file_hash(path)
                return result
            except Exception as error:
                save(output / "failure.json", dict(request=request, cache=cache, complete=False,
                                                  error=type(error).__name__, reason=str(error)))
                raise

        cold, warm = phase("empty"), phase("primed")
        for first, second in zip(cold["cells"], warm["cells"], strict=True):
            summary["agreement"].append(dict(compare(first, second), request=label))
        summary["builds"][label] = dict(empty=cold, primed=warm)
        selected.extend(cold["cells"])
    require(pinned() == revision and domain() == space, "workspace changed during executable replay")
    summary.update(matrix.totals(space, requests, selected))
    for relative, digest in files.items():
        path = output / relative
        require(not path.is_symlink() and file_hash(path) == digest, "changed matrix evidence " + relative)
    summary["files"] = files
    save(output / "matrix.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--requests", type=Path, help="Additional stable Cargo requests in JSON.")
    parser.add_argument("--require-whole", action="store_true")
    args = parser.parse_args()
    report = run(args.output.resolve(), json.loads(args.requests.read_text()) if args.requests else [])
    print(report["outcomes"], report["missing_cells"], "unexamined cells. Whole executable", report["whole_executable"])
    if args.require_whole and not report["complete"]:
        raise SystemExit(1)
