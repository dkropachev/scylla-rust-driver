"""Check retained matrix evidence and require specific failures on the real build receipts."""

from copy import deepcopy
import json
from pathlib import Path
import sys
from unittest.mock import patch

from executable_matrix import METRICS, SERIAL, client, compare, domain, entry_claim, file_hash, matrix, pinned, require, runtime_link
from cpp_contracts.rust_frontend.coverage import validate_coverage
from cpp_contracts.shared.schema import canonical_digest


def read(path):
    return json.loads(path.read_text())


def reject(reason, check, *args, **kwargs):
    try:
        check(*args, **kwargs)
    except ValueError as error:
        require(reason in str(error), "wrong rejection " + str(error))
        print("Rejected", reason)
        return
    raise AssertionError("accepted " + reason)


def check(output):
    report = read(output / "matrix.json")
    space = domain()
    requests = report["requests"]
    require(report["revision"] == pinned() and space == report["space"]
            and requests[:2] == [dict(defaults=True, features=f) for f in ([], space["axes"])],
            "unexpected workspace or selection")
    require(all(file_hash(output / name) == digest for name, digest in report["files"].items()),
            "changed retained evidence")
    cells = []
    for request in requests:
        label = canonical_digest(request)
        pair = report["builds"][label]
        cold = pair["empty"]["cells"]
        cells.extend(cold)
        for first, second in zip(cold, pair["primed"]["cells"], strict=True):
            compare(first, second)
        root = output / label / "empty"
        inventory = read(root / "coverage.json")
        validate_coverage(inventory)
        for profile, cell in zip(inventory["profiles"], cold, strict=True):
            folder = root / profile["id"]
            spec = read(folder / "proof/spec.json")
            proof = read(folder / "proof/report.json")
            runtime = read(folder / "link.json")
            required = client(profile, spec["record"])[-1]
            observed = runtime_link.observe(folder / "image", {"tag": spec["record"]})
            require(runtime == observed and spec["build"]["workspace"] == inventory["fingerprint"],
                    "different executable inputs")
            index = matrix.index(profile, folder, runtime, cell["build"], proof, required=required)
            require(canonical_digest(index) == canonical_digest(read(folder / "entries.json"))
                    and index["outcomes"]["conditional"] == 1 and index["executable"] == "unproved",
                    "different executable entries")
            if request == requests[1] and profile["id"] == "dev":
                key = cell["checked"]["definition"]
                definition = deepcopy(profile["definitions"][key])
                definition["boundaries"]["calls"].append({"name": "unverified"})
                reject("unexpected call", entry_claim, {"definitions": {key: definition}}, {}, key, {}, proof)
                controls(profile, folder, runtime, proof, cold)
    totals = matrix.totals(space, requests, cells)
    require(all(report[k] == v for k, v in totals.items()) and not totals["complete"]
            and totals["missing_cells"] == 2 * (space["requests"] - len(requests)), "whole verdict escaped")
    reject("missing or duplicate", matrix.totals, space, requests, cells[:-1])
    reject("unchecked matrix verdict", matrix.totals, space, requests, [dict(cells[0], executable="proved"), *cells[1:]])
    print(totals["outcomes"], "whole executable", totals["whole_executable"])


def controls(profile, folder, runtime, proof, cells):
    dev, release = cells
    reject("different profile", matrix.bind_entry, folder / "proof", release["build"], runtime, proof)
    bad = deepcopy(runtime)
    files = bad["inputs"]["files"]
    library, = [k for k in files if "/libtokio-" in k and k.endswith(".rlib")]
    files[library] = "0" * 64
    reject("different linked executable or dependency", matrix.bind_entry, folder / "proof", dev["build"], bad, proof)
    bad = deepcopy(proof)
    del bad["kernels"]["proved"]
    reject("missing loaded predicate theorem", matrix.bind_entry, folder / "proof", dev["build"], runtime, bad)
    table = runtime_link._table((folder / "image/session").read_bytes())
    name, = [item["symbol"] for item in profile["instances"].values() if item["name"] == METRICS]
    del table[1][name]
    with patch.object(runtime_link, "_table", return_value=table):
        reject("missing required symbol for " + METRICS, matrix.index, profile, folder, runtime, dev["build"], proof,
               required=[SERIAL, METRICS])


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())
