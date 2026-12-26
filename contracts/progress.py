"""Check the driver protocol models. Source refinement remains a separate obligation."""

import argparse
from pathlib import Path

from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model

ROOT = Path(__file__).resolve().parents[1]
CLAIMS = (
    ProgressClaim("capacity", "A queued permit waiter obtains capacity or observes closure.", {
        "queue": "The receiver frees enough capacity for this waiter in queue order or the channel closes.",
        "delivery": "The reservation or closure notification reaches the task.",
        "fairness": "The notified, uncancelled reserve future is eventually polled.",
        "poll": "The poll consumes its reserved capacity or reports closure.",
    }, {"queue": "full_channel"}),
    ProgressClaim("response", "A submitted live request becomes ready with a response or a connection error.", {
        "resolution": "Each outstanding request follows a live or broken connection path.",
        "network": "A live connection eventually delivers the matching response.",
        "detection": "A broken connection eventually triggers fail_all.",
        "acquire": "The response handler eventually acquires the target slot lock.",
        "scan": "Shutdown eventually reaches and locks this slot, including racing registrations.",
        "complete": "Under the lock, complete publishes the unique waiting request's response.",
        "fail_all": "Under the lock, shutdown publishes failure for the waiting request.",
    }, {"network": "silent_network", "detection": "undetected_failure"}),
    ProgressClaim("shutdown", "A live registration racing shutdown fails if no response wins.", {
        "fences": "Both publications reach sequentially consistent fences with a common order.",
        "visibleClose": "If shutdown fences first, registration eventually observes closure.",
        "visibleSlot": "If registration fences first, shutdown eventually observes the segment.",
        "locks": "The scan and registration acquire the same slot lock in one of the two orders.",
        "handoff": "A registration after the scan sees closure following lock handoff.",
        "reject": "A registration observing closure stores the failure immediately.",
        "drain": "A scanner seeing a registered waiter publishes failure under the lock.",
    }, {"fences": "missed_publication"}),
    ProgressClaim("repoll", "A resolved pending request with a registered waker is polled again.", {
        "completion": "The request eventually resolves while still awaited.",
        "wake": "Resolution invokes the waker for this registration.",
        "delivery": "The wake reaches the runtime ready queue.",
        "fairness": "A scheduled task that remains live is polled again.",
    }, {"delivery": "lost_wakeup", "fairness": "starved"}),
    ProgressClaim("cancellation", "An orphan is released after a late response or ends at connection teardown.", {
        "resolution": "A matching late response arrives or shutdown begins.",
        "acquire": "The late response handler eventually obtains the slot and orphan tracker locks.",
        "release": "The locked orphan is removed from the tracker and the id is released.",
        "teardown": "Shutdown eventually drops the connection and its slot storage.",
    }, {"acquire": "blocked_orphan", "teardown": "retained_connection"}),
    ProgressClaim("speculation", "A finite retry budget and finite outstanding attempts eventually drain or return.", {
        "enabled": "Work is already smaller, or a productive timer or attempt is enabled.",
        "advance": "An enabled retry timer eventually expires.",
        "complete": "An enabled outstanding attempt eventually settles.",
        "fairness": "A ready productive branch is eventually selected and polled.",
        "step": "The selected branch launches one budgeted attempt, finishes an attempt or reduces remaining work.",
    }, {"advance": "frozen_timer", "complete": "pending_attempt"}),
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", type=Path, required=True)
    args = parser.parse_args()
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    src = ROOT / "scylla/src"
    report = verify_progress_model(
        ROOT / "contracts/Progress.antt", CLAIMS, args.verifier / "environment/toolchain.lock.json",
        args.output, tools, context=[__file__, ROOT / "contracts/awaits.py", src / "network/connection.rs",
                                     src / "network/connection/stream_slots.rs",
                                     src / "policies/speculative_execution.rs"],
    )
    for row in report["claims"]:
        print(row["theorem"], "model", row["model_status"], "Rust correspondence", row["source_correspondence"])
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
