"""Source-level progress contracts shared by the proof builders and the CI gate.

Keep these declarations independent of compiler output and verifier imports.
The gate runs on the host, outside the proof image.
"""


def library(statement):
    return dict(owner="library", statement=statement)


def environment(statement):
    return dict(owner="environment", statement=statement)


LIVE = environment("One live, uncancelled call from its first poll. Workers running finite sections get CPU time. "
                   "No panic, abort, poisoned mutex or allocation trap interrupts the execution.")
RUST = library("Pin and Box preserve identity. Try and Result propagate the selected payload or residual. "
               "Option combinators call only the selected closure. Library calls, tracing, conversions and "
               "destructors terminate normally except for explicit waits.")
CHANNEL = library("Tokio try_reserve returns a permit, Full or Closed. A queued reserve keeps its FIFO place, "
                  "registers the current task and stays ready after a grant or closure. Permit::send transfers "
                  "the supplied request once. Dropping an unused permit returns capacity.")
QUEUE = environment("Enough receiver service reaches this waiter in FIFO order or the receiver closes.")
MEMORY = library("Atomic u64 RMWs read the immediate predecessor in modification order. Release/Acquire pairs "
                 "publish the reset. Mutex handoff, OnceLock publication and the common SC fence order obey "
                 "the Rust memory rules. Iterators visit the selected finite slices in order and checked_ilog2 "
                 "and trailing_ones return the specified bit indices.")
NETWORK = environment("For a live connection a matching decoded frame for this submitted generation eventually "
                      "reaches read_response_frame's Ready branch.")
DETECTION = environment("For a broken connection the router eventually observes a subtask error from "
                        "try_collect or the runtime drops its RouterGuard.")
LOCK = environment("Each attempted mutex lock, including earlier slots in the finite shutdown scan, eventually succeeds.")


# The pinned verifier supplies the waker contract. Check its entire output
# before specializing lock service to include the shutdown scan.
WAKER = {
    "acquisition": environment("A live contender eventually acquires the selected mutex."),
    "context": library("Context identifies the polling task. Clone and clone_from preserve the source task. "
                       "Library calls and drops terminate normally without reentry."),
    "delivery": environment("An invoked wake eventually reaches the live target task or it is already runnable."),
    "executor": environment("Polls and cancellation are exclusive. The executor may spuriously poll, change tasks "
                            "or coalesce notifications, preserving a pending runnable bit."),
    "mutex": library("The same unpoisoned mutex grants exclusive access and publishes on handoff."),
    "scheduler": environment("The executor eventually polls a continuously runnable live future. "
                             "Workers executing finite synchronous sections get CPU time."),
}
CAPACITY = dict(live=LIVE, rust=RUST, channel=CHANNEL, queue=QUEUE,
                delivery=environment("Tokio delivers the reservation or closure wake to this waiter."),
                scheduler=environment("The executor polls a runnable live reservation."))
REPOLL = dict(live=LIVE, memory=MEMORY, acquisition=LOCK)
RESPONSE = dict(REPOLL, rust=RUST, channel=CHANNEL, network=NETWORK, detection=DETECTION,
                transport=environment("The frame and guard belong to this connection. No stale generation "
                                      "reuses an outstanding ID. A live or broken connection can race shutdown."),
                bytes=library("On a valid request header, Rust i16::to_be_bytes returns the high then "
                              "low byte. Slice copying writes precisely the indexed range."),
                futures=library("try_collect exposes the first subtask error."))


BASE = {
    "runtime": "Normal execution without panic, poisoning, abort or allocation failure. Poll and drop "
               "of one future are exclusive. Wakes cannot forge access to the slot or the handle.",
    "protocol": "At most one matching response per request on this connection. No frame for a retired "
                "generation is delivered on a reused ID. No unsolicited or misaddressed frames.",
}
LIBRARY = {
    "storage": "Rust structural destruction drops a live Option payload once. Dropping the final Arc "
               "destroys its value after all borrows end. Pin, Box and Try preserve payload identity.",
    "memory": "A u64 RMW sees its immediate predecessor. Release sequences, mutex handoff, OnceLock and "
              "SC fences publish writes as in the Rust memory rules. Guards are exclusive.",
    "collections": "HashMap and BTreeSet start empty and update exactly the keyed entry. Iteration, "
                   "collection and slice indexing preserve order. Integer primitives have Rust semantics.",
    "channel": "A Tokio reservation transfers one permit or reports closure. Dropping a pending reserve "
               "abandons the waiter. Sending consumes that permit. Waker clone, wake and drop obey Rust semantics.",
}
PROGRESS = {
    "delivery": (("orphan",), "For an open orphan, a matching frame eventually reaches the reader, "
                 "the router observes failure or the runtime drops the guard."),
    "locks": (("late",), "A late response worker eventually gets CPU time and both slot and tracker locks."),
    "drop-locks": (("dropping", "dropping-unpolled", "drop-ready", "closing"),
                   "Destruction and scan workers eventually run. Each attempted lock succeeds, "
                   "including earlier slots in the finite scan. Library calls finish."),
    "teardown": (("closed",), "After closure with no late response, all owners eventually relinquish their "
                 "Arc references and live borrows."),
    "schedule": (("clear",), "The owner of a finite unlocked suffix eventually runs. Library calls finish."),
}


def cancellation_premises():
    premises = {name: dict(owner="library", statement=statement) for name, statement in LIBRARY.items()}
    premises.update({name: dict(owner="environment", statement=statement) for name, statement in BASE.items()})
    premises.update({name: dict(owner="environment", statement=text) for name, (_, text) in PROGRESS.items()})
    return premises


SPECULATION_LIBRARY = {
    "tasks": "FuturesUnordered starts empty. Push adds one. SelectNextSome Ready removes one "
             "and returns its value. Pending preserves membership. Empty and termination tests "
             "are sound. Drop cancels all remaining members.",
    "timer": "A new fused Sleep is armed. A Ready poll spends it until Pin::set installs "
             "a fresh fuse. is_terminated skips spent timers. Pending preserves the fuse.",
    "poll": "Pin and Instrument forward polling and context. PollFn calls its closure. Poll::map "
            "preserves Pending and maps Ready. Shuffle permutes the array. Iteration visits "
            "each element once. Box and Option preserve payloads.",
}
SPECULATION_ENVIRONMENT = {
    "calls": "Policy returns a finite usize and a valid interval. Generator, instrumentation, "
             "allocation, library calls, individual polls and destructors return normally.",
    "clock": "A continuously armed Sleep reaches its deadline and stays ready.",
    "attempt": "A continuously active set eventually has an attempt ready for delivery.",
    "wake": "Pending registers or replaces the current waker without losing racing readiness. "
            "A live timer or stream with a deliverable result invokes its waker.",
    "delivery": "A wake makes the live selecting task runnable, possibly by coalescing notifications.",
    "executor": "The live runnable future is eventually polled with its current context.",
}


def speculation_premises():
    return {k: dict(owner=owner, statement=v) for owner, group in (
        ("library", SPECULATION_LIBRARY), ("environment", SPECULATION_ENVIRONMENT)) for k, v in group.items()}


COMMON = {
    "live": "The caller reaches the runner and remains live. No abort, panic, poisoning or external cancellation.",
    "cooperative": "The finite segment, child-poll cost and service premises in POLL_WORK.md hold. "
                   "The executor retains checkpoint wakes across replacement and Pending races. "
                   "All synchronous callbacks and destructors finish, including history, tracing, metrics, "
                   "and acquisition of slot and orphan tracker locks during cancellation.",
    "scheduler": "A live runnable caller eventually runs with its current context.",
}
TIMEOUT_LIBRARY = {
    "rust": "Option::or prefers Some. Result, ArcSwap snapshots, Pin, Box, tracing and poll_fn preserve "
            "their arguments or results. Structural drop consumes owned fields once.",
    "semaphore": "Tokio acquisition is fair and cancellation-safe. Dropping a local permit returns it. "
                 "Submission transfers it to the stream until matching response or connection failure.",
    "children": "Dropping FuturesUnordered cancels all remaining children. Dropping a pending reserve "
                "cancels the waiter. No detached future retains the dropped caller's child.",
}
TIMED = {
    "clock": "Time is enabled. The selected deadline is representable and eventually reached.",
    "timer": "The time driver services expirations, wakes the current waiter even on registration races "
             "and eventually lets the elapsed Sleep be observed despite cooperative budget limits.",
}
UNTIMED = {
    "plan": "The load-balancing iterator is finite and retry policy grants only finitely many same-target "
            "retries per target. Policy and connection-choice callbacks terminate.",
    "keyspace": "Earlier semaphore waiters are polled or dropped. Granted access is submitted or released, "
                "and each conflicting operation receives a matching frame or the connection closes.",
    "capacity": "For each live reserve, writer capacity becomes available in queue order or the channel closes.",
    "network": "Each outstanding generation gets its matching frame or detected connection failure or teardown. "
               "No stale or unsolicited frames. Frame decoding, router scheduling and lock acquisition progress.",
    "wake": "Registered wake delivery and replacement work, including racing readiness and speculative selection.",
    "clock": "If a speculative timer is needed, its valid interval elapses and its Sleep is serviced.",
    "speculation": "The speculative policy returns a finite usize and a valid interval. Tokio and futures "
                   "provide the timer, polling, wake delivery and collection contracts of the selection proof.",
    "auxiliary": "Library I/O and channel operations outside router submission, including tablet-update sends, "
                 "resolve or fail. Library locks are eventually granted.",
}


def timeout_premises(timed):
    env = {**COMMON, **(TIMED if timed else UNTIMED)}
    lib = dict(TIMEOUT_LIBRARY)
    if timed:
        lib["tokio"] = ("Timeout owns the supplied future and one Sleep. Each poll checks the inner result "
                        "first. If Pending it checks the timer, returning Elapsed on expiry. Drop drops both.")
    return {key: dict(owner=owner, statement=value) for owner, group in (
        ("library", lib), ("environment", env)) for key, value in group.items()}


# A service obligation applies only to invocations of the indicated operation.
# In particular an outer expiry needs no transport or background worker service.
SERVICE = {
    "callbacks": "Synchronous work finishes normally on finite inputs, including codecs, plan steps, "
                 "conversion, history, user policies, tracing, allocation and library locks.",
    "poll": "Individual child polls return or yield under the segment and checkpoint costs in POLL_WORK.md.",
    "cleanup": "Local drops and final callbacks complete, including acquiring slot and tracker locks.",
    "schedule": "The live task receives CPU service on every runnable segment.",
    "wake": "Wake delivery survives Pending and registration races, including cooperative checkpoints.",
    "clock": "Each required deadline or sleep is representable and eventually reached.",
    "timer": "Tokio services elapsed timers and allows observation despite cooperative budget limits.",
    "cache": "The publication mutex and shard locks receive service. Hashing and finite map operations finish normally.",
    "workers": "For an unguarded USE or refresh, the worker accepts the message and answers or closes. "
               "This includes progress of any required fanout, control queries and pool activity.",
    "ordering": "Earlier PREPARE and USE waiters get polled or dropped. Granted requests submit or release. "
                "Earlier conflicting streams receive a reply or the connection closes.",
    "reserve": "Older permit owners publish or release. The FIFO receiver gets service or closes.",
    "write": "Pending writes, coalescing and flushes get service or the transport fails.",
    "reply": "While live, reads supply positive chunks and the matching response follows a finite prefix "
             "of other frames, or the connection breaks.",
    "detect": "A broken transport is detected or its router guard is dropped.",
    "dispatch": "The router is polled, event sends settle and frame handling and the failure scan get lock service.",
    "plan": "Plan advances and same-target grants are finite across fibers, or a finite attempt limit applies.",
    "resend": "Each BATCH eventually stops receiving recoverable UNPREPARED, or debits run out.",
    "auxiliary": "Connection selection and tablet update sends resolve or fail.",
    "selection": "Scheduled speculative children, the finite collection and productive timers get fair service.",
}
RUNTIME = library(
    "Normal Rust and valid coroutine states. No panic, abort or reentrant poll. The reviewed contracts for "
    "Result propagation, TaskTracker, Arc, structural drop, finite iterators, joins, tracing and polling hold. "
    "Timeout polls its child first and retains one Sleep. Tokio channels and stream slots preserve identity, "
    "FIFO permits and notifications. Fair semaphore wait cancellation and release preserve capacity. "
    "No unsolicited or stale generation is mistaken for this one.")
MODES = ("outer", "inner", "cold", "direct", "agreement", "cancel")


SUPPORT = {
    "capacity": {"frame", "boxed"},
    "response": {"frame", "boxed", "waker"},
    "repoll": {"frame", "boxed", "waker"},
    "cancellation": {"outer", "boxed"},
    "speculation": {"frame", "rank"},
    "timeout": {"wrapper", "runner", "generator", "untimed"},
}
