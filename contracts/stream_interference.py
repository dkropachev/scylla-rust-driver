"""Bind the stream and teardown protocol to compiler-selected lock and wait sites."""

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.rust_frontend.interference import Protocol
from cpp_contracts.rust_frontend.suspension import check_await_paths
from ownership import DROP, SELF, borrow
from request_evidence import ROLES
from synchronization import MODULE, SLOT


def stream_protocol(inventory):
    tasks = {k: ROLES[k] for k in ("send", "submit", "guard", "register", "slots", "resolve", "shutdown",
                                    "allocate", "slot", "clear", "claim_bit", "clear_bit")}
    for op in ("register", "received", "close"):
        role = "keyspace_" + op
        tasks[role] = ROLES[role]
    tasks["cancel"] = "<" + MODULE + DROP
    tasks["notify"] = MODULE + "StreamSlots::notify_orphan"
    tasks["deadline"] = MODULE + "StreamSlots::remaining_lifetime"
    locks = {
        **{role: {("ref", at(SELF, "*", ".in_flight")): "keyspace-mutex"}
           for role in ("keyspace_register", "keyspace_received", "keyspace_close")},
        "deadline": {("ref", at(SELF, "*", ".orphans")): "orphan-mutex"},
        "register": {borrow(result(0)): "slot-mutex"},
        "cancel": {borrow(result(0)): "slot-mutex",
                   ("ref", at(SELF, "*", ".streams", "*", ".orphans")): "orphan-mutex"},
        "resolve": {borrow(at(result(3), "Some", 0)): "slot-mutex",
                    ("ref", at(SELF, "*", ".orphans")): "orphan-mutex"},
        "allocate": {borrow(result(13)): "slot-mutex"},
        "shutdown": {borrow(at(result(7), "Some", 0)): "slot-mutex"},
    }
    atomics = {"allocate": {borrow(at(result(3), "Some", 0, 1)): "bitmap"},
               "claim_bit": {borrow(SELF): "bitmap"}, "clear_bit": {borrow(SELF): "bitmap"}}
    # Library operations and local leaf calls with no hidden waits or
    # reentry. Limit summaries to the actual callees in this protocol.
    calls = {("core", "std::" + method): () for method in (
        "convert::Into::into", "future::IntoFuture::into_future", "future::get_context",
        "iter::Iterator::enumerate", "iter::Iterator::filter_map",
        "iter::Iterator::flat_map", "mem::take", "ops::Deref::deref",
        "ops::Fn::call", "ops::FromResidual::from_residual", "ops::Try::branch", "option::Option::<T>::map",
        "option::Option::<T>::ok_or_else", "option::Option::<T>::take", "pin::Pin::<Ptr>::new_unchecked",
        "result::Result::<T, E>::map_err", "task::Context::<'a>::waker")}
    calls.update({("scylla", MODULE + method): () for method in (
        "OrphanageTracker::insert", "OrphanageTracker::remove", "StreamSlots::locate",
        "needs_orphan_tracking", "stream_id", "stream_mask", "won_claim")})
    calls.update({
        ("tokio", "tokio::sync::Semaphore::close"): ("wake-callback",),
        ("tokio", "tokio::sync::Semaphore::is_closed"): (),
        ("tokio", "tokio::sync::Semaphore::available_permits"): (),
        ("std", "std::collections::HashMap::<K, V, S, A>::insert"): (),
        ("std", "std::collections::HashMap::<K, V, S, A>::remove"): (),
        ("core", "std::option::Option::<T>::is_none"): (),
        ("core", "std::mem::drop"): ("drop-callback", "wake-callback"),
        ("alloc", "std::collections::BTreeSet::<T, A>::first"): (),
        ("tokio", "tokio::time::Instant::elapsed"): (),
        ("core", "std::time::Duration::saturating_sub"): (),
        ("tokio", "tokio::sync::Notify::notify_one"): ("wake-callback",),
        ("alloc", "std::boxed::Box::<T>::pin"): (),
        ("core", "core::num::<impl u64>::trailing_ones"): (),
        ("core", "core::fmt::rt::Argument::<'_>::new_display"): (),
        ("core", "std::fmt::Arguments::<'a>::from_str_nonconst"): (),
        ("core", "std::fmt::Arguments::<'a>::new"): (),
        ("core", "core::slice::<impl [T]>::iter"): (),
        ("scylla_cql", "scylla_cql::frame::SerializedRequest::set_stream"): (),
        ("std", "std::sync::OnceLock::<T>::get"): (),
        ("std", "std::sync::OnceLock::<T>::get_or_init"): ("once-initializer",),
        ("core", "<I as std::iter::IntoIterator>::into_iter"): (),
        ("core", "<std::iter::Enumerate<I> as std::iter::Iterator>::next"): (),
        ("core", "<std::iter::FlatMap<I, U, F> as std::iter::Iterator>::next"): (),
        ("core", "<std::task::Waker as std::clone::Clone>::clone"): ("clone-callback",),
        ("scylla", "<errors::BrokenConnectionError as std::clone::Clone>::clone"): ("clone-callback",),
        ("core", "std::clone::Clone::clone_from"): ("clone-callback",),
        ("core", "std::task::Waker::wake"): ("wake-callback",),
        ("tokio", "tokio::sync::mpsc::Sender::<T>::reserve"): (),
        ("tokio", "tokio::sync::mpsc::Sender::<T>::try_reserve"): (),
        ("tokio", "tokio::sync::mpsc::Permit::<'_, T>::send"): ("wake-callback",),
    })
    # rustc uses source coordinates in the async block type. Resolve it
    # from the selected definition before checking the exact route.
    send, = [u for u in inventory["profiles"][0]["definitions"]
             if u["source_receipt"]["def_path"] == tasks["send"]]
    boxed, = [state["lowered_type"] for frame in send["source_receipt"]["coroutines"]
              for state in check_await_paths(frame)["states"] if state["lowered_type"].startswith(
                  "std::pin::Pin<std::boxed::Box<{async block@scylla/src/network/connection.rs:")]
    awaits = {"send": {
        boxed: "capacity",
        "{async fn body of tokio::sync::mpsc::Sender<scylla_cql::frame::SerializedRequest>::reserve()}": "capacity",
        MODULE + "ResponseFuture<'_>": "response",
    }}
    # The transport can respond, close or remain silent. All local work
    # which a waiting response might depend on appears in this union.
    services = {"capacity": (), "response": ("register", "resolve", "shutdown"),
                "once-initializer": (), "wake-callback": (), "clone-callback": (), "drop-callback": ()}
    drops = {name: ("drop-callback",) for name in ("cancel", "resolve", "shutdown", "allocate",
                                                     "slots", "register", "guard", "keyspace_register")}
    drops["send"] = ("cancel", "drop-callback")
    return Protocol(tasks=tasks, locks=locks, calls=calls, services=services, awaits=awaits, drops=drops,
                    atomics=atomics, publication=(("allocate", SLOT, "once-read"),
                                                  ("shutdown", "once-init", "call:std::iter::Iterator::filter_map")))
