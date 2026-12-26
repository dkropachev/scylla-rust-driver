//! Deterministic interleavings inside the real allocator.

use super::{Options, SerializedRequest, StreamSlots, SubmitChannel, setup_tracing, task_response};
use bytes::Bytes;
use std::cell::Cell;
use std::sync::atomic::Ordering;

thread_local! {
    static LOSSES: Cell<Option<usize>> = const { Cell::new(None) };
}

// The competing caller wins exactly the ID the interrupted caller selected,
// then the previous winner's response frees the other ID. Temporarily disarm
// the hook during the competing allocation.
pub(in super::super) fn before_claim(streams: &StreamSlots, bit: u64) {
    let Some(losses) = LOSSES.take() else {
        return;
    };
    assert!(losses < 64, "first word still retrying after 64 losses");
    let id = (losses % 2) as i16;
    assert_eq!(bit, 1 << id);
    let winner = streams.allocate().unwrap();
    assert_eq!(winner.id, id);
    drop(winner);
    if losses != 0 {
        assert!(streams.complete(1 - id, task_response(Bytes::new())));
    }
    LOSSES.set(Some(losses + 1));
}

#[test]
#[ignore = "the unbounded allocator still revisits both IDs"]
fn alternating_claimants_cannot_strand_a_permit() {
    setup_tracing();
    let streams = StreamSlots::new();
    // Keep all but IDs 0 and 1 occupied for the entire interleaving.
    for word in &streams.used {
        word.store(u64::MAX, Ordering::Relaxed);
    }
    streams.used[0].store(!3, Ordering::Relaxed);
    let mut channel = SubmitChannel::new();
    let permit = channel.sender.try_reserve().unwrap();
    let request = SerializedRequest::make(&Options, None, false).unwrap();

    LOSSES.set(Some(0));
    let outcome = streams.submit(permit, request);
    assert_eq!(LOSSES.take(), Some(2));
    assert!(outcome.is_none());
    assert!(channel.receiver.try_recv().is_err());
    assert_eq!(channel.sender.capacity(), 1);
    // Only the second competitor still owns an ID. The first ID is reusable.
    assert_eq!(streams.used[0].load(Ordering::Relaxed), !1);
    assert!(streams.complete(1, task_response(Bytes::new())));
    assert_eq!(streams.used[0].load(Ordering::Relaxed), !3);
}
