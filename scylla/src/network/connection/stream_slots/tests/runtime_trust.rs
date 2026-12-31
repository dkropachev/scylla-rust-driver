//! The slot can request a wake but cannot enforce delivery by the executor.
use super::{StreamSlots, SubmitChannel, task_response};
use bytes::Bytes;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

// One task and a one-bit run queue. The faulty variant discards notifications
// between the driver's wake call and the scheduler.
struct Executor {
    deliver: bool,
    invoked: AtomicBool,
    runnable: AtomicBool,
}

impl Wake for Executor {
    fn wake(self: Arc<Self>) {
        self.invoked.store(true, Ordering::Relaxed);
        if self.deliver {
            self.runnable.store(true, Ordering::Relaxed);
        }
    }
}

#[test]
fn repoll_requires_runtime_wake_delivery() {
    crate::test_utils::setup_tracing();
    for deliver in [true, false] {
        let executor = Arc::new(Executor {
            deliver,
            invoked: AtomicBool::new(false),
            runnable: AtomicBool::new(false),
        });
        let waker = Waker::from(executor.clone());
        let mut cx = Context::from_waker(&waker);
        let streams = StreamSlots::new();
        let mut request = SubmitChannel::new().submit(&streams, 0);
        let mut poll = || Pin::new(&mut request).poll(&mut cx);
        assert!(poll().is_pending());
        assert!(!executor.invoked.load(Ordering::Relaxed));

        assert!(streams.complete(0, task_response(Bytes::from_static(b"reply"))));
        assert!(executor.invoked.load(Ordering::Relaxed));

        let scheduled = executor
            .runnable
            .swap(false, Ordering::Relaxed)
            .then(&mut poll);
        assert_eq!(scheduled.is_some(), deliver);
        // After a lost wake only a diagnostic poll outside the scheduler
        // lets us distinguish an undelivered notification from a lost reply.
        let Poll::Ready(Ok(reply)) = scheduled.unwrap_or_else(poll) else {
            panic!("the slot must already hold the response");
        };
        assert_eq!(reply.body, b"reply"[..]);
    }
}
