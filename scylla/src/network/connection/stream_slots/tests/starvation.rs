//! Finite prefixes of the queue and scheduler stalls in contracts/limits/starvation.md.

use super::super::super::{RouterGuard, RouterHandle};
use super::{Options, SerializedRequest, StreamSlots, setup_tracing, task_response};
use bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

#[derive(Default)]
struct Runnable(AtomicBool);

impl Wake for Runnable {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn router() -> (Arc<RouterHandle>, RouterGuard) {
    let (submit_channel, receiver) = mpsc::channel(1);
    let router = Arc::new(RouterHandle {
        submit_channel,
        streams: StreamSlots::new(),
        keepalive_hint: Notify::new(),
        compression: std::sync::OnceLock::new(),
    });
    let guard = RouterGuard {
        router_handle: router.clone(),
        receiver,
    };
    (router, guard)
}

fn request() -> SerializedRequest {
    SerializedRequest::make(&Options, None, false).unwrap()
}

#[tokio::test]
async fn a_delivered_wake_does_not_poll_the_waiter() {
    setup_tracing();
    let (router, mut guard) = router();
    let mut first = Box::pin(router.send_request(request()));
    let mut queued = std::pin::pin!(router.send_request(request()));
    let runnable = Arc::new(Runnable::default());
    let waker = Waker::from(runnable.clone());
    let cx = &mut Context::from_waker(&waker);
    let used = || router.streams.used[0].load(Ordering::Relaxed);

    assert!(futures::poll!(&mut first).is_pending());
    assert!(queued.as_mut().poll(cx).is_pending());
    // Frequent polls cannot create capacity. Only the first request owns an ID.
    for _ in 0..16 {
        assert!(queued.as_mut().poll(cx).is_pending());
        assert_eq!(guard.receiver.len(), 1);
        assert_eq!(used(), 1);
    }
    assert!(!runnable.0.load(Ordering::Relaxed));

    // Service the channel, then withhold the poll despite delivery to the task.
    guard.receiver.try_recv().unwrap();
    assert!(runnable.0.load(Ordering::Relaxed));
    tokio::task::yield_now().await;
    assert!(guard.receiver.is_empty());
    assert_eq!(used(), 1);

    assert!(runnable.0.swap(false, Ordering::Relaxed));
    assert!(queued.as_mut().poll(cx).is_pending());
    assert_eq!(used(), 3);
    let sent = guard.receiver.try_recv().unwrap();
    assert_eq!(sent.get_data()[2..4], 1_i16.to_be_bytes());

    assert!(!runnable.0.load(Ordering::Relaxed));
    assert!(
        router
            .streams
            .complete(1, task_response(Bytes::from_static(b"second")))
    );
    assert!(runnable.0.load(Ordering::Relaxed));
    // The response wake also needs a poll. Other requests can finish meanwhile.
    assert!(
        router
            .streams
            .complete(0, task_response(Bytes::from_static(b"first")))
    );
    assert!(matches!(futures::poll!(&mut first), Poll::Ready(Ok(r)) if r.body == b"first"[..]));
    assert_eq!(used(), 2);
    assert!(runnable.0.swap(false, Ordering::Relaxed));
    assert!(matches!(queued.as_mut().poll(cx), Poll::Ready(Ok(r)) if r.body == b"second"[..]));
    assert_eq!(used(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_serviced_timer_can_cancel_a_wait_without_queue_service() {
    setup_tracing();
    let (router, mut guard) = router();
    let mut first = Box::pin(router.send_request(request()));
    assert!(futures::poll!(&mut first).is_pending());
    let waiting = router.send_request(request());
    assert!(
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .is_err()
    );
    assert_eq!(guard.receiver.len(), 1);
    assert_eq!(router.streams.used[0].load(Ordering::Relaxed), 1);
    guard.receiver.try_recv().unwrap();
    // The cancelled waiter no longer reserves capacity when service resumes.
    assert!(router.submit_channel.try_reserve().is_ok());
    assert!(router.streams.complete(0, task_response(Bytes::new())));
    first.await.unwrap();
}
