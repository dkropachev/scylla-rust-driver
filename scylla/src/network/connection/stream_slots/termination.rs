//! Fault boundaries for the request path. See contracts/limits/termination.md.

use super::super::{
    Connection, HostConnectionConfig, RouterConfig, RouterGuard, RouterHandle, WriteCoalescingDelay,
};
use super::{MAX_IN_FLIGHT_REQUESTS, SlotState, StreamSlots};
use crate::errors::{BrokenConnectionErrorKind, InternalRequestError};
use crate::frame::{SerializedRequest, request::options::Options};
// Error logs format a wall-clock timestamp, unavailable under isolated Miri.
#[cfg(not(miri))]
use crate::test_utils::setup_tracing;
use futures::poll;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use tokio::io::{self, AsyncRead, AsyncWrite};
use tokio::sync::{Notify, mpsc, oneshot};

fn fixture() -> (Arc<RouterHandle>, RouterGuard) {
    let (submit_channel, receiver) = mpsc::channel(1);
    let handle = Arc::new(RouterHandle {
        submit_channel,
        streams: StreamSlots::new(),
        keepalive_hint: Notify::new(),
        compression: std::sync::OnceLock::new(),
    });
    let guard = RouterGuard {
        router_handle: handle.clone(),
        receiver,
    };
    (handle, guard)
}

fn options() -> SerializedRequest {
    SerializedRequest::make(&Options, None, false).unwrap()
}

fn router(
    guard: RouterGuard,
    transport: impl AsyncRead + AsyncWrite + Send,
    write_coalescing_delay: Option<WriteCoalescingDelay>,
) -> impl Future<Output = ()> {
    let config = HostConnectionConfig {
        write_coalescing_delay,
        ..Default::default()
    };
    Connection::router(
        RouterConfig::new(&config),
        transport,
        guard,
        oneshot::channel().0,
        "127.0.0.1:9042".parse().unwrap(),
    )
}

#[tokio::test(start_paused = true)]
async fn admitted_requests_wait_for_the_coalescing_timer_before_flush() {
    use futures::FutureExt;
    use std::num::NonZeroU64;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{Instant, sleep_until};

    #[cfg(not(miri))]
    setup_tracing();
    let (handle, guard) = fixture();
    let (stream, mut peer) = io::duplex(64);
    let delay = WriteCoalescingDelay::Milliseconds(NonZeroU64::new(4).unwrap());
    let mut worker = Box::pin(router(guard, stream, Some(delay)));
    let used = || handle.streams.used[0].load(Ordering::Relaxed);

    // Dequeue 0 into the writer's buffer. Submit 1 while the writer sleeps.
    let start = Instant::now();
    let mut first = Box::pin(handle.send_request(options()));
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(handle.submit_channel.capacity(), 1);
    let mut second = Box::pin(handle.send_request(options()));
    assert!(poll!(&mut second).is_pending());

    // The first expiry admits the queued frame to the same batch. The
    // writer then finds the queue empty and opens another window.
    for (expiry_ms, capacity) in [(4, 0), (8, 1)] {
        let before = start + Duration::from_millis(expiry_ms - 1);
        sleep_until(before).await;
        assert_eq!(Instant::now(), before);
        assert!(poll!(&mut worker).is_pending());
        assert_eq!(handle.submit_channel.capacity(), capacity);
        assert_eq!(used(), 3);
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert!(peer.read(&mut [0; 1]).now_or_never().is_none());

        let expiry = start + Duration::from_millis(expiry_ms);
        sleep_until(expiry).await;
        assert_eq!(Instant::now(), expiry);
        assert!(poll!(&mut worker).is_pending());
        assert_eq!(handle.submit_channel.capacity(), 1);
    }
    let mut frames = [0; 18];
    peer.read_exact(&mut frames)
        .now_or_never()
        .unwrap()
        .unwrap();
    assert_eq!(&frames[..9], b"\x04\0\0\0\x05\0\0\0\0");
    assert_eq!(&frames[9..], b"\x04\0\0\x01\x05\0\0\0\0");
    assert!(peer.read(&mut [0; 1]).now_or_never().is_none());

    // Deliver SUPPORTED in reverse order. Only the matching waiter completes.
    peer.write_all(b"\x84\0\0\x01\x06\0\0\0\x02\0\0")
        .await
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(used(), 3);
    assert!(matches!(poll!(&mut second), Poll::Ready(Ok(reply)) if reply.params.stream == 1));
    assert!(poll!(&mut first).is_pending());
    assert_eq!(used(), 1);
    peer.write_all(b"\x84\0\0\0\x06\0\0\0\x02\0\0")
        .await
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(used(), 1);
    assert!(matches!(poll!(&mut first), Poll::Ready(Ok(reply)) if reply.params.stream == 0));
    assert_eq!(used(), 0);
}

#[tokio::test(start_paused = true)]
async fn timeout_late_reply_and_shutdown_preserve_slot_ownership() {
    use super::super::test_support::WakeCount;
    use futures::FutureExt;
    use std::task::{Context, Waker};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[cfg(not(miri))]
    setup_tracing();
    let (handle, guard) = fixture();
    let (stream, mut peer) = io::duplex(64);
    let mut worker = Box::pin(router(guard, stream, None));
    let used = || handle.streams.used[0].load(Ordering::Relaxed);
    let send = || Box::pin(handle.send_request(options()));
    let limit = Duration::from_secs(1);
    let mut first = Box::pin(tokio::time::timeout(limit, send()));
    assert!(poll!(&mut first).is_pending());

    // Stream 0 fills the queue. Cancelling a queued reservation owns no ID.
    let mut queued = send();
    assert!(poll!(&mut queued).is_pending());
    drop(queued);
    assert_eq!(used(), 1);
    assert!(poll!(&mut worker).is_pending());
    let mut frame = [0; 9];
    peer.read_exact(&mut frame).now_or_never().unwrap().unwrap();
    assert_eq!(frame, *b"\x04\0\0\0\x05\0\0\0\0");
    tokio::time::advance(limit).await;
    assert!(matches!(poll!(&mut first), Poll::Ready(Err(_))));
    drop(first);
    assert_eq!(used(), 1);

    // The deadline leaves 0 reserved. Its late SUPPORTED frame releases 0
    // without waking the request now waiting on 1.
    let mut second = send();
    let reply_wakes = Arc::<WakeCount>::default();
    let waker = Waker::from(reply_wakes.clone());
    let cx = &mut Context::from_waker(&waker);
    assert!(second.as_mut().poll(cx).is_pending());
    assert_eq!(used(), 3);
    assert!(poll!(&mut worker).is_pending());
    peer.read_exact(&mut frame).now_or_never().unwrap().unwrap();
    assert_eq!(frame, *b"\x04\0\0\x01\x05\0\0\0\0");
    peer.write_all(b"\x84\0\0\0\x06\0\0\0\x02\0\0")
        .await
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(used(), 2);
    assert_eq!(reply_wakes.0.load(Ordering::Relaxed), 0);

    // The reader wins on 1. Aborting the router must only fail the new 0.
    let mut replacement = send();
    let shutdown_wakes = Arc::<WakeCount>::default();
    let waker = Waker::from(shutdown_wakes.clone());
    assert!(
        replacement
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert_eq!(used(), 3);
    peer.write_all(b"\x84\0\0\x01\x06\0\0\0\x02\0\0")
        .await
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    peer.read_exact(&mut frame).now_or_never().unwrap().unwrap();
    assert_eq!(frame, *b"\x04\0\0\0\x05\0\0\0\0");
    assert_eq!(reply_wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(shutdown_wakes.0.load(Ordering::Relaxed), 0);
    drop(worker);
    assert_eq!(reply_wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(shutdown_wakes.0.load(Ordering::Relaxed), 1);
    assert!(matches!(poll!(&mut second), Poll::Ready(Ok(reply)) if reply.params.stream == 1));
    assert_eq!(used(), 1);
    assert!(matches!(
        poll!(&mut replacement),
        Poll::Ready(Err(InternalRequestError::BrokenConnection(_)))
    ));
    assert_eq!(used(), 0);
}

#[tokio::test]
async fn id_exhaustion_returns_the_permit_without_sending() {
    #[cfg(not(miri))]
    setup_tracing();
    let (handle, mut guard) = fixture();
    let owners: Vec<_> = (0..MAX_IN_FLIGHT_REQUESTS)
        .map(|_| handle.streams.allocate().unwrap())
        .collect();
    let mut request = Box::pin(handle.send_request(options()));
    assert!(matches!(
        poll!(&mut request),
        Poll::Ready(Err(InternalRequestError::UnableToAllocStreamId))
    ));
    assert!(matches!(
        guard.receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(handle.submit_channel.try_reserve().is_ok());
    drop(guard);
    drop(owners);
    assert!(
        handle
            .streams
            .used
            .iter()
            .all(|word| word.load(Ordering::Relaxed) == 0)
    );
}

#[tokio::test]
async fn write_failure_reaches_the_waiter_and_releases_the_slot() {
    #[cfg(not(miri))]
    setup_tracing();
    let (handle, guard) = fixture();
    let mut request = Box::pin(handle.send_request(options()));
    assert!(poll!(&mut request).is_pending());

    // Keep the reader pending. Only the write side sees a broken pipe.
    let (rx, _input) = io::duplex(16);
    let (tx, output) = io::duplex(16);
    drop(output);
    let mut worker = Box::pin(router(guard, io::join(rx, tx), None));
    assert!(poll!(&mut worker).is_ready());
    assert!(handle.submit_channel.is_closed());
    assert!(matches!(
        *handle.streams.slot(0).unwrap().lock().unwrap(),
        SlotState::Ready(Err(_))
    ));
    let Poll::Ready(Err(InternalRequestError::BrokenConnection(error))) = poll!(&mut request)
    else {
        panic!("expected the router's write failure");
    };
    assert!(matches!(
        error.downcast_ref::<BrokenConnectionErrorKind>(),
        Some(BrokenConnectionErrorKind::WriteError(e)) if e.kind() == io::ErrorKind::BrokenPipe
    ));
    assert!(matches!(
        *handle.streams.slot(0).unwrap().lock().unwrap(),
        SlotState::Free
    ));
    assert_eq!(handle.streams.used[0].load(Ordering::Relaxed), 0);
}

// Only the child exits. The parent observes the events after the child is gone.
// Miri cannot launch subprocesses.
#[cfg(not(miri))]
#[tokio::test]
async fn process_exit_truncates_request_cleanup() {
    use std::io::Write;
    use std::process::{Command, exit};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const CUT: &str = "SCYLLA_TEST_EXIT_AT_CHECKPOINT";
    const INTERRUPTED: i32 = 77;

    setup_tracing();
    let Ok(cut) = std::env::var(CUT) else {
        let test = concat!(module_path!(), "::process_exit_truncates_request_cleanup");
        for (point, status, expected) in [
            ("sent", INTERRUPTED, "sent\n"),
            ("published", INTERRUPTED, "sent\npublished\n"),
            ("closed", INTERRUPTED, "sent\npublished\nclosed\n"),
            ("none", 0, "sent\npublished\nclosed\nreturned\ndropped\n"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let output = Command::new(std::env::current_exe().unwrap())
                .current_dir(dir.path())
                .arg("--exact")
                .arg(test.split_once("::").unwrap().1)
                .env(CUT, point)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(status), "{point}: {output:?}");
            assert_eq!(
                std::fs::read_to_string(dir.path().join("trace")).unwrap(),
                expected
            );
        }
        return;
    };

    struct Trace(std::fs::File);
    impl Drop for Trace {
        fn drop(&mut self) {
            writeln!(self.0, "dropped").unwrap();
        }
    }
    let mut trace = Trace(std::fs::File::create_new("trace").unwrap());
    let mut checkpoint = |event: &str| {
        writeln!(trace.0, "{event}").unwrap();
        if cut == event {
            exit(INTERRUPTED);
        }
    };

    let (handle, guard) = fixture();
    let (stream, mut peer) = io::duplex(32);
    let mut worker = Box::pin(router(guard, stream, None));
    let mut request = Box::pin(handle.send_request(options()));
    assert!(poll!(&mut request).is_pending());
    assert!(poll!(&mut worker).is_pending());
    let mut frame = [0; 9];
    assert!(matches!(
        poll!(Box::pin(peer.read_exact(&mut frame))),
        Poll::Ready(Ok(9))
    ));
    assert_eq!(&frame, b"\x04\0\0\0\x05\0\0\0\0"); // OPTIONS on stream 0
    assert!(matches!(
        *handle.streams.slot(0).unwrap().lock().unwrap(),
        SlotState::Waiting(_)
    ));
    checkpoint("sent");

    // SUPPORTED with an empty option map.
    peer.write_all(b"\x84\0\0\0\x06\0\0\0\x02\0\0")
        .await
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    assert!(matches!(
        *handle.streams.slot(0).unwrap().lock().unwrap(),
        SlotState::Ready(Ok(_))
    ));
    checkpoint("published");

    drop(worker);
    assert!(handle.submit_channel.is_closed());
    assert_eq!(handle.streams.used[0].load(Ordering::Relaxed), 1);
    checkpoint("closed");

    assert!(matches!(poll!(&mut request), Poll::Ready(Ok(_))));
    assert!(matches!(
        *handle.streams.slot(0).unwrap().lock().unwrap(),
        SlotState::Free
    ));
    assert_eq!(handle.streams.used[0].load(Ordering::Relaxed), 0);
    checkpoint("returned");
}

#[tokio::test]
async fn keyspace_admission_handles_id_exhaustion_and_late_submission() {
    use super::{KeyspaceOrder, KeyspaceRequest};

    let (handle, mut guard) = fixture();
    let streams = &handle.streams;
    let order = &streams.keyspace;
    let owners: Vec<_> = (0..MAX_IN_FLIGHT_REQUESTS)
        .map(|_| streams.allocate().unwrap())
        .collect();
    let permit = handle.submit_channel.try_reserve().unwrap();
    let access = order.acquire(KeyspaceRequest::Prepare).await.unwrap();
    assert!(streams.submit_keyspace(permit, options(), access).is_none());
    assert_eq!(order.permits.available_permits(), KeyspaceOrder::CAPACITY);
    assert!(matches!(
        guard.receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    // Hold both permits through shutdown. Release one ID only after the
    // shutdown scan. The new stream must see the original terminal error.
    let permit = handle.submit_channel.try_reserve().unwrap();
    let access = order.acquire(KeyspaceRequest::Use).await.unwrap();
    drop(guard);
    drop(owners);
    let response = streams.submit_keyspace(permit, options(), access).unwrap();
    assert!(response.await.is_err());
    assert!(order.in_flight.lock().unwrap().is_empty());
    assert_eq!(order.permits.available_permits(), KeyspaceOrder::CAPACITY);
}
