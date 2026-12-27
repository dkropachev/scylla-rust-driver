//! Observe flushes separately from writes. BufWriter can send bytes before a flush.
use super::*;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

fn frame(n: usize) -> SerializedRequest {
    let mut req = SerializedRequest::make(&Options, None, false).unwrap();
    req.set_stream(n.try_into().unwrap());
    req
}

// CQL v4 OPTIONS has no flags or body. Keep the wire oracle independent of
// both the serializer and the writer's accessor.
fn expected_options(n: usize) -> [u8; 9] {
    let [hi, lo] = i16::try_from(n).unwrap().to_be_bytes();
    [0x04, 0, hi, lo, 0x05, 0, 0, 0, 0]
}

fn delays() -> [Option<WriteCoalescingDelay>; 3] {
    [
        None,
        Some(WriteCoalescingDelay::SmallNondeterministic),
        Some(WriteCoalescingDelay::Milliseconds(
            NonZeroU64::new(2).unwrap(),
        )),
    ]
}

fn queued(n: usize) -> mpsc::Receiver<SerializedRequest> {
    let (tx, rx) = mpsc::channel(n.max(1));
    for i in 0..n {
        tx.try_send(frame(i)).unwrap();
    }
    rx
}

#[derive(Clone, Copy, PartialEq)]
enum Failure {
    Write,
    Flush,
}

#[derive(Default)]
struct Recorder {
    bytes: Vec<u8>,
    flushes: Vec<usize>,
    refill: Option<(mpsc::Sender<SerializedRequest>, std::ops::Range<usize>)>,
    short: bool,
    wait: bool,
    failure: Option<Failure>,
    first_flush: Option<Instant>,
}

impl Recorder {
    fn blocked(&mut self, cx: &Context<'_>) -> bool {
        if self.short {
            self.wait = !self.wait;
            if self.wait {
                cx.waker().wake_by_ref();
                return true;
            }
        }
        false
    }
}

impl AsyncWrite for Recorder {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.blocked(cx) {
            return Poll::Pending;
        }
        if self.failure == Some(Failure::Write) && !self.bytes.is_empty() {
            return Poll::Ready(Err(io::Error::other("write")));
        }
        let n = if self.short {
            buf.len().min(4)
        } else {
            buf.len()
        };
        self.bytes.extend_from_slice(&buf[..n]);
        // Refill synchronously before write_all finishes the current frame.
        if n == buf.len()
            && let Some((tx, rest)) = &mut self.refill
        {
            if let Some(i) = rest.next() {
                tx.try_send(frame(i)).unwrap();
            } else {
                self.refill = None;
            }
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.blocked(cx) {
            return Poll::Pending;
        }
        self.first_flush.get_or_insert_with(Instant::now);
        let count = self.bytes.len();
        self.flushes.push(count);
        if self.failure == Some(Failure::Flush) {
            Poll::Ready(Err(io::Error::other("flush")))
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        panic!("writer should not shut down the stream")
    }
}

#[tokio::test(start_paused = true)]
async fn continuous_refill() {
    crate::test_utils::setup_tracing();
    for delay in delays() {
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(frame(0)).unwrap();
        let mut sink = Recorder {
            refill: Some((tx, 1..129)),
            short: true,
            ..Default::default()
        };
        Connection::writer(&mut sink, &mut rx, delay).await.unwrap();
        let bytes = expected_options(0).len();
        assert_eq!(sink.flushes, [64 * bytes, 128 * bytes, 129 * bytes]);
        for (i, chunk) in sink.bytes.chunks(bytes).enumerate() {
            assert_eq!(chunk, expected_options(i));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn buffered_boundaries() {
    crate::test_utils::setup_tracing();
    let bytes = expected_options(0).len();
    for delay in delays() {
        for n in [0, 1, 63, 64, 65, 128, 129] {
            let mut sink = Recorder {
                short: true,
                ..Default::default()
            };
            Connection::writer(
                BufWriter::with_capacity(8192, &mut sink),
                &mut queued(n),
                delay.clone(),
            )
            .await
            .unwrap();
            let expected: Vec<_> = (0..n)
                .step_by(64)
                .map(|i| (i + 64).min(n) * bytes)
                .collect();
            assert_eq!(sink.flushes, expected);
            for (i, chunk) in sink.bytes.chunks(bytes).enumerate() {
                assert_eq!(chunk, expected_options(i));
            }
        }
    }
}

#[tokio::test]
#[ignore = "manual comparison of saturated writer throughput and time to first flush"]
async fn measure_writer() {
    crate::test_utils::setup_tracing();
    let mut drains = Vec::new();
    let mut first = Vec::new();
    for _ in 0..501 {
        let mut rx = queued(1024);
        let mut sink = Recorder::default();
        let start = Instant::now();
        Connection::writer(BufWriter::with_capacity(8192, &mut sink), &mut rx, None)
            .await
            .unwrap();
        drains.push(start.elapsed());
        first.push(sink.first_flush.unwrap() - start);
    }
    drains.sort_unstable();
    first.sort_unstable();
    eprintln!(
        "1024 OPTIONS, {:.2} Mframes/s (median), first flush median {:?}, p99 {:?}",
        1024.0 / drains[250].as_secs_f64() / 1e6,
        first[250],
        first[495]
    );
}

#[tokio::test(start_paused = true)]
async fn coalescing_window_and_waiting_sender() {
    crate::test_utils::setup_tracing();
    for delay in delays() {
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(frame(0)).unwrap();
        let mut sink = Recorder::default();
        {
            let mut waiting = std::pin::pin!(tx.clone().reserve_owned());
            assert!(futures::poll!(&mut waiting).is_pending());
            let mut writer = std::pin::pin!(Connection::writer(&mut sink, &mut rx, delay.clone()));
            assert!(futures::poll!(&mut writer).is_pending());
            waiting.await.unwrap().send(frame(1));
            drop(tx);
            writer.await.unwrap();
        }
        let bytes = expected_options(0).len();
        if delay.is_some() {
            assert_eq!(sink.flushes, [2 * bytes]);
        } else {
            assert_eq!(sink.flushes, [bytes, 2 * bytes]);
        }
    }
}

fn check_error(error: &BrokenConnectionError, expected: &str) {
    let Some(BrokenConnectionErrorKind::WriteError(e)) = error.downcast_ref() else {
        panic!("unexpected writer error {error}")
    };
    assert_eq!(e.to_string(), expected);
}

#[tokio::test(start_paused = true)]
async fn no_prefetch_on_failure() {
    crate::test_utils::setup_tracing();
    for delay in delays() {
        for failure in [Failure::Write, Failure::Flush] {
            let mut rx = queued(65);
            let mut sink = Recorder {
                short: true,
                failure: Some(failure),
                ..Default::default()
            };
            let error = Connection::writer(&mut sink, &mut rx, delay.clone())
                .await
                .unwrap_err();
            if failure == Failure::Write {
                check_error(&error, "write");
                assert_eq!(sink.bytes, expected_options(0)[..4]);
                assert!(sink.flushes.is_empty());
                assert_eq!(rx.len(), 64);
            } else {
                check_error(&error, "flush");
                assert_eq!(sink.flushes, [64 * expected_options(0).len()]);
                assert_eq!(rx.len(), 1);
            }
        }
    }
}

impl AsyncRead for Recorder {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

#[tokio::test(start_paused = true)]
async fn router_reports_failure_to_admitted_and_blocked_requests() {
    crate::test_utils::setup_tracing();
    for failure in [Failure::Write, Failure::Flush] {
        let (submit_channel, receiver) = mpsc::channel(65);
        let handle = Arc::new(RouterHandle {
            submit_channel,
            streams: StreamSlots::new(),
            keepalive_hint: Notify::new(),
            compression: std::sync::OnceLock::new(),
        });
        let mut responses = Vec::new();
        for i in 0..65 {
            let permit = handle.submit_channel.try_reserve().unwrap();
            let mut response = handle.submit(permit, frame(i)).unwrap();
            assert!(futures::poll!(&mut response).is_pending());
            responses.push(response);
        }
        let mut blocked = std::pin::pin!(handle.send_request(frame(65)));
        assert!(futures::poll!(&mut blocked).is_pending());
        let (errors, result) = tokio::sync::oneshot::channel();
        let sink = Recorder {
            short: true,
            failure: Some(failure),
            ..Default::default()
        };
        let router = Connection::router(
            RouterConfig::new(&HostConnectionConfig::default()),
            sink,
            RouterGuard {
                router_handle: handle.clone(),
                receiver,
            },
            errors,
            "127.0.0.1:9042".parse().unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(1), router)
            .await
            .unwrap();
        let reason = if failure == Failure::Write {
            "write"
        } else {
            "flush"
        };
        let ConnectionError::BrokenConnection(error) = result.await.unwrap() else {
            panic!("missing connection error")
        };
        check_error(&error, reason);
        for mut response in responses {
            let Poll::Ready(Err(error)) = futures::poll!(&mut response) else {
                panic!("unresolved response")
            };
            check_error(&error, reason);
        }
        let Poll::Ready(Err(InternalRequestError::BrokenConnection(error))) =
            futures::poll!(&mut blocked)
        else {
            panic!("unresolved sender")
        };
        check_error(&error, reason);
    }
}

#[tokio::test]
async fn ready_flush_yields_before_the_next_batch() {
    crate::test_utils::setup_tracing();
    // No transport or timer ever returns Pending. A cooperative boundary
    // still leaves the next frame and its channel slot with the receiver.
    let mut sink = Recorder::default();
    let mut rx = queued(65);
    {
        let mut writer = std::pin::pin!(Connection::writer(&mut sink, &mut rx, None));
        assert!(futures::poll!(&mut writer).is_pending());
    }
    assert_eq!(sink.flushes, [64 * expected_options(0).len()]);
    assert_eq!(rx.len(), 1);
}
