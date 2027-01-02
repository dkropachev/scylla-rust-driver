//! Drive the real reader one poll at a time. No IO timeout or task scheduling
//! decision determines which frame has been consumed at an assertion.

use super::test_support::WakeCount;
use super::*;
use crate::frame::frame_errors::FrameHeaderParseError;
use futures::poll;
use std::sync::atomic::Ordering::Relaxed;
use std::task::{Context, Waker};

static NO_COMPRESSION: std::sync::OnceLock<crate::client::Compression> = std::sync::OnceLock::new();

fn waiting(streams: &StreamSlots) -> (i16, ResponseFuture<'_>) {
    let (sender, mut receiver) = mpsc::channel(1);
    let request = SerializedRequest::make(&Options, None, false).unwrap();
    let waiter = streams
        .submit(sender.try_reserve().unwrap(), request)
        .unwrap();
    let request = receiver.try_recv().unwrap();
    let id = i16::from_be_bytes(request.get_data()[2..4].try_into().unwrap());
    (id, waiter)
}

fn frame(id: i16, opcode: ResponseOpcode, body: &[u8]) -> Vec<u8> {
    let mut data = vec![0x84, 0];
    data.extend(id.to_be_bytes());
    data.push(opcode as u8);
    data.extend(u32::try_from(body.len()).unwrap().to_be_bytes());
    data.extend(body);
    data
}

const VOID: &[u8] = &[0, 0, 0, 1];
const STATUS: &[u8] = b"\0\x0dSTATUS_CHANGE\0\x02UP\x04\x7f\x00\x00\x01\x00\x00\x23\x52";

#[tokio::test]
async fn ready_frames_yield_before_reading_another_burst() {
    use crate::utils::poll_budget::QUANTUM;

    let streams = StreamSlots::new();
    let (id, mut waiter) = waiting(&streams);
    let reply_wakes = register(&mut waiter);
    // All reads complete immediately, including EOF. Neither ignored
    // negative streams nor events without a subscriber can bypass the yield.
    let mut wire = frame(-2, ResponseOpcode::Result, VOID).repeat(QUANTUM.into());
    wire.extend(frame(-1, ResponseOpcode::Event, STATUS).repeat(QUANTUM.into()));
    wire.extend(frame(id, ResponseOpcode::Result, VOID));
    let mut reader = std::pin::pin!(Connection::reader(
        wire.as_slice(),
        &streams,
        None,
        &NO_COMPRESSION,
    ));
    let wakes = Arc::<WakeCount>::default();
    let waker = Waker::from(wakes.clone());
    let cx = &mut Context::from_waker(&waker);
    for expected in 1..=2 {
        assert!(reader.as_mut().poll(cx).is_pending());
        assert_eq!(wakes.0.load(Relaxed), expected);
        assert_eq!(reply_wakes.0.load(Relaxed), 0);
    }
    let error = reader.now_or_never().unwrap().unwrap_err();
    assert!(matches!(
        error.downcast_ref::<BrokenConnectionErrorKind>(),
        Some(BrokenConnectionErrorKind::FrameHeaderParseError(
            FrameHeaderParseError::HeaderIoError(_)
        ))
    ));
    assert_eq!(reply_wakes.0.load(Relaxed), 1);
    assert_eq!(waiter.now_or_never().unwrap().unwrap().body, VOID);
}

#[tokio::test]
async fn fragmented_and_coalesced_frames_resolve_only_the_wire_id() {
    crate::test_utils::setup_tracing();
    let streams = StreamSlots::new();
    let (a, mut first) = waiting(&streams);
    let (b, mut second) = waiting(&streams);
    let (c, third) = waiting(&streams);
    let (d, cancelled) = waiting(&streams);
    drop(cancelled);
    let (mut peer, input) = tokio::io::duplex(1024);
    let mut reader = std::pin::pin!(Connection::reader(input, &streams, None, &NO_COMPRESSION));
    let frame_b = frame(b, ResponseOpcode::Result, b"chunked");
    for byte in &frame_b[..frame_b.len() - 1] {
        peer.write_all(&[*byte]).await.unwrap();
        assert!(poll!(&mut reader).is_pending());
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
    }
    peer.write_all(frame_b.last_chunk::<1>().unwrap())
        .await
        .unwrap();
    assert!(poll!(&mut reader).is_pending());
    assert!(poll!(&mut first).is_pending());
    assert_eq!(
        second.now_or_never().unwrap().unwrap().body,
        &b"chunked"[..]
    );

    let mut batch = frame(-2, ResponseOpcode::Result, VOID);
    batch.extend(frame(-1, ResponseOpcode::Result, VOID)); // no event sender
    batch.extend(frame(d, ResponseOpcode::Result, VOID)); // orphan
    batch.extend(frame(c, ResponseOpcode::Result, VOID));
    batch.extend(frame(a, ResponseOpcode::Result, b"copy"));
    peer.write_all(&batch).await.unwrap();
    assert!(poll!(&mut reader).is_pending());
    // The two earlier slots are still Ready here. Reuse b, then the orphan.
    let (reused, _live) = waiting(&streams);
    assert_eq!(reused, b);
    assert_eq!(waiting(&streams).0, d);
    assert_eq!(third.now_or_never().unwrap().unwrap().body, VOID);
    let answer = first.now_or_never().unwrap().unwrap();
    assert_eq!(answer.params.stream, a);
    assert_eq!(answer.body, &b"copy"[..]);
}

#[tokio::test]
async fn full_event_queue_stalls_dispatch_until_dequeue_or_close() {
    crate::test_utils::setup_tracing();
    for close in [false, true] {
        let streams = StreamSlots::new();
        let (id, mut waiter) = waiting(&streams);
        let (tx, mut rx) = mpsc::channel(1);
        let (mut peer, input) = tokio::io::duplex(1024);
        let mut reader = std::pin::pin!(Connection::reader(
            input,
            &streams,
            Some(tx),
            &NO_COMPRESSION
        ));
        let mut batch = frame(-1, ResponseOpcode::Event, STATUS).repeat(2);
        batch.extend(frame(id, ResponseOpcode::Result, VOID));
        peer.write_all(&batch).await.unwrap();
        assert!(poll!(&mut reader).is_pending());
        assert!(poll!(&mut waiter).is_pending());
        assert_eq!(rx.len(), 1);
        if close {
            rx.close();
            let error = reader.now_or_never().unwrap().unwrap_err();
            assert!(matches!(
                error.downcast_ref::<BrokenConnectionErrorKind>(),
                Some(BrokenConnectionErrorKind::CqlEventHandlingError(
                    CqlEventHandlingError::SendError
                ))
            ));
            assert!(poll!(&mut waiter).is_pending());
        } else {
            rx.try_recv().unwrap();
            assert!(poll!(&mut reader).is_pending());
            rx.try_recv().unwrap();
            assert_eq!(waiter.now_or_never().unwrap().unwrap().body, VOID);
        }
    }
}

fn register(waiter: &mut ResponseFuture<'_>) -> Arc<WakeCount> {
    let count = Arc::<WakeCount>::default();
    let waker = Waker::from(count.clone());
    assert!(
        std::pin::Pin::new(waiter)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    count
}

#[tokio::test]
async fn router_propagates_original_failure_once_to_each_live_waiter() {
    enum Case {
        HeaderEof,
        BodyEof,
        Duplicate,
        Unsolicited,
        MalformedEvent,
        UnexpectedEventResponse,
    }

    crate::test_utils::setup_tracing();
    for case in [
        Case::HeaderEof,
        Case::BodyEof,
        Case::Duplicate,
        Case::Unsolicited,
        Case::MalformedEvent,
        Case::UnexpectedEventResponse,
    ] {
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
        let (tx, _events) = mpsc::channel(1);
        let config = RouterConfig {
            write_coalescing_delay: None,
            keepalive_interval: None,
            keepalive_timeout: None,
            orphan_lifetime: None,
            event_sender: Some(tx),
        };
        let (id, mut delivered) = waiting(&handle.streams);
        let delivered_wakes = register(&mut delivered);
        let (pending_id, mut pending) = waiting(&handle.streams);
        let (_, mut other) = waiting(&handle.streams);
        let wakes = [register(&mut pending), register(&mut other)];
        let (mut peer, stream) = tokio::io::duplex(1024);
        let mut batch = frame(id, ResponseOpcode::Result, VOID);
        let tail = match case {
            Case::HeaderEof => frame(pending_id, ResponseOpcode::Result, VOID)[..6].to_vec(),
            Case::BodyEof => frame(pending_id, ResponseOpcode::Result, VOID)[..11].to_vec(),
            Case::Duplicate => frame(id, ResponseOpcode::Result, VOID),
            Case::Unsolicited => frame(i16::MAX, ResponseOpcode::Result, VOID),
            Case::MalformedEvent => frame(-1, ResponseOpcode::Event, b""),
            Case::UnexpectedEventResponse => frame(-1, ResponseOpcode::Result, VOID),
        };
        batch.extend(tail);
        peer.write_all(&batch).await.unwrap();
        peer.shutdown().await.unwrap();
        let (errors, _rx) = tokio::sync::oneshot::channel();
        let router = Connection::router(
            config,
            stream,
            guard,
            errors,
            "127.0.0.1:9042".parse().unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(5), router)
            .await
            .unwrap();

        assert_eq!(delivered_wakes.0.load(Relaxed), 1);
        assert_eq!(delivered.now_or_never().unwrap().unwrap().body, VOID);
        for (waiter, count) in [pending, other].into_iter().zip(wakes) {
            assert_eq!(count.0.load(Relaxed), 1);
            let error = waiter.now_or_never().unwrap().err().unwrap();
            let kind = error.downcast_ref::<BrokenConnectionErrorKind>().unwrap();
            match case {
                Case::HeaderEof => assert!(matches!(
                    kind,
                    BrokenConnectionErrorKind::FrameHeaderParseError(
                        FrameHeaderParseError::HeaderIoError(_)
                    )
                )),
                Case::BodyEof => assert!(matches!(
                    kind,
                    BrokenConnectionErrorKind::FrameHeaderParseError(
                        FrameHeaderParseError::ConnectionClosed(2, 4)
                    )
                )),
                Case::MalformedEvent => assert!(matches!(
                    kind,
                    BrokenConnectionErrorKind::CqlEventHandlingError(
                        CqlEventHandlingError::CqlEventParseError(_)
                    )
                )),
                Case::UnexpectedEventResponse => assert!(matches!(
                    kind,
                    BrokenConnectionErrorKind::CqlEventHandlingError(
                        CqlEventHandlingError::UnexpectedResponse(_)
                    )
                )),
                Case::Duplicate => assert!(
                    matches!(kind, BrokenConnectionErrorKind::UnexpectedStreamId(actual) if *actual == id)
                ),
                Case::Unsolicited => assert!(matches!(
                    kind,
                    BrokenConnectionErrorKind::UnexpectedStreamId(i16::MAX)
                )),
            }
        }
    }
}

#[tokio::test]
async fn response_racing_shutdown_has_one_winner() {
    crate::test_utils::setup_tracing();
    let streams = StreamSlots::new();
    let (id, mut waiter) = waiting(&streams);
    let wakes = register(&mut waiter);
    let wire = frame(id, ResponseOpcode::Result, VOID);
    let barrier = std::sync::Barrier::new(2);
    let error = std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            streams.fail_all(&BrokenConnectionErrorKind::ChannelError.into());
        });
        barrier.wait();
        Connection::reader(wire.as_slice(), &streams, None, &NO_COMPRESSION)
            .now_or_never()
            .unwrap()
            .unwrap_err()
    });
    streams.fail_all(&BrokenConnectionErrorKind::UnexpectedStreamId(id).into());
    assert_eq!(wakes.0.load(Relaxed), 1);
    match error.downcast_ref::<BrokenConnectionErrorKind>().unwrap() {
        BrokenConnectionErrorKind::UnexpectedStreamId(actual) if *actual == id => {
            let error = waiter.now_or_never().unwrap().err().unwrap();
            assert!(matches!(
                error.downcast_ref::<BrokenConnectionErrorKind>(),
                Some(BrokenConnectionErrorKind::ChannelError)
            ));
        }
        BrokenConnectionErrorKind::FrameHeaderParseError(FrameHeaderParseError::HeaderIoError(
            _,
        )) => {
            assert_eq!(waiter.now_or_never().unwrap().unwrap().body, VOID);
        }
        other => panic!("unexpected reader error: {other:?}"),
    }
}

#[tokio::test]
async fn body_read_error_does_not_publish_partial_bytes() {
    use std::io::ErrorKind;
    use tokio::io::{AsyncReadExt, ReadBuf};

    struct Reset;
    impl AsyncRead for Reset {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(ErrorKind::ConnectionReset.into()))
        }
    }

    crate::test_utils::setup_tracing();
    let streams = StreamSlots::new();
    let (id, mut waiter) = waiting(&streams);
    let wire = frame(id, ResponseOpcode::Result, VOID);
    let input = wire[..11].chain(Reset);
    let error = Connection::reader(input, &streams, None, &NO_COMPRESSION)
        .now_or_never()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<BrokenConnectionErrorKind>(),
        Some(BrokenConnectionErrorKind::FrameHeaderParseError(
            FrameHeaderParseError::BodyChunkIoError(2, io)
        )) if io.kind() == ErrorKind::ConnectionReset
    ));
    assert!(poll!(&mut waiter).is_pending());
}

#[tokio::test]
async fn handshake_and_event_reader_share_the_accepted_compressor() {
    use crate::cluster::node::ResolvedContactPoint;
    use crate::frame::{compress_append, flag};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    async fn request(peer: &mut TcpStream, opcode: u8, compressed: bool) -> (i16, Vec<u8>) {
        let mut header = [0; 9];
        peer.read_exact(&mut header).await.unwrap();
        assert_eq!(header[0], 4);
        assert_eq!(header[1] & flag::COMPRESSION != 0, compressed);
        assert_eq!(header[4], opcode);
        let mut body = vec![0; u32::from_be_bytes(header[5..].try_into().unwrap()) as usize];
        peer.read_exact(&mut body).await.unwrap();
        (i16::from_be_bytes([header[2], header[3]]), body)
    }

    fn encoded(id: i16, op: ResponseOpcode, body: &[u8], codec: Compression) -> Vec<u8> {
        let mut wire = Vec::new();
        compress_append(body, codec, &mut wire).unwrap();
        let mut bytes = frame(id, op, &wire);
        bytes[1] = flag::COMPRESSION;
        bytes
    }

    crate::test_utils::setup_tracing();
    for codec in [Compression::Lz4, Compression::Snappy] {
        for accepted in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (tx, mut rx) = mpsc::channel(1);
            let config = HostConnectionConfig {
                compression: Some(codec),
                keepalive_interval: None,
                event_sender: Some((tx, vec![EventType::StatusChange])),
                ..Default::default()
            };
            let server = async {
                let (mut peer, _) = listener.accept().await.unwrap();
                let (id, _) = request(&mut peer, 5, false).await;
                let mut options = HashMap::new();
                if accepted {
                    options.insert("COMPRESSION".to_owned(), vec![codec.as_str().to_owned()]);
                }
                let mut body = Vec::new();
                crate::frame::types::write_string_multimap(&options, &mut body).unwrap();
                peer.write_all(&frame(id, ResponseOpcode::Supported, &body))
                    .await
                    .unwrap();
                let (id, body) = request(&mut peer, 1, false).await;
                let startup = crate::frame::types::read_string_map(&mut &body[..]).unwrap();
                assert_eq!(
                    startup.get("COMPRESSION").map(String::as_str),
                    accepted.then_some(codec.as_str())
                );
                let ready = if accepted {
                    encoded(id, ResponseOpcode::Ready, &[], codec)
                } else {
                    frame(id, ResponseOpcode::Ready, &[])
                };
                peer.write_all(&ready).await.unwrap();
                let (id, _) = request(&mut peer, 11, accepted).await;
                peer.write_all(&frame(id, ResponseOpcode::Ready, &[]))
                    .await
                    .unwrap();
                peer.write_all(&encoded(-1, ResponseOpcode::Event, STATUS, codec))
                    .await
                    .unwrap();
                peer
            };
            let client = async {
                let endpoint = UntranslatedEndpoint::ContactPoint(ResolvedContactPoint { address });
                let (_connection, error) = open_connection(&endpoint, None, &config).await.unwrap();
                if accepted {
                    assert!(rx.recv().await.is_some());
                } else {
                    let ConnectionError::BrokenConnection(e) = error.await.unwrap() else {
                        panic!("expected a connection error")
                    };
                    assert!(matches!(e.downcast_ref::<BrokenConnectionErrorKind>(),
                        Some(BrokenConnectionErrorKind::CqlEventHandlingError(
                            CqlEventHandlingError::BodyExtensionParseError(
                                crate::frame::frame_errors::FrameBodyExtensionsParseError::NoCompressionNegotiated
                            )
                        ))));
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(server, client)
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn malformed_payload_fails_only_the_matching_request() {
    let streams = StreamSlots::new();
    let (a, first) = waiting(&streams);
    let (b, second) = waiting(&streams);
    let mut wire = frame(a, ResponseOpcode::Result, &[0]);
    wire.extend(frame(b, ResponseOpcode::Result, VOID));
    let mut input = wire.as_slice();
    let _ = Connection::reader(&mut input, &streams, None, &NO_COMPRESSION).await;
    let parse = |task| Connection::parse_response(task, None, &Default::default(), None);
    assert!(matches!(
        parse(first.await.unwrap()),
        Err(ResponseParseError::CqlResponseParseError(_))
    ));
    assert!(matches!(
        parse(second.await.unwrap()).unwrap().response,
        Response::Result(result::Result::Void)
    ));
}
