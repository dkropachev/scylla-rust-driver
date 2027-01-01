//! Generation labels belong to the scripted peer. The reader only sees CQL bytes.

use super::{BrokenConnectionErrorKind, ResponseFuture, StreamSlots, SubmitChannel};
use crate::errors::BrokenConnectionError;
use crate::frame::response::Response;
use crate::network::connection::Connection;
use futures::future::LocalBoxFuture;
use futures::poll;
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, DuplexStream};

static NO_COMPRESSION: std::sync::OnceLock<crate::client::Compression> = std::sync::OnceLock::new();

// v4 SUPPORTED, stream 0, one CQL_VERSION entry with one string value.
const SUPPORTED: &[u8] = b"\x84\0\0\0\x06\0\0\0\x18\0\x01\0\x0bCQL_VERSION\0\x01\0\x053.0.0";

struct Peer<'a> {
    wire: DuplexStream,
    reader: LocalBoxFuture<'a, Result<(), BrokenConnectionError>>,
}

impl<'a> Peer<'a> {
    fn new(streams: &'a StreamSlots) -> Self {
        let (wire, rx) = tokio::io::duplex(SUPPORTED.len());
        Self {
            wire,
            reader: Box::pin(Connection::reader(rx, streams, None, &NO_COMPRESSION)),
        }
    }

    async fn send(&mut self, frame: &[u8]) {
        self.wire.write_all(frame).await.unwrap();
        // Dispatch the complete frame and stop at the next header read.
        assert!(poll!(&mut self.reader).is_pending());
    }
}

async fn expect_supported(mut response: ResponseFuture<'_>) {
    let Poll::Ready(Ok(frame)) = poll!(&mut response) else {
        panic!("expected immediate delivery");
    };
    assert_eq!(frame.params.stream, 0);
    let parsed = Connection::parse_response(frame, None, &Default::default(), None).unwrap();
    let Response::Supported(supported) = parsed.response else {
        panic!("expected SUPPORTED");
    };
    assert_eq!(supported.options["CQL_VERSION"], ["3.0.0"]);
}

#[tokio::test(start_paused = true)]
async fn fresh_reply_and_duplicate_are_indistinguishable_after_reuse() {
    crate::test_utils::setup_tracing();
    let streams = StreamSlots::new();
    let mut channel = SubmitChannel::new();
    let mut peer = Peer::new(&streams);

    let first = channel.submit(&streams, 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .is_err()
    );
    let mut neighbor = channel.submit(&streams, 1);
    peer.send(SUPPORTED).await; // First request's ordinary late reply retires its orphan.
    assert!(poll!(&mut neighbor).is_pending());

    let replacement = channel.submit(&streams, 0);
    // One observable execution has two possible explanations. This exact
    // frame is both a valid fresh reply and a byte-for-byte replay of the old one.
    peer.send(SUPPORTED).await;
    expect_supported(replacement).await;
    assert!(poll!(&mut neighbor).is_pending());
}

#[tokio::test(start_paused = true)]
async fn premature_timeout_release_misdelivers_even_without_duplicates() {
    crate::test_utils::setup_tracing();
    use super::super::SlotState;

    let streams = StreamSlots::new();
    let mut channel = SubmitChannel::new();
    let mut peer = Peer::new(&streams);
    let first = channel.submit(&streams, 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .is_err()
    );

    // Negative control. Simulate a cleanup policy that recycles the ID on
    // timeout alone, before any response has arrived.
    {
        let mut slot = streams.slot(0).unwrap().lock().unwrap();
        assert!(matches!(*slot, SlotState::Orphaned));
        streams.orphans.lock().unwrap().remove(0);
        *slot = SlotState::Free;
    }
    streams.release(0);

    let replacement = channel.submit(&streams, 0);
    peer.send(SUPPORTED).await; // The peer only answered the first request.
    expect_supported(replacement).await;
}

#[tokio::test]
async fn old_connection_cannot_resolve_the_replacement_connection() {
    crate::test_utils::setup_tracing();
    let new = StreamSlots::new();
    let mut new_channel = SubmitChannel::new();
    let mut new_peer = Peer::new(&new);
    let mut replacement;
    {
        let old = StreamSlots::new();
        let mut old_peer = Peer::new(&old);
        drop(SubmitChannel::new().submit(&old, 0));
        old.fail_all(&BrokenConnectionErrorKind::ChannelError.into());

        replacement = new_channel.submit(&new, 0);
        old_peer.send(SUPPORTED).await; // Already in flight on the old reader.
        assert!(poll!(&mut replacement).is_pending());
    }
    assert!(poll!(&mut replacement).is_pending());
    new_peer.send(SUPPORTED).await;
    expect_supported(replacement).await;
}
