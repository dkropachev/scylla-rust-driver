//! Check both lock orders at the deadline and drive the real router with a silent peer.

use super::*;
use crate::network::connection::{Connection, ConnectionError, HostConnectionConfig};
use futures::poll;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::time::advance;

const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test(start_paused = true)]
async fn lifetime_does_not_depend_on_the_aggregate_threshold() {
    setup_tracing();
    for count in [1, 1023, 1024, 1025] {
        for policy in [None, Some(LIMIT)] {
            let streams = StreamSlots::new();
            let mut queue = SubmitChannel::new();
            let mut monitor = std::pin::pin!(Connection::orphaner(&streams, policy));
            assert!(poll!(&mut monitor).is_pending());
            for id in 0..count {
                drop(queue.submit(&streams, id));
            }
            advance(Duration::from_secs(2)).await;
            assert_eq!(streams.old_orphans_count(), count as usize);
            if count > 1024 {
                let Poll::Ready(Err(error)) = poll!(&mut monitor) else {
                    panic!("the aggregate monitor must reject 1025 old orphans on this tick");
                };
                assert!(matches!(
                    error.downcast_ref::<BrokenConnectionErrorKind>(),
                    Some(BrokenConnectionErrorKind::TooManyOrphanedStreamIds(1025))
                ));
                continue;
            }
            assert!(poll!(&mut monitor).is_pending());
            advance(Duration::from_secs(3)).await;
            if policy.is_some() {
                let Poll::Ready(Err(error)) = poll!(&mut monitor) else {
                    panic!("expiry must include the deadline");
                };
                assert!(matches!(
                    error.downcast_ref::<BrokenConnectionErrorKind>(),
                    Some(BrokenConnectionErrorKind::OrphanLifetimeExceeded(LIMIT))
                ));
            } else {
                advance(Duration::from_secs(3600)).await;
                assert!(poll!(&mut monitor).is_pending());
            }
            // Neither monitor is allowed to clear a disputed ID.
            drop(queue.submit(&streams, count));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn first_poll_observes_an_existing_orphan_even_at_zero_lifetime() {
    setup_tracing();
    let streams = StreamSlots::new();
    let mut queue = SubmitChannel::new();
    drop(queue.submit(&streams, 0));
    let monitor = streams.expire_orphan(Duration::ZERO);
    let Poll::Ready(Err(error)) = poll!(std::pin::pin!(monitor)) else {
        panic!("zero must not disable expiry");
    };
    assert!(matches!(
        error.downcast_ref::<BrokenConnectionErrorKind>(),
        Some(BrokenConnectionErrorKind::OrphanLifetimeExceeded(
            Duration::ZERO
        ))
    ));
    drop(queue.submit(&streams, 1));
}

#[tokio::test(start_paused = true)]
async fn matching_reply_wins_before_deadline_check_and_reuse_starts_a_new_age() {
    setup_tracing();
    let streams = StreamSlots::new();
    let mut queue = SubmitChannel::new();
    let mut monitor = std::pin::pin!(streams.expire_orphan(LIMIT));
    assert!(poll!(&mut monitor).is_pending());
    drop(queue.submit(&streams, 0));
    assert!(poll!(&mut monitor).is_pending());
    advance(LIMIT / 2).await;
    drop(queue.submit(&streams, 1));
    advance(LIMIT / 2).await;
    assert!(streams.complete(0, task_response(Bytes::new())));
    drop(queue.submit(&streams, 0));
    assert!(poll!(&mut monitor).is_pending());
    advance(LIMIT / 2).await;
    let Poll::Ready(Err(error)) = poll!(&mut monitor) else {
        panic!("a newer orphan must not postpone the oldest deadline");
    };
    streams.fail_all(&error);
    assert_eq!(streams.old_orphans_count(), 2);
    // Shutdown preserves both generations in the old storage.
    assert_eq!(
        streams.used[0].load(std::sync::atomic::Ordering::Acquire),
        3
    );
}

async fn connected() -> (
    Connection,
    crate::network::connection::ErrorReceiver,
    DuplexStream,
) {
    let (io, peer) = tokio::io::duplex(256);
    let (connection, failures) = Connection::new_with_transport(
        io,
        "127.0.0.1:9042".parse().unwrap(),
        HostConnectionConfig {
            orphan_lifetime: Some(LIMIT),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    (connection, failures, peer)
}

fn submit(conn: &Connection) -> ResponseFuture<'_> {
    let handle = &conn.router_handle;
    let frame = SerializedRequest::make(&Options, None, false).unwrap();
    handle
        .submit(handle.submit_channel.try_reserve().unwrap(), frame)
        .unwrap()
}

async fn read_id(peer: &mut DuplexStream) -> i16 {
    let mut bytes = [0; 9];
    peer.read_exact(&mut bytes).await.unwrap();
    i16::from_be_bytes([bytes[2], bytes[3]])
}

#[tokio::test(start_paused = true)]
async fn expiry_fails_waiters_and_replacement_cannot_read_the_old_reply() {
    setup_tracing();
    let (old, failures, mut peer) = connected().await;
    let abandoned = submit(&old);
    let first = read_id(&mut peer).await;
    drop(abandoned);
    let other = submit(&old);
    assert_ne!(read_id(&mut peer).await, first);
    advance(LIMIT).await;
    let error = tokio::time::timeout(Duration::from_secs(1), failures)
        .await
        .unwrap()
        .unwrap();
    let ConnectionError::BrokenConnection(reason) = error else {
        panic!("router did not report a connection error");
    };
    for error in [reason, other.await.err().unwrap()] {
        assert!(matches!(
            error.downcast_ref::<BrokenConnectionErrorKind>(),
            Some(BrokenConnectionErrorKind::OrphanLifetimeExceeded(LIMIT))
        ));
    }
    assert_eq!(old.router_handle.streams.old_orphans_count(), 1);
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    let (fresh, _failures, mut new_peer) = connected().await;
    let mut waiter = submit(&fresh);
    assert_eq!(read_id(&mut new_peer).await, first);
    let [high, low] = first.to_be_bytes();
    let response = [0x84, 0, high, low, 0x08, 0, 0, 0, 4, 0, 0, 0, 1];
    assert!(peer.write_all(&response).await.is_err());
    assert!(poll!(&mut waiter).is_pending());
    new_peer.write_all(&response).await.unwrap();
    assert_eq!(&waiter.await.unwrap().body[..], &[0, 0, 0, 1]);
}
