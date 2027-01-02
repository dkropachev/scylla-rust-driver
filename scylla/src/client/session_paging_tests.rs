//! Exercise the real first-page, worker and typed stream paths against a
//! scripted peer. The script advances by request number, never by token.

use super::Session;
use crate::client::PoolSize;
use crate::client::session_builder::SessionBuilder;
use crate::errors::{DbError, NextPageError, NextRowError, RequestAttemptError, RequestError};
use crate::frame::protocol_features::ProtocolFeatures;
use crate::frame::request::Request;
use crate::frame::response::result::{ColumnSpec, ColumnType, NativeType, TableSpec};
use crate::frame::types::Consistency;
use crate::policies::retry::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};
use crate::statement::Statement;
use crate::test_utils::{dry_mode_handshake_rules, setup_tracing};
use futures::StreamExt;
use scylla_proxy::{
    Condition, Node, Proxy, Reaction as _, RequestFrame, RequestOpcode, RequestReaction,
    RequestRule, ResponseFrame, RunningProxy, TargetShard,
};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

const SELECT: &str = "SELECT v FROM ks.paging";
const PREPARED: &str = "SELECT v FROM ks.paging WHERE k = ?";
const LIMIT: Duration = Duration::from_secs(10);
type Requests = mpsc::UnboundedReceiver<(RequestFrame, Option<TargetShard>)>;

fn spec(name: &'static str) -> ColumnSpec<'static> {
    ColumnSpec::borrowed(
        name,
        ColumnType::Native(NativeType::Int),
        TableSpec::borrowed("ks", "paging"),
    )
}

fn page(rows: &'static [i32], next: Option<&'static [u8]>) -> RequestReaction {
    RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
        ResponseFrame::forged_rows(frame.params, &[spec("v")], rows.iter().map(|&v| (v,)), next)
            .unwrap()
    }))
}

async fn peer(script: Vec<RequestReaction>) -> (Session, RunningProxy, Requests) {
    peer_with_pool(script, PoolSize::default()).await
}

async fn peer_with_pool(
    script: Vec<RequestReaction>,
    pool_size: PoolSize,
) -> (Session, RunningProxy, Requests) {
    setup_tracing();
    let address = SocketAddr::new(
        scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
        9042,
    );
    let (tx, requests) = mpsc::unbounded_channel();
    let mut rules = dry_mode_handshake_rules();
    rules.push(RequestRule(
        Condition::RequestOpcode(RequestOpcode::Prepare).and(Condition::BodyContainsCaseSensitive(
            PREPARED.as_bytes().into(),
        )),
        RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
            ResponseFrame::forged_prepared(frame.params, b"id", &[spec("k")], &[spec("v")]).unwrap()
        })),
    ));
    for reaction in script {
        rules.push(RequestRule(
            Condition::any([
                Condition::RequestOpcode(RequestOpcode::Query).and(
                    Condition::BodyContainsCaseSensitive(SELECT.as_bytes().into()),
                ),
                Condition::RequestOpcode(RequestOpcode::Execute),
            ])
            .and(Condition::TrueForLimitedTimes(1)),
            reaction.with_feedback_when_performed(tx.clone()),
        ));
    }
    rules.push(RequestRule(
        Condition::any([
            Condition::RequestOpcode(RequestOpcode::Query),
            Condition::RequestOpcode(RequestOpcode::Prepare),
            Condition::RequestOpcode(RequestOpcode::Execute),
        ]),
        RequestReaction::forge().server_error(),
    ));
    let proxy = Proxy::builder()
        .with_node(
            Node::builder()
                .proxy_address(address)
                .request_rules(rules)
                .build_dry_mode()
                .expect("valid test node"),
        )
        .build()
        .run()
        .await
        .unwrap();
    let session = SessionBuilder::new()
        .known_node_addr(address)
        .pool_size(pool_size)
        .build()
        .await
        .unwrap();
    (session, proxy, requests)
}

async fn check(requests: &mut Requests, prepared: bool, token: Option<&[u8]>) -> Consistency {
    let (frame, _) = timeout(LIMIT, requests.recv()).await.unwrap().unwrap();
    let params = match frame.deserialize(&ProtocolFeatures::default()).unwrap() {
        Request::Query(q) if !prepared => {
            assert_eq!(q.contents, SELECT);
            q.parameters
        }
        Request::Execute(e) if prepared => {
            assert_eq!(e.id.as_ref(), b"id");
            let mut values = e.parameters.values.iter();
            assert_eq!(
                values.next().unwrap().as_value().unwrap(),
                42_i32.to_be_bytes()
            );
            assert!(values.next().is_none());
            drop(values);
            e.parameters
        }
        _ => panic!("changed page operation"),
    };
    assert_eq!(
        params.paging_state.as_bytes_slice().map(AsRef::as_ref),
        token
    );
    params.consistency
}

#[tokio::test]
async fn opaque_tokens_and_empty_pages_preserve_server_order() {
    for prepared in [false, true] {
        let a = Some(&b"\0\xff"[..]);
        let b = Some(&b"b"[..]);
        let empty = Some(&b""[..]);
        let (session, _proxy, mut requests) = peer(vec![
            page(&[], a),
            page(&[11], b),
            page(&[], b),
            page(&[11, -9], empty),
            page(&[77], None),
        ])
        .await;
        let pager = if prepared {
            let prepared = session.prepare(PREPARED).await.unwrap();
            session.execute_iter(prepared, (42_i32,)).await.unwrap()
        } else {
            session.query_iter(SELECT, ()).await.unwrap()
        };
        let mut rows = pager.rows_stream::<(i32,)>().unwrap();
        for expected in [11, 11, -9, 77] {
            assert_eq!(
                timeout(LIMIT, rows.next()).await.unwrap().unwrap().unwrap(),
                (expected,)
            );
        }
        assert!(timeout(LIMIT, rows.next()).await.unwrap().is_none());
        assert_eq!(rows.request_coordinators().count(), 5);
        for token in [None, a, b, b, empty] {
            check(&mut requests, prepared, token).await;
        }
    }
}

#[tokio::test]
async fn prefetched_failure_follows_buffered_rows_once() {
    let (session, _proxy, mut requests) = peer(vec![
        page(&[3], Some(b"one")),
        page(&[2, 1], Some(b"two")),
        RequestReaction::forge_with_error_and_message(DbError::Invalid, Some("last".into())),
    ])
    .await;
    let mut rows = session
        .query_iter(SELECT, ())
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();
    // Leave page one unread until the third request has reached the peer.
    check(&mut requests, false, None).await;
    check(&mut requests, false, Some(b"one")).await;
    check(&mut requests, false, Some(b"two")).await;
    for expected in [3, 2, 1] {
        assert_eq!(
            timeout(LIMIT, rows.next()).await.unwrap().unwrap().unwrap(),
            (expected,)
        );
    }
    assert!(matches!(
        timeout(LIMIT, rows.next()).await.unwrap(),
        Some(Err(NextRowError::NextPageError(NextPageError::RequestFailure(
            RequestError::LastAttemptError(RequestAttemptError::DbError(DbError::Invalid, msg))
        )))) if msg == "last"
    ));
    assert!(timeout(LIMIT, rows.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn blocked_page_delivery_holds_no_request_admission() {
    let (session, _proxy, mut requests) = peer(vec![
        page(&[1], Some(b"a")),
        page(&[2], Some(b"b")),
        page(&[3], Some(b"c")),
    ])
    .await;
    let mut rows = session
        .query_iter(SELECT, ())
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();
    // Page 1 is still unread. Page 2 holds the only slot and page 3
    // finishes fetching but cannot be published yet.
    check(&mut requests, false, None).await;
    check(&mut requests, false, Some(b"a")).await;
    check(&mut requests, false, Some(b"b")).await;
    timeout(LIMIT, session.shutdown()).await.unwrap();
    assert_eq!(session.in_flight.count(), 0);
    assert_eq!(session.background_tasks.len(), 0);
    for value in 1..=3 {
        assert_eq!(
            timeout(LIMIT, rows.next()).await.unwrap().unwrap().unwrap(),
            (value,)
        );
    }
    assert!(matches!(
        timeout(LIMIT, rows.next()).await.unwrap(),
        Some(Err(NextRowError::NextPageError(
            NextPageError::SessionShutDown(_)
        )))
    ));
    assert!(timeout(LIMIT, rows.next()).await.unwrap().is_none());
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn dropping_unread_stream_aborts_pending_prefetch() {
    let (session, _proxy, mut requests) = peer(vec![
        page(&[5], Some(b"next")),
        page(&[6], Some(b"later")),
        RequestReaction::drop_frame(),
    ])
    .await;
    let mut query = Statement::new(SELECT);
    query.set_request_timeout(Some(10 * LIMIT));
    let rows = session
        .query_iter(query, ())
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();
    check(&mut requests, false, None).await;
    check(&mut requests, false, Some(b"next")).await;
    check(&mut requests, false, Some(b"later")).await;
    assert_eq!(session.in_flight.count(), 1);
    drop(rows);
    // Do not close the session or send a reply. The worker abort alone
    // must release the request guard well before the statement timeout.
    timeout(LIMIT, async {
        while session.in_flight.count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropped pager retained its in-flight guard");
}

#[tokio::test]
async fn force_closes_the_transport_of_an_admitted_page() {
    let (session, _proxy, mut requests) = peer(vec![
        page(&[1], Some(b"next")),
        RequestReaction::drop_frame(),
    ])
    .await;
    let mut query = Statement::new(SELECT);
    query.set_request_timeout(Some(10 * LIMIT));
    let mut stream = session
        .query_iter(query, ())
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();
    check(&mut requests, false, None).await;
    check(&mut requests, false, Some(b"next")).await;
    let mut drain = std::pin::pin!(session.shutdown());
    assert!(futures::poll!(drain.as_mut()).is_pending());
    timeout(LIMIT, session.shutdown_forced()).await.unwrap();
    timeout(LIMIT, drain).await.unwrap();
    assert_eq!(session.in_flight.count(), 0);
    // Preserve the buffered row. The next fetch had already passed admission.
    assert_eq!(stream.next().await.unwrap().unwrap(), (1,));
    assert!(matches!(
        timeout(LIMIT, stream.next()).await.unwrap(),
        Some(Err(NextRowError::NextPageError(
            NextPageError::RequestFailure(_)
        )))
    ));
    assert!(timeout(LIMIT, stream.next()).await.unwrap().is_none());
}

/// Spend exactly one retry across all pages. A second disconnect is
/// terminal, even though the worker starts a fresh policy per page.
#[derive(Clone, Debug, Default)]
struct RetryDisconnect(Arc<AtomicUsize>);

impl RetryPolicy for RetryDisconnect {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(self.clone())
    }
}

impl RetrySession for RetryDisconnect {
    fn decide_should_retry(&mut self, info: RequestInfo<'_>) -> RetryDecision {
        assert!(info.is_idempotent);
        assert_eq!(info.consistency, Consistency::One);
        assert!(matches!(
            info.error,
            RequestAttemptError::BrokenConnectionError(_)
        ));
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            RetryDecision::RetrySameTarget(Some(Consistency::Quorum))
        } else {
            RetryDecision::DontRetry
        }
    }

    fn reset(&mut self) {}
}

#[tokio::test]
async fn prepared_page_retries_after_disconnect_and_releases_admission() {
    for force in [false, true] {
        timeout(LIMIT, async {
            // Leave a live peer connection for the retry. Its successful
            // EXECUTE must arrive on a different socket from the lost one.
            let (session, _proxy, mut requests) = peer_with_pool(
                vec![
                    page(&[], Some(b"opaque")),
                    RequestReaction::drop_connection(),
                    page(&[9], Some(b"")),
                    RequestReaction::drop_frame(),
                ],
                PoolSize::PerHost(NonZeroUsize::new(2).unwrap()),
            )
            .await;
            let state = session.get_cluster_state();
            let [node] = state.get_nodes_info() else {
                panic!("expected one node")
            };
            let original = loop {
                let members = node.get_working_connections().unwrap();
                if members.len() == 2 {
                    break members;
                }
                tokio::task::yield_now().await;
            };
            let mut prepared = session.prepare(PREPARED).await.unwrap();
            let retries = RetryDisconnect::default();
            prepared.set_retry_policy(Some(Arc::new(retries.clone())));
            prepared.set_is_idempotent(true);
            prepared.set_consistency(Consistency::One);
            prepared.set_request_timeout(Some(10 * LIMIT));
            let mut rows = session
                .execute_iter(prepared, (42_i32,))
                .await
                .unwrap()
                .rows_stream::<(i32,)>()
                .unwrap();
            assert_eq!(rows.next().await.unwrap().unwrap(), (9,));
            assert_eq!(rows.request_coordinators().count(), 2);
            for (token, level) in [
                (None, Consistency::One),
                (Some(&b"opaque"[..]), Consistency::One),
                (Some(&b"opaque"[..]), Consistency::Quorum),
                (Some(&b""[..]), Consistency::One),
            ] {
                assert_eq!(check(&mut requests, true, token).await, level);
            }
            assert_eq!(retries.0.load(Ordering::SeqCst), 1);
            // Observe refill of the same node after one original Arc is
            // evicted. Holding both original Arcs prevents address reuse.
            loop {
                let live = node.get_working_connections().unwrap();
                if live.len() == 2 {
                    assert_eq!(
                        live.iter()
                            .filter(|c| original.iter().any(|old| Arc::ptr_eq(c, old)))
                            .count(),
                        1
                    );
                    break;
                }
                tokio::task::yield_now().await;
            }
            drop(original);
            assert_eq!(session.in_flight.count(), 1);
            let mut drain = pin!(session.shutdown());
            assert!(futures::poll!(drain.as_mut()).is_pending());
            if force {
                session.shutdown_forced().await;
                assert!(matches!(
                    rows.next().await,
                    Some(Err(NextRowError::NextPageError(
                        NextPageError::RequestFailure(RequestError::LastAttemptError(
                            RequestAttemptError::BrokenConnectionError(_)
                        ))
                    )))
                ));
                assert!(rows.next().await.is_none());
                assert_eq!(retries.0.load(Ordering::SeqCst), 2);
            } else {
                drop(rows);
            }
            drain.await;
            assert_eq!(session.in_flight.count(), 0);
            assert_eq!(session.background_tasks.len(), 0);
            assert!(!node.is_connected());
            assert!(requests.try_recv().is_err());
        })
        .await
        .expect("paged operation stalled");
    }
}

#[tokio::test(start_paused = true)]
async fn timeout_callback_uses_the_supplied_pointer_and_retains_the_duration() {
    use super::{ExecutionLimits, PagerExecutionError, pager_timeout};
    use std::future::{pending, ready};

    static CALLS: AtomicUsize = AtomicUsize::new(0);
    fn count(duration: Duration) -> Duration {
        CALLS.fetch_add(1, Ordering::SeqCst);
        duration
    }

    let limit = Duration::from_millis(123);
    let limits = ExecutionLimits {
        max_request_duration: Some(limit),
        ..Default::default()
    };
    assert_eq!(limits.run(ready(Ok(7)), count).await, Ok(7));
    assert_eq!(CALLS.load(Ordering::SeqCst), 0);
    assert_eq!(limits.run::<(), _>(pending(), count).await, Err(limit));
    assert_eq!(CALLS.load(Ordering::SeqCst), 1);
    assert!(matches!(
        limits.run::<(), _>(pending(), pager_timeout).await,
        Err(PagerExecutionError::NextPageError(
            NextPageError::RequestFailure(RequestError::RequestTimeout(actual))
        )) if actual == limit
    ));
}
