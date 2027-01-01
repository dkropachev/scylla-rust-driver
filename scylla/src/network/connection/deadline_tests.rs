//! Run the ordinary request runner and real submission futures. Each test controls
//! the writer queue and acts as the reader, or uses an in-memory proxy to
//! exercise both sides of the router without real I/O racing paused time.

use super::*;
use crate::client::execution_profile::ExecutionProfile;
use crate::client::{Request, RequestExecutionParams, RequestPaging, SingleConnectionTarget};
use crate::errors::RequestError;
use crate::observability::driver_tracing::RequestSpan;
use crate::observability::metrics::Metrics;
use crate::policies::load_balancing::RoutingInfo;
use crate::policies::speculative_execution::SimpleSpeculativeExecutionPolicy;
use futures::poll;
use tokio::time::advance;

mod consistency;
mod cooperative;
mod execution_limits;
mod nested;
mod poll_budget;
mod retry_accounting;

const LIMIT: Duration = Duration::from_secs(10);

fn fixture() -> (Arc<Connection>, mpsc::Receiver<SerializedRequest>) {
    let (submit_channel, receiver) = mpsc::channel(1);
    let connection = Connection {
        _worker_handle: TaskHandle::untracked(tokio::spawn(std::future::pending())),
        connect_address: "127.0.0.1:9042".parse().unwrap(),
        config: HostConnectionConfig::default(),
        features: Default::default(),
        router_handle: Arc::new(RouterHandle {
            submit_channel,
            streams: StreamSlots::new(),
            keepalive_hint: Notify::new(),
            compression: std::sync::OnceLock::new(),
        }),
        socket: None,
    };
    (Arc::new(connection), receiver)
}

async fn run(
    connection: &Arc<Connection>,
    statement_timeout: Option<Duration>,
    profile_timeout: Option<Duration>,
    speculative: bool,
) -> Result<(), RequestError> {
    let mut statement = Statement::new("INSERT INTO t (k) VALUES (1)");
    statement.set_request_timeout(statement_timeout);
    statement.set_is_idempotent(true);
    let mut builder = ExecutionProfile::builder().request_timeout(profile_timeout);
    if speculative {
        builder = builder.speculative_execution_policy(Some(Arc::new(
            SimpleSpeculativeExecutionPolicy {
                max_retry_count: 1,
                retry_interval: LIMIT / 2,
            },
        )));
    }
    let plan = (0..2).map(|_| SingleConnectionTarget::new(connection.clone()));
    run_with_plan(statement, builder.build(), plan).await
}

mod ambiguous_writes;

async fn run_with_plan(
    statement: Statement,
    profile: ExecutionProfile,
    mut plan: impl Iterator<Item = SingleConnectionTarget>,
) -> Result<(), RequestError> {
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let params = RequestExecutionParams::new_for_session_apis(
        &statement.config,
        &profile.0,
        &metrics,
        RequestPaging::Unpaged,
    );
    let span = RequestSpan::new_query(&statement.contents);
    let serial = params.serial_consistency;
    let request = Request {
        attempts: Default::default(),
        params,
        routing_info: RoutingInfo::default(),
        span: &span,
        run_once: async |conn: Arc<Connection>, consistency, _| {
            conn.query_raw_with_consistency(
                &statement,
                consistency,
                serial,
                None,
                PagingState::start(),
            )
            .await
            .and_then(QueryResponse::into_non_error_query_response)
        },
    };
    let result = request.run_request_no_side_effects(&mut plan).await;
    // Count a timeout only if the caller actually observes it. A ready
    // sibling can still win when another fiber is refused a retry.
    #[cfg(feature = "metrics")]
    assert_eq!(
        metrics.get_request_timeouts(),
        u64::from(matches!(result, Err(RequestError::RequestTimeout(_))))
    );
    result.map(|_| ())
}

fn submitted(queue: &mut mpsc::Receiver<SerializedRequest>) -> i16 {
    let frame = queue.try_recv().unwrap();
    i16::from_be_bytes(frame.get_data()[2..4].try_into().unwrap())
}

fn reply(connection: &Connection, stream: i16) {
    let response = TaskResponse {
        params: FrameParams::default(),
        opcode: ResponseOpcode::Result,
        body: Bytes::from_static(&[0, 0, 0, 1]), // RESULT VOID
    };
    assert!(connection.router_handle.streams.complete(stream, response));
}

#[tokio::test(start_paused = true)]
async fn statement_deadline_cancels_queue_wait() {
    let (connection, mut queue) = fixture();
    let router = &connection.router_handle;
    let permit = router.submit_channel.try_reserve().unwrap();
    let mut request = Box::pin(run(&connection, Some(LIMIT), Some(2 * LIMIT), false));
    assert!(poll!(&mut request).is_pending());
    advance(LIMIT / 2).await;
    assert!(poll!(&mut request).is_pending());
    advance(LIMIT / 2).await;
    assert!(matches!(
        poll!(&mut request),
        std::task::Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
    ));
    drop(permit);
    assert!(router.submit_channel.try_reserve().is_ok());
    assert!(queue.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn profile_deadline_cancels_both_fibers_and_late_replies_retire_them() {
    let (connection, mut queue) = fixture();
    let mut request = Box::pin(run(&connection, None, Some(LIMIT), true));
    assert!(poll!(&mut request).is_pending());
    let first = submitted(&mut queue);
    advance(LIMIT / 2).await;
    assert!(poll!(&mut request).is_pending());
    let second = submitted(&mut queue);
    assert_ne!(first, second);
    advance(LIMIT / 2).await;
    assert!(matches!(
        poll!(&mut request),
        std::task::Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
    ));
    advance(2 * OLD_AGE_ORPHAN_THRESHOLD).await;
    let streams = &connection.router_handle.streams;
    assert_eq!(streams.old_orphans_count(), 2);
    reply(&connection, second);
    assert_eq!(streams.old_orphans_count(), 1);
    reply(&connection, first);
    assert_eq!(streams.old_orphans_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn zero_timeout_still_polls_the_original_attempt() {
    let (connection, mut queue) = fixture();
    assert!(matches!(
        run(&connection, None, Some(Duration::ZERO), true).await,
        Err(RequestError::RequestTimeout(Duration::ZERO))
    ));
    let first = submitted(&mut queue);
    assert!(queue.try_recv().is_err());
    reply(&connection, first);
}

#[tokio::test(start_paused = true)]
async fn ready_response_wins_at_expiry_and_no_timeout_waits() {
    for timeout in [Some(LIMIT), Some(Duration::MAX), None] {
        let (connection, mut queue) = fixture();
        let mut request = Box::pin(run(&connection, None, timeout, false));
        assert!(poll!(&mut request).is_pending());
        let id = submitted(&mut queue);
        advance(LIMIT).await;
        if timeout != Some(LIMIT) {
            advance(Duration::from_secs(3600)).await;
            assert!(poll!(&mut request).is_pending());
        }
        reply(&connection, id);
        assert!(matches!(
            poll!(&mut request),
            std::task::Poll::Ready(Ok(()))
        ));
    }
}

/// Play the same INSERT against a silent peer or one that acknowledges it late.
/// Feedback is a test-only observation. The driver sees only the eventual reply.
async fn silent_prefix(timeout: Option<Duration>, reply_late: bool) -> scylla_proxy::RequestFrame {
    use crate::cluster::node::ResolvedContactPoint;
    use crate::test_utils::dry_mode_handshake_rules;
    use scylla_proxy::{
        Condition, Node, Proxy, Reaction, RequestFrame, RequestOpcode, RequestReaction,
        RequestRule, ResponseFrame,
    };

    let address = SocketAddr::new(
        scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
        9042,
    );
    let (tx, mut received) = mpsc::unbounded_channel();
    let reaction = if reply_late {
        RequestReaction::forge_response_with_delay(
            2 * LIMIT,
            Arc::new(|frame: RequestFrame| ResponseFrame::forged_void(frame.params)),
        )
    } else {
        RequestReaction::drop_frame()
    };
    let mut rules = dry_mode_handshake_rules();
    rules.push(RequestRule(
        Condition::RequestOpcode(RequestOpcode::Query),
        reaction.with_feedback_when_performed(tx),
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
    let (connection, mut failure) = open_connection(
        &UntranslatedEndpoint::ContactPoint(ResolvedContactPoint { address }),
        None,
        &HostConnectionConfig {
            keepalive_interval: None,
            transport_factory: Some(proxy.transport_factory()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let connection = Arc::new(connection);
    let streams = &connection.router_handle.streams;
    let mut request = Box::pin(run(&connection, None, timeout, false));
    assert!(poll!(&mut request).is_pending());
    let (frame, _) = tokio::time::timeout(LIMIT / 2, received.recv())
        .await
        .expect("the peer must receive the query before expiry")
        .unwrap();

    assert!(poll!(&mut request).is_pending());
    advance(LIMIT).await;
    if timeout.is_some() {
        assert!(matches!(
            poll!(&mut request),
            std::task::Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
        ));
        advance(2 * OLD_AGE_ORPHAN_THRESHOLD).await;
        assert_eq!(streams.old_orphans_count(), 1);
    } else {
        assert!(poll!(&mut request).is_pending());
    }

    // Let the proxy and reader run at intermediate timer ticks before
    // observing the late result. A single advance can outrun those tasks.
    tokio::time::sleep(3 * LIMIT).await;
    if timeout.is_some() {
        assert_eq!(streams.old_orphans_count(), usize::from(!reply_late));
    } else if reply_late {
        assert!(matches!(
            poll!(&mut request),
            std::task::Poll::Ready(Ok(()))
        ));
    } else {
        assert!(poll!(&mut request).is_pending());
    }
    assert!(received.is_empty(), "unexpected additional query");
    assert!(poll!(&mut failure).is_pending());
    proxy.finish().await.unwrap();
    frame
}

#[tokio::test(start_paused = true)]
async fn silent_peer_and_late_success_share_the_same_deadline_outcome() {
    crate::test_utils::setup_tracing();
    for timeout in [None, Some(LIMIT)] {
        let silent = silent_prefix(timeout, false).await;
        let delayed = silent_prefix(timeout, true).await;
        assert_eq!(silent, delayed);
    }
}

#[tokio::test]
async fn setup_handoff_observes_failure_before_receiver_notification() {
    let (connection, _queue) = fixture();
    let (_send, receiver) = tokio::sync::oneshot::channel();
    let connection = Arc::into_inner(connection).unwrap();
    let error = BrokenConnectionErrorKind::UnexpectedStreamId(42).into();
    // This is the point in the router between fail_all and error_sender.send.
    connection.router_handle.streams.fail_all(&error);
    let Err(ConnectionError::BrokenConnection(observed)) = finish_setup(connection, receiver)
    else {
        panic!("handed off a connection after failure publication");
    };
    assert!(matches!(
        observed.downcast_ref::<BrokenConnectionErrorKind>(),
        Some(BrokenConnectionErrorKind::UnexpectedStreamId(42))
    ));
}
