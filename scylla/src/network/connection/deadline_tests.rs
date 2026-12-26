//! Run the ordinary request runner and real submission futures. The test controls
//! the writer queue and acts as the reader, so no real I/O races paused time.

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
    let metrics = Arc::new(Metrics::new());
    let params = RequestExecutionParams::new_for_session_apis(
        &statement.config,
        &profile.0,
        &metrics,
        RequestPaging::Unpaged,
    );
    let span = RequestSpan::new_query(&statement.contents);
    let serial = params.serial_consistency;
    let request = Request {
        params,
        routing_info: RoutingInfo::default(),
        span: &span,
        run_once: async |conn: Arc<Connection>, consistency| {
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
    request
        .run_request_no_side_effects(&mut plan)
        .await
        .map(|_| ())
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
async fn ready_response_wins_at_expiry_and_no_timeout_waits() {
    for timeout in [Some(LIMIT), None] {
        let (connection, mut queue) = fixture();
        let mut request = Box::pin(run(&connection, None, timeout, false));
        assert!(poll!(&mut request).is_pending());
        let id = submitted(&mut queue);
        advance(LIMIT).await;
        if timeout.is_none() {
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
