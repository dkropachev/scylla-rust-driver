//! Two callers page through the same statement on one connection. Only the
//! automatic pager is cancelled. The manual caller must keep its own reply.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, poll};
use scylla::client::PoolSize;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session_builder::SessionBuilder;
use scylla::errors::ExecutionError;
use scylla::frame::response::result::{ColumnSpec, ColumnType, NativeType, TableSpec};
use scylla::response::PagingState;
use scylla::statement::{PageSize, Statement};
use scylla_cql::frame::request::Request;
use scylla_proxy::{
    Condition, Node, Proxy, ProxyError, Reaction as _, RequestFrame, RequestOpcode,
    RequestReaction, RequestRule, ResponseFrame, TargetShard, WorkerError,
};
use tokio::sync::mpsc;

const QUERY: &str = "SELECT v FROM ks.pages";
const AUTO: &[u8] = b"\x00\xff";
const MANUAL: &[u8] = b"\xff\x00";

fn page(value: i32, token: Option<&'static [u8]>) -> RequestReaction {
    RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
        let column = ColumnSpec::borrowed(
            "v",
            ColumnType::Native(NativeType::Int),
            TableSpec::borrowed("ks", "pages"),
        );
        ResponseFrame::forged_rows(frame.params, &[column], [(value,)], token).unwrap()
    }))
}

fn node(
    address: SocketAddr,
    log: mpsc::UnboundedSender<(RequestFrame, Option<TargetShard>)>,
) -> Node {
    let mut rules = vec![
        RequestRule(
            Condition::RequestOpcode(RequestOpcode::Options),
            RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
                ResponseFrame::forged_supported(frame.params, &Default::default()).unwrap()
            })),
        ),
        RequestRule(
            Condition::RequestOpcode(RequestOpcode::Startup)
                .or(Condition::RequestOpcode(RequestOpcode::Register)),
            RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
                ResponseFrame::forged_ready(frame.params)
            })),
        ),
    ];
    // Advance by request number, independently of the continuation bytes.
    let query = Condition::RequestOpcode(RequestOpcode::Query).and(
        Condition::BodyContainsCaseSensitive(QUERY.as_bytes().into()),
    );
    for reaction in [
        page(-7, Some(AUTO)),
        RequestReaction::drop_frame(),
        page(20, Some(MANUAL)),
        page(21, None),
    ] {
        rules.push(RequestRule(
            query.clone().and(Condition::TrueForLimitedTimes(1)),
            reaction.with_feedback_when_performed(log.clone()),
        ));
    }
    rules.push(RequestRule(
        query,
        RequestReaction::forge()
            .invalid()
            .with_feedback_when_performed(log),
    ));
    // No cluster metadata. The session can use the contact point directly.
    rules.push(RequestRule(
        Condition::RequestOpcode(RequestOpcode::Query)
            .or(Condition::RequestOpcode(RequestOpcode::Prepare)),
        RequestReaction::forge().server_error(),
    ));
    Node::new_dry_mode(address, Some(rules))
}

fn check(frame: RequestFrame, expected: Option<&[u8]>) -> i16 {
    let Request::Query(query) = frame.deserialize(&Default::default()).unwrap() else {
        panic!("expected a QUERY");
    };
    assert_eq!(query.contents, QUERY);
    assert_eq!(query.parameters.page_size, Some(1));
    assert_eq!(
        query
            .parameters
            .paging_state
            .as_bytes_slice()
            .map(AsRef::as_ref),
        expected
    );
    frame.params.stream
}

#[tokio::test]
async fn shutdown_preserves_manual_pages_across_prefetch_cancellation() {
    for cancel_first in [false, true] {
        tokio::time::timeout(Duration::from_secs(10), replay(cancel_first))
            .await
            .expect("paging or graceful shutdown stalled");
    }
}

async fn replay(cancel_first: bool) {
    let address = SocketAddr::new(scylla_proxy::get_exclusive_local_address().unwrap(), 9042);
    let (log, mut requests) = mpsc::unbounded_channel();
    let proxy = Proxy::new([node(address, log)]).run().await.unwrap();
    // A request timeout would let a leaked page worker release admission.
    let profile = ExecutionProfile::builder().request_timeout(None).build();
    let session = SessionBuilder::new()
        .known_node_addr(address)
        .pool_size(PoolSize::PerHost(NonZeroUsize::MIN))
        .default_execution_profile_handle(profile.into_handle())
        .build()
        .await
        .unwrap();
    let statement = Statement::new(QUERY).with_page_size(PageSize::new(1).unwrap());
    let mut rows = session
        .query_iter(statement.clone(), ())
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap(), (-7,));
    check(requests.recv().await.unwrap().0, None);
    let stalled = check(requests.recv().await.unwrap().0, Some(AUTO));
    assert!(poll!(rows.next()).is_pending());

    let (first, next) = session
        .query_single_page(statement.clone(), (), PagingState::start())
        .await
        .unwrap();
    assert_ne!(check(requests.recv().await.unwrap().0, None), stalled);
    let peer = Arc::clone(first.request_coordinator().node());
    assert!(peer.is_connected());
    assert_eq!(
        first
            .into_rows_result()
            .unwrap()
            .single_row::<(i32,)>()
            .unwrap(),
        (20,)
    );
    let ControlFlow::Continue(state) = next.into_paging_control_flow() else {
        panic!("missing manual continuation");
    };
    // Park the caller once the proxy has seen the request. The proxy sends
    // feedback before the response. Prefer that observation if both are ready.
    let mut second = pin!(session.query_single_page(statement.clone(), (), state));
    let frame = tokio::select! {
        biased;
        frame = requests.recv() => frame.unwrap().0,
        result = &mut second => panic!("page completed without feedback: {result:?}"),
    };
    assert_ne!(check(frame, Some(MANUAL)), stalled);
    let mut drain = pin!(session.shutdown());
    assert!(poll!(&mut drain).is_pending());
    assert!(session.is_shutdown());
    assert!(matches!(
        session
            .query_single_page(statement, (), PagingState::start())
            .await,
        Err(ExecutionError::SessionShutDown(_))
    ));
    // Drain must wait for both admissions, whichever one finishes first.
    let (last, end) = if cancel_first {
        drop(rows);
        assert!(poll!(&mut drain).is_pending());
        second.await.unwrap()
    } else {
        let result = second.await.unwrap();
        assert!(poll!(rows.next()).is_pending());
        assert!(poll!(&mut drain).is_pending());
        drop(rows);
        result
    };
    assert!(end.finished());
    drain.await;

    assert!(!peer.is_connected());
    assert_eq!(last.request_coordinator().connection_address(), address);
    assert_eq!(
        last.into_rows_result()
            .unwrap()
            .single_row::<(i32,)>()
            .unwrap(),
        (21,)
    );
    match proxy.finish().await {
        Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(error) => panic!("{error}"),
    }
    assert!(requests.is_empty());
}
