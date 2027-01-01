//! Observable traces for the verifier’s public API checks. The oracle sees only the
//! public result, the public admission state and the peer's request log.

use std::assert_matches;
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::poll;
use scylla::client::session_builder::SessionBuilder;
use scylla::errors::{
    DbError, ExecutionError, NewSessionError, RequestAttemptError, UseKeyspaceError, WriteType,
};
use scylla::policies::retry::DowngradingConsistencyRetryPolicy;
use scylla::response::PagingState;
use scylla::statement::{Consistency, Statement};
use scylla_proxy::{
    Condition, Node, Proxy, Reaction as _, RequestFrame, RequestOpcode, RequestReaction,
    RequestRule, ResponseFrame,
};
use tokio::sync::mpsc;

use crate::utils::setup_tracing;

#[tokio::test]
async fn empty_seed_list_is_an_immediate_local_error() {
    setup_tracing();
    let builder = SessionBuilder::new();
    let mut connect = Box::pin(builder.build());
    assert_matches!(
        poll!(&mut connect),
        Poll::Ready(Err(NewSessionError::EmptyKnownNodesList))
    );
}

#[tokio::test]
async fn public_query_observations() {
    setup_tracing();
    tokio::time::timeout(Duration::from_secs(10), observe_requests())
        .await
        .expect("scripted session failed to make progress");
}

async fn observe_requests() {
    const WRITE: &str = "INSERT INTO ks.t(k) VALUES (7)";
    const FAILED: &str = "SELECT * FROM ks.failure";
    const IGNORED: &str = "UPDATE ks.t SET v = 1 WHERE k = 7";
    const USE: &str = "USE missing";
    const ABANDONED: &str = "SELECT * FROM ks.abandoned";
    let address = SocketAddr::new(
        scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
        9042,
    );
    let (tx, mut log) = mpsc::unbounded_channel();
    let rule = |query: &str, reaction: RequestReaction| {
        RequestRule(
            Condition::RequestOpcode(RequestOpcode::Query).and(
                Condition::BodyContainsCaseSensitive(query.as_bytes().into()),
            ),
            reaction.with_feedback_when_performed(tx.clone()),
        )
    };
    let rules = vec![
        RequestRule(
            Condition::RequestOpcode(RequestOpcode::Options),
            RequestReaction::forge_response(Arc::new(|f: RequestFrame| {
                ResponseFrame::forged_supported(f.params, &Default::default()).unwrap()
            })),
        ),
        RequestRule(
            Condition::RequestOpcode(RequestOpcode::Startup)
                .or(Condition::RequestOpcode(RequestOpcode::Register)),
            RequestReaction::forge_response(Arc::new(|f: RequestFrame| {
                ResponseFrame::forged_ready(f.params)
            })),
        ),
        rule(
            WRITE,
            RequestReaction::forge_response(Arc::new(|f: RequestFrame| {
                ResponseFrame::forged_void(f.params)
            })),
        ),
        rule(FAILED, RequestReaction::forge().server_error()),
        rule(
            IGNORED,
            RequestReaction::forge_with_error(DbError::WriteTimeout {
                consistency: Consistency::Quorum,
                received: 1,
                required: 2,
                write_type: WriteType::Simple,
            }),
        ),
        rule(
            USE,
            RequestReaction::forge_response(Arc::new(|f: RequestFrame| {
                // RESULT / SET_KEYSPACE followed by an invalid length-prefixed name.
                // The response handler stores it before identifier validation.
                let void = ResponseFrame::forged_void(f.params);
                ResponseFrame::new(
                    void.params,
                    void.opcode,
                    b"\0\0\0\x03\0\x08bad-name".as_slice().into(),
                )
            })),
        ),
        rule(ABANDONED, RequestReaction::drop_frame()),
        // No metadata in this fixture. The driver can use its contact point.
        RequestRule(
            Condition::any([
                Condition::RequestOpcode(RequestOpcode::Query),
                Condition::RequestOpcode(RequestOpcode::Prepare),
            ]),
            RequestReaction::forge().server_error(),
        ),
    ];
    let _proxy = Proxy::builder()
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
        .build()
        .await
        .unwrap();

    // Construction alone must have no effect. Poll a second call until the
    // peer confirms receipt, then drop the suspended future without a result.
    drop(session.query_unpaged(ABANDONED, ()));
    let mut pending = Box::pin(session.query_unpaged(ABANDONED, ()));
    assert!(poll!(&mut pending).is_pending());
    tokio::select! {
        observation = log.recv() => {
            let (frame, _) = observation.unwrap();
            assert!(frame.body.windows(ABANDONED.len()).any(|w| w == ABANDONED.as_bytes()));
        }
        _ = &mut pending => panic!("completed despite a silent peer"),
    }
    drop(pending);

    let result = session.query_unpaged(WRITE, ()).await.unwrap();
    result.result_not_rows().unwrap();
    assert!(result.tracing_id().is_none());
    assert_eq!(result.warnings().count(), 0);
    assert_matches!(
        session.query_unpaged(FAILED, ()).await,
        Err(ExecutionError::LastAttemptError(
            RequestAttemptError::DbError(DbError::ServerError, _)
        ))
    );

    // An idempotent write with one acknowledgement qualifies for
    // IgnoreWriteError under the downgrading policy.
    let mut update = Statement::new(IGNORED);
    update.set_is_idempotent(true);
    update.set_retry_policy(Some(Arc::new(DowngradingConsistencyRetryPolicy::new())));
    let (ignored, continuation) = session
        .query_single_page(update, (), PagingState::start())
        .await
        .unwrap();
    ignored.result_not_rows().unwrap();
    assert_eq!(ignored.request_coordinator().connection_address(), address);
    assert!(ignored.tracing_id().is_none());
    assert_eq!(
        ignored.warnings().count(),
        0,
        "ignored errors must discard warnings"
    );
    assert!(continuation.finished());

    assert!(session.get_keyspace().is_none());
    assert_matches!(
        session.use_keyspace("invalid name", true).await,
        Err(UseKeyspaceError::BadKeyspaceName(_))
    );
    assert_eq!(
        session.get_keyspace().as_deref().map(String::as_str),
        Some("invalid name"),
        "expected local store before validation"
    );
    assert_matches!(
        session.query_unpaged(USE, ()).await,
        Err(ExecutionError::UseKeyspaceError(
            UseKeyspaceError::BadKeyspaceName(_)
        ))
    );
    assert_eq!(session.get_keyspace().as_deref().unwrap(), "bad-name");

    session.shutdown().await;
    assert!(session.is_shutdown());
    let mut rejected = Box::pin(session.query_unpaged(WRITE, ()));
    assert_matches!(
        poll!(&mut rejected),
        Poll::Ready(Err(ExecutionError::SessionShutDown(_)))
    );
    assert_matches!(
        session.use_keyspace("closed", false).await,
        Err(UseKeyspaceError::SessionShutDown(_))
    );
    assert_eq!(session.get_keyspace().as_deref().unwrap(), "bad-name");

    // Local rejections must not add requests. Ignoring a write error must
    // not dispatch another attempt.
    for expected in [WRITE, FAILED, IGNORED, USE] {
        let (frame, _) = log.try_recv().unwrap();
        assert!(
            frame
                .body
                .windows(expected.len())
                .any(|w| w == expected.as_bytes()),
            "unexpected wire order, expected {expected}"
        );
    }
    assert!(log.is_empty());
}
