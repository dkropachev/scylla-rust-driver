//! A downstream retry policy sees the final query failure even without credit.
//! Exercise the public session API and count requests at an independent peer.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::ExecutionLimits;
use scylla::client::session_builder::SessionBuilder;
use scylla::errors::{DbError, ExecutionError, RequestAttemptError};
use scylla::policies::retry::{
    FallthroughRetryPolicy, RequestInfo, RetryDecision, RetryPolicy, RetrySession,
};
use scylla::statement::{Consistency, Statement};
use scylla_proxy::{
    Condition, Node, Proxy, ProxyError, Reaction as _, RequestFrame, RequestOpcode,
    RequestReaction, RequestRule, ResponseFrame, WorkerError,
};

const QUERY: &str = "SELECT v FROM ks.retry_callback";

#[derive(Debug, Default)]
struct AlwaysRetry {
    sessions: AtomicUsize,
    calls: Arc<AtomicUsize>,
}

impl RetryPolicy for AlwaysRetry {
    fn new_session(&self) -> Box<dyn RetrySession> {
        self.sessions.fetch_add(1, Relaxed);
        Box::new(Retry {
            calls: self.calls.clone(),
            level: Consistency::One,
        })
    }
}

struct Retry {
    calls: Arc<AtomicUsize>,
    level: Consistency,
}

impl RetrySession for Retry {
    fn decide_should_retry(&mut self, info: RequestInfo<'_>) -> RetryDecision {
        assert!(matches!(
            info.error,
            RequestAttemptError::DbError(DbError::Overloaded, _)
        ));
        assert!(info.is_idempotent);
        assert_eq!(info.consistency, self.level);
        self.calls.fetch_add(1, Relaxed);
        self.level = Consistency::Two;
        RetryDecision::RetrySameTarget(Some(self.level))
    }

    fn reset(&mut self) {
        self.level = Consistency::One;
    }
}

async fn check_limit(max_retries: u32) {
    let address = SocketAddr::new(scylla_proxy::get_exclusive_local_address().unwrap(), 9042);
    let frames = Arc::new(Mutex::new(Vec::new()));
    let seen = frames.clone();
    let rules = vec![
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
        RequestRule(
            Condition::RequestOpcode(RequestOpcode::Query).and(
                Condition::BodyContainsCaseSensitive(QUERY.as_bytes().into()),
            ),
            RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                let request = frame.deserialize(&Default::default()).unwrap();
                let mut levels = seen.lock().unwrap();
                levels.push(request.get_consistency().unwrap());
                let n = levels.len();
                ResponseFrame::forged_error(frame.params, DbError::Overloaded, Some(&n.to_string()))
                    .unwrap()
            })),
        ),
        // Metadata lookups are outside the observation.
        RequestRule(
            Condition::any([
                Condition::RequestOpcode(RequestOpcode::Query),
                Condition::RequestOpcode(RequestOpcode::Prepare),
            ]),
            RequestReaction::forge().server_error(),
        ),
    ];
    let proxy = Proxy::builder()
        .with_node(
            Node::builder()
                .proxy_address(address)
                .request_rules(rules)
                .build_dry_mode()
                .unwrap(),
        )
        .build()
        .run()
        .await
        .unwrap();
    let profile = ExecutionProfile::builder()
        .request_timeout(None)
        .consistency(Consistency::One)
        .retry_policy(Arc::new(FallthroughRetryPolicy))
        .build();
    let session = SessionBuilder::new()
        .known_node_addr(address)
        .default_execution_profile_handle(profile.into_handle())
        .execution_limits(ExecutionLimits {
            max_retries: Some(max_retries),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let policy = Arc::new(AlwaysRetry::default());
    let mut query = Statement::new(QUERY);
    query.set_is_idempotent(true);
    query.set_retry_policy(Some(policy.clone()));
    let mut expected = Vec::new();
    // Two independently budgeted requests, then return to fallthrough.
    for (sessions, use_override) in [(1, true), (2, true), (2, false)] {
        expected.push(Consistency::One);
        if use_override {
            expected.extend(std::iter::repeat_n(Consistency::Two, max_retries as usize));
        } else {
            query.set_retry_policy(None);
        }
        // Only the test has a watchdog. Both driver timers are disabled.
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            session.query_unpaged(query.clone(), ()),
        )
        .await
        .unwrap();
        let Err(ExecutionError::LastAttemptError(RequestAttemptError::DbError(
            DbError::Overloaded,
            reason,
        ))) = result
        else {
            panic!("expected the peer's last error, got {result:?}");
        };
        assert_eq!(*frames.lock().unwrap(), expected);
        assert_eq!(reason, expected.len().to_string());
        let decisions = sessions * (max_retries as usize + 1);
        assert_eq!(policy.sessions.load(Relaxed), sessions);
        assert_eq!(policy.calls.load(Relaxed), decisions);
        #[cfg(feature = "metrics")]
        assert_eq!(session.get_metrics().get_retries_num(), decisions as u64);
    }
    session.shutdown().await;
    match proxy.finish().await {
        Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(error) => panic!("{error}"),
    }
}

#[tokio::test]
async fn statement_override_cannot_extend_an_untimed_request_budget() {
    check_limit(0).await;
    check_limit(2).await;
}
