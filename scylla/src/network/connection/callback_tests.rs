//! Exercise both obligations of a retry policy: one decision returns and
//! the sequence of decisions eventually stops retrying the same target.

use super::*;
use crate::client::execution_profile::ExecutionProfile;
use crate::client::{Request, RequestExecutionParams, RequestPaging, SingleConnectionTarget};
use crate::errors::RequestError;
use crate::observability::driver_tracing::RequestSpan;
use crate::observability::metrics::Metrics;
use crate::policies::load_balancing::RoutingInfo;
use crate::policies::retry::{
    FallthroughRetryPolicy, RequestInfo, RetryDecision, RetryPolicy, RetrySession,
};
use crate::test_utils::setup_tracing;
use futures::poll;
use std::cell::Cell;
use std::sync::OnceLock;
use std::task::Poll;
use std::time::Instant;

#[derive(Clone, Debug)]
enum CustomPolicy {
    BlockFor(Duration, Arc<OnceLock<Instant>>),
    AlwaysRetry,
}

impl RetryPolicy for CustomPolicy {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(self.clone())
    }
}

impl RetrySession for CustomPolicy {
    fn decide_should_retry(&mut self, _: RequestInfo) -> RetryDecision {
        match self {
            Self::BlockFor(duration, start) => {
                start.set(Instant::now()).unwrap();
                // A finite stand-in for a callback waiting forever.
                std::thread::sleep(*duration);
                RetryDecision::DontRetry
            }
            Self::AlwaysRetry => RetryDecision::RetrySameTarget(None),
        }
    }

    fn reset(&mut self) {}
}

async fn run(
    policy: impl RetryPolicy + 'static,
    timeout: Option<Duration>,
    failures: usize,
    attempts: &Cell<usize>,
) -> Result<(), RequestError> {
    let (transport, _peer) = tokio::io::duplex(1);
    let (connection, _errors) = Connection::new_with_transport(
        transport,
        "127.0.0.1:9042".parse().unwrap(),
        HostConnectionConfig::default(),
        None,
    )
    .await
    .unwrap();
    let profile = ExecutionProfile::builder()
        .retry_policy(Arc::new(policy))
        .request_timeout(timeout)
        .build();
    let statement = Statement::new("SELECT * FROM t");
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let span = RequestSpan::new_query(&statement.contents);
    let request = Request {
        attempts: Default::default(),
        params: RequestExecutionParams::new_for_session_apis(
            &statement.config,
            &profile.0,
            &metrics,
            RequestPaging::Unpaged,
        ),
        routing_info: RoutingInfo::default(),
        span: &span,
        run_once: |_, _, _| async {
            attempts.set(attempts.get() + 1);
            if attempts.get() > failures {
                // End the finite prefix even if the policy would keep retrying.
                std::future::pending::<()>().await;
            }
            Err(RequestAttemptError::UnableToAllocStreamId)
        },
    };
    let mut plan = std::iter::once(SingleConnectionTarget::new(Arc::new(connection)));
    request
        .run_request_no_side_effects(&mut plan)
        .await
        .map(|_| ())
}

#[tokio::test]
async fn fallthrough_propagates_the_first_error() {
    setup_tracing();
    let attempts = Cell::new(0);
    let mut request = Box::pin(run(FallthroughRetryPolicy, None, 1, &attempts));
    assert!(matches!(
        poll!(&mut request),
        Poll::Ready(Err(RequestError::LastAttemptError(
            RequestAttemptError::UnableToAllocStreamId
        )))
    ));
    assert_eq!(attempts.get(), 1);
}

#[tokio::test]
async fn timeout_cannot_interrupt_a_retry_callback() {
    setup_tracing();
    let attempts = Cell::new(0);
    let delay = Duration::from_millis(10);
    let start = Arc::new(OnceLock::new());
    let mut request = Box::pin(run(
        CustomPolicy::BlockFor(delay, start.clone()),
        Some(Duration::ZERO),
        1,
        &attempts,
    ));
    assert!(matches!(
        poll!(&mut request),
        Poll::Ready(Err(RequestError::LastAttemptError(
            RequestAttemptError::UnableToAllocStreamId
        )))
    ));
    assert!(start.get().unwrap().elapsed() >= delay);
    assert_eq!(attempts.get(), 1);
}

#[tokio::test(start_paused = true)]
async fn cooperative_yields_preserve_an_unbounded_retry_policy() {
    setup_tracing();
    let deadline = Duration::from_secs(1);
    for failures in [1, 256] {
        let attempts = Cell::new(0);
        let mut request = Box::pin(run(
            CustomPolicy::AlwaysRetry,
            Some(deadline),
            failures,
            &attempts,
        ));
        let quantum = usize::from(crate::utils::poll_budget::QUANTUM);
        for burst in 0..=failures / quantum {
            assert!(poll!(&mut request).is_pending());
            assert_eq!(attempts.get(), ((burst + 1) * quantum).min(failures + 1));
        }
        tokio::time::advance(deadline).await;
        assert!(matches!(
            poll!(&mut request),
            Poll::Ready(Err(RequestError::RequestTimeout(d))) if d == deadline
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn zero_timeout_and_absent_timeout_have_distinct_effects() {
    let attempts = Cell::new(0);
    let mut never = Box::pin(run(FallthroughRetryPolicy, None, 0, &attempts));
    assert!(poll!(&mut never).is_pending());
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(poll!(&mut never).is_pending());
    assert_eq!(attempts.get(), 1);

    let attempts = Cell::new(0);
    let timed = run(FallthroughRetryPolicy, Some(Duration::ZERO), 0, &attempts).await;
    assert!(matches!(timed, Err(RequestError::RequestTimeout(d)) if d.is_zero()));
    // Tokio polls the child once even with an already elapsed deadline.
    assert_eq!(attempts.get(), 1);
}
