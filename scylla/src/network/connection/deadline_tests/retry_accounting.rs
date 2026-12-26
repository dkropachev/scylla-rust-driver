//! Exercise the policy and shared-plan paths with immediately ready failures.

use super::*;
use crate::errors::DbError;
use crate::policies::retry::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};
use crate::utils::poll_budget::QUANTUM;
use std::cell::Cell;

#[derive(Clone, Debug)]
struct Finite {
    next: bool,
    remaining: usize,
}

impl RetryPolicy for Finite {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(self.clone())
    }
}

impl RetrySession for Finite {
    fn decide_should_retry(&mut self, _: RequestInfo<'_>) -> RetryDecision {
        if self.remaining == 0 {
            return RetryDecision::DontRetry;
        }
        self.remaining -= 1;
        if self.next {
            RetryDecision::RetryNextTarget(None)
        } else {
            RetryDecision::RetrySameTarget(None)
        }
    }

    fn reset(&mut self) {
        panic!("unexpected policy reset");
    }
}

#[tokio::test(start_paused = true)]
async fn ready_errors_preserve_allowance_across_polls_and_targets() {
    crate::test_utils::setup_tracing();
    let (connection, _queue) = fixture();
    let metrics = Arc::new(Metrics::new());
    let statement = Statement::new("SELECT * FROM ks.t");
    let span = RequestSpan::new_query(&statement.contents);
    let quantum = usize::from(QUANTUM);
    for next in [false, true] {
        for remaining in [0, 1, quantum + 1] {
            let profile = ExecutionProfile::builder()
                .request_timeout(None)
                .retry_policy(Arc::new(Finite { next, remaining }))
                .build();
            let attempts = Cell::new(0);
            let request = Request {
                params: RequestExecutionParams::new_for_session_apis(
                    &statement.config,
                    &profile.0,
                    &metrics,
                    RequestPaging::Unpaged,
                ),
                routing_info: RoutingInfo::default(),
                span: &span,
                run_once: |_, _| {
                    let n = attempts.get() + 1;
                    assert!(n <= remaining + 1, "policy allowance replenished");
                    attempts.set(n);
                    std::future::ready(Err(RequestAttemptError::DbError(
                        DbError::Overloaded,
                        n.to_string(),
                    )))
                },
            };
            let mut plan =
                (0..remaining + 2).map(|_| SingleConnectionTarget::new(connection.clone()));
            let outcome = request.run_request_no_side_effects(&mut plan).await;
            assert!(matches!(
                outcome,
                Err(RequestError::LastAttemptError(RequestAttemptError::DbError(
                    DbError::Overloaded, reason
                ))) if reason == (remaining + 1).to_string()
            ));
            assert_eq!(attempts.get(), remaining + 1);
            assert_eq!(plan.len(), if next { 1 } else { remaining + 1 });
        }
    }
}
