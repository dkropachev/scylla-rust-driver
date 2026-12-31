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
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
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
                attempts: Default::default(),
                params: RequestExecutionParams::new_for_session_apis(
                    &statement.config,
                    &profile.0,
                    &metrics,
                    RequestPaging::Unpaged,
                ),
                routing_info: RoutingInfo::default(),
                span: &span,
                run_once: |_, _, _| {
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

#[tokio::test(start_paused = true)]
async fn two_fibers_use_independent_default_allowances_and_one_shared_plan() {
    use crate::errors::WriteType;
    use crate::policies::retry::DefaultRetryPolicy;

    crate::test_utils::setup_tracing();
    let mut statement = Statement::new("SELECT * FROM ks.t");
    statement.set_is_idempotent(true);
    let span = RequestSpan::new_query(&statement.contents);
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let profile = ExecutionProfile::builder()
        .request_timeout(None)
        .retry_policy(Arc::new(DefaultRetryPolicy::new()))
        .speculative_execution_policy(Some(Arc::new(SimpleSpeculativeExecutionPolicy {
            max_retry_count: 1,
            retry_interval: LIMIT,
        })))
        .build();
    let targets = [fixture(), fixture(), fixture()];
    let mut plan = targets
        .iter()
        .map(|(connection, _)| SingleConnectionTarget::new(connection.clone()));
    let counts = Cell::new([0; 3]);
    let release = Notify::new();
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
        run_once: async |connection: Arc<Connection>, consistency, _| {
            let target = targets
                .iter()
                .position(|(candidate, _)| Arc::ptr_eq(candidate, &connection))
                .unwrap();
            let mut calls = counts.get();
            calls[target] += 1;
            counts.set(calls);
            let error = match calls[target] {
                1 => DbError::ReadTimeout {
                    consistency,
                    received: 2,
                    required: 2,
                    data_present: false,
                },
                2 => DbError::WriteTimeout {
                    consistency,
                    received: 1,
                    required: 2,
                    write_type: WriteType::BatchLog,
                },
                3 => {
                    if target == 0 {
                        release.notified().await;
                    }
                    DbError::Overloaded
                }
                _ => panic!("unexpected same-target retry"),
            };
            Err(RequestAttemptError::DbError(error, target.to_string()))
        },
    };

    let mut future = Box::pin(request.run_request_no_side_effects(&mut plan));
    assert!(poll!(&mut future).is_pending());
    assert_eq!(counts.get(), [3, 0, 0]);
    // While the original is pending, the second fiber spends both of its
    // allowances on target 1. Moving to target 2 cannot restore either one.
    advance(LIMIT).await;
    assert!(poll!(&mut future).is_pending());
    assert_eq!(counts.get(), [3, 3, 1]);
    release.notify_one();
    assert!(matches!(
        future.await,
        Err(RequestError::LastAttemptError(RequestAttemptError::DbError(
            DbError::Overloaded, reason
        ))) if reason == "0"
    ));
    assert_eq!(plan.len(), 0);
    assert_eq!(counts.get(), [3, 3, 1]); // P + (S + 1) R = 3 + 2 * 2
}
