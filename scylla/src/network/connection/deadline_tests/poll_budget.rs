//! Drive the production request runner without waiting for real I/O.

use super::*;
use crate::policies::retry::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};
use crate::utils::poll_budget::{PollBudget, QUANTUM};
use std::cell::Cell;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn exhaustion_wakes_only_the_current_task_and_refills_once() {
    crate::test_utils::setup_tracing();
    let mut budget = PollBudget::new();
    let previous = Arc::new(Wakes::default());
    let current = Arc::new(Wakes::default());
    for (turn, wakes) in [&previous, &current].into_iter().enumerate() {
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        for _ in 0..QUANTUM {
            assert_eq!(
                Pin::new(&mut budget.charge()).poll(&mut cx),
                Poll::Ready(())
            );
        }
        assert_eq!(previous.0.load(Ordering::Relaxed), turn);
        assert_eq!(current.0.load(Ordering::Relaxed), 0);
        assert!(Pin::new(&mut budget.charge()).poll(&mut cx).is_pending());
        assert_eq!(previous.0.load(Ordering::Relaxed), 1);
        assert_eq!(current.0.load(Ordering::Relaxed), turn);
    }
}

#[derive(Debug)]
struct AlwaysRetry {
    next: bool,
    sessions_dropped: Arc<AtomicUsize>,
}

struct Session(bool, Arc<AtomicUsize>);

impl RetryPolicy for AlwaysRetry {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(Session(self.next, self.sessions_dropped.clone()))
    }
}

impl RetrySession for Session {
    fn decide_should_retry(&mut self, _: RequestInfo<'_>) -> RetryDecision {
        if self.0 {
            RetryDecision::RetryNextTarget(Some(Consistency::Two))
        } else {
            RetryDecision::RetrySameTarget(Some(Consistency::Two))
        }
    }

    fn reset(&mut self) {
        panic!("retry state reset inside a request");
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.1.fetch_add(1, Ordering::Relaxed);
    }
}

async fn retries(
    policy: AlwaysRetry,
    attempts: &Cell<usize>,
    payload: &str,
    succeed: Option<usize>,
) -> Result<(), RequestError> {
    let (connection, _queue) = fixture();
    let statement = Statement::new("SELECT * FROM ks.t");
    let profile = ExecutionProfile::builder()
        .request_timeout(Some(LIMIT))
        .retry_policy(Arc::new(policy))
        .build();
    let metrics = Arc::new(Metrics::new());
    let span = RequestSpan::new_query(&statement.contents);
    let request = Request {
        params: RequestExecutionParams::new_for_session_apis(
            &statement.config,
            &profile.0,
            &metrics,
            RequestPaging::Unpaged,
        ),
        routing_info: RoutingInfo::default(),
        span: &span,
        run_once: |conn: Arc<Connection>, consistency| {
            let count = attempts.get() + 1;
            assert!(count <= 32 * usize::from(QUANTUM), "poll did not yield");
            if count > 1 {
                assert_eq!(consistency, Consistency::Two);
            }
            attempts.set(count);
            let frame = conn
                .serialize_request(
                    &query::Query {
                        contents: Cow::Borrowed(payload),
                        parameters: query::QueryParameters {
                            consistency,
                            ..Default::default()
                        },
                    },
                    false,
                    false,
                )
                .unwrap();
            assert!(frame.get_data().len() > payload.len());
            std::future::ready(if Some(count) == succeed {
                Ok(crate::response::NonErrorQueryResponse {
                    response: crate::frame::response::NonErrorResponse::Result(
                        result::Result::Void,
                    ),
                    tracing_id: None,
                    warnings: Box::default(),
                })
            } else {
                Err(RequestAttemptError::UnableToAllocStreamId)
            })
        },
    };
    let mut plan = std::iter::repeat_with(|| SingleConnectionTarget::new(connection.clone()));
    request
        .run_request_no_side_effects(&mut plan)
        .await
        .map(|_| ())
}

#[tokio::test(start_paused = true)]
async fn last_charge_can_finish_and_cancellation_releases_one_session() {
    crate::test_utils::setup_tracing();
    for next in [false, true] {
        let limit = usize::from(QUANTUM);
        for finish in [Some(limit), Some(limit + 1), None] {
            let attempts = Cell::new(0);
            let sessions_dropped = Arc::new(AtomicUsize::new(0));
            let policy = AlwaysRetry {
                next,
                sessions_dropped: sessions_dropped.clone(),
            };
            let mut request = Box::pin(retries(policy, &attempts, "query", finish));
            let first = poll!(&mut request);
            assert_eq!(attempts.get(), limit);
            if finish == Some(limit) {
                assert!(matches!(first, Poll::Ready(Ok(()))));
            } else {
                assert!(first.is_pending());
                assert_eq!(sessions_dropped.load(Ordering::Relaxed), 0);
                if finish.is_some() {
                    assert!(matches!(poll!(&mut request), Poll::Ready(Ok(()))));
                    assert_eq!(attempts.get(), limit + 1);
                }
            }
            drop(request);
            assert_eq!(sessions_dropped.load(Ordering::Relaxed), 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn perpetual_ready_retries_leave_room_for_heartbeat_and_deadline() {
    crate::test_utils::setup_tracing();
    let payload = "x".repeat(1 << 20);
    let attempts = Cell::new(0);
    let sessions_dropped = Arc::new(AtomicUsize::new(0));
    let policy = AlwaysRetry {
        next: false,
        sessions_dropped: sessions_dropped.clone(),
    };
    let request = retries(policy, &attempts, &payload, None);
    let heartbeat = async {
        assert_eq!(attempts.get(), usize::from(QUANTUM));
        advance(LIMIT / 2).await;
        assert!(attempts.get() > usize::from(QUANTUM));
        assert_eq!(sessions_dropped.load(Ordering::Relaxed), 0);
        advance(LIMIT / 2).await;
    };
    let (outcome, ()) = tokio::join!(biased; request, heartbeat);
    assert!(matches!(outcome, Err(RequestError::RequestTimeout(LIMIT))));
    assert_eq!(sessions_dropped.load(Ordering::Relaxed), 1);
}
