//! Separate clock expiry, the next poll, and the caller's observation of Ready.

use super::*;
use crate::frame::response::NonErrorResponse;
use crate::response::NonErrorQueryResponse;
use std::cell::Cell;
use std::task::Poll;
use std::time::Instant;

async fn timed_attempt<F>(timeout: Duration, attempt: impl Fn() -> F) -> Result<(), RequestError>
where
    F: Future<Output = Result<NonErrorQueryResponse, RequestAttemptError>>,
{
    let (connection, _queue) = fixture();
    let statement = Statement::new("INSERT INTO t (k) VALUES (1)");
    let profile = ExecutionProfile::builder()
        .request_timeout(Some(timeout))
        .build();
    let metrics = Arc::new(Metrics::new());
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
        run_once: |_, _, _| attempt(),
    };
    let mut plan = std::iter::once(SingleConnectionTarget::new(connection));
    request
        .run_request_no_side_effects(&mut plan)
        .await
        .map(|_| ())
}

#[tokio::test]
async fn a_single_ready_poll_can_overrun_the_deadline() {
    crate::test_utils::setup_tracing();
    let timeout = Duration::from_millis(1);
    let work = 10 * timeout;
    let started = Cell::new(None);
    let mut request = Box::pin(timed_attempt(timeout, || async {
        started.set(Some(Instant::now()));
        // Deliberately block inside the runner's first poll. Only a lower
        // bound matters here, so preemption cannot make this test fail.
        std::thread::sleep(work);
        Ok(NonErrorQueryResponse {
            response: NonErrorResponse::Result(result::Result::Void),
            tracing_id: None,
            warnings: Box::default(),
        })
    }));
    assert!(matches!(poll!(&mut request), Poll::Ready(Ok(()))));
    assert!(started.get().unwrap().elapsed() >= work);
}

#[tokio::test(start_paused = true)]
async fn a_runnable_request_can_wait_for_its_next_poll() {
    crate::test_utils::setup_tracing();
    for delay in [Duration::ZERO, 100 * LIMIT] {
        let (connection, _queue) = fixture();
        let mut request = Box::pin(run(&connection, None, Some(LIMIT), false));
        let start = tokio::time::Instant::now();
        assert!(poll!(&mut request).is_pending());
        advance(LIMIT).await;
        // Withhold the poll even though the deadline has arrived.
        advance(delay).await;
        assert!(matches!(
            poll!(&mut request),
            Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
        ));
        assert_eq!(start.elapsed(), LIMIT + delay);
    }
}

#[tokio::test(start_paused = true)]
async fn timeout_return_waits_for_synchronous_cleanup() {
    crate::test_utils::setup_tracing();
    const WORK: Duration = Duration::from_millis(10);
    struct Cleanup<'a>(&'a Cell<Option<Instant>>);
    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            self.0.set(Some(Instant::now()));
            std::thread::sleep(WORK);
        }
    }

    let dropping = Cell::new(None);
    let mut request = Box::pin(timed_attempt(LIMIT, || async {
        let _guard = Cleanup(&dropping);
        std::future::pending().await
    }));
    assert!(poll!(&mut request).is_pending());
    advance(LIMIT).await;
    assert!(dropping.get().is_none());
    assert!(matches!(
        poll!(&mut request),
        Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
    ));
    assert!(dropping.get().unwrap().elapsed() >= WORK);
}
