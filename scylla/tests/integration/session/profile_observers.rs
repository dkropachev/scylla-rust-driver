//! Exercise observation points on a real Session, including a reentrant remap.
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::errors::{ExecutionError, RequestAttemptError, RequestError};
use scylla::observability::history::{
    AttemptId, AttemptResult, HistoryCollector, HistoryListener, RequestHistoryResult, RequestId,
    SpeculativeId,
};
use scylla::policies::retry::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};
use scylla::statement::{Consistency, Statement};

use crate::utils::{create_new_session_builder, setup_tracing};

// Observe the actual consistency reaching the policy, independently of
// the handle visible when the server returns the error.
#[derive(Debug, Clone, Default)]
struct RecordLevel(Arc<Mutex<Vec<Consistency>>>);

impl RetryPolicy for RecordLevel {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(self.clone())
    }
}

impl RetrySession for RecordLevel {
    fn decide_should_retry(&mut self, info: RequestInfo<'_>) -> RetryDecision {
        self.0.lock().unwrap().push(info.consistency);
        RetryDecision::DontRetry
    }

    fn reset(&mut self) {}
}

#[derive(Debug)]
struct Remap {
    session: Arc<Session>,
    history: HistoryCollector,
    fail_after_success: bool,
}

impl HistoryListener for Remap {
    fn log_request_start(&self) -> RequestId {
        self.history.log_request_start()
    }

    fn log_request_success(&self, id: RequestId) {
        self.history.log_request_success(id);
        assert!(!self.fail_after_success, "listener failed after success");
    }

    fn log_request_error(&self, id: RequestId, error: &RequestError) {
        self.history.log_request_error(id, error);
    }

    fn log_new_speculative_fiber(&self, id: RequestId) -> SpeculativeId {
        self.history.log_new_speculative_fiber(id)
    }

    fn log_attempt_start(
        &self,
        id: RequestId,
        fiber: Option<SpeculativeId>,
        address: SocketAddr,
    ) -> AttemptId {
        let mut handle = self.session.get_default_execution_profile_handle().clone();
        let replacement = handle
            .pointee_to_builder()
            .consistency(Consistency::Two)
            .build();
        handle.map_to_another_profile(replacement);
        self.history.log_attempt_start(id, fiber, address)
    }

    fn log_attempt_success(&self, id: AttemptId) {
        self.history.log_attempt_success(id);
    }

    fn log_attempt_error(
        &self,
        id: AttemptId,
        error: &RequestAttemptError,
        decision: &RetryDecision,
    ) {
        self.history.log_attempt_error(id, error, decision);
    }
}

#[tokio::test]
async fn reentrant_remap_and_observer_failure() {
    setup_tracing();
    let levels = RecordLevel::default();
    let profile = ExecutionProfile::builder()
        .consistency(Consistency::One)
        .retry_policy(Arc::new(levels.clone()))
        .request_timeout(None)
        .build();
    let session = Arc::new(
        create_new_session_builder()
            .default_execution_profile_handle(profile.into_handle())
            .build()
            .await
            .unwrap(),
    );
    let listener = Arc::new(Remap {
        session: session.clone(),
        history: HistoryCollector::new(),
        fail_after_success: false,
    });
    #[cfg(feature = "metrics")]
    let metrics = session.get_metrics();
    #[cfg(feature = "metrics")]
    let before = (
        metrics.get_requests_unpaged_num(),
        metrics.get_errors_unpaged_num(),
        metrics.get_retries_num(),
    );

    // A deterministic parse error makes the driver invoke the retry policy.
    let mut bad = Statement::new("SELECT FROM");
    bad.set_history_listener(listener.clone());
    for level in [None, None, Some(Consistency::Three)] {
        if let Some(level) = level {
            bad.set_consistency(level);
        }
        assert!(matches!(
            session.query_unpaged(bad.clone(), ()).await,
            Err(ExecutionError::LastAttemptError(
                RequestAttemptError::DbError(..)
            ))
        ));
    }
    assert_eq!(
        *levels.0.lock().unwrap(),
        [Consistency::One, Consistency::Two, Consistency::Three]
    );
    let requests = listener.history.take_structured_history().requests;
    assert_eq!(requests.len(), 3);
    for request in requests {
        assert!(matches!(
            request.result,
            Some(RequestHistoryResult::Error(..))
        ));
        let attempts = request.non_speculative_fiber.attempts;
        assert_eq!(attempts.len(), 1);
        assert!(matches!(
            attempts[0].result,
            Some(AttemptResult::Error(_, _, RetryDecision::DontRetry))
        ));
    }

    let mut query = Statement::new("SELECT key FROM system.local WHERE key = 'local'");
    query.set_consistency(Consistency::One);
    for enabled in [false, true] {
        if enabled {
            query.set_history_listener(listener.clone());
            query.set_tracing(true);
        }
        let result = session.query_unpaged(query.clone(), ()).await.unwrap();
        assert_eq!(result.tracing_id().is_some(), enabled);
        let (key,) = result
            .into_rows_result()
            .unwrap()
            .single_row::<(String,)>()
            .unwrap();
        assert_eq!(key, "local");
        assert_eq!(
            listener.history.take_structured_history().requests.len(),
            usize::from(enabled)
        );
    }
    let failing = Arc::new(Remap {
        session: session.clone(),
        history: HistoryCollector::new(),
        fail_after_success: true,
    });
    query.set_history_listener(failing.clone());
    let panic = AssertUnwindSafe(session.query_unpaged(query, ()))
        .catch_unwind()
        .await
        .unwrap_err();
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"listener failed after success")
    );
    let requests = failing.history.take_structured_history().requests;
    assert_eq!(requests.len(), 1);
    assert!(matches!(
        requests[0].result,
        Some(RequestHistoryResult::Success(_))
    ));
    #[cfg(feature = "metrics")]
    {
        assert_eq!(metrics.get_requests_unpaged_num(), before.0 + 6);
        assert_eq!(metrics.get_errors_unpaged_num(), before.1 + 3);
        assert_eq!(metrics.get_retries_num(), before.2);
    }
}
