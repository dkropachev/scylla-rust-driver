//! Policies to decide whether to retry a request and how to do so.

mod default;
mod downgrading_consistency;
mod fallthrough;
mod retry_policy;

pub use default::{DefaultRetryPolicy, DefaultRetrySession};
pub use downgrading_consistency::{
    DowngradingConsistencyRetryPolicy, DowngradingConsistencyRetrySession,
};
pub use fallthrough::{FallthroughRetryPolicy, FallthroughRetrySession};
pub use retry_policy::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};

#[cfg(test)]
mod tests {
    use super::{DefaultRetryPolicy, RequestInfo, RetryDecision, RetryPolicy};
    use crate::errors::{DbError, RequestAttemptError, WriteType};
    use crate::statement::Consistency;

    #[test]
    fn write_timeout_budget_is_local_to_each_request() {
        use RetryDecision::{DontRetry, RetrySameTarget};

        let timeout = RequestAttemptError::DbError(
            DbError::WriteTimeout {
                consistency: Consistency::Quorum,
                received: 1,
                required: 2,
                write_type: WriteType::BatchLog,
            },
            String::new(),
        );
        let attempt = |is_idempotent, consistency| RequestInfo {
            error: &timeout,
            is_idempotent,
            consistency,
        };
        let eligible = || attempt(true, Consistency::Quorum);
        let policy = DefaultRetryPolicy::new();
        let mut first = policy.new_session();
        let mut second = policy.new_session();

        // Rejecting an attempt must leave that request's allowance available.
        assert_eq!(
            first.decide_should_retry(attempt(false, Consistency::Quorum)),
            DontRetry
        );
        assert_eq!(
            first.decide_should_retry(attempt(true, Consistency::Serial)),
            DontRetry
        );
        assert_eq!(first.decide_should_retry(eligible()), RetrySameTarget(None));
        assert_eq!(first.decide_should_retry(eligible()), DontRetry);

        // A second request through the same policy still has its own allowance.
        assert_eq!(
            second.decide_should_retry(eligible()),
            RetrySameTarget(None)
        );
        first.reset();
        assert_eq!(second.decide_should_retry(eligible()), DontRetry);
        assert_eq!(first.decide_should_retry(eligible()), RetrySameTarget(None));
        assert_eq!(first.decide_should_retry(eligible()), DontRetry);
    }
}
