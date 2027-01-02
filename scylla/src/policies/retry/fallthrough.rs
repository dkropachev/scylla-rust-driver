use super::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};

/// Forwards all errors directly to the user, never retries
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct FallthroughRetryPolicy;

/// Implementation of [RetrySession] for [FallthroughRetryPolicy].
pub struct FallthroughRetrySession;

impl FallthroughRetryPolicy {
    /// Creates a new instance of [FallthroughRetryPolicy].
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new() -> FallthroughRetryPolicy {
        FallthroughRetryPolicy
    }
}

impl Default for FallthroughRetryPolicy {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn default() -> FallthroughRetryPolicy {
        FallthroughRetryPolicy
    }
}

impl RetryPolicy for FallthroughRetryPolicy {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(FallthroughRetrySession)
    }

    #[cpp_contracts_macros::contract(ensures(result.is_some()))]
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

impl RetrySession for FallthroughRetrySession {
    #[cpp_contracts_macros::contract(ensures(result == variant(DontRetry)))]
    fn decide_should_retry(&mut self, _query_info: RequestInfo) -> RetryDecision {
        RetryDecision::DontRetry
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn reset(&mut self) {}
}
