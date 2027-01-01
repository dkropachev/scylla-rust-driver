//! Speculative execution mechanism allows the driver to send speculative requests to
//! multiple nodes in the cluster when the current target takes too long to respond.
//! This can help reduce latency for requests that may be slow due to network issues
//! or node load.

use futures::{
    future::{Either, select},
    stream::{FuturesUnordered, StreamExt},
};
#[cfg(feature = "metrics")]
use std::sync::Arc;
use std::time::Duration;
use tracing::{Instrument, trace_span};

use crate::errors::{RequestAttemptError, RequestError};
#[cfg(feature = "metrics")]
use crate::observability::metrics::Metrics;
use crate::utils::set_boxed;

/// [`Context`] is passed as an argument to [`SpeculativeExecutionPolicy`] methods.
#[non_exhaustive]
pub struct Context {
    #[cfg(feature = "metrics")]
    /// Metrics instance that can be used as a context for deciding on speculative
    /// execution.
    pub metrics: Arc<Metrics>,
}

/// The policy that decides if the driver will send speculative queries to the
/// next targets when the current target takes too long to respond.
///
/// Speculative execution only fires for statements explicitly marked as
/// idempotent ([`Statement::set_is_idempotent(true)`](crate::statement::unprepared::Statement::set_is_idempotent) or
/// [`PreparedStatement::set_is_idempotent(true)`](crate::statement::prepared::PreparedStatement::set_is_idempotent)). Non-idempotent statements
/// bypass this policy entirely so the driver does not duplicate side-effecting
/// writes across racing fibers.
// TODO(2.0): Consider renaming the methods to get rid of "retry" naming.
pub trait SpeculativeExecutionPolicy: std::fmt::Debug + Send + Sync {
    /// The maximum number of speculative executions that will be triggered
    /// for a given request (does not include the initial request)
    fn max_retry_count(&self, context: &Context) -> usize;

    /// The delay between each speculative execution
    fn retry_interval(&self, context: &Context) -> Duration;

    /// Lets the driver recognise its own built-in policies by downcasting, so that
    /// the driver configuration report can describe them precisely. Implementations
    /// outside this crate keep the `None` default and are reported generically.
    ///
    /// Not part of the stable API; may change at any time.
    #[doc(hidden)]
    #[cpp_contracts_macros::contract(ensures(result.is_none()))]
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// Name used to describe this policy generically in the driver configuration
    /// report. The default is the implementor's own type name, so no implementation
    /// is required.
    ///
    /// Not part of the stable API; may change at any time.
    #[doc(hidden)]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn reported_name(&self) -> &'static str {
        crate::policies::simple_type_name::<Self>()
    }
}

/// A [`SpeculativeExecutionPolicy`] that schedules a given number of speculative
/// executions, separated by a fixed delay.
#[derive(Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct SimpleSpeculativeExecutionPolicy {
    /// The maximum number of speculative executions that will be triggered
    /// for a given request (does not include the initial request)
    pub max_retry_count: usize,

    /// The delay between each speculative execution
    pub retry_interval: Duration,
}

/// A policy that triggers speculative executions when the request to the current
/// target is above a given percentile.
#[cfg(feature = "metrics")]
#[derive(Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct PercentileSpeculativeExecutionPolicy {
    /// The maximum number of speculative executions that will be triggered
    /// for a given request (does not include the initial request)
    pub max_retry_count: usize,

    /// The percentile that a request's latency must fall into to be considered
    /// slow (ex: 99.0)
    pub percentile: f64,
}

impl SpeculativeExecutionPolicy for SimpleSpeculativeExecutionPolicy {
    #[cpp_contracts_macros::contract(ensures(result == self.max_retry_count))]
    fn max_retry_count(&self, _: &Context) -> usize {
        self.max_retry_count
    }

    #[cpp_contracts_macros::contract(ensures(result == self.retry_interval))]
    fn retry_interval(&self, _: &Context) -> Duration {
        self.retry_interval
    }

    #[cpp_contracts_macros::contract(ensures(result.is_some()))]
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

#[cfg(feature = "metrics")]
impl SpeculativeExecutionPolicy for PercentileSpeculativeExecutionPolicy {
    #[cpp_contracts_macros::contract(ensures(result == self.max_retry_count))]
    fn max_retry_count(&self, _: &Context) -> usize {
        self.max_retry_count
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn retry_interval(&self, context: &Context) -> Duration {
        let interval = context.metrics.get_latency_percentile_ms(self.percentile);
        let ms = match interval {
            Ok(d) => d,
            Err(e) => {
                tracing::warn!(
                    "Failed to get latency percentile ({}), defaulting to 100 ms",
                    e
                );
                100
            }
        };
        Duration::from_millis(ms)
    }

    #[cpp_contracts_macros::contract(ensures(result.is_some()))]
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

/// Checks if a result created in a speculative execution branch can be ignored.
///
/// We should ignore errors such that their presence when executing the request
/// on one node, does not imply that the same error will appear during retry on some other node.
#[cpp_contracts_macros::contract(ensures(true))]
fn can_be_ignored<ResT>(result: &Result<ResT, RequestError>) -> bool {
    match result {
        Ok(_) => false,
        // Do not remove this lint!
        // It's there for a reason - we don't want new variants
        // automatically fall under `_` pattern when they are introduced.
        #[deny(clippy::wildcard_enum_match_arm)]
        Err(e) => match e {
            // This error should not appear here. Anyway, if it possibly could
            // in the future, it should not be ignored.
            RequestError::EmptyPlan => false,

            // The request deadline applies to all fibers. The executor
            // handles this case before classifying other errors.
            RequestError::RequestTimeout(_) => false,

            // Can try on another node.
            RequestError::ConnectionPoolError { .. } => true,

            RequestError::LastAttemptError(e) => {
                // Do not remove this lint!
                // It's there for a reason - we don't want new variants
                // automatically fall under `_` pattern when they are introduced.
                #[deny(clippy::wildcard_enum_match_arm)]
                match e {
                    // Errors that will almost certainly appear for other nodes as well
                    RequestAttemptError::Timestamp(_)
                    | RequestAttemptError::SerializationError(_)
                    | RequestAttemptError::CqlRequestSerialization(_)
                    | RequestAttemptError::BodyExtensionsParseError(_)
                    | RequestAttemptError::CqlResultParseError(_)
                    | RequestAttemptError::CqlErrorParseError(_)
                    | RequestAttemptError::UnexpectedResponse(_)
                    | RequestAttemptError::RepreparedIdChanged { .. }
                    | RequestAttemptError::RepreparedMetadataChanged
                    | RequestAttemptError::RepreparedIdMissingInBatch
                    | RequestAttemptError::NonfinishedPagingState => false,

                    // Errors that can be ignored
                    RequestAttemptError::BrokenConnectionError(_)
                    | RequestAttemptError::UnableToAllocStreamId => true,

                    // Handle DbErrors
                    RequestAttemptError::DbError(db_error, _) => db_error.can_speculative_retry(),
                }
            }
        },
    }
}

const EMPTY_PLAN_ERROR: RequestError = RequestError::EmptyPlan;

// The initial attempt is free. Each subsequent launch must reserve
// exactly one retry, even if the timer fires again before any response.
#[cpp_contracts_macros::contract(
    modifies(remaining),
    ensures(result == (old(remaining) > 0) &&
        remaining == if result { old(remaining) - 1 } else { 0 })
)]
fn reserve_retry(remaining: &mut usize) -> bool {
    if *remaining == 0 {
        return false;
    }
    *remaining -= 1;
    true
}

#[cpp_contracts_macros::contract(
    ensures(true),
    progress(
        assumes(
            runnable_eventually_polled,
            wake_eventually_delivered,
            timer_eventually_fires,
            peer_eventually_responds_or_closes
        ),
        eventually(CompletedOrExhausted)
    )
)]
pub(crate) async fn execute<QueryFut, T>(
    policy: &dyn SpeculativeExecutionPolicy,
    context: &Context,
    mut query_runner_generator: impl FnMut(bool) -> QueryFut,
) -> Result<T, RequestError>
where
    QueryFut: Future<Output = Option<Result<T, RequestError>>>,
{
    let mut retries_remaining = policy.max_retry_count(context);
    let retry_interval = policy.retry_interval(context);

    let mut async_tasks = FuturesUnordered::new();
    async_tasks.push(
        query_runner_generator(false)
            .instrument(trace_span!("Speculative execution: original query")),
    );

    let mut sleep = std::pin::pin!(tokio::time::sleep(retry_interval));

    // Boxed, as it is set only after an ignored error: inline, its size and
    // 16-byte alignment would weigh on the future of every request.
    let mut last_error: Option<Box<Result<T, RequestError>>> = None;
    loop {
        // Prefer completed attempts when the deadline and a result are
        // ready together. A drained set can still have a retry scheduled.
        let next = crate::utils::race::some(async_tasks.next());
        let timer = crate::utils::race::when(retries_remaining != 0, sleep.as_mut());
        let result = match select(std::pin::pin!(next), std::pin::pin!(timer)).await {
            Either::Left((result, _)) => Some(result),
            Either::Right(_) => None,
        };
        match result {
            None => {
                let before = retries_remaining;
                if reserve_retry(&mut retries_remaining) {
                    async_tasks.push(query_runner_generator(true).instrument(trace_span!(
                        "Speculative execution",
                        retries_remaining = before
                    )));
                    sleep.set(tokio::time::sleep(retry_interval));
                }
            }
            Some(Some(result)) => {
                if matches!(result, Err(RequestError::RequestTimeout(_))) {
                    // No new attempts can start. Let an already-ready sibling
                    // finish before the outer timeout cancels pending work.
                    retries_remaining = 0;
                } else if !can_be_ignored(&result) {
                    return result;
                }
                // A transient error must not displace a timeout observed
                // first. The wake order of two fibers is unspecified.
                if !matches!(
                    last_error.as_deref(),
                    Some(Err(RequestError::RequestTimeout(_)))
                ) {
                    set_boxed(&mut last_error, result);
                }
            }
            Some(None) => {
                // The plan or shared budget ran out. Let existing attempts finish.
                retries_remaining = 0;
            }
        }
        if async_tasks.is_empty() && retries_remaining == 0 {
            return last_error.map_or(Err(EMPTY_PLAN_ERROR), |result| *result);
        }
    }
}

#[cfg(test)]
mod tests {
    mod retry_accounting;

    #[test]
    fn launch_consumes_exactly_one_retry() {
        for initial in [0, 1, 2, 255, usize::MAX] {
            let mut left = initial;
            for attempt in 0..4 {
                assert_eq!(super::reserve_retry(&mut left), attempt < initial);
                assert_eq!(left, initial.saturating_sub(attempt + 1));
            }
        }
    }

    // Important to start tests with paused clock. If starting unpaused, and calling `tokio::time::pause()`, then
    // things like `sleep` will advance the timer not fully accurately (I have no idea why), causing
    // few ms added clock advancement at the end of the test.
    // Starting paused is done with `#[tokio::test(flavor = "current_thread", start_paused = true)]`.
    // Pausing can only be done with current_thread executor.

    #[cfg(feature = "metrics")]
    use std::sync::Arc;
    use std::sync::LazyLock;
    use std::time::Duration;

    use std::assert_matches;

    use crate::errors::{RequestAttemptError, RequestError};
    #[cfg(feature = "metrics")]
    use crate::observability::metrics::Metrics;
    use crate::policies::speculative_execution::{Context, SimpleSpeculativeExecutionPolicy};
    use crate::response::Coordinator;

    static EMPTY_CONTEXT: LazyLock<Context> = LazyLock::new(|| Context {
        #[cfg(feature = "metrics")]
        metrics: Arc::new(Metrics::new().expect("valid histogram configuration")),
    });

    static IGNORABLE_ERROR: Option<Result<((), Coordinator), RequestError>> = Some(Err(
        RequestError::LastAttemptError(RequestAttemptError::UnableToAllocStreamId),
    ));

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn zero_retries_drain_after_timer_is_spent() {
        let policy = SimpleSpeculativeExecutionPolicy {
            max_retry_count: 0,
            retry_interval: Duration::from_secs(1),
        };
        let result = super::execute(&policy, &EMPTY_CONTEXT, |retry| async move {
            assert!(!retry);
            tokio::time::sleep(Duration::from_secs(2)).await;
            IGNORABLE_ERROR.clone()
        })
        .await;
        assert_matches!(
            result,
            Err(RequestError::LastAttemptError(
                RequestAttemptError::UnableToAllocStreamId
            ))
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn winning_retry_cancels_original_attempt() {
        let policy = SimpleSpeculativeExecutionPolicy {
            max_retry_count: 1,
            retry_interval: Duration::from_secs(1),
        };
        let (sender, mut receiver) = tokio::sync::oneshot::channel::<()>();
        let mut original = Some(sender);
        let result = super::execute(&policy, &EMPTY_CONTEXT, |retry| {
            let guard = original.take();
            async move {
                if retry {
                    assert!(guard.is_none());
                    return Some(Ok(()));
                }
                let _sender = guard.unwrap();
                std::future::pending().await
            }
        })
        .await;
        result.unwrap();
        assert_matches!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_exhausted_plan_with_running_fibers() {
        let policy = SimpleSpeculativeExecutionPolicy {
            max_retry_count: 5,
            retry_interval: Duration::from_secs(1),
        };

        let generator = {
            // Index of the fiber, 0 for first execution.
            let mut counter = 0;
            move |_first: bool| {
                let future = {
                    let fiber_idx = counter;
                    async move {
                        match fiber_idx.cmp(&4) {
                            std::cmp::Ordering::Less => {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                IGNORABLE_ERROR.clone()
                            }
                            std::cmp::Ordering::Equal => None,
                            std::cmp::Ordering::Greater => {
                                panic!("Too many speculative executions - expected 4")
                            }
                        }
                    }
                };
                counter += 1;
                future
            }
        };

        let now = tokio::time::Instant::now();
        let res = super::execute(&policy, &EMPTY_CONTEXT, generator).await;
        assert_matches!(
            res,
            Err(RequestError::LastAttemptError(
                RequestAttemptError::UnableToAllocStreamId
            ))
        );
        // t - now
        // First execution is started at t
        // Speculative executions - at t+1, t+2, t+3, t+4
        // The one at t+4 will return first, with None, preventing starting new one at t+5.
        // Then execute should wait on spawned fibers. Last one will be the one spawned at t+3, finishing at t+8.
        assert_eq!(
            tokio::time::Instant::now(),
            now.checked_add(Duration::from_secs(8)).unwrap()
        )
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_exhausted_plan_last_running_fiber() {
        let policy = SimpleSpeculativeExecutionPolicy {
            max_retry_count: 5,
            // Each attempt will finish before next starts
            retry_interval: Duration::from_secs(6),
        };

        let generator = {
            // Index of the fiber, 0 for first execution.
            let mut counter = 0;
            move |_first: bool| {
                let future = {
                    let fiber_idx = counter;
                    async move {
                        match fiber_idx.cmp(&4) {
                            std::cmp::Ordering::Less => {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                IGNORABLE_ERROR.clone()
                            }
                            std::cmp::Ordering::Equal => None,
                            std::cmp::Ordering::Greater => {
                                panic!("Too many speculative executions - expected 4")
                            }
                        }
                    }
                };
                counter += 1;
                future
            }
        };

        let now = tokio::time::Instant::now();
        let res = super::execute(&policy, &EMPTY_CONTEXT, generator).await;
        assert_matches!(
            res,
            Err(RequestError::LastAttemptError(
                RequestAttemptError::UnableToAllocStreamId
            ))
        );
        // t - now
        // First execution is started at t
        // Speculative executions - at t+6, t+12, t+18, t+24
        // Each execution finishes before next starts. The one at t+24 finishes instantly with
        // None, so the next one should not be started.
        assert_eq!(
            tokio::time::Instant::now(),
            now.checked_add(Duration::from_secs(24)).unwrap()
        )
    }

    // Regresion test for https://github.com/scylladb/scylla-rust-driver/issues/1085
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_se_panic_on_ignorable_errors() {
        let policy = SimpleSpeculativeExecutionPolicy {
            max_retry_count: 5,
            // Each attempt will finish before next starts
            retry_interval: Duration::from_secs(1),
        };

        let generator = {
            move |_first: bool| async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                IGNORABLE_ERROR.clone()
            }
        };

        let now = tokio::time::Instant::now();
        let res = super::execute(&policy, &EMPTY_CONTEXT, generator).await;
        assert_matches!(
            res,
            Err(RequestError::LastAttemptError(
                RequestAttemptError::UnableToAllocStreamId
            ))
        );
        // t - now
        // First execution is started at t
        // Speculative executions - at t+1, t+2, t+3, t+4, t+5
        // Each execution sleeps 5 seconds and returns ignorable error.
        // Last execution should finish at t+10.
        assert_eq!(
            tokio::time::Instant::now(),
            now.checked_add(Duration::from_secs(10)).unwrap()
        )
    }
}

#[test]
fn incompatible_reprepare_is_terminal() {
    let failure = RequestError::LastAttemptError(RequestAttemptError::RepreparedMetadataChanged);
    assert!(!can_be_ignored::<()>(&Err(failure)));
}
