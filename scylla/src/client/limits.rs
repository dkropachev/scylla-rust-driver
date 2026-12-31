//! Optional limits shared by the public request and its speculative fibers.

use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Session-wide ceilings, independent of statement and execution profile settings.
///
/// Each `None` disables the corresponding ceiling (the default). These limits
/// never change the CQL protocol. Timeouts and cancelled attempts can leave a
/// request running at the server. Retrying a write can duplicate its effects.
#[derive(Clone, Copy, Debug, Default)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct ExecutionLimits {
    /// Additional attempts per query, execute or batch, including speculative
    /// execution, connection selection failures and retries after UNPREPARED.
    /// Zero permits only one attempt. Initial preparation of statements is
    /// separate from retrying a request. Each page gets a new budget.
    ///
    /// When a retry cannot start, the fiber returns its last error. A new
    /// speculative fiber without credit sends nothing. It can still run
    /// history callbacks and consume a plan item before checking credit.
    /// Other admitted fibers can still complete under the usual selection rules.
    pub max_retries: Option<u32>,

    /// Outer timeout for query, execute, batch, prepare, prepare_batch and
    /// use_keyspace, from the first poll before admission through result
    /// processing. For automatic paging, this covers pager construction and
    /// separately each subsequent fetch, excluding channel delivery.
    /// For `CachingSession`, each underlying `Session` call gets a new
    /// interval. Cache lookup is outside it, and a miss can require a
    /// separate preparation before execution.
    ///
    /// Statement and profile timeouts still apply inside this interval. The
    /// operation gets a poll first, even for zero. A ready result wins a tie.
    /// Timers cannot interrupt synchronous work. Cancellation runs cleanup.
    /// The timeout error reports the duration of the timer that won.
    pub max_request_duration: Option<Duration>,

    /// Retire the connection when any abandoned stream reaches this age.
    /// Zero allows immediate retirement. Expiry requires clock and router
    /// service. All unresolved waiters on the connection see a connection
    /// failure. The ordinary aggregate orphan threshold remains in force.
    pub orphan_lifetime: Option<Duration>,
}

impl ExecutionLimits {
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_signals_or_drops
            ),
            eventually(CompletedOrFailed)
        )
    )]
    pub(crate) async fn run<T, E>(
        self,
        request: impl Future<Output = Result<T, E>>,
        expired: fn(Duration) -> E,
    ) -> Result<T, E> {
        match self.max_request_duration {
            None => request.await,
            Some(duration) => tokio::time::timeout(duration, request)
                .await
                .unwrap_or_else(|_| Err(expired(duration))),
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn attempts(self) -> AttemptBudget {
        AttemptBudget(
            self.max_retries
                .map(|n| Arc::new(Mutex::new(u64::from(n).saturating_add(1)))),
        )
    }
}

/// One shared counter per logical request. No allocation or lock by default.
/// Never hold the lock across a call into user code or a suspension.
#[derive(Clone, Default)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct AttemptBudget(Option<Arc<Mutex<u64>>>);

impl AttemptBudget {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn admit(&self) -> bool {
        let Some(counter) = &self.0 else {
            return true;
        };
        // A poisoned budget cannot safely admit another attempt.
        let Ok(mut remaining) = counter.lock() else {
            return false;
        };
        let Some(next) = remaining.checked_sub(1) else {
            return false;
        };
        *remaining = next;
        true
    }
}

#[test]
fn attempts_share_a_bounded_counter_and_stop_on_poison() {
    let limits = ExecutionLimits {
        max_retries: Some(1),
        ..Default::default()
    };
    let attempts = limits.attempts();
    assert!(attempts.admit());
    assert!(attempts.clone().admit());
    assert!(!attempts.admit());
    assert!(!attempts.admit());

    let attempts = limits.attempts();
    assert!(
        std::panic::catch_unwind(|| {
            let _guard = attempts.0.as_ref().unwrap().lock().unwrap();
            panic!("poison attempt counter")
        })
        .is_err()
    );
    assert!(!attempts.admit());
}
