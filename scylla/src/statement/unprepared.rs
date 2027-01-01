//! Defines the [`Statement`] type, which represents an unprepared CQL statement.

use super::{PageSize, StatementConfig};
use crate::client::execution_profile::ExecutionProfileHandle;
use crate::frame::types::{Consistency, SerialConsistency};
use crate::observability::history::HistoryListener;
use crate::policies::load_balancing::LoadBalancingPolicy;
use crate::policies::retry::RetryPolicy;
use std::sync::Arc;
use std::time::Duration;

/// **Unprepared** CQL statement.
///
/// This represents a CQL statement that can be executed on a server.
#[derive(Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct Statement {
    pub(crate) config: StatementConfig,

    /// The CQL statement text.
    pub contents: String,
    page_size: PageSize,
}

impl Statement {
    /// Creates a new [`Statement`] from a CQL statement string.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(query_text: impl Into<String>) -> Self {
        Self {
            contents: query_text.into(),
            page_size: PageSize::default(),
            config: Default::default(),
        }
    }

    /// Returns self with page size set to the given value.
    ///
    /// Use [`PageSize::new`] to validate a row count.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn with_page_size(mut self, page_size: PageSize) -> Self {
        self.set_page_size(page_size);
        self
    }

    /// Sets the page size for this CQL statement.
    ///
    /// Use [`PageSize::new`] to validate a row count.
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(
            self.page_size == page_size.0
                && self.config.is_idempotent == old(self.config.is_idempotent)
                && self.config.tracing == old(self.config.tracing)
                && self.config.skip_result_metadata == old(self.config.skip_result_metadata)
                && self.config.timestamp.tag == old(self.config.timestamp.tag)
                && (self.config.timestamp.tag == 0 || self.config.timestamp.Some == old(self.config.timestamp.Some))
                && self.config.consistency.tag == old(self.config.consistency.tag)
                && (self.config.consistency.tag == 0 || self.config.consistency.Some == old(self.config.consistency.Some))
        )
    )]
    pub fn set_page_size(&mut self, page_size: PageSize) {
        self.page_size = page_size;
    }

    /// Returns the page size for this CQL statement.
    #[cpp_contracts_macros::contract(ensures(result == self.page_size))]
    pub(crate) fn get_validated_page_size(&self) -> PageSize {
        self.page_size
    }

    /// Returns the page size for this CQL statement.
    #[cpp_contracts_macros::contract(ensures(result == self.page_size))]
    pub fn get_page_size(&self) -> i32 {
        self.page_size.inner()
    }

    /// Sets the consistency to be used when executing this statement.
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(
            self.config.consistency.tag == 1
                && self.config.consistency.Some == c.tag
                && self.config.is_idempotent == old(self.config.is_idempotent)
                && self.config.tracing == old(self.config.tracing)
                && self.config.skip_result_metadata == old(self.config.skip_result_metadata)
                && self.page_size == old(self.page_size)
                && self.config.timestamp.tag == old(self.config.timestamp.tag)
                && (self.config.timestamp.tag == 0 || self.config.timestamp.Some == old(self.config.timestamp.Some))
        )
    )]
    pub fn set_consistency(&mut self, c: Consistency) {
        self.config.consistency = Some(c);
    }

    /// Unsets the consistency overridden on this statement.
    /// This means that consistency will be derived from the execution profile
    /// (per-statement or, if absent, the default one).
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(
            self.config.consistency.tag == 0
                && self.config.is_idempotent == old(self.config.is_idempotent)
                && self.config.tracing == old(self.config.tracing)
                && self.config.skip_result_metadata == old(self.config.skip_result_metadata)
                && self.page_size == old(self.page_size)
                && self.config.timestamp.tag == old(self.config.timestamp.tag)
                && (self.config.timestamp.tag == 0 || self.config.timestamp.Some == old(self.config.timestamp.Some))
        )
    )]
    pub fn unset_consistency(&mut self) {
        self.config.consistency = None;
    }

    /// Gets the consistency to be used when executing this statement if it is filled.
    /// If this is empty, the default_consistency of the session will be used.
    #[cpp_contracts_macros::contract(
        ensures(
            result.tag == self.config.consistency.tag
                && (result.tag == 0 || result.Some == self.config.consistency.Some)
        )
    )]
    pub fn get_consistency(&self) -> Option<Consistency> {
        self.config.consistency
    }

    /// Sets the serial consistency to be used when executing this statement.
    /// (Ignored unless the statement is an LWT)
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_serial_consistency(&mut self, sc: Option<SerialConsistency>) {
        self.config.serial_consistency = Some(sc);
    }

    /// Unsets the serial consistency overridden on this statement.
    /// This means that serial consistency will be derived from the execution profile
    /// (per-statement or, if absent, the default one).
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unset_serial_consistency(&mut self) {
        self.config.serial_consistency = None;
    }

    /// Gets the serial consistency to be used when executing this statement.
    /// (Ignored unless the statement is an LWT)
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn get_serial_consistency(&self) -> Option<SerialConsistency> {
        self.config.serial_consistency.flatten()
    }

    /// Sets the idempotence of this statement
    /// A statement is idempotent if it can be applied multiple times without changing the result of the initial application
    /// If set to `true` we can be sure that it is idempotent
    /// If set to `false` it is unknown whether it is idempotent
    /// This is used in [`RetryPolicy`] to decide if retrying a statement execution is safe
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(
            self.config.is_idempotent == is_idempotent
                && self.config.tracing == old(self.config.tracing)
                && self.page_size == old(self.page_size)
                && self.config.skip_result_metadata == old(self.config.skip_result_metadata)
                && self.config.timestamp.tag == old(self.config.timestamp.tag)
                && (self.config.timestamp.tag == 0 || self.config.timestamp.Some == old(self.config.timestamp.Some))
                && self.config.consistency.tag == old(self.config.consistency.tag)
                && (self.config.consistency.tag == 0 || self.config.consistency.Some == old(self.config.consistency.Some))
        )
    )]
    pub fn set_is_idempotent(&mut self, is_idempotent: bool) {
        self.config.is_idempotent = is_idempotent;
    }

    /// Gets the idempotence of this statement
    #[cpp_contracts_macros::contract(ensures(result == self.config.is_idempotent))]
    pub fn get_is_idempotent(&self) -> bool {
        self.config.is_idempotent
    }

    /// Enable or disable CQL Tracing for this statement
    ///
    /// If enabled, statement execution will return a [QueryResult](crate::response::query_result::QueryResult) /
    /// [QueryPager](crate::client::pager::QueryPager) containing tracing_id
    /// which can be used to query tracing information about the execution of this statement.
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(
            self.config.tracing == should_trace
                && self.config.is_idempotent == old(self.config.is_idempotent)
                && self.page_size == old(self.page_size)
                && self.config.skip_result_metadata == old(self.config.skip_result_metadata)
                && self.config.timestamp.tag == old(self.config.timestamp.tag)
                && (self.config.timestamp.tag == 0 || self.config.timestamp.Some == old(self.config.timestamp.Some))
                && self.config.consistency.tag == old(self.config.consistency.tag)
                && (self.config.consistency.tag == 0 || self.config.consistency.Some == old(self.config.consistency.Some))
        )
    )]
    pub fn set_tracing(&mut self, should_trace: bool) {
        self.config.tracing = should_trace;
    }

    /// Gets whether tracing is enabled for this statement
    #[cpp_contracts_macros::contract(ensures(result == self.config.tracing))]
    pub fn get_tracing(&self) -> bool {
        self.config.tracing
    }

    /// Sets the default timestamp for this statement in microseconds.
    /// If not None, it will replace the server side assigned timestamp as default timestamp
    /// If a statement contains a `USING TIMESTAMP` clause, calling this method won't change
    /// anything
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(
            self.config.timestamp.tag == timestamp.tag
                && (self.config.timestamp.tag == 0 || self.config.timestamp.Some == timestamp.Some)
                && self.config.is_idempotent == old(self.config.is_idempotent)
                && self.config.tracing == old(self.config.tracing)
                && self.config.skip_result_metadata == old(self.config.skip_result_metadata)
                && self.page_size == old(self.page_size)
                && self.config.consistency.tag == old(self.config.consistency.tag)
                && (self.config.consistency.tag == 0 || self.config.consistency.Some == old(self.config.consistency.Some))
        )
    )]
    pub fn set_timestamp(&mut self, timestamp: Option<i64>) {
        self.config.timestamp = timestamp
    }

    /// Gets the default timestamp for this statement in microseconds.
    #[cpp_contracts_macros::contract(
        ensures(
            result.tag == self.config.timestamp.tag
                && (result.tag == 0 || result.Some == self.config.timestamp.Some)
        )
    )]
    pub fn get_timestamp(&self) -> Option<i64> {
        self.config.timestamp
    }

    /// Sets the client-side timeout for this statement.
    /// If not None, the driver will stop waiting for the request
    /// to finish after `timeout` passed.
    /// Otherwise, execution profile timeout will be applied.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_request_timeout(&mut self, timeout: Option<Duration>) {
        self.config.request_timeout = timeout
    }

    /// Gets client timeout associated with this statement.
    #[cpp_contracts_macros::contract(ensures(result == self.config.request_timeout))]
    pub fn get_request_timeout(&self) -> Option<Duration> {
        self.config.request_timeout
    }

    /// Set the retry policy for this statement, overriding the one from execution profile if not None.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_retry_policy(&mut self, retry_policy: Option<Arc<dyn RetryPolicy>>) {
        self.config.retry_policy = retry_policy;
    }

    /// Get the retry policy set for the statement.
    ///
    /// This method returns the retry policy that is **overridden** on this statement.
    /// In other words, it returns the retry policy set using [`Statement::set_retry_policy`].
    /// This does not take the retry policy from the set execution profile into account.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn get_retry_policy(&self) -> Option<&Arc<dyn RetryPolicy>> {
        self.config.retry_policy.as_ref()
    }

    /// Set the load balancing policy for this statement, overriding the one from execution profile if not None.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_load_balancing_policy(
        &mut self,
        load_balancing_policy: Option<Arc<dyn LoadBalancingPolicy>>,
    ) {
        self.config.load_balancing_policy = load_balancing_policy;
    }

    /// Get the load balancing policy set for the statement.
    ///
    /// This method returns the load balancing policy that is **overridden** on this statement.
    /// In other words, it returns the load balancing policy set using [`Statement::set_load_balancing_policy`].
    /// This does not take the load balancing policy from the set execution profile into account.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn get_load_balancing_policy(&self) -> Option<&Arc<dyn LoadBalancingPolicy>> {
        self.config.load_balancing_policy.as_ref()
    }

    /// Sets the listener capable of listening what happens during statement execution.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_history_listener(&mut self, history_listener: Arc<dyn HistoryListener>) {
        self.config.history_listener = Some(history_listener);
    }

    /// Removes the listener set by `set_history_listener`.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn remove_history_listener(&mut self) -> Option<Arc<dyn HistoryListener>> {
        self.config.history_listener.take()
    }

    /// Associates the query with execution profile referred by the provided handle.
    /// Handle may be later remapped to another profile, and query will reflect those changes.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_execution_profile_handle(&mut self, profile_handle: Option<ExecutionProfileHandle>) {
        self.config.execution_profile_handle = profile_handle;
    }

    /// Borrows the execution profile handle associated with this statement.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn get_execution_profile_handle(&self) -> Option<&ExecutionProfileHandle> {
        self.config.execution_profile_handle.as_ref()
    }
}

impl From<String> for Statement {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(s: String) -> Statement {
        Statement::new(s)
    }
}

impl<'a> From<&'a str> for Statement {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(s: &'a str) -> Statement {
        Statement::new(s.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_size_rejects_nonpositive_counts_before_assignment() {
        let mut statement =
            Statement::new("SELECT a FROM ks.t").with_page_size(PageSize::new(1).unwrap());
        for count in [i32::MIN, -1, 0] {
            assert!(PageSize::try_from(count).is_err());
            assert_eq!(statement.get_page_size(), 1);
        }
        statement.set_page_size(i32::MAX.try_into().unwrap());
        assert_eq!(statement.get_page_size(), i32::MAX);
    }
}
