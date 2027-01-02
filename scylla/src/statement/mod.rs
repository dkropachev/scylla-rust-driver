//! This module holds entities representing various kinds of CQL statements,
//! together with their execution options.
//! The following statements are supported:
//! - Query (unprepared statements),
//! - PreparedStatement,
//! - Batch.

use std::{sync::Arc, time::Duration};

use thiserror::Error;

use crate::client::execution_profile::ExecutionProfileHandle;
use crate::observability::history::HistoryListener;
use crate::policies::load_balancing::LoadBalancingPolicy;
use crate::policies::retry::RetryPolicy;

pub mod batch;
pub mod bound;
pub mod prepared;
pub mod unprepared;

pub use crate::frame::types::{Consistency, SerialConsistency};
pub use unprepared::Statement;

// This is the default common to drivers.
const DEFAULT_PAGE_SIZE: i32 = 5000;

#[derive(Debug, Clone, Default)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct StatementConfig {
    pub(crate) consistency: Option<Consistency>,
    pub(crate) serial_consistency: Option<Option<SerialConsistency>>,

    pub(crate) is_idempotent: bool,

    pub(crate) skip_result_metadata: bool,
    pub(crate) tracing: bool,
    pub(crate) timestamp: Option<i64>,
    pub(crate) request_timeout: Option<Duration>,

    pub(crate) history_listener: Option<Arc<dyn HistoryListener>>,

    pub(crate) execution_profile_handle: Option<ExecutionProfileHandle>,
    pub(crate) load_balancing_policy: Option<Arc<dyn LoadBalancingPolicy>>,
    pub(crate) retry_policy: Option<Arc<dyn RetryPolicy>>,
}

impl StatementConfig {
    /// Determines the consistency of a query
    #[must_use]
    #[cpp_contracts_macros::contract(
        ensures(result == if self.consistency.tag == 1 { self.consistency.Some } else { default_consistency.tag })
    )]
    pub(crate) fn determine_consistency(&self, default_consistency: Consistency) -> Consistency {
        self.consistency.unwrap_or(default_consistency)
    }
}

#[derive(Debug, Clone, Copy, Error)]
#[error("Invalid page size provided: {0}; valid values are [1, i32::MAX]")]
/// Invalid page size was provided.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_method(Clone, ensures(result == self.0))]
pub struct InvalidPageSize(i32);

/// Size of a single page when performing paged queries to the DB.
/// Configurable on statements, used in `Session::{query,execute}_{iter,single_page}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_method(Clone, ensures(result == self.0))]
#[cpp_contracts_macros::contract_derive_method(PartialEq, ensures(result == (self.0 == other.0)))]
pub struct PageSize(i32);

impl PageSize {
    pub(crate) const TRACING_QUERY: Self = Self(1024);
    pub(crate) const METADATA_QUERY: Self = Self(1024);

    /// Creates a new positive page size. If a non-positive number is passed,
    /// returns an [InvalidPageSize] error.
    #[inline]
    #[cpp_contracts_macros::contract(
        ensures(if size > 0 { result.tag == 0 && result.Ok == size } else { result.tag == 1 && result.Err == size })
    )]
    pub fn new(size: i32) -> Result<Self, InvalidPageSize> {
        if size > 0 {
            Ok(Self(size))
        } else {
            Err(InvalidPageSize(size))
        }
    }

    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == self.0))]
    pub(crate) fn inner(&self) -> i32 {
        self.0
    }
}

impl Default for PageSize {
    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == 5000))]
    fn default() -> Self {
        Self(DEFAULT_PAGE_SIZE)
    }
}

impl TryFrom<i32> for PageSize {
    type Error = InvalidPageSize;

    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<PageSize> for i32 {
    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == page_size.0))]
    fn from(page_size: PageSize) -> Self {
        page_size.inner()
    }
}
