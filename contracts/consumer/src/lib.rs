//! Independent downstream uses of the public driver traits.

//! Reusing a renamed column is rejected before metadata is available.
//!
//! ```compile_fail
//! #[derive(scylla::SerializeRow)]
//! struct Duplicate {
//!     key: i32,
//!     #[scylla(rename = "key")]
//!     other: i32,
//! }
//! ```

use scylla::deserialize::FrameSlice;
use scylla::deserialize::row::{ColumnIterator, DeserializeRow};
use scylla::frame::response::result::ColumnSpec;
use scylla::policies::retry::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};
use scylla::serialize::row::{RowSerializationContext, SerializeRow};
use scylla::serialize::writers::RowWriter;

#[derive(Debug, PartialEq, scylla::SerializeRow, scylla::DeserializeRow)]
pub struct Record<T> {
    #[scylla(rename = "k")]
    pub key: T,
    pub other: T,
    pub details: Option<Details<T>>,
    #[scylla(skip)]
    pub scratch: bool,
}

#[derive(Debug, PartialEq, scylla::SerializeValue, scylla::DeserializeValue)]
#[scylla(forbid_excess_udt_fields)]
pub struct Details<T> {
    #[scylla(rename = "v")]
    pub value: T,
    #[scylla(allow_missing, default_when_null)]
    pub revision: i32,
}

#[derive(Debug, PartialEq, scylla::SerializeRow, scylla::DeserializeRow)]
#[scylla(crate = scylla, flavor = "enforce_order")]
pub struct Ordered {
    pub first: i32,
    #[scylla(default_when_null)]
    pub second: i32,
}

#[derive(Debug, PartialEq, scylla::SerializeValue, scylla::DeserializeValue)]
#[scylla(flavor = "enforce_order", skip_name_checks)]
pub struct Position {
    pub first: i32,
    pub second: i32,
}

#[derive(Debug, PartialEq, scylla::SerializeRow, scylla::DeserializeRow)]
pub struct Empty {}

#[derive(scylla::SerializeRow)]
pub struct Flat {
    #[scylla(flatten)]
    pub inner: Record<i32>,
    pub extra: i32,
}

// Public, non-generic roots force both substitutions in a library build.
#[inline(never)]
pub fn round_int(row: &Record<i32>, specs: &[ColumnSpec]) -> Record<i32> {
    round(row, specs)
}

#[inline(never)]
pub fn round_text(row: &Record<String>, specs: &[ColumnSpec]) -> Record<String> {
    round(row, specs)
}

#[inline(never)]
fn round<R: SerializeRow + for<'f, 'm> DeserializeRow<'f, 'm>>(row: &R, specs: &[ColumnSpec]) -> R {
    assert!(!row.is_empty());
    let mut buf = Vec::new();
    row.serialize(
        &RowSerializationContext::from_specs(specs),
        &mut RowWriter::new(&mut buf),
    )
    .unwrap();
    let columns = ColumnIterator::new(specs, FrameSlice::new_borrowed(&buf));
    columns.type_check::<R>().unwrap();
    R::deserialize(columns).unwrap()
}

/// The caller supplies truthful idempotence. Each session spends at most
/// one retry, without overriding the consistency level.
#[derive(Debug, Default)]
pub struct Once {
    used: bool,
}

#[inline(never)]
fn permits_retry(idempotent: bool, used: bool) -> bool {
    idempotent && !used
}

impl Once {
    pub fn decide(&mut self, idempotent: bool) -> RetryDecision {
        if permits_retry(idempotent, self.used) {
            self.used = true;
            RetryDecision::RetrySameTarget(None)
        } else {
            RetryDecision::DontRetry
        }
    }
}

impl RetryPolicy for Once {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(Self::default())
    }
}

impl RetrySession for Once {
    fn decide_should_retry(&mut self, info: RequestInfo) -> RetryDecision {
        self.decide(info.is_idempotent)
    }

    fn reset(&mut self) {
        self.used = false;
    }
}

pub fn delegated(policy: &mut dyn RetrySession, info: RequestInfo) -> RetryDecision {
    policy.decide_should_retry(info)
}
