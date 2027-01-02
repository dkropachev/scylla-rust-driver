use std::borrow::Cow;
use thiserror::Error;

/// The type of a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_method(Clone, ensures(result == self.tag))]
#[cpp_contracts_macros::contract_derive_method(PartialEq, ensures(result == (self.tag == other.tag)))]
pub enum BatchType {
    /// By default, all operations in the batch are performed as logged, to ensure all mutations
    /// eventually complete (or none will). See the notes on [UNLOGGED](BatchType::Unlogged) batches for more details.
    /// A `LOGGED` batch to a single partition will be converted to an `UNLOGGED` batch as an optimization.
    Logged = 0,

    /// By default, ScyllaDB uses a batch log to ensure all operations in a batch eventually complete or none will
    /// (note, however, that operations are only isolated within a single partition).
    /// There is a performance penalty for batch atomicity when a batch spans multiple partitions. If you do not want
    /// to incur this penalty, you can tell Scylla to skip the batchlog with the `UNLOGGED` option. If the `UNLOGGED`
    /// option is used, a failed batch might leave the batch only partly applied.
    Unlogged = 1,

    /// Use the `COUNTER` option for batched counter updates. Unlike other updates in ScyllaDB, counter updates
    /// are not idempotent.
    Counter = 2,
}

/// Encountered a malformed batch type.
#[derive(Debug, Error)]
#[error("Malformed batch type: {value}")]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct BatchTypeParseError {
    value: u8,
}

impl TryFrom<u8> for BatchType {
    type Error = BatchTypeParseError;

    #[cpp_contracts_macros::contract(
        ensures(
            (value == 0 && result.tag == 0 && result.Ok == 0)
            || (value == 1 && result.tag == 0 && result.Ok == 1)
            || (value == 2 && result.tag == 0 && result.Ok == 2)
            || (value > 2 && result.tag == 1 && result.Err == value)
        )
    )]
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Logged),
            1 => Ok(Self::Unlogged),
            2 => Ok(Self::Counter),
            _ => Err(BatchTypeParseError { value }),
        }
    }
}

#[test]
fn batch_type_preserves_the_wire_byte() {
    for byte in u8::MIN..=u8::MAX {
        match BatchType::try_from(byte) {
            Ok(kind) => {
                assert!(byte <= 2);
                assert_eq!(kind as u8, byte);
            }
            Err(error) => {
                assert!(byte > 2);
                assert_eq!(error.value, byte);
            }
        }
    }
}

/// A single statement in a batch, which can either be a statement string or a prepared statement ID.
#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Ord)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum BatchStatement<'a> {
    /// Unprepared CQL statement.
    Query {
        /// CQL statement string.
        text: Cow<'a, str>,
    },
    /// Prepared CQL statement.
    Prepared {
        /// Prepared CQL statement's ID.
        id: Cow<'a, [u8]>,
    },
}

impl<'s, 'b> From<&'s BatchStatement<'b>> for BatchStatement<'s> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(value: &'s BatchStatement) -> Self {
        match value {
            BatchStatement::Query { text } => BatchStatement::Query { text: text.clone() },
            BatchStatement::Prepared { id } => BatchStatement::Prepared { id: id.clone() },
        }
    }
}
