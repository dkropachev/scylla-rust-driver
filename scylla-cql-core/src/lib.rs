//! Stable public API types for the ScyllaDB Rust driver.
//!
//! This crate contains CQL data types and traits that form part of the stable
//! public API of the `scylla` driver crate. It is re-exported by both `scylla`
//! and `scylla-cql`, ensuring type identity is preserved across versions.

#![allow(missing_docs)]

pub use scylla_macros::DeserializeRow;
pub use scylla_macros::DeserializeValue;
pub use scylla_macros::SerializeRow;
pub use scylla_macros::SerializeValue;

pub mod deserialize;
pub mod frame;
pub(crate) mod pretty;
pub mod utils;

pub mod serialize;
pub mod value;

#[doc(hidden)]
pub mod _macro_internal;

#[cfg(test)]
mod macros_tests;

#[cfg(doctest)]
mod macros_doctests;

#[cfg(scylla_contract_mutations)]
mod contract_mutations;

cpp_contracts_macros::extern_contract! {
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "CQL byte buffer and serialization utility crates")]
    extern crate bytes;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "UUID representation and formatting")]
    extern crate uuid;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional chrono date/time CQL adapters")]
    extern crate chrono;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional time date/time CQL adapters")]
    extern crate time;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional num-bigint varint CQL adapters")]
    extern crate num_bigint;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional bigdecimal decimal CQL adapters")]
    extern crate bigdecimal;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional secrecy wrapper CQL adapters")]
    extern crate secrecy;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional serde serialization traits")]
    extern crate serde;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional serde_core serialization traits")]
    extern crate serde_core;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "thiserror Error derive helpers")]
    extern crate thiserror;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "zeroize trait used by secrecy adapters")]
    extern crate zeroize;
}
