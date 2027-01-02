//! Defines CQL protocol-level types and traits for interacting with ScyllaDB/Cassandra.
//!
//! Mainly intended to be used by the ScyllaDB driver, but can also be useful for other
//! applications that need to interact with CQL.

#![allow(missing_docs)]

pub mod frame;

pub use scylla_cql_core::DeserializeRow;
pub use scylla_cql_core::DeserializeValue;
pub use scylla_cql_core::SerializeRow;
pub use scylla_cql_core::SerializeValue;

pub mod deserialize;
pub mod serialize;

pub mod value;

pub mod utils;

#[doc(hidden)]
pub use scylla_cql_core::_macro_internal;

#[cfg(not(scylla_contract_mutations))]
cpp_contracts_macros::extern_contract! {
    #[boundary(id = "ffi/compression-lz4-and-snap", safety = "LZ4 frame compression/decompression")]
    extern crate lz4_flex;
}

cpp_contracts_macros::extern_contract! {
    #[boundary(id = "generated/workspace-sibling-crate-abi", safety = "Require the selected CQL core implementation and its remaining premises")]
    extern crate scylla_cql_core;
    #[boundary(id = "ffi/compression-lz4-and-snap", safety = "Snappy frame compression/decompression")]
    extern crate snap;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "CQL byte buffer utilities")]
    extern crate bytes;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "UUID representation and formatting")]
    extern crate uuid;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Iterator helpers")]
    extern crate itertools;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "thiserror Error derive helpers")]
    extern crate thiserror;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional serde serialization traits")]
    extern crate serde;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Optional serde_core serialization traits")]
    extern crate serde_core;
    #[boundary(id = "runtime/tokio-cooperative-deadlines", safety = "Tokio AsyncRead/AsyncWrite framing I/O")]
    extern crate tokio;
    #[boundary(id = "unsafe/yoke-self-borrowed-metadata", safety = "Yoke self-borrowed metadata cart")]
    extern crate yoke;
    #[boundary(id = "unsafe/yoke-self-borrowed-metadata", safety = "StableDeref marker for yoke carts")]
    extern crate stable_deref_trait;
}
