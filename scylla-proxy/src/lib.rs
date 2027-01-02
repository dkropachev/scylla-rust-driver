#![allow(missing_docs)]

mod actions;
mod errors;
mod frame;
pub mod nlb;
mod prepared_statements;
mod proxy;
mod proxy_protocol;

pub type TargetShard = u16;

pub use actions::{
    Action, Condition, Reaction, RequestReaction, RequestRule, ResponseForger, ResponseReaction,
    ResponseRule, example_db_errors,
};
pub use errors::{
    DoorkeeperError, ForgeError, ForgedRowsError, NodeBuildError, ProxyError, ReadFrameError,
    WorkerError,
};
pub use frame::{FrameParams, RequestFrame, RequestOpcode, ResponseFrame, ResponseOpcode};
pub use proxy::{
    Node, NodeBuilder, Proxy, ProxyBuilder, RunningNode, RunningProxy, ShardAwareness,
    TransportFactory,
};

pub use proxy::get_exclusive_local_address;

/// Spawns a tokio task. The proxy calls this function, not `tokio::spawn`.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[expect(
        clippy::disallowed_methods,
        reason = "The proxy is a test tool, and it has no session. The clippy.toml rule against tokio::spawn is for the driver."
    )]
    tokio::task::spawn(future)
}

#[cfg(test)]
pub(crate) fn setup_tracing() {
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let testing_layer = tracing_subscriber::fmt::layer()
        .with_test_writer()
        .with_filter(tracing_subscriber::EnvFilter::from_default_env());
    let noop_layer = tracing_subscriber::fmt::layer().with_writer(std::io::sink);
    let _ = tracing_subscriber::registry()
        .with(testing_layer)
        .with(noop_layer)
        .try_init();
}

// These declarations record unchecked obligations. The CQL calls still need
// matching workspace definitions and proofs for this exact build.
cpp_contracts_macros::extern_contract! {
    #[boundary(id = "generated/workspace-sibling-crate-abi", safety = "Require the selected CQL protocol implementation and its remaining premises")]
    extern crate scylla_cql;
    #[boundary(id = "generated/workspace-sibling-crate-abi", safety = "Require the selected CQL core implementation and its remaining premises")]
    extern crate scylla_cql_core;
    #[boundary(id = "runtime/proxy-io-and-notifications", safety = "Tokio 1.55.0 may wake the receiver before send returns, and I/O and time depend on runtime service")]
    extern crate tokio;
    #[boundary(id = "ffi/auxiliary-tooling-and-harness-crates", safety = "Tracing subscribers may run synchronously and must return without unwinding")]
    extern crate tracing;
    #[boundary(id = "ffi/auxiliary-tooling-and-harness-crates", safety = "Tracing dispatch may invoke a subscriber before returning")]
    extern crate tracing_core;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Bytes retains its owner until the final view is dropped")]
    extern crate bytes;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Either preserves the selected variant and its payload")]
    extern crate either;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Future combinators poll and drop the selected branches without losing wakeups")]
    extern crate futures_util;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Random selection respects the checked probability or range")]
    extern crate rand;
    #[boundary(id = "ffi/third-party-cql-and-utility-crates", safety = "Error adapters preserve their source and formatting contracts")]
    extern crate thiserror;
}
