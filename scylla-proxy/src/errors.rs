use std::net::SocketAddr;

use scylla_cql::frame::frame_errors::{
    FrameBodyExtensionsParseError, FrameHeaderParseError, LowLevelDeserializationError,
};
use scylla_cql::serialize::SerializationError;
use thiserror::Error;

/// A required node builder field was omitted.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Error)]
#[expect(
    clippy::enum_variant_names,
    reason = "Each variant identifies a missing required field"
)]
pub enum NodeBuildError {
    #[error("Proxy address is required")]
    MissingProxyAddress,
    #[error("Real address is required")]
    MissingRealAddress,
    #[error("Shard awareness is required")]
    MissingShardPolicy,
}

/// Failure to build a CQL error response.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Debug, Error)]
#[cpp_contracts_macros::contract_derive_from(FieldTooLong)]
pub enum ForgeError {
    #[error("The error requires a negotiated protocol extension")]
    UnnegotiatedCode,
    #[error("An error response field is too long")]
    FieldTooLong(#[from] std::num::TryFromIntError),
}

/// Error of [`ResponseFrame::forged_rows`](crate::ResponseFrame::forged_rows).
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Error)]
#[cpp_contracts_macros::contract_derive_from(Metadata, Row)]
pub enum ForgedRowsError {
    #[error("Failed to encode result metadata: {0}")]
    Metadata(#[from] scylla_cql::frame::response::result::MetadataSerializationError),
    #[error("Row count exceeds the protocol limit")]
    TooManyRows,
    #[error("Failed to serialize a row: {0}")]
    Row(#[from] SerializationError),
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Error)]
#[cpp_contracts_macros::contract_derive_from(Header, Compression)]
pub enum ReadFrameError {
    #[error("Unrecognized frame opcode {0:#x}")]
    InvalidOpcode(u8),
    #[error("Failed to read frame header: {0}")]
    Header(#[from] FrameHeaderParseError),
    #[error("Failed to decompress frame: {0}")]
    Compression(#[from] FrameBodyExtensionsParseError),
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Error)]
pub enum DoorkeeperError {
    #[error("Proxy connection identifier space exhausted")]
    ConnectionLimit,
    #[error("Listen on {0} failed with {1}")]
    Listen(SocketAddr, #[source] std::io::Error),
    #[error("Connection attempt from driver to proxy {0} failed with {1}")]
    DriverConnectionAttempt(SocketAddr, #[source] std::io::Error),
    #[error("Connection to node {0} failed with {1}")]
    NodeConnectionAttempt(SocketAddr, #[source] std::io::Error),
    #[error("Could not create TCP socket: {0}")]
    SocketCreate(#[source] std::io::Error),
    #[error("Could not bind socket to ephemeral port: {0}")]
    SocketBind(#[source] std::io::Error),
    #[error("Shard-aware connection failed, because no more possible ports are left")]
    NoMorePorts,
    #[error("Could not send Options frame for obtaining shards number: {0}")]
    ObtainingShardNumber(#[source] std::io::Error),
    #[error("Could not send read Supported frame for obtaining shards number: {0}")]
    ObtainingShardNumberFrame(#[source] ReadFrameError),
    #[error("Could not read Supported options: {0}")]
    ObtainingShardNumberParseOptions(#[source] LowLevelDeserializationError),
    #[error("ShardInfo parameters missing")]
    ObtainingShardNumberNoShardInfo,
    #[error("Could not parse shard number: {0}")]
    ObtainingShardNumberParseShardNumber(#[source] std::num::ParseIntError),
    #[error("0 as number of shards!")]
    ObtainingShardNumberGotZero,
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("Could not forge a response")]
    ErrorResponse(#[source] ForgeError),
    #[error("A forge action requires a frame processor")]
    MissingProcessor,
    #[error("Driver {0} disconnected")]
    DriverDisconnected(SocketAddr),
    #[error("Node {0} disconnected")]
    NodeDisconnected(SocketAddr),
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("Response rules require a real node")]
    SimulatedNode,
    #[error("Doorkeeper failed: {0}")]
    Doorkeeper(#[source] DoorkeeperError),
    #[error("Worker failed: {0}")]
    Worker(#[source] WorkerError),
    #[error("All error reporting channels have already been closed")]
    SanityCheckFailure,
}

impl From<WorkerError> for ProxyError {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(err: WorkerError) -> Self {
        ProxyError::Worker(err)
    }
}

impl From<DoorkeeperError> for ProxyError {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(err: DoorkeeperError) -> Self {
        ProxyError::Doorkeeper(err)
    }
}

#[cfg(test)]
mod tests {
    use super::{DoorkeeperError, ProxyError};
    use std::error::Error;

    #[test]
    fn connection_attempt_preserves_address_and_io_cause() {
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 9042));
        let io = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        let err = ProxyError::from(DoorkeeperError::NodeConnectionAttempt(addr, io));
        assert!(err.to_string().contains(&addr.to_string()));
        let cause = err.source().unwrap().source().unwrap();
        assert_eq!(
            cause.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::ConnectionRefused
        );
        assert!(DoorkeeperError::NoMorePorts.source().is_none());
    }
}
