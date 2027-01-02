//! Low-level errors that can occur during CQL frame parsing and serialization.

use std::error::Error;
use std::num::TryFromIntError;
use std::sync::Arc;

use thiserror::Error;

use crate::frame::TryFromPrimitiveError;
use crate::frame::response::CqlResponseKind;
use crate::serialize::SerializationError;
use crate::utils::parse::ParseErrorCause;

/// A low level deserialization error.
///
/// This type of error is returned when deserialization
/// of some primitive value fails.
///
/// Possible error kinds:
/// - generic io error - reading from buffer failed
/// - out of range integer conversion
/// - conversion errors - e.g. slice-to-array or primitive-to-enum
/// - not enough bytes in the buffer to deserialize a value
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(
    TryFromIntError,
    TryFromSliceError,
    UnknownConsistency,
    UTF8DeserializationError
)]
pub enum LowLevelDeserializationError {
    #[error("Parser did not leave a suffix of its input")]
    InvalidPrefixRemainder,
    #[error(transparent)]
    IoError(Arc<std::io::Error>),
    #[error(transparent)]
    TryFromIntError(#[from] std::num::TryFromIntError),
    #[error(transparent)]
    TryFromSliceError(#[from] std::array::TryFromSliceError),
    #[error("Not enough bytes! expected: {expected}, received: {received}")]
    TooFewBytesReceived { expected: usize, received: usize },
    #[error("Invalid value length: {0}")]
    InvalidValueLength(i32),
    #[error("Unknown consistency: {0}")]
    UnknownConsistency(#[from] TryFromPrimitiveError<u16>),
    #[error("Invalid inet bytes length: {0}. Accepted lengths are 4 and 16 bytes.")]
    InvalidInetLength(u8),
    #[error("UTF8 deserialization failed: {0}")]
    UTF8DeserializationError(#[from] std::str::Utf8Error),
}

impl From<std::io::Error> for LowLevelDeserializationError {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(value: std::io::Error) -> Self {
        Self::IoError(Arc::new(value))
    }
}

/// An error type returned when serialization of AUTH_RESPONSE request fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum AuthResponseSerializationError {
    /// Maximum response's body length exceeded.
    #[error("AUTH_RESPONSE body bytes length too big: {0}")]
    ResponseSerialization(#[source] TryFromIntError),
}

/// An error type returned when serialization of BATCH request fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum BatchSerializationError {
    /// Maximum number of batch statements exceeded.
    #[error(
        "Too many statements in the batch. Received {0} statements, when u16::MAX is maximum possible value."
    )]
    TooManyStatements(usize),

    /// Number of batch statements differs from number of provided bound value lists.
    #[error(
        "Number of provided value lists must be equal to number of batch statements (got {n_value_lists} value lists, {n_statements} statements)"
    )]
    ValuesAndStatementsLengthMismatch {
        n_value_lists: usize,
        n_statements: usize,
    },

    /// Failed to serialize a statement in the batch.
    #[error("Failed to serialize batch statement. statement idx: {statement_idx}, error: {error}")]
    StatementSerialization {
        statement_idx: usize,
        #[source]
        error: BatchStatementSerializationError,
    },

    /// Number of announced batch statements differs from actual number of batch statements.
    #[error(
        "Invalid Batch constructed: not as many statements serialized as announced (announced: {n_announced_statements}, serialized: {n_serialized_statements})"
    )]
    BadBatchConstructed {
        n_announced_statements: usize,
        n_serialized_statements: usize,
    },
}

/// An error type returned when serialization of one of the
/// batch statements fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum BatchStatementSerializationError {
    /// The serialized statement no longer contains its value count field.
    #[error("Missing value count field in serialized statement")]
    MissingValueCount,

    /// Failed to serialize the CQL statement string.
    #[error("Failed to serialize unprepared statement's content: {0}")]
    StatementStringSerialization(#[source] TryFromIntError),

    /// Maximum value of statement id exceeded.
    #[error("Malformed prepared statement's id: {0}")]
    StatementIdSerialization(#[source] TryFromIntError),

    /// Failed to serialize statement's bound values.
    #[error("Failed to serialize statement's values: {0}")]
    ValuesSerialiation(#[source] SerializationError),

    /// Too many bound values provided.
    #[error("Too many values provided for the statement: {0}")]
    TooManyValues(usize),
}

/// An error type returned when serialization of EXECUTE request fails.
// TODO(2.0): Remove "Serialization" suffix from error names.
#[expect(clippy::enum_variant_names)]
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum ExecuteSerializationError {
    /// Failed to serialize query parameters.
    #[error("Malformed query parameters: {0}")]
    QueryParametersSerialization(#[source] QueryParametersSerializationError),

    /// Failed to serialize prepared statement id.
    #[error("Malformed statement id: {0}")]
    StatementIdSerialization(#[source] TryFromIntError),

    #[error("Malformed result metadata id: {0}")]
    ResultMetadataIdSerialization(#[source] TryFromIntError),
}

/// An error type returned when serialization of PREPARE request fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum PrepareSerializationError {
    /// Failed to serialize the CQL statement string.
    #[error("Failed to serialize statement contents: {0}")]
    StatementStringSerialization(#[source] TryFromIntError),
}

/// An error type returned when serialization of QUERY request fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum QuerySerializationError {
    /// Failed to serialize query parameters.
    #[error("Invalid query parameters: {0}")]
    QueryParametersSerialization(#[source] QueryParametersSerializationError),

    /// Failed to serialize the CQL statement string.
    #[error("Failed to serialize a statement content: {0}")]
    StatementStringSerialization(#[source] TryFromIntError),
}

/// An error type returned when serialization of query parameters fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(BadPagingState)]
pub enum QueryParametersSerializationError {
    /// Failed to serialize paging state.
    #[error("Malformed paging state: {0}")]
    BadPagingState(#[from] TryFromIntError),
}

/// An error type returned when serialization of REGISTER request fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum RegisterSerializationError {
    /// Failed to serialize event types list.
    #[error("Failed to serialize event types list: {0}")]
    EventTypesSerialization(#[source] TryFromIntError),
}

/// An error type returned when serialization of STARTUP request fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum StartupSerializationError {
    /// Failed to serialize startup options.
    #[error("Malformed startup options: {0}")]
    OptionsSerialization(#[source] TryFromIntError),
}

/// An error returned by `parse_response_body_extensions`.
///
/// It represents an error that occurred during deserialization of
/// frame body extensions. These extensions include tracing id,
/// warnings and custom payload.
///
/// Possible error kinds:
/// - failed to decompress frame body (decompression is required for further deserialization)
/// - failed to deserialize tracing id (body ext.)
/// - failed to deserialize warnings list (body ext.)
/// - failed to deserialize custom payload map (body ext.)
#[derive(Error, Debug, Clone)]
#[non_exhaustive]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum FrameBodyExtensionsParseError {
    /// The advertised decompressed body exceeds the 256 MiB limit.
    #[error("Frame body too large ({0} bytes)")]
    BodyTooLarge(usize),

    /// Frame is compressed, but no compression was negotiated for the connection.
    #[error("Frame is compressed, but no compression negotiated for connection.")]
    NoCompressionNegotiated,

    /// Failed to deserialize frame trace id.
    #[error("Malformed trace id: {0}")]
    TraceIdParse(#[source] LowLevelDeserializationError),

    /// Failed to deserialize warnings attached to frame.
    #[error("Malformed warnings list: {0}")]
    WarningsListParse(#[source] LowLevelDeserializationError),

    /// Failed to deserialize frame's custom payload.
    #[error("Malformed custom payload map: {0}")]
    CustomPayloadMapParse(#[source] LowLevelDeserializationError),

    /// The decoder returned fewer bytes than the advertised size.
    #[error("Wrong decompressed body length: expected {expected}, got {actual}")]
    DecompressedLengthMismatch {
        /// Uncompressed size from the compressed frame prefix.
        expected: usize,
        /// Number of bytes returned by the decoder.
        actual: usize,
    },

    /// Failed to decompress frame body (snap).
    #[error("Snap decompression error: {0}")]
    SnapDecompressError(#[source] Arc<dyn Error + Sync + Send>),

    /// Failed to decompress frame body (lz4).
    #[error("Error decompressing lz4 data {0}")]
    Lz4DecompressError(#[source] Arc<dyn Error + Sync + Send>),
}

/// An error that occurred during frame header deserialization.
#[derive(Debug, Error)]
#[non_exhaustive]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(UnknownResponseOpcode)]
pub enum FrameHeaderParseError {
    /// The response body exceeds the 256 MiB limit.
    #[error("Frame body too large ({0} bytes)")]
    BodyTooLarge(usize),

    /// Failed to read the frame header from the socket.
    #[error("Failed to read the frame header: {0}")]
    HeaderIoError(#[source] std::io::Error),

    /// Received a frame marked as coming from a client.
    #[error("Received frame marked as coming from a client")]
    FrameFromClient,

    /// Received a frame marked as coming from a server, while expecting a frame
    /// coming from a client.
    // FIXME: this should not belong here. User always expects a frame from server.
    // This variant is only used in scylla-proxy - need to investigate it later.
    #[error("Received frame marked as coming from the server")]
    FrameFromServer,

    /// Received a frame with unsupported version.
    #[error("Received a frame from version {0}, but only 4 is supported")]
    VersionNotSupported(u8),

    /// Received unknown response opcode.
    #[error("Unrecognized response opcode {0}")]
    UnknownResponseOpcode(#[from] TryFromPrimitiveError<u8>),

    /// Failed to read frame body from the socket.
    #[error("Failed to read a chunk of response body. Expected {0} more bytes, error: {1}")]
    BodyChunkIoError(usize, #[source] std::io::Error),

    /// Connection was closed before whole frame was read.
    #[error("Connection was closed before body was read: missing {0} out of {1}")]
    ConnectionClosed(usize, usize),
}

/// An error that occurred during CQL request serialization.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(
    StartupSerialization,
    RegisterSerialization,
    AuthResponseSerialization,
    BatchSerialization,
    PrepareSerialization,
    ExecuteSerialization,
    QuerySerialization,
    CompressionBuffer
)]
pub enum CqlRequestSerializationError {
    /// The request serializer removed the space reserved for the frame header.
    #[error("Request serializer removed the frame header")]
    MissingFrameHeader,

    /// The request body length falls outside the declared bounds.
    #[error("Serialized {actual} bytes outside request size hint ({min}, {max:?})")]
    InvalidSizeHint {
        /// Minimum expected body size.
        min: usize,
        /// Maximum expected body size, if known.
        max: Option<usize>,
        /// Actual serialized body size.
        actual: usize,
    },

    /// The plain or compressed request body exceeds the 256 MiB limit.
    #[error("Frame body too large ({0} bytes)")]
    BodyTooLarge(usize),

    /// Failed to serialize STARTUP request.
    #[error("Failed to serialize STARTUP request: {0}")]
    StartupSerialization(#[from] StartupSerializationError),

    /// Failed to serialize REGISTER request.
    #[error("Failed to serialize REGISTER request: {0}")]
    RegisterSerialization(#[from] RegisterSerializationError),

    /// Failed to serialize AUTH_RESPONSE request.
    #[error("Failed to serialize AUTH_RESPONSE request: {0}")]
    AuthResponseSerialization(#[from] AuthResponseSerializationError),

    /// Failed to serialize BATCH request.
    #[error("Failed to serialize BATCH request: {0}")]
    BatchSerialization(#[from] BatchSerializationError),

    /// Failed to serialize PREPARE request.
    #[error("Failed to serialize PREPARE request: {0}")]
    PrepareSerialization(#[from] PrepareSerializationError),

    /// Failed to serialize EXECUTE request.
    #[error("Failed to serialize EXECUTE request: {0}")]
    ExecuteSerialization(#[from] ExecuteSerializationError),

    /// Failed to serialize QUERY request.
    #[error("Failed to serialize QUERY request: {0}")]
    QuerySerialization(#[from] QuerySerializationError),

    /// Could not reserve the output buffer for a compressed request.
    #[error("Could not reserve compression buffer: {0}")]
    CompressionBuffer(#[from] std::collections::TryReserveError),

    /// Request body compression failed.
    #[error("Snap compression error: {0}")]
    SnapCompressError(Arc<dyn Error + Sync + Send>),
}

/// An error type returned when deserialization of CQL
/// server response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
// Check triggers because all variants begin with "Cql".
// TODO(2.0): Remove the "Cql" prefix from variants.
#[expect(clippy::enum_variant_names)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(
    CqlErrorParseError,
    CqlAuthChallengeParseError,
    CqlAuthSuccessParseError,
    CqlAuthenticateParseError,
    CqlSupportedParseError,
    CqlEventParseError,
    CqlResultParseError
)]
pub enum CqlResponseParseError {
    #[error("Failed to deserialize ERROR response: {0}")]
    CqlErrorParseError(#[from] CqlErrorParseError),
    #[error("Failed to deserialize AUTH_CHALLENGE response: {0}")]
    CqlAuthChallengeParseError(#[from] CqlAuthChallengeParseError),
    #[error("Failed to deserialize AUTH_SUCCESS response: {0}")]
    CqlAuthSuccessParseError(#[from] CqlAuthSuccessParseError),
    #[error("Failed to deserialize AUTHENTICATE response: {0}")]
    CqlAuthenticateParseError(#[from] CqlAuthenticateParseError),
    #[error("Failed to deserialize SUPPORTED response: {0}")]
    CqlSupportedParseError(#[from] CqlSupportedParseError),
    #[error("Failed to deserialize EVENT response: {0}")]
    CqlEventParseError(#[from] CqlEventParseError),
    #[error(transparent)]
    CqlResultParseError(#[from] CqlResultParseError),
}

impl CqlResponseParseError {
    /// Retrieves the kind of CQL response that this error corresponds to.
    #[cpp_contracts_macros::contract(
        ensures(result != 1 && result == if self.tag == 0 { 0 } else {
            if self.tag == 1 { 6 } else {
                if self.tag == 2 { 7 } else {
                    if self.tag == 3 { 2 } else {
                        if self.tag == 4 { 3 } else {
                            if self.tag == 5 { 5 } else { 4 }
                        }
                    }
                }
            }
        })
    )]
    pub fn to_response_kind(&self) -> CqlResponseKind {
        match self {
            CqlResponseParseError::CqlErrorParseError(_) => CqlResponseKind::Error,
            CqlResponseParseError::CqlAuthChallengeParseError(_) => CqlResponseKind::AuthChallenge,
            CqlResponseParseError::CqlAuthSuccessParseError(_) => CqlResponseKind::AuthSuccess,
            CqlResponseParseError::CqlAuthenticateParseError(_) => CqlResponseKind::Authenticate,
            CqlResponseParseError::CqlSupportedParseError(_) => CqlResponseKind::Supported,
            CqlResponseParseError::CqlEventParseError(_) => CqlResponseKind::Event,
            CqlResponseParseError::CqlResultParseError(_) => CqlResponseKind::Result,
        }
    }
}

/// An error type returned when deserialization of ERROR response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CqlErrorParseError {
    #[error("Malformed error code: {0}")]
    ErrorCodeParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed error reason: {0}")]
    ReasonParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed error field {field} of DB error {db_error}: {err}")]
    MalformedErrorField {
        db_error: &'static str,
        field: &'static str,
        #[source]
        err: LowLevelDeserializationError,
    },
}

/// An error type returned when deserialization of AUTH_CHALLENGE response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CqlAuthChallengeParseError {
    #[error("Malformed authenticate message: {0}")]
    AuthMessageParseError(#[source] LowLevelDeserializationError),
}

/// An error type returned when deserialization of AUTH_SUCCESS response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CqlAuthSuccessParseError {
    #[error("Malformed success message: {0}")]
    SuccessMessageParseError(#[source] LowLevelDeserializationError),
}

/// An error type returned when deserialization of AUTHENTICATE response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CqlAuthenticateParseError {
    #[error("Malformed authenticator name: {0}")]
    AuthNameParseError(#[source] LowLevelDeserializationError),
}

/// An error type returned when deserialization of SUPPORTED response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CqlSupportedParseError {
    #[error("Malformed options map: {0}")]
    OptionsMapDeserialization(#[source] LowLevelDeserializationError),
}

/// An error type returned when deserialization of RESULT response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(
    SetKeyspaceParseError,
    SchemaChangeParseError,
    PreparedParseError,
    RawRowsParseError,
    ResultMetadataParseError
)]
pub enum CqlResultParseError {
    #[error("Malformed RESULT response id: {0}")]
    ResultIdParseError(LowLevelDeserializationError),
    #[error("Unknown RESULT response id: {0}")]
    UnknownResultId(i32),
    #[error("RESULT:Set_keyspace response deserialization failed: {0}")]
    SetKeyspaceParseError(#[from] SetKeyspaceParseError),
    // This is an error returned during deserialization of
    // `RESULT::Schema_change` response, and not `EVENT` response.
    #[error("RESULT:Schema_change response deserialization failed: {0}")]
    SchemaChangeParseError(#[from] SchemaChangeEventParseError),
    #[error("RESULT:Prepared response deserialization failed: {0}")]
    PreparedParseError(#[from] PreparedParseError),
    // TODO(2.0): This variant is unused, and should be removed.
    #[error("RESULT:Rows response deserialization failed: {0}")]
    RawRowsParseError(#[from] RawRowsAndPagingStateResponseParseError),
    #[error("RESULT:Rows result metadata response deserialization failed: {0}")]
    ResultMetadataParseError(#[from] ResultMetadataAndRowsCountParseError),
}

#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(MalformedKeyspaceName)]
pub enum SetKeyspaceParseError {
    #[error("Malformed keyspace name: {0}")]
    MalformedKeyspaceName(#[from] LowLevelDeserializationError),
}

/// An error type returned when deserialization of
/// `EVENT` response fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(SchemaChangeEventParseError)]
pub enum CqlEventParseError {
    #[error("Malformed event type string: {0}")]
    EventTypeParseError(LowLevelDeserializationError),
    #[error("Unknown event type: {0}")]
    UnknownEventType(String),
    #[error("Failed to deserialize schema change event: {0}")]
    SchemaChangeEventParseError(#[from] SchemaChangeEventParseError),
    #[error("Failed to deserialize topology change event: {0}")]
    TopologyChangeEventParseError(ClusterChangeEventParseError),
    #[error("Failed to deserialize status change event: {0}")]
    StatusChangeEventParseError(ClusterChangeEventParseError),
    #[error("Failed to deserialize client routes change event: {0}")]
    ClientRoutesChangeEventParseError(ClientRoutesChangeEventParseError),
}

/// An error type returned when deserialization of
/// SchemaChangeEvent fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum SchemaChangeEventParseError {
    #[error("Malformed schema change type string: {0}")]
    TypeOfChangeParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed schema change target string:: {0}")]
    TargetTypeParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed name of keyspace affected by schema change: {0}")]
    AffectedKeyspaceParseError(#[source] LowLevelDeserializationError),
    // TODO(2.0): This variant is unused. Remove it, or use it for table names.
    #[error("Malformed name of the table affected by schema change: {0}")]
    AffectedTableNameParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed name of the target affected by schema change: {0}")]
    AffectedTargetNameParseError(#[source] LowLevelDeserializationError),
    #[error(
        "Malformed number of arguments of the function/aggregate affected by schema change: {0}"
    )]
    ArgumentCountParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed argument of the function/aggregate affected by schema change: {0}")]
    FunctionArgumentParseError(#[source] LowLevelDeserializationError),
    #[error("Unknown target of schema change: {0}")]
    UnknownTargetOfSchemaChange(String),
}

/// An error type returned when deserialization of [Status/Topology]ChangeEvent fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum ClusterChangeEventParseError {
    #[error("Malformed type of change: {0}")]
    TypeOfChangeParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed node address: {0}")]
    NodeAddressParseError(#[source] LowLevelDeserializationError),
    #[error("Unknown type of change: {0}")]
    UnknownTypeOfChange(String),
}

/// An error type returned when deserialization of ClientRoutesChangeEvent fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum ClientRoutesChangeEventParseError {
    #[error("Malformed type of change: {0}")]
    TypeOfChangeParseError(#[source] LowLevelDeserializationError),
    #[error("Unknown type of change: {0}")]
    UnknownTypeOfChange(String),
    #[error("Malformed connection ids: {0}")]
    ConnectionIdsParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed host ids: {0}")]
    HostIdsParseError(#[source] LowLevelDeserializationError),
    #[error("Unable to parse host id as UUID: {0}")]
    HostIdsUuidParseError(#[source] uuid::Error),
    #[error(
        "Connection and host ids length mismatch: there are {connection_ids_count} connection ids and {host_ids_count} host ids"
    )]
    ConnectionHostIdsLengthMismatch {
        connection_ids_count: usize,
        host_ids_count: usize,
    },
}

/// An error type returned when deserialization
/// of `RESULT::`Prepared` response fails.
#[non_exhaustive]
#[derive(Debug, Error, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum PreparedParseError {
    // TODO(2.0): This variant is unused, and should be removed.
    #[error("Malformed prepared statement's id length: {0}")]
    IdLengthParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed prepared statement's id: {0}")]
    IdParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed prepared statement's result metadata id: {0}")]
    ResultMetadataIdParseError(#[source] LowLevelDeserializationError),
    #[error("Invalid result metadata: {0}")]
    ResultMetadataParseError(#[source] ResultMetadataParseError),
    #[error("Invalid prepared metadata: {0}")]
    PreparedMetadataParseError(#[source] PreparedMetadataParseError),
    #[error("Non-zero paging state in result metadata: {0:?}")]
    NonZeroPagingState(Arc<[u8]>),
}

/// An error that occurred during initial deserialization of
/// `RESULT:Rows` response. Since the deserialization of rows is lazy,
/// we initially only need to deserialize:
/// - result metadata flags
/// - column count (result metadata)
/// - paging state response
#[non_exhaustive]
#[derive(Debug, Error, Clone)]
// TODO(2.0): This type is unused, and should be removed.
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum RawRowsAndPagingStateResponseParseError {
    /// Failed to parse metadata flags.
    #[error("Malformed metadata flags: {0}")]
    FlagsParseError(#[source] LowLevelDeserializationError),

    /// Failed to parse column count.
    #[error("Malformed column count: {0}")]
    ColumnCountParseError(#[source] LowLevelDeserializationError),

    /// Failed to parse paging state response.
    #[error("Malformed paging state: {0}")]
    PagingStateParseError(#[source] LowLevelDeserializationError),

    #[error("Metadata_changed and No_metadata flags are both present")]
    IdPresentForEmptyMetadata,
}

/// An error type returned when deserialization
/// of statement's prepared metadata failed.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(GlobalTableSpecParseError, ColumnSpecParseError)]
pub enum PreparedMetadataParseError {
    /// Partition key entries must be representable and refer to distinct bind markers.
    #[error("Invalid partition key count or bind marker index")]
    InvalidPartitionKey,

    /// Failed to parse metadata flags.
    #[error("Malformed metadata flags: {0}")]
    FlagsParseError(LowLevelDeserializationError),

    /// Failed to parse column count.
    #[error("Malformed column count: {0}")]
    ColumnCountParseError(LowLevelDeserializationError),

    /// Failed to parse partition key count.
    #[error("Malformed partition key count: {0}")]
    PkCountParseError(LowLevelDeserializationError),

    /// Failed to parse partition key index.
    #[error("Malformed partition key index: {0}")]
    PkIndexParseError(LowLevelDeserializationError),

    /// Failed to parse global table spec.
    #[error("Invalid global table spec: {0}")]
    GlobalTableSpecParseError(#[from] TableSpecParseError),

    /// Failed to parse column spec.
    #[error("Invalid column spec: {0}")]
    ColumnSpecParseError(#[from] ColumnSpecParseError),
}

/// An error returned when lazy deserialization of
/// result metadata and rows count fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(ResultMetadataParseError)]
pub enum ResultMetadataAndRowsCountParseError {
    /// Failed to deserialize result metadata.
    #[error("Failed to lazily deserialize result metadata: {0}")]
    ResultMetadataParseError(#[from] ResultMetadataParseError),

    /// Received malformed rows count from the server.
    #[error("Malformed rows count: {0}")]
    RowsCountParseError(LowLevelDeserializationError),
}

/// An error type returned when deserialization
/// of result metadata failed.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
// TODO(2.0): Remove the "ParseError" postfix from variants.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(
    InvalidPrefix,
    GlobalTableSpecParseError,
    ColumnSpecParseError
)]
pub enum ResultMetadataParseError {
    /// A metadata parser returned a cursor outside the input.
    #[error("Invalid metadata prefix: {0}")]
    InvalidPrefix(#[from] LowLevelDeserializationError),

    /// Failed to parse metadata flags.
    #[error("Malformed metadata flags: {0}")]
    FlagsParseError(LowLevelDeserializationError),

    /// Failed to parse column count.
    #[error("Malformed column count: {0}")]
    ColumnCountParseError(LowLevelDeserializationError),

    /// Failed to parse paging state response.
    #[error("Malformed paging state: {0}")]
    PagingStateParseError(LowLevelDeserializationError),

    /// Failed to parse new metadata id
    #[error("Malformed new metadata id: {0}")]
    NewMetadataIdParseError(LowLevelDeserializationError),

    /// Failed to parse global table spec.
    #[error("Invalid global table spec: {0}")]
    GlobalTableSpecParseError(#[from] TableSpecParseError),

    /// Failed to parse column spec.
    #[error("Invalid column spec: {0}")]
    ColumnSpecParseError(#[from] ColumnSpecParseError),

    #[error("Metadata_changed and No_metadata flags are both present")]
    IdPresentForEmptyMetadata,
}

/// An error type returned when deserialization
/// of table specification fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum TableSpecParseError {
    #[error("Malformed keyspace name: {0}")]
    MalformedKeyspaceName(#[source] LowLevelDeserializationError),
    #[error("Malformed table name: {0}")]
    MalformedTableName(#[source] LowLevelDeserializationError),
}

/// An error type returned when deserialization
/// of table column specifications fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[error("Column spec deserialization failed, column index: {column_index}, error: {kind}")]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct ColumnSpecParseError {
    pub column_index: usize,
    #[source]
    pub kind: ColumnSpecParseErrorKind,
}

impl ColumnSpecParseError {
    /// Creates a new `ColumnSpecParseError` with the given column index and error kind.
    #[cpp_contracts_macros::contract(ensures(result.column_index == column_index && result.kind == kind))]
    pub fn new(column_index: usize, kind: ColumnSpecParseErrorKind) -> Self {
        Self { column_index, kind }
    }
}

/// The type of error that appeared during deserialization
/// of a column specification.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
// Check triggers because all variants end with "ParseError".
// TODO(2.0): Remove the "ParseError" postfix from variants.
#[expect(clippy::enum_variant_names)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(
    TableSpecParseError,
    ColumnNameParseError,
    ColumnTypeParseError
)]
pub enum ColumnSpecParseErrorKind {
    #[error("Invalid table spec: {0}")]
    TableSpecParseError(#[from] TableSpecParseError),
    #[error("Malformed column name: {0}")]
    ColumnNameParseError(#[from] LowLevelDeserializationError),
    #[error("Invalid column type: {0}")]
    ColumnTypeParseError(#[from] CqlTypeParseError),
}

/// An error type returned when deserialization of Custom CQL type name fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone, PartialEq, Eq)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CustomTypeParseError {
    #[error("Malformed simple custom type name: {0}")]
    UnknownSimpleCustomTypeName(String),
    #[error("Malformed complex custom type name: {0}")]
    UnknownComplexCustomTypeName(String),
    #[error("Unexpected character encountered: {0}, expected: {1}")]
    UnexpectedCharacter(char, char),
    #[error("Unable to parse an integer: {0}")]
    IntegerParseError(ParseErrorCause),
    #[error("Unexpected end of input")]
    UnexpectedEndOfInput,
    #[error("Bad hex string: {0}")]
    BadHexString(String),
    #[error("Bytes {0:?} do not represent a valid UTF-8 string")]
    InvalidUtf8(Vec<u8>),
    #[error("Wrong number of parameters {actual}, expected: {expected}")]
    InvalidParameterCount { actual: usize, expected: usize },
    /// Input remained after parsing a complete custom type name.
    #[error("Unexpected trailing characters: {0:?}")]
    UnexpectedTrailingCharacters(String),
}

/// An error type returned when deserialization of CQL type name fails.
#[non_exhaustive]
#[derive(Error, Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum CqlTypeParseError {
    #[error("Malformed type id: {0}")]
    TypeIdParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed custom type name: {0}")]
    CustomTypeNameParseError(#[source] LowLevelDeserializationError),
    // TODO(2.0): This variant is unused, and should be removed.
    #[error("Unsupported custom type: {0}")]
    CustomTypeUnsupported(String),
    #[error("Malformed name of UDT keyspace: {0}")]
    UdtKeyspaceNameParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed UDT name: {0}")]
    UdtNameParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed UDT fields count: {0}")]
    UdtFieldsCountParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed UDT's field name: {0}")]
    UdtFieldNameParseError(#[source] LowLevelDeserializationError),
    #[error("Malformed tuple length: {0}")]
    TupleLengthParseError(#[source] LowLevelDeserializationError),
    #[error("CQL Type not yet implemented, id: {0}")]
    TypeNotImplemented(u16),
    #[error("Failed to parse custom CQL type: {0}")]
    CustomTypeParseError(#[source] CustomTypeParseError),
}
