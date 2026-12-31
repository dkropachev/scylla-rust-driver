//! Abstractions of the CQL wire protocol:
//! - request and response frames' representation and ser/de;
//! - frame header and body;
//! - serialization and deserialization of low-level CQL protocol types;
//! - protocol features negotiation;
//! - compression, tracing, custom payload support;
//! - consistency levels;
//! - errors that can occur during the above operations.
//!

pub use scylla_cql_core::frame::frame_errors;
pub use scylla_cql_core::frame::protocol_features;
pub mod request;
pub mod response;
pub mod server_event_type;
pub mod types;

use bytes::{BufMut, Bytes};
use frame_errors::{
    CqlRequestSerializationError, FrameBodyExtensionsParseError, FrameHeaderParseError,
    LowLevelDeserializationError,
};
use tokio::io::{AsyncRead, AsyncReadExt};
use uuid::Uuid;

use std::collections::HashMap;
use std::sync::Arc;

use request::SerializableRequest;
use response::ResponseOpcode;

const HEADER_SIZE: usize = 9;

/// Maximum frame body length in bytes (CQL v4 §2.5).
/// Applies independently to the wire representation and the decompressed body.
pub const MAX_BODY_SIZE: usize = 256 * 1024 * 1024;

#[cpp_contracts_macros::contract(
    ensures(if n > 268435456usize { result.tag == 0 } else { result.tag == 1 && result.Some == n })
)]
fn checked_request_body_size(n: usize) -> Option<u32> {
    if n > MAX_BODY_SIZE {
        None
    } else {
        Some(n as u32)
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn request_size(n: usize) -> Result<u32, CqlRequestSerializationError> {
    checked_request_body_size(n).ok_or(CqlRequestSerializationError::BodyTooLarge(n))
}

pub mod flag {
    //! Frame flags

    /// The frame contains a compressed body.
    pub const COMPRESSION: u8 = 0x01;

    /// The frame contains tracing ID.
    pub const TRACING: u8 = 0x02;

    /// The frame contains a custom payload.
    pub const CUSTOM_PAYLOAD: u8 = 0x04;

    /// The frame contains warnings.
    pub const WARNING: u8 = 0x08;
}

// Re-export stable public types from scylla-cql-core.
pub use scylla_cql_core::frame::{
    Authenticator, Compression, CompressionFromStrError, TryFromPrimitiveError,
};

/// A serialized CQL request frame, nearly ready to be sent over the wire.
///
/// The only difference from a real frame is that it does not contain the stream number yet.
/// The stream number is set by the `set_stream` method before sending.
pub struct SerializedRequest {
    data: Vec<u8>,
}

impl SerializedRequest {
    /// Creates a new serialized request frame from a request object.
    ///
    /// Rejects a body larger than 256 MiB on the wire or before compression.
    /// The latter is a local resource limit, including for compressible data.
    /// Only the lower bound of the size hint affects reservation.
    ///
    /// # Parameters
    /// - `req`: The request object to serialize. Must implement `SerializableRequest`.
    /// - `compression`: An optional compression algorithm to use for the request body.
    /// - `tracing`: A boolean indicating whether to request tracing information in the response.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn make<R: SerializableRequest>(
        req: &R,
        compression: Option<Compression>,
        tracing: bool,
    ) -> Result<SerializedRequest, CqlRequestSerializationError> {
        let mut flags = 0;
        let mut data;

        if let Some(compression) = compression {
            flags |= flag::COMPRESSION;
            let body = req.to_bytes()?;
            data = vec![0; HEADER_SIZE];
            compress_append(&body, compression, &mut data)?;
        } else {
            let (min, max) = req.serialized_size_hint();
            request_size(min)?;
            data = Vec::with_capacity(HEADER_SIZE.saturating_add(min));
            data.resize(HEADER_SIZE, 0);
            req.serialize(&mut data)?;
            let actual = data
                .len()
                .checked_sub(HEADER_SIZE)
                .ok_or(CqlRequestSerializationError::MissingFrameHeader)?;
            if actual < min || max.is_some_and(|limit| actual > limit) {
                return Err(CqlRequestSerializationError::InvalidSizeHint { min, max, actual });
            }
        }

        if tracing {
            flags |= flag::TRACING;
        }

        let (header, body) = data
            .split_first_chunk_mut::<HEADER_SIZE>()
            .ok_or(CqlRequestSerializationError::MissingFrameHeader)?;
        let [a, b, c, d] = request_size(body.len())?.to_be_bytes();
        // Protocol v4. The stream is assigned just before sending.
        *header = [4, flags, 0, 0, R::OPCODE as u8, a, b, c, d];

        Ok(Self { data })
    }

    /// Sets the stream number for this request frame.
    /// Intended to be called before sending the request,
    /// once a stream ID has been assigned.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_stream(&mut self, stream: i16) {
        if let Some(slot) = self
            .data
            .get_mut(2..)
            .and_then(<[u8]>::first_chunk_mut::<2>)
        {
            *slot = stream.to_be_bytes();
        }
    }

    /// Returns the serialized frame data, including the header and body.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn get_data(&self) -> &[u8] {
        self.data.as_slice()
    }
}

/// Parts of the frame header which are not determined by the request/response type.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct FrameParams {
    /// The version of the frame protocol. Currently, only version 4 is supported.
    /// The most significant bit (0x80) is treated specially:
    /// it indicates whether the frame is from the client or server.
    pub version: u8,

    /// Flags for the frame, indicating features like compression, tracing, etc.
    pub flags: u8,

    /// The stream ID for this frame, which allows matching requests and responses
    /// in a multiplexed connection.
    pub stream: i16,
}

impl Default for FrameParams {
    #[cpp_contracts_macros::contract(
        ensures(result.version == 4u8 && result.flags == 0u8 && result.stream == 0i16)
    )]
    fn default() -> Self {
        Self {
            version: 0x04,
            flags: 0x00,
            stream: 0,
        }
    }
}

/// Reads a response frame from the provided reader (usually, a socket).
/// Then parses and validates the frame header and extracts the body.
/// On any error discard the connection. The reader may be between frame
/// boundaries, including when it rejects a body over 256 MiB.
#[cpp_contracts_macros::contract(
    ensures(true),
    progress(
        assumes(
            runnable_eventually_polled,
            wake_eventually_delivered,
            peer_eventually_responds_or_closes
        ),
        eventually(FrameReadOrClosed)
    )
)]
pub async fn read_response_frame(
    reader: &mut (impl AsyncRead + Unpin),
) -> Result<(FrameParams, ResponseOpcode, Bytes), FrameHeaderParseError> {
    let mut raw_header = [0u8; HEADER_SIZE];
    reader
        .read_exact(&mut raw_header)
        .await
        .map_err(FrameHeaderParseError::HeaderIoError)?;

    let [version, flags, stream_hi, stream_lo, opcode, length @ ..] = raw_header;

    if version & 0x80 != 0x80 {
        return Err(FrameHeaderParseError::FrameFromClient);
    }
    if version & 0x7F != 0x04 {
        return Err(FrameHeaderParseError::VersionNotSupported(version & 0x7f));
    }

    let stream = i16::from_be_bytes([stream_hi, stream_lo]);

    let frame_params = FrameParams {
        version,
        flags,
        stream,
    };

    let opcode = ResponseOpcode::try_from(opcode)?;

    let length = u32::from_be_bytes(length) as usize;
    if length > MAX_BODY_SIZE {
        return Err(FrameHeaderParseError::BodyTooLarge(length));
    }

    // Every successful write gets a RESULT Void response, so serving its body
    // from a static buffer saves an allocation per write.
    let body = if opcode == ResponseOpcode::Result && length == VOID_RESULT_BODY.len() {
        let mut raw_body = [0u8; VOID_RESULT_BODY.len()];
        read_response_body(reader, raw_body.as_mut_slice(), length).await?;
        if raw_body == VOID_RESULT_BODY {
            Bytes::from_static(&VOID_RESULT_BODY)
        } else {
            Bytes::copy_from_slice(&raw_body)
        }
    } else {
        let mut raw_body = Vec::with_capacity(length).limit(length);
        read_response_body(reader, &mut raw_body, length).await?;
        raw_body.into_inner().into()
    };

    Ok((frame_params, opcode, body))
}

/// Body of a RESULT response of kind Void.
static VOID_RESULT_BODY: [u8; 4] = 0x0001_i32.to_be_bytes();

/// Fills `body` from `reader`. `length` is the length of the whole body.
#[cpp_contracts_macros::contract(
    ensures(true),
    progress(
        assumes(
            runnable_eventually_polled,
            wake_eventually_delivered,
            peer_eventually_responds_or_closes
        ),
        eventually(FrameReadOrClosed)
    )
)]
async fn read_response_body(
    reader: &mut (impl AsyncRead + Unpin),
    mut body: impl BufMut,
    length: usize,
) -> Result<(), FrameHeaderParseError> {
    while body.has_remaining_mut() {
        let n = reader
            .read_buf(&mut body)
            .await
            .map_err(|err| FrameHeaderParseError::BodyChunkIoError(body.remaining_mut(), err))?;
        if n == 0 {
            // EOF, too early
            return Err(FrameHeaderParseError::ConnectionClosed(
                body.remaining_mut(),
                length,
            ));
        }
    }
    Ok(())
}

/// Represents the already parsed response body extensions,
/// including trace ID, warnings, and custom payload,
/// and the remaining body raw data.
pub struct ResponseBodyWithExtensions {
    /// The trace ID if tracing was requested in the request.
    ///
    /// This can be used to issue a follow-up request to the server
    /// to get detailed tracing information about the request.
    pub trace_id: Option<Uuid>,

    /// Warnings returned by the server, if any.
    pub warnings: Vec<String>,

    /// Custom payload (see [the CQL protocol description of the feature](https://github.com/apache/cassandra/blob/a39f3b066f010d465a1be1038d5e06f1e31b0391/doc/native_protocol_v4.spec#L276))
    /// returned by the server, if any.
    pub custom_payload: Option<HashMap<String, Bytes>>,

    /// The remaining body data after parsing the extensions.
    pub body: Bytes,
}

/// Decompresses the response body if compression is enabled,
/// and parses any extensions like trace ID, warnings, and custom payload.
#[cpp_contracts_macros::contract(ensures(true))]
pub fn parse_response_body_extensions(
    flags: u8,
    compression: Option<Compression>,
    mut body: Bytes,
) -> Result<ResponseBodyWithExtensions, FrameBodyExtensionsParseError> {
    if flags & flag::COMPRESSION != 0 {
        if let Some(compression) = compression {
            body = decompress(&body, compression)?.into();
        } else {
            return Err(FrameBodyExtensionsParseError::NoCompressionNegotiated);
        }
    }

    let trace_id = if flags & flag::TRACING != 0 {
        let trace_id = types::parse_prefix(&mut body, types::read_uuid)
            .map_err(FrameBodyExtensionsParseError::TraceIdParse)?;
        Some(trace_id)
    } else {
        None
    };

    let warnings = if flags & flag::WARNING != 0 {
        types::parse_prefix(&mut body, types::read_string_list)
            .map_err(FrameBodyExtensionsParseError::WarningsListParse)?
    } else {
        Vec::new()
    };

    let custom_payload = if flags & flag::CUSTOM_PAYLOAD != 0 {
        let payload_map = types::parse_prefix(&mut body, types::read_bytes_map)
            .map_err(FrameBodyExtensionsParseError::CustomPayloadMapParse)?;
        Some(payload_map)
    } else {
        None
    };

    Ok(ResponseBodyWithExtensions {
        trace_id,
        warnings,
        custom_payload,
        body,
    })
}

/// Compresses the request body using the specified compression algorithm,
/// appending the compressed data to the provided output buffer.
/// An error leaves the existing bytes and length unchanged.
#[cpp_contracts_macros::contract(ensures(result.is_err() ==> out.len() == old(out.len())))]
pub fn compress_append(
    uncomp_body: &[u8],
    compression: Compression,
    out: &mut Vec<u8>,
) -> Result<(), CqlRequestSerializationError> {
    let uncomp_len = request_size(uncomp_body.len())?;
    match compression {
        Compression::Lz4 => {
            let tmp = lz4_flex::compress(uncomp_body);
            let encoded = std::mem::size_of::<u32>().saturating_add(tmp.len());
            request_size(encoded)?;
            out.try_reserve_exact(encoded)?;
            out.put_u32(uncomp_len);
            out.extend_from_slice(tmp.as_slice());
            Ok(())
        }
        Compression::Snappy => {
            let old_size = out.len();
            let capacity = snap::raw::max_compress_len(uncomp_body.len());
            out.try_reserve_exact(capacity)?;
            let Some(new_len) = old_size.checked_add(capacity) else {
                return Err(CqlRequestSerializationError::BodyTooLarge(usize::MAX));
            };
            out.resize(new_len, 0);
            let dst = out.get_mut(old_size..).unwrap_or(&mut []);
            let compressed_size = match snap::raw::Encoder::new().compress(uncomp_body, dst) {
                Ok(size) => size,
                Err(err) => {
                    out.truncate(old_size);
                    return Err(CqlRequestSerializationError::SnapCompressError(Arc::new(
                        err,
                    )));
                }
            };
            if compressed_size > MAX_BODY_SIZE {
                out.truncate(old_size);
                return Err(CqlRequestSerializationError::BodyTooLarge(compressed_size));
            }
            out.truncate(old_size.saturating_add(compressed_size));
            Ok(())
        }
    }
}

/// Decompresses the response body using the specified compression algorithm
/// and returns the decompressed data as an owned buffer.
/// The local output limit is 256 MiB even if the compressed wire body fits.
#[cpp_contracts_macros::contract(ensures(true))]
pub fn decompress(
    comp_body: &[u8],
    compression: Compression,
) -> Result<Vec<u8>, FrameBodyExtensionsParseError> {
    let (expected, input) = match compression {
        Compression::Lz4 => {
            let (prefix, payload) = comp_body.split_first_chunk::<4>().ok_or_else(|| {
                FrameBodyExtensionsParseError::Lz4DecompressError(Arc::new(
                    LowLevelDeserializationError::IoError(Arc::new(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "lz4 frame body is shorter than its 4-byte size prefix",
                    ))),
                ))
            })?;
            (u32::from_be_bytes(*prefix) as usize, payload)
        }
        Compression::Snappy => {
            let len = snap::raw::decompress_len(comp_body)
                .map_err(|err| FrameBodyExtensionsParseError::SnapDecompressError(Arc::new(err)))?;
            (len, comp_body)
        }
    };
    if expected > MAX_BODY_SIZE {
        return Err(FrameBodyExtensionsParseError::BodyTooLarge(expected));
    }

    let mut body = vec![0; expected];
    let actual = match compression {
        Compression::Lz4 => lz4_flex::block::decompress_into(input, &mut body)
            .map_err(|err| FrameBodyExtensionsParseError::Lz4DecompressError(Arc::new(err)))?,
        Compression::Snappy => snap::raw::Decoder::new()
            .decompress(input, &mut body)
            .map_err(|err| FrameBodyExtensionsParseError::SnapDecompressError(Arc::new(err)))?,
    };
    if actual != expected {
        return Err(FrameBodyExtensionsParseError::DecompressedLengthMismatch { expected, actual });
    }
    Ok(body)
}

#[cfg(test)]
mod test {
    use super::*;

    struct SizedRequest {
        hint: (usize, Option<usize>),
        clear: bool,
    }

    impl SerializableRequest for SizedRequest {
        const OPCODE: request::RequestOpcode = request::RequestOpcode::Query;

        fn serialized_size_hint(&self) -> (usize, Option<usize>) {
            self.hint
        }

        fn serialize(&self, buf: &mut Vec<u8>) -> Result<(), CqlRequestSerializationError> {
            if self.clear {
                buf.clear();
            }
            buf.push(42);
            Ok(())
        }
    }

    #[test]
    fn frame_construction_checks_serializer_bounds_and_header() {
        for hint in [(2, None), (0, Some(0))] {
            assert!(matches!(
                SerializedRequest::make(&SizedRequest { hint, clear: false }, None, false),
                Err(CqlRequestSerializationError::InvalidSizeHint { actual: 1, .. })
            ));
        }
        let mut request = SizedRequest {
            hint: (1, Some(1)),
            clear: true,
        };
        assert!(matches!(
            SerializedRequest::make(&request, None, false),
            Err(CqlRequestSerializationError::MissingFrameHeader)
        ));
        request.clear = false;
        let mut frame = SerializedRequest::make(&request, None, true).unwrap();
        frame.set_stream(0x1234);
        assert_eq!(frame.get_data(), &[4, 2, 0x12, 0x34, 7, 0, 0, 0, 1, 42]);
    }

    #[test]
    fn snappy_append_keeps_existing_bytes() {
        for payload in [&b""[..], b"compressed payload"] {
            let mut out = b"header".to_vec();
            compress_append(payload, Compression::Snappy, &mut out).unwrap();
            assert_eq!(&out[..6], b"header");
            assert_eq!(decompress(&out[6..], Compression::Snappy).unwrap(), payload);
        }
    }

    #[test]
    fn test_lz4_compress() {
        let mut out = Vec::from(&b"Hello"[..]);
        let uncomp_body = b", World!";
        let compression = Compression::Lz4;
        let expect = vec![
            72, 101, 108, 108, 111, 0, 0, 0, 8, 128, 44, 32, 87, 111, 114, 108, 100, 33,
        ];

        compress_append(uncomp_body, compression, &mut out).unwrap();
        assert_eq!(expect, out);
    }

    #[test]
    fn test_lz4_decompress() {
        let mut comp_body = Vec::new();
        let uncomp_body = "Hello, World!".repeat(100);
        let compression = Compression::Lz4;
        compress_append(uncomp_body.as_bytes(), compression, &mut comp_body).unwrap();
        let result = decompress(&comp_body[..], compression).unwrap();
        assert_eq!(32, comp_body.len());
        assert_eq!(uncomp_body.as_bytes(), result);
    }

    #[test]
    fn test_lz4_decompress_rejects_short_input() {
        // A frame body shorter than the 4-byte size prefix must return an error.
        for short in [&[][..], &[0x00][..], &[0x00, 0x00, 0x00][..]] {
            let err = decompress(short, Compression::Lz4)
                .expect_err("short lz4 frame must produce an error");
            assert!(matches!(
                err,
                FrameBodyExtensionsParseError::Lz4DecompressError(_)
            ));
        }
    }
}
