use std::collections::HashMap;
use std::convert::Infallible;

use bytes::{BufMut, Bytes, BytesMut};
use scylla_cql::frame::frame_errors::FrameHeaderParseError;
use scylla_cql::frame::protocol_features::ProtocolFeatures;
pub use scylla_cql::frame::request::RequestOpcode;
use scylla_cql::frame::request::{Request, RequestDeserializationError};
pub use scylla_cql::frame::response::ResponseOpcode;
use scylla_cql::frame::response::error::DbError;
use scylla_cql::frame::response::event::SchemaChangeEvent;
use scylla_cql::frame::response::result::{
    ColumnSpec, MetadataSerializationError, Prepared, PreparedMetadata, ResultMetadata,
};
use scylla_cql::frame::types;
use scylla_cql::frame::{MAX_BODY_SIZE, flag};
use scylla_cql::serialize::RowWriter;
use scylla_cql::serialize::row::{RowSerializationContext, SerializeRow};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use tracing::warn;

use crate::errors::{ForgeError, ForgedRowsError, ReadFrameError};
use crate::proxy::CompressionReader;

const HEADER_SIZE: usize = 9;

/// The kinds of a RESULT response body that the proxy forges, with their
/// numbers in the CQL protocol.
#[repr(i32)]
enum ResultKind {
    Void = 0x0001,
    Rows = 0x0002,
    Prepared = 0x0004,
    SchemaChange = 0x0005,
}

// Parts of the frame header which are not determined by the request/response type.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct FrameParams {
    pub version: u8,
    pub flags: u8,
    pub stream: i16,
}

impl FrameParams {
    #[cpp_contracts_macros::contract(ensures(
        result.version == (self.version & 127u8)
            && result.flags == self.flags
            && result.stream == self.stream
    ))]
    pub const fn for_request(&self) -> FrameParams {
        Self {
            version: self.version & 0x7F,
            ..*self
        }
    }
    #[cpp_contracts_macros::contract(ensures(
        result.version == (128u8 | (self.version & 127u8))
            && result.flags == self.flags
            && result.stream == self.stream
    ))]
    pub const fn for_response(&self) -> FrameParams {
        Self {
            version: 0x80 | (self.version & 0x7F),
            ..*self
        }
    }

    /// Tells whether the frame carried a compressed body on the wire.
    ///
    /// Note that frames handed out by the proxy always expose a *decompressed*
    /// body, so this flag (together with [`RequestFrame::wire_body_len`]) is the
    /// only way to tell that compression was in play.
    #[cpp_contracts_macros::contract(ensures(result == ((self.flags & 1u8) != 0u8)))]
    pub const fn is_compressed(&self) -> bool {
        self.flags & flag::COMPRESSION != 0
    }
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Copy, Clone, Debug)]
pub(crate) enum FrameType {
    Request,
    Response,
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum FrameOpcode {
    Request(RequestOpcode),
    Response(ResponseOpcode),
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Debug, Eq)]
pub struct RequestFrame {
    pub params: FrameParams,
    pub opcode: RequestOpcode,
    /// The frame body, decompressed if the frame arrived compressed.
    pub body: Bytes,
    /// Number of body bytes as they appeared on the wire, i.e. *before* decompression.
    /// For frames that were not compressed this is equal to `body.len()`.
    ///
    /// This is what makes it possible to observe how effective compression is;
    /// [`Self::body`] is always decompressed, so its length says nothing about
    /// how much data actually travelled over the network.
    pub wire_body_len: usize,
}

/// Excludes [`RequestFrame::wire_body_len`], which is an observation about how the frame
/// was transferred rather than a part of its logical content.
impl PartialEq for RequestFrame {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn eq(&self, other: &Self) -> bool {
        self.params == other.params && self.opcode == other.opcode && self.body == other.body
    }
}

impl RequestFrame {
    /// Creates a frame whose body did not undergo compression, so that its
    /// [`Self::wire_body_len`] is simply the body length.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(params: FrameParams, opcode: RequestOpcode, body: Bytes) -> Self {
        Self {
            params,
            opcode,
            wire_body_len: body.len(),
            body,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn write(
        &self,
        writer: &mut (impl AsyncWrite + Unpin),
        compression: &CompressionReader,
    ) -> Result<(), tokio::io::Error> {
        write_frame(
            self.params,
            FrameOpcode::Request(self.opcode),
            &self.body,
            writer,
            compression,
        )
        .await
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn deserialize(
        &self,
        features: &ProtocolFeatures,
    ) -> Result<Request<'_>, RequestDeserializationError> {
        Request::deserialize(&mut self.body.as_ref(), self.opcode, features)
    }
}
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Debug, Eq)]
pub struct ResponseFrame {
    pub params: FrameParams,
    pub opcode: ResponseOpcode,
    /// The frame body, decompressed if the frame arrived compressed.
    pub body: Bytes,
    /// Number of body bytes as they appeared on the wire, i.e. *before* decompression.
    /// For frames that were not compressed this is equal to `body.len()`.
    ///
    /// See [`RequestFrame::wire_body_len`] for the rationale.
    pub wire_body_len: usize,
}

/// Excludes [`ResponseFrame::wire_body_len`], which is an observation about how the frame
/// was transferred rather than a part of its logical content.
impl PartialEq for ResponseFrame {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn eq(&self, other: &Self) -> bool {
        self.params == other.params && self.opcode == other.opcode && self.body == other.body
    }
}

impl ResponseFrame {
    /// Creates a frame whose body did not undergo compression, so that its
    /// [`Self::wire_body_len`] is simply the body length.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(params: FrameParams, opcode: ResponseOpcode, body: Bytes) -> Self {
        Self {
            params,
            opcode,
            wire_body_len: body.len(),
            body,
        }
    }

    /// Creates a response frame that signifies the given DbError type.
    /// Useful for testing server-side error handling in drivers.
    /// Returns an error for unnegotiated extensions or oversized fields.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forged_error(
        request_params: FrameParams,
        error: DbError,
        msg: Option<&str>,
    ) -> Result<Self, ForgeError> {
        let code = error
            .code(&ProtocolFeatures::default())
            .ok_or(ForgeError::UnnegotiatedCode)?;
        let mut buf = BytesMut::new();
        types::write_int(code, &mut buf);
        types::write_string(msg.unwrap_or("Proxy-triggered error."), &mut buf)?;
        serialize_error_specific_fields(&mut buf, error)?;

        Ok(ResponseFrame::new(
            request_params.for_response(),
            ResponseOpcode::Error,
            buf.freeze(),
        ))
    }

    /// Creates a Supported response frame with given supported options.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forged_supported(
        request_params: FrameParams,
        options: &HashMap<String, Vec<String>>,
    ) -> Result<Self, std::num::TryFromIntError> {
        let mut buf = BytesMut::new();
        types::write_string_multimap(options, &mut buf)?;

        Ok(ResponseFrame::new(
            request_params.for_response(),
            ResponseOpcode::Supported,
            buf.freeze(),
        ))
    }

    /// Creates a `RESULT::Void` response frame, as sent by a server after a request
    /// that returns nothing, for example a write or a batch.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forged_void(request_params: FrameParams) -> Self {
        // A Void result has no body after its kind.
        let write_nothing = |_: &mut BytesMut| Ok::<_, Infallible>(());
        let Ok(frame) = Self::forged_result(request_params, ResultKind::Void, write_nothing);
        frame
    }

    /// Creates a `RESULT::Rows` response frame with the given columns and rows.
    ///
    /// Rows are serialized with the same machinery as bound values, so anything
    /// implementing [`SerializeRow`] (e.g. a tuple) is a valid row, and it is
    /// type checked against `col_specs`.
    ///
    /// If `paging_state` is `Some`, the response announces more pages,
    /// and the driver will request the next one with this paging state.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub fn forged_rows<R: SerializeRow>(
        request_params: FrameParams,
        col_specs: &[ColumnSpec<'_>],
        rows: impl IntoIterator<Item = R>,
        paging_state: Option<&[u8]>,
    ) -> Result<Self, ForgedRowsError> {
        let ctx = RowSerializationContext::from_specs(col_specs);
        let mut rows_buf = Vec::new();
        let mut rows_count: i32 = 0;
        // Even an unbounded iterator can supply at most one excess row.
        for row in rows.into_iter().take(i32::MAX as usize + 1) {
            rows_count = rows_count
                .checked_add(1)
                .ok_or(ForgedRowsError::TooManyRows)?;
            row.serialize(&ctx, &mut RowWriter::new(&mut rows_buf))?;
        }

        Self::forged_result(request_params, ResultKind::Rows, |buf| {
            // Every column carries its own table spec, so columns of different tables are allowed.
            ResultMetadata::new_for_test(col_specs.len(), col_specs.to_vec()).serialize(
                buf,
                false,
                false,
                paging_state,
            )?;
            types::write_int(rows_count, buf);
            buf.extend_from_slice(&rows_buf);
            Ok(())
        })
    }

    /// Creates a `RESULT::Prepared` response frame, as sent by a server after a PREPARE request.
    ///
    /// `bind_col_specs` describe the bind markers of the statement, and `result_col_specs`
    /// the columns of rows returned by executing it. No bind marker is reported to be
    /// a partition key column.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forged_prepared(
        request_params: FrameParams,
        id: &[u8],
        bind_col_specs: &[ColumnSpec<'_>],
        result_col_specs: &[ColumnSpec<'_>],
    ) -> Result<Self, MetadataSerializationError> {
        let into_owned = |col_specs: &[ColumnSpec<'_>]| {
            col_specs
                .iter()
                .cloned()
                .map(ColumnSpec::into_owned)
                .collect::<Vec<_>>()
        };
        let prepared = Prepared {
            id: Bytes::copy_from_slice(id),
            prepared_metadata: PreparedMetadata {
                flags: 0,
                col_count: bind_col_specs.len(),
                pk_indexes: Vec::new(),
                col_specs: into_owned(bind_col_specs),
            },
            result_metadata: ResultMetadata::new_for_test(
                result_col_specs.len(),
                into_owned(result_col_specs),
            ),
        };

        Self::forged_result(request_params, ResultKind::Prepared, |buf| {
            prepared.serialize(buf)
        })
    }

    /// Creates a `RESULT::SchemaChange` response frame, as sent by a server after a DDL statement.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forged_schema_change(
        request_params: FrameParams,
        event: &SchemaChangeEvent,
    ) -> Result<Self, std::num::TryFromIntError> {
        Self::forged_result(request_params, ResultKind::SchemaChange, |buf| {
            event.serialize(buf)
        })
    }

    /// Creates a `RESULT` response frame of the given `kind`.
    /// `write_kind_body` writes the part of the body that follows the kind.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn forged_result<E>(
        request_params: FrameParams,
        kind: ResultKind,
        write_kind_body: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<Self, E> {
        let mut buf = BytesMut::new();
        types::write_int(kind as i32, &mut buf);
        write_kind_body(&mut buf)?;

        Ok(ResponseFrame::new(
            request_params.for_response(),
            ResponseOpcode::Result,
            buf.freeze(),
        ))
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forged_ready(request_params: FrameParams) -> Self {
        ResponseFrame::new(
            request_params.for_response(),
            ResponseOpcode::Ready,
            Bytes::new(),
        )
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn write(
        &self,
        writer: &mut (impl AsyncWrite + Unpin),
        compression: &CompressionReader,
    ) -> Result<(), tokio::io::Error> {
        write_frame(
            self.params,
            FrameOpcode::Response(self.opcode),
            &self.body,
            writer,
            compression,
        )
        .await
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn serialize_error_specific_fields(
    buf: &mut BytesMut,
    error: DbError,
) -> Result<(), std::num::TryFromIntError> {
    match error {
        DbError::Unavailable {
            consistency,
            required,
            alive,
        } => {
            types::write_consistency(consistency, buf);
            types::write_int(required, buf);
            types::write_int(alive, buf);
        }
        DbError::WriteTimeout {
            consistency,
            received,
            required,
            write_type,
        } => {
            types::write_consistency(consistency, buf);
            types::write_int(received, buf);
            types::write_int(required, buf);
            types::write_string(write_type.as_str(), buf)?;
        }
        DbError::ReadTimeout {
            consistency,
            received,
            required,
            data_present,
        } => {
            types::write_consistency(consistency, buf);
            types::write_int(received, buf);
            types::write_int(required, buf);
            buf.put_u8(u8::from(data_present));
        }
        DbError::ReadFailure {
            consistency,
            received,
            required,
            numfailures,
            data_present,
        } => {
            types::write_consistency(consistency, buf);
            types::write_int(received, buf);
            types::write_int(required, buf);
            types::write_int(numfailures, buf);
            buf.put_u8(u8::from(data_present));
        }
        DbError::WriteFailure {
            consistency,
            received,
            required,
            numfailures,
            write_type,
        } => {
            types::write_consistency(consistency, buf);
            types::write_int(received, buf);
            types::write_int(required, buf);
            types::write_int(numfailures, buf);
            types::write_string(write_type.as_str(), buf)?;
        }
        DbError::FunctionFailure {
            keyspace,
            function,
            arg_types,
        } => {
            types::write_string(keyspace.as_str(), buf)?;
            types::write_string(function.as_str(), buf)?;
            types::write_string_list(&arg_types, buf)?;
        }
        DbError::AlreadyExists { keyspace, table } => {
            types::write_string(keyspace.as_str(), buf)?;
            types::write_string(table.as_str(), buf)?;
        }
        DbError::Unprepared { statement_id } => {
            types::write_short_bytes(statement_id.as_ref(), buf)?;
        }
        _ => (),
    }
    Ok(())
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) async fn write_frame(
    params: FrameParams,
    opcode: FrameOpcode,
    body: &[u8],
    writer: &mut (impl AsyncWrite + Unpin),
    compression: &CompressionReader,
) -> Result<(), tokio::io::Error> {
    #[expect(
        clippy::disallowed_types,
        reason = "chain() doesn't panic, and write_all_buf() needs a Buf"
    )]
    use bytes::Buf;

    let too_large = || {
        tokio::io::Error::new(
            tokio::io::ErrorKind::InvalidInput,
            "frame body exceeds 256 MiB",
        )
    };
    if body.len() > MAX_BODY_SIZE {
        return Err(too_large());
    }
    let compressed_body = compression
        .maybe_compress_body(params.flags, body)
        .map_err(tokio::io::Error::other)?;

    let body = compressed_body.as_deref().unwrap_or(body);

    if body.len() > MAX_BODY_SIZE {
        return Err(too_large());
    }
    let [hi, lo] = params.stream.to_be_bytes();
    let opcode = match opcode {
        FrameOpcode::Request(op) => op as u8,
        FrameOpcode::Response(op) => op as u8,
    };
    let [a, b, c, d] = (body.len() as u32).to_be_bytes();
    let header = [params.version, params.flags, hi, lo, opcode, a, b, c, d];

    // One (vectored) write instead of two, so that a frame doesn't get split
    // into two TCP segments.
    writer
        .write_all_buf(&mut Buf::chain(header.as_slice(), body))
        .await?;
    writer.flush().await?;
    Ok(())
}

/// Reads a single frame off the wire.
///
/// Returns the body already decompressed, accompanied by the number of body bytes
/// that were actually read from the socket (i.e. the compressed length, if the frame
/// was compressed).
#[cpp_contracts_macros::contract(ensures(true))]
async fn read_frame<Opcode: TryFrom<u8>>(
    reader: &mut (impl AsyncRead + Unpin),
    frame_type: FrameType,
    compression: &CompressionReader,
) -> Result<(FrameParams, Opcode, Bytes, usize), ReadFrameError> {
    let mut raw_header = [0u8; HEADER_SIZE];
    reader
        .read_exact(&mut raw_header)
        .await
        .map_err(FrameHeaderParseError::HeaderIoError)?;

    let [version, flags, stream_hi, stream_lo, opcode, length @ ..] = raw_header;

    {
        let (err, valid_direction, direction_str) = match frame_type {
            FrameType::Request => (FrameHeaderParseError::FrameFromServer, 0x00, "request"),
            FrameType::Response => (FrameHeaderParseError::FrameFromClient, 0x80, "response"),
        };
        if version & 0x80 != valid_direction {
            return Err(err.into());
        }
        let protocol_version = version & 0x7F;
        if protocol_version != 0x04 {
            warn!(
                "Received {} with protocol version {}.",
                direction_str, protocol_version
            );
        }
    }

    let stream = i16::from_be_bytes([stream_hi, stream_lo]);

    let frame_params = FrameParams {
        version,
        flags,
        stream,
    };

    let opcode = Opcode::try_from(opcode).map_err(|_| ReadFrameError::InvalidOpcode(opcode))?;
    let length = u32::from_be_bytes(length) as usize;
    if length > MAX_BODY_SIZE {
        return Err(FrameHeaderParseError::BodyTooLarge(length).into());
    }
    let mut body = Vec::with_capacity(length).limit(length);

    while body.has_remaining_mut() {
        let n = reader
            .read_buf(&mut body)
            .await
            .map_err(|err| FrameHeaderParseError::BodyChunkIoError(body.remaining_mut(), err))?;
        if n == 0 {
            // EOF, too early
            return Err(
                FrameHeaderParseError::ConnectionClosed(body.remaining_mut(), length).into(),
            );
        }
    }

    let body = compression.maybe_decompress_body(flags, body.into_inner().into())?;

    // `length` is the number of body bytes read off the socket, before any decompression.
    Ok((frame_params, opcode, body, length))
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) async fn read_request_frame(
    reader: &mut (impl AsyncRead + Unpin),
    compression: &CompressionReader,
) -> Result<RequestFrame, ReadFrameError> {
    read_frame(reader, FrameType::Request, compression)
        .await
        .map(|(params, opcode, body, wire_body_len)| RequestFrame {
            params,
            opcode,
            body,
            wire_body_len,
        })
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) async fn read_response_frame(
    reader: &mut (impl AsyncRead + Unpin),
    compression: &CompressionReader,
) -> Result<ResponseFrame, ReadFrameError> {
    read_frame(reader, FrameType::Response, compression)
        .await
        .map(|(params, opcode, body, wire_body_len)| ResponseFrame {
            params,
            opcode,
            body,
            wire_body_len,
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy::no_compression;

    #[tokio::test]
    async fn forwards_one_complete_frame_in_each_direction() {
        // PREPARE "abc" with tracing requested, then an unrelated byte.
        let request = [
            0x04, 0x02, 0x12, 0x34, 0x09, 0, 0, 0, 7, 0, 0, 0, 3, b'a', b'b', b'c', 0xff,
        ];
        let compression = no_compression();
        let mut input = request.as_slice();
        let frame = read_request_frame(&mut input, &compression).await.unwrap();
        assert_eq!(input, [0xff]);
        assert_eq!(frame.params.stream, 0x1234);
        assert_eq!(frame.opcode, RequestOpcode::Prepare);
        assert_eq!(frame.wire_body_len, 7);
        assert_eq!(frame.body.as_ref(), b"\0\0\0\x03abc");
        let mut output = Vec::new();
        frame.write(&mut output, &compression).await.unwrap();
        assert_eq!(output, request[..request.len() - 1]);

        // A separate RESULT::Void response.
        let response = [0x84, 0, 0x7f, 0xff, 0x08, 0, 0, 0, 4, 0, 0, 0, 1];
        let frame = read_response_frame(&mut response.as_slice(), &compression)
            .await
            .unwrap();
        assert_eq!(frame.params.stream, i16::MAX);
        assert_eq!(frame.opcode, ResponseOpcode::Result);
        assert_eq!(frame.wire_body_len, 4);
        assert_eq!(frame.body.as_ref(), [0, 0, 0, 1]);
        output.clear();
        frame.write(&mut output, &compression).await.unwrap();
        assert_eq!(output, response);
    }

    #[tokio::test]
    async fn rejects_oversized_frame_before_reading_body() {
        let raw = [4, 0, 0, 1, RequestOpcode::Options as u8, 0x10, 0, 0, 1];
        let err = read_request_frame(&mut raw.as_slice(), &no_compression())
            .await
            .unwrap_err();
        assert!(
            matches!(err, ReadFrameError::Header(FrameHeaderParseError::BodyTooLarge(n)) if n == MAX_BODY_SIZE + 1)
        );
    }

    #[tokio::test]
    async fn opcode_and_direction_errors_are_distinct() {
        let raw = [4, 0, 0, 1, 0xff, 0, 0, 0, 0];
        assert!(matches!(
            read_request_frame(&mut raw.as_slice(), &no_compression()).await,
            Err(ReadFrameError::InvalidOpcode(0xff))
        ));
        assert!(matches!(
            read_response_frame(&mut raw.as_slice(), &no_compression()).await,
            Err(ReadFrameError::Header(
                FrameHeaderParseError::FrameFromClient
            ))
        ));
    }
}
