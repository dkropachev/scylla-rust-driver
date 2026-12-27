//! Exercise real frame readers and codecs with scripted, in-memory byte streams.

use bytes::Bytes;
use scylla_cql::frame::frame_errors::{
    CqlRequestSerializationError, FrameBodyExtensionsParseError as BodyError,
    FrameHeaderParseError as HeaderError,
};
use scylla_cql::frame::request::{RequestOpcode, SerializableRequest};
use scylla_cql::frame::response::{Response, ResponseOpcode, result};
use scylla_cql::frame::{
    Compression, SerializedRequest, compress_append, decompress, parse_response_body_extensions,
    read_response_frame,
};
use tokio::io::AsyncReadExt;

const LIMIT: u32 = 256 * 1024 * 1024;
const READY: &[u8] = &[0x84, 0, 0, 0, 2, 0, 0, 0, 0];
const VOID: &[u8] = &[0, 0, 0, 1];

fn header(flags: u8, n: u32) -> Vec<u8> {
    let mut data = vec![0x84, flags, 0x7f, 0xff, 8];
    data.extend(n.to_be_bytes());
    data
}

fn compressed(bytes: &[u8], codec: Compression) -> Vec<u8> {
    let mut out = Vec::new();
    compress_append(bytes, codec, &mut out).unwrap();
    out
}

#[tokio::test]
async fn all_flag_combinations_and_splits_preserve_the_next_frame() {
    for codec in [Compression::Lz4, Compression::Snappy] {
        // Reserved flag bits must be ignored. A negotiated link may also carry plain frames.
        for mask in 0..16 {
            let flags = 0xf0 | mask;
            let mut payload = Vec::new();
            if flags & 2 != 0 {
                payload.extend([42; 16]);
            }
            if flags & 8 != 0 {
                payload.extend(b"\0\x01\0\x02hi");
            }
            if flags & 4 != 0 {
                payload.extend(b"\0\x01\0\x01k\0\0\0\x01v");
            }
            payload.extend(VOID);
            let wire = if flags & 1 == 0 {
                payload
            } else {
                compressed(&payload, codec)
            };
            let mut bytes = header(flags, u32::try_from(wire.len()).unwrap());
            bytes.extend(&wire);
            let n = bytes.len();
            bytes.extend(READY);
            for split in 0..=n {
                let mut input = bytes[..split].chain(&bytes[split..]);
                let (params, opcode, body) = read_response_frame(&mut input).await.unwrap();
                assert_eq!(
                    (params.version, params.stream, params.flags),
                    (0x84, i16::MAX, flags)
                );
                assert_eq!(opcode, ResponseOpcode::Result);
                assert_eq!(body, wire);
                let extensions = parse_response_body_extensions(flags, Some(codec), body).unwrap();
                assert_eq!(
                    extensions.trace_id.map(|u| *u.as_bytes()),
                    (flags & 2 != 0).then_some([42; 16])
                );
                assert_eq!(
                    extensions.warnings,
                    if flags & 8 != 0 { vec!["hi"] } else { vec![] }
                );
                assert_eq!(
                    extensions.custom_payload.as_ref().map(|m| m["k"].as_ref()),
                    (flags & 4 != 0).then_some(b"v".as_slice())
                );
                assert_eq!(extensions.body, VOID);
                let result =
                    Response::deserialize(&Default::default(), opcode, extensions.body, None)
                        .unwrap();
                assert!(matches!(result, Response::Result(result::Result::Void)));
                let (params, op, empty) = read_response_frame(&mut input).await.unwrap();
                assert_eq!(
                    (params.stream, op, empty.len()),
                    (0, ResponseOpcode::Ready, 0)
                );
                assert!(input.into_inner().1.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn terminal_header_and_body_errors_publish_no_frame() {
    for len in [4, 5] {
        let mut bytes = header(0, len);
        bytes.extend(vec![7; len as usize]);
        for cut in 0..bytes.len() {
            let e = read_response_frame(&mut &bytes[..cut]).await.unwrap_err();
            if cut < 9 {
                assert!(matches!(e, HeaderError::HeaderIoError(_)));
            } else {
                assert!(matches!(e, HeaderError::ConnectionClosed(left, n)
                    if left == bytes.len() - cut && n == len as usize));
            }
        }
    }
    for (offset, bad) in [(0, 4), (0, 0x85), (4, 0x07)] {
        let mut bytes = header(0, 1);
        bytes[offset] = bad;
        bytes.push(42);
        let mut input = &bytes[..];
        let e = read_response_frame(&mut input).await.unwrap_err();
        assert!(matches!(
            (bad, e),
            (4, HeaderError::FrameFromClient)
                | (0x85, HeaderError::VersionNotSupported(5))
                | (7, HeaderError::UnknownResponseOpcode(_))
        ));
        assert_eq!(input, [42]);
    }
    for n in [LIMIT + 1, i32::MAX as u32, 1 << 31, u32::MAX] {
        let bytes = header(0, n);
        let mut input = bytes.as_slice().chain(READY);
        assert!(matches!(read_response_frame(&mut input).await,
            Err(HeaderError::BodyTooLarge(size)) if size == n as usize));
        assert_eq!(input.into_inner().1, READY);
    }
}

#[tokio::test]
async fn largest_body_stops_at_its_declared_end() {
    // Generate the input lazily. Only the real reader owns a large allocation.
    let bytes = header(0, LIMIT);
    let body = tokio::io::repeat(17).take(u64::from(LIMIT));
    let mut input = bytes.as_slice().chain(body).chain(READY);
    let (_, _, body) = read_response_frame(&mut input).await.unwrap();
    assert_eq!(body.len(), LIMIT as usize);
    assert_eq!(body.last(), Some(&17));
    assert_eq!(input.into_inner().1, READY);
}

#[test]
fn decoder_checks_its_own_size_before_allocating_and_before_parsing() {
    for (codec, input) in [
        (Compression::Lz4, (LIMIT + 1).to_be_bytes().to_vec()),
        (Compression::Snappy, vec![0x81, 0x80, 0x80, 0x80, 1]),
    ] {
        assert!(
            matches!(decompress(&input, codec), Err(BodyError::BodyTooLarge(n)) if n == LIMIT as usize + 1)
        );
        assert_eq!(decompress(&compressed(&[], codec), codec).unwrap(), b"");
        let mut incomplete = compressed(VOID, codec);
        incomplete.pop();
        assert!(decompress(&incomplete, codec).is_err());
    }
    let mut bytes = compressed(VOID, Compression::Lz4);
    bytes[3] = 5;
    assert!(matches!(
        decompress(&bytes, Compression::Lz4),
        Err(BodyError::DecompressedLengthMismatch {
            expected: 5,
            actual: 4
        })
    ));
    bytes[3] = 3;
    assert!(matches!(
        decompress(&bytes, Compression::Lz4),
        Err(BodyError::Lz4DecompressError(_))
    ));
}

#[tokio::test]
async fn bounded_extension_errors_leave_the_next_frame_available() {
    use Compression::{Lz4, Snappy};
    for (flags, codec, payload) in [
        (1, None, compressed(VOID, Lz4)),
        (1, Some(Lz4), compressed(VOID, Snappy)),
        (1, Some(Snappy), compressed(VOID, Lz4)),
        (2, None, vec![0; 15]),
        (8, None, vec![0, 1, 0, 1]),
        (4, None, vec![0, 1]),
    ] {
        let mut data = header(flags, u32::try_from(payload.len()).unwrap());
        data.extend(&payload);
        data.extend(READY);
        let mut input = &data[..];
        let (params, _, body) = read_response_frame(&mut input).await.unwrap();
        let error = parse_response_body_extensions(params.flags, codec, body)
            .err()
            .unwrap();
        assert!(matches!(
            (flags, codec, error),
            (1, None, BodyError::NoCompressionNegotiated)
                | (
                    1,
                    Some(Lz4),
                    BodyError::Lz4DecompressError(_) | BodyError::BodyTooLarge(_)
                )
                | (1, Some(Snappy), BodyError::SnapDecompressError(_))
                | (2, _, BodyError::TraceIdParse(_))
                | (8, _, BodyError::WarningsListParse(_))
                | (4, _, BodyError::CustomPayloadMapParse(_))
        ));
        assert_eq!(input, READY);
    }
}

struct Request(usize);

impl SerializableRequest for Request {
    const OPCODE: RequestOpcode = RequestOpcode::Query;
    fn serialized_size_hint(&self) -> (usize, Option<usize>) {
        (self.0, Some(usize::MAX))
    }
    fn serialize(&self, buf: &mut Vec<u8>) -> Result<(), CqlRequestSerializationError> {
        assert!(self.0 < LIMIT as usize);
        buf.extend(b"payload");
        Ok(())
    }
}

#[test]
fn request_header_describes_the_encoded_body_only() {
    for codec in [None, Some(Compression::Snappy), Some(Compression::Lz4)] {
        assert!(matches!(
            SerializedRequest::make(&Request(usize::MAX), codec, false),
            Err(CqlRequestSerializationError::BodyTooLarge(usize::MAX))
        ));
        let mut request = SerializedRequest::make(&Request(7), codec, true).unwrap();
        request.set_stream(0x1234);
        let data = request.get_data();
        assert_eq!(data[..5], [4, 2 | u8::from(codec.is_some()), 0x12, 0x34, 7]);
        let n = u32::from_be_bytes(data[5..9].try_into().unwrap()) as usize;
        assert_eq!(n, data.len() - 9);
        let bytes = match codec {
            None => Bytes::copy_from_slice(&data[9..]),
            Some(c) => decompress(&data[9..], c).unwrap().into(),
        };
        assert_eq!(bytes, b"payload".as_slice());
    }
}
