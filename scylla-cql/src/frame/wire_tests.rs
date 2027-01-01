//! CQL v4 wire vectors. Keep the expected bytes independent of both codecs.

use super::*;
use crate::frame::request::{AuthResponse, SerializableRequest};
use LowLevelDeserializationError as Error;
use std::io;

fn check_integer<T: std::fmt::Debug + Eq + Copy, const N: usize>(
    value: T,
    wire: [u8; N],
    write: impl Fn(T, &mut Vec<u8>),
    read: impl Fn(&mut &[u8]) -> io::Result<T>,
) {
    let mut out = vec![0xa5];
    write(value, &mut out);
    assert_eq!(out[0], 0xa5);
    assert_eq!(out[1..], wire);

    let mut input = wire.to_vec();
    input.push(0x55);
    let mut cursor = input.as_slice();
    assert_eq!(read(&mut cursor).unwrap(), value);
    assert!(std::ptr::eq(cursor, &input[N..]));

    for end in 0..N {
        let mut prefix = &wire[..end];
        assert_eq!(
            read(&mut prefix).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(std::ptr::eq(prefix, &wire[..end]));
    }
}

#[test]
fn fixed_width_integers_are_big_endian() {
    for (value, wire) in [(0, [0, 0]), (0x1234, [0x12, 0x34]), (u16::MAX, [0xff; 2])] {
        check_integer(value, wire, write_short, read_short);
    }
    for (value, wire) in [
        (i32::MIN, [0x80, 0, 0, 0]),
        (-1, [0xff; 4]),
        (0, [0; 4]),
        (0x1234_5678, [0x12, 0x34, 0x56, 0x78]),
        (i32::MAX, [0x7f, 0xff, 0xff, 0xff]),
    ] {
        check_integer(value, wire, write_int, read_int);
    }
    for (value, wire) in [
        (i64::MIN, [0x80, 0, 0, 0, 0, 0, 0, 0]),
        (-1, [0xff; 8]),
        (0, [0; 8]),
        (
            0x0123_4567_89ab_cdef,
            [1, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
        ),
        (i64::MAX, [0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
    ] {
        check_integer(value, wire, write_long, read_long);
    }
}

#[test]
fn length_encoders_reject_overflow_before_appending() {
    let mut out = vec![0xa5];
    write_short_length(u16::MAX as usize, &mut out).unwrap();
    assert!(write_short_length(u16::MAX as usize + 1, &mut out).is_err());
    write_int_length(i32::MAX as usize, &mut out).unwrap();
    assert!(write_int_length(i32::MAX as usize + 1, &mut out).is_err());
    assert_eq!(out, [0xa5, 0xff, 0xff, 0x7f, 0xff, 0xff, 0xff]);
}

#[test]
fn optional_bytes_distinguish_null_empty_and_nonempty() {
    for (value, wire) in [
        (None, &[0xff; 4][..]),
        (Some(&[][..]), &[0; 4][..]),
        (Some(&[0, 0xff][..]), &[0, 0, 0, 2, 0, 0xff][..]),
    ] {
        let mut out = vec![0xa5];
        write_bytes_opt(value, &mut out).unwrap();
        assert_eq!(out[0], 0xa5);
        assert_eq!(&out[1..], wire);

        let request = AuthResponse {
            response: value.map(<[u8]>::to_vec),
        };
        assert_eq!(&request.to_bytes().unwrap()[..], wire);

        let mut input = wire.to_vec();
        input.push(0x55);
        let mut cursor = input.as_slice();
        assert_eq!(read_bytes_opt(&mut cursor).unwrap(), value);
        assert!(std::ptr::eq(cursor, &input[wire.len()..]));

        let mut cursor = input.as_slice();
        let expected = match value {
            Some(v) => RawValue::Value(v),
            None => RawValue::Null,
        };
        assert_eq!(read_value(&mut cursor).unwrap(), expected);
        assert!(std::ptr::eq(cursor, &input[wire.len()..]));
    }
}

#[test]
fn negative_byte_lengths_have_field_specific_meanings() {
    for (header, length) in [
        ([0xff; 4], -1),
        ([0xff, 0xff, 0xff, 0xfe], -2),
        ([0xff, 0xff, 0xff, 0xfd], -3),
        ([0x80, 0, 0, 0], i32::MIN),
    ] {
        let mut input = header.to_vec();
        input.push(0x55);
        let mut cursor = input.as_slice();
        assert!(read_bytes_opt(&mut cursor).unwrap().is_none());
        assert!(std::ptr::eq(cursor, &input[4..]));

        let mut cursor = input.as_slice();
        assert_matches!(read_bytes(&mut cursor), Err(Error::TryFromIntError(_)));
        assert!(std::ptr::eq(cursor, &input[4..]));

        let mut cursor = input.as_slice();
        let value = read_value(&mut cursor);
        match length {
            -1 => assert_matches!(value, Ok(RawValue::Null)),
            -2 => assert_matches!(value, Ok(RawValue::Unset)),
            _ => assert_matches!(value, Err(Error::InvalidValueLength(n)) if n == length),
        }
        assert!(std::ptr::eq(cursor, &input[4..]));
    }
}

#[test]
fn byte_fields_consume_only_complete_parts() {
    for (width, wire) in [
        (2, &[0, 3, 0, 0x80, 0xff][..]),
        (4, &[0, 0, 0, 3, 0, 0x80, 0xff][..]),
    ] {
        let mut out = Vec::new();
        if width == 2 {
            write_short_bytes(&[0, 0x80, 0xff], &mut out).unwrap();
        } else {
            write_bytes(&[0, 0x80, 0xff], &mut out).unwrap();
        }
        assert_eq!(out, wire);
        let mut bytes = wire.to_vec();
        bytes.push(0x55);
        for end in 0..=bytes.len() {
            let input = &bytes[..end];
            let mut cursor = input;
            let result = if width == 2 {
                read_short_bytes(&mut cursor)
            } else {
                read_bytes(&mut cursor)
            };
            if end < width {
                assert_matches!(result, Err(Error::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof);
                assert!(std::ptr::eq(cursor, input));
            } else if end < wire.len() {
                assert_matches!(result, Err(Error::TooFewBytesReceived {expected: 3, received}) if received == end - width);
                assert!(std::ptr::eq(cursor, &input[width..]));
            } else {
                assert!(std::ptr::eq(result.unwrap(), &input[width..wire.len()]));
                assert!(std::ptr::eq(cursor, &input[wire.len()..]));
            }
        }
    }
}

#[test]
fn optional_bytes_use_one_view_for_the_length_and_payload() {
    use std::cell::Cell;

    struct ChangingBytes(Cell<bool>);

    impl AsRef<[u8]> for ChangingBytes {
        fn as_ref(&self) -> &[u8] {
            if self.0.replace(true) { &[1, 2] } else { &[1] }
        }
    }

    let mut bytes = Vec::new();
    write_bytes_opt(Some(ChangingBytes(Cell::new(false))), &mut bytes).unwrap();
    assert_eq!(bytes, [0, 0, 0, 1, 1]);
}
