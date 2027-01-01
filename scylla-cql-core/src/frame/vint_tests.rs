//! Wire examples for the requirements in contracts/limits/vint.md.

use super::{unsigned_vint_decode, unsigned_vint_encode, vint_decode, vint_encode};
use std::io;

// Each row gives a signed value, its unsigned counterpart and their common
// bytes. Keep these independent of the codec, including the zig-zag helpers.
const CANONICAL: &[(i64, u64, &[u8])] = &[
    (0, 0, &[0]),
    (-1, 1, &[1]),
    (1, 2, &[2]),
    (63, 126, &[0x7e]),
    (-64, 127, &[0x7f]),
    (64, 128, &[0x80, 0x80]),
    (-65, 129, &[0x80, 0x81]),
    (8191, 16382, &[0xbf, 0xfe]),
    (-8192, 16383, &[0xbf, 0xff]),
    (8192, 16384, &[0xc0, 0x40, 0]),
    (-8193, 16385, &[0xc0, 0x40, 1]),
    // Apache Cassandra native protocol v5, section 3, [unsigned vint].
    (128_000, 256_000, &[0xc3, 0xe8, 0]),
    ((1 << 20) - 1, (1 << 21) - 2, &[0xdf, 0xff, 0xfe]),
    (-(1 << 20), (1 << 21) - 1, &[0xdf, 0xff, 0xff]),
    (1 << 20, 1 << 21, &[0xe0, 0x20, 0, 0]),
    (-(1 << 20) - 1, (1 << 21) + 1, &[0xe0, 0x20, 0, 1]),
    ((1 << 27) - 1, (1 << 28) - 2, &[0xef, 0xff, 0xff, 0xfe]),
    (-(1 << 27), (1 << 28) - 1, &[0xef, 0xff, 0xff, 0xff]),
    (1 << 27, 1 << 28, &[0xf0, 0x10, 0, 0, 0]),
    (-(1 << 27) - 1, (1 << 28) + 1, &[0xf0, 0x10, 0, 0, 1]),
    (
        (1 << 34) - 1,
        (1 << 35) - 2,
        &[0xf7, 0xff, 0xff, 0xff, 0xfe],
    ),
    (-(1 << 34), (1 << 35) - 1, &[0xf7, 0xff, 0xff, 0xff, 0xff]),
    (1 << 34, 1 << 35, &[0xf8, 8, 0, 0, 0, 0]),
    (-(1 << 34) - 1, (1 << 35) + 1, &[0xf8, 8, 0, 0, 0, 1]),
    (
        (1 << 41) - 1,
        (1 << 42) - 2,
        &[0xfb, 0xff, 0xff, 0xff, 0xff, 0xfe],
    ),
    (
        -(1 << 41),
        (1 << 42) - 1,
        &[0xfb, 0xff, 0xff, 0xff, 0xff, 0xff],
    ),
    (1 << 41, 1 << 42, &[0xfc, 4, 0, 0, 0, 0, 0]),
    (-(1 << 41) - 1, (1 << 42) + 1, &[0xfc, 4, 0, 0, 0, 0, 1]),
    (
        (1 << 48) - 1,
        (1 << 49) - 2,
        &[0xfd, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe],
    ),
    (
        -(1 << 48),
        (1 << 49) - 1,
        &[0xfd, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
    ),
    (1 << 48, 1 << 49, &[0xfe, 2, 0, 0, 0, 0, 0, 0]),
    (-(1 << 48) - 1, (1 << 49) + 1, &[0xfe, 2, 0, 0, 0, 0, 0, 1]),
    (
        (1 << 55) - 1,
        (1 << 56) - 2,
        &[0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe],
    ),
    (
        -(1 << 55),
        (1 << 56) - 1,
        &[0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
    ),
    (1 << 55, 1 << 56, &[0xff, 1, 0, 0, 0, 0, 0, 0, 0]),
    (
        -(1 << 55) - 1,
        (1 << 56) + 1,
        &[0xff, 1, 0, 0, 0, 0, 0, 0, 1],
    ),
    (
        0x091a_2b3c_4d5e_6f78,
        0x1234_5678_9abc_def0,
        &[0xff, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0],
    ),
    (
        i64::MAX,
        u64::MAX - 1,
        &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe],
    ),
    (i64::MIN, u64::MAX, &[0xff; 9]),
];

#[test]
fn writes_exact_bytes_at_every_width_transition() {
    fn check(wire: &[u8], encode: impl Fn(&mut &mut [u8])) {
        for spare in [0, 2] {
            let mut storage = [0xa5; 12];
            let end = 1 + wire.len();
            let next = storage[end..].as_ptr();
            let mut cursor = &mut storage[1..end + spare];
            encode(&mut cursor);
            assert_eq!(cursor.len(), spare, "{wire:x?}");
            assert_eq!(cursor.as_ptr(), next, "{wire:x?}");
            assert_eq!(&storage[1..end], wire);
            assert_eq!(storage[0], 0xa5);
            assert!(storage[end..].iter().all(|&b| b == 0xa5));
        }
    }

    for &(signed, unsigned, wire) in CANONICAL {
        check(wire, |cursor| vint_encode(signed, cursor));
        check(wire, |cursor| unsigned_vint_encode(unsigned, cursor));
    }
}

// Longer representations carry the same value but consume their declared width.
const NON_MINIMAL: &[(i64, u64, &[u8])] = &[
    (0, 0, &[0x80, 0]),
    (-1, 1, &[0xc0, 0, 1]),
    (1, 2, &[0xe0, 0, 0, 2]),
    (-2, 3, &[0xf0, 0, 0, 0, 3]),
    (63, 126, &[0xf8, 0, 0, 0, 0, 0x7e]),
    (-64, 127, &[0xfc, 0, 0, 0, 0, 0, 0x7f]),
    (64, 128, &[0xfe, 0, 0, 0, 0, 0, 0, 0x80]),
    (-65, 129, &[0xff, 0, 0, 0, 0, 0, 0, 0, 0x81]),
];

#[test]
fn reads_one_value_and_leaves_the_next_in_place() {
    for &(signed, unsigned, wire) in CANONICAL.iter().chain(NON_MINIMAL) {
        let mut bytes = wire.to_vec();
        bytes.extend_from_slice(&[0x80, 0x81]);
        let mut cursor = bytes.as_slice();
        assert_eq!(vint_decode(&mut cursor).unwrap(), signed, "{wire:x?}");
        assert!(std::ptr::eq(cursor, &bytes[wire.len()..]));
        assert_eq!(vint_decode(&mut cursor).unwrap(), -65);
        assert!(std::ptr::eq(cursor, &bytes[bytes.len()..]));

        let mut cursor = bytes.as_slice();
        assert_eq!(
            unsigned_vint_decode(&mut cursor).unwrap(),
            unsigned,
            "{wire:x?}"
        );
        assert!(std::ptr::eq(cursor, &bytes[wire.len()..]));
        assert_eq!(unsigned_vint_decode(&mut cursor).unwrap(), 129);
        assert!(std::ptr::eq(cursor, &bytes[bytes.len()..]));
    }
}

#[test]
fn incomplete_values_consume_only_the_header_if_present() {
    for &(_, _, wire) in CANONICAL.iter().chain(NON_MINIMAL) {
        for end in 0..wire.len() {
            let input = &wire[..end];
            let rest = &input[end.min(1)..];
            let mut cursor = input;
            let err = vint_decode(&mut cursor).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{input:x?}");
            assert!(std::ptr::eq(cursor, rest), "signed {input:x?}");

            let mut cursor = input;
            let err = unsigned_vint_decode(&mut cursor).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{input:x?}");
            assert!(std::ptr::eq(cursor, rest), "unsigned {input:x?}");
        }
    }
}
