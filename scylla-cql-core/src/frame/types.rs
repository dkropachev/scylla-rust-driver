//! CQL binary protocol in-wire types.

use bytes::BufMut;

use crate::frame::frame_errors::LowLevelDeserializationError;

use super::TryFromPrimitiveError;
use std::convert::TryFrom;
use std::str;
use thiserror::Error;

/// A setting that defines a successful write or read by the number of cluster replicas
/// that acknowledge the write or respond to the read request, respectively.
/// See [ScyllaDB docs](https://docs.scylladb.com/manual/stable/cql/consistency.html)
/// for more detailed description and guidelines.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
#[repr(u16)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_method(Clone, ensures(result == self.tag))]
#[cpp_contracts_macros::contract_derive_method(PartialEq, ensures(result == (self.tag == other.tag)))]
#[cpp_contracts_macros::contract_derive_method(Default, ensures(result == 6))]
pub enum Consistency {
    /// **Write-only**. Closest replica, as determined by the
    /// [Snitch](https://docs.scylladb.com/manual/stable/reference/glossary.html#term-Snitch),
    /// must respond. If all replica nodes are down, write succeeds after a hinted handoff.
    /// Provides low latency, guarantees writes never fail.
    Any = 0x0000,
    /// The closest replica as determined by the Snitch must respond. Consistency requirements
    /// are not too strict.
    One = 0x0001,
    /// The closest two replicas as determined by the Snitch must respond.
    Two = 0x0002,
    /// The closest three replicas as determined by the Snitch must respond.
    Three = 0x0003,
    /// A simple majority of all replicas across all datacenters must respond.
    /// This CL allows for some level of failure.
    Quorum = 0x0004,
    /// _All_ replicas in the cluster must respond. May cause performance issues.
    All = 0x0005,
    /// Same as [QUORUM](Consistency::Quorum), but confined to the same datacenter as the coordinator.
    #[default]
    LocalQuorum = 0x0006,
    /// **Write-only**. A simple majority in each datacenter must respond.
    EachQuorum = 0x0007,
    /// Same as [ONE](Consistency::One), but confined to the local datacenter.
    LocalOne = 0x000A,

    // Apparently, Consistency can be set to Serial or LocalSerial in SELECT statements
    // to make them use Paxos.
    /// **Read-only**. Returns results with the most recent data. Including uncommitted in-flight LWTs.
    Serial = 0x0008,
    /// **Read-only**. Same as [SERIAL](Consistency::Serial), but confined to a local datacenter.
    LocalSerial = 0x0009,
}

impl TryFrom<u16> for Consistency {
    type Error = TryFromPrimitiveError<u16>;

    #[cpp_contracts_macros::contract(ensures(true))]
    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            0x0000 => Ok(Consistency::Any),
            0x0001 => Ok(Consistency::One),
            0x0002 => Ok(Consistency::Two),
            0x0003 => Ok(Consistency::Three),
            0x0004 => Ok(Consistency::Quorum),
            0x0005 => Ok(Consistency::All),
            0x0006 => Ok(Consistency::LocalQuorum),
            0x0007 => Ok(Consistency::EachQuorum),
            0x000A => Ok(Consistency::LocalOne),
            0x0008 => Ok(Consistency::Serial),
            0x0009 => Ok(Consistency::LocalSerial),
            _ => Err(TryFromPrimitiveError::new("Consistency", value)),
        }
    }
}

/// [Consistency] for Lightweight Transactions (LWTs).
///
/// [SerialConsistency] sets the consistency level for the serial phase of conditional updates.
/// This option will be ignored for anything else that a conditional update/insert.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
#[repr(i16)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_method(Clone, ensures(result == self.tag))]
#[cpp_contracts_macros::contract_derive_method(PartialEq, ensures(result == (self.tag == other.tag)))]
pub enum SerialConsistency {
    /// Guarantees linearizable semantics across the whole cluster.
    Serial = 0x0008,
    /// Guarantees linearizable semantics in a local datacenter.
    LocalSerial = 0x0009,
}

impl TryFrom<i16> for SerialConsistency {
    type Error = TryFromPrimitiveError<i16>;

    #[cpp_contracts_macros::contract(ensures(true))]
    fn try_from(value: i16) -> Result<Self, Self::Error> {
        match value {
            0x0008 => Ok(Self::Serial),
            0x0009 => Ok(Self::LocalSerial),
            _ => Err(TryFromPrimitiveError::new("SerialConsistency", value)),
        }
    }
}

impl Consistency {
    /// Checks if the consistency is a serial consistency.
    #[cpp_contracts_macros::contract(ensures(result == (self.tag == 8 || self.tag == 9)))]
    pub fn is_serial(&self) -> bool {
        matches!(self, Consistency::Serial | Consistency::LocalSerial)
    }
}

#[cfg(scylla_contract_mutations)]
impl Consistency {
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(ensures(result == (self.tag == 8 || self.tag == 9)))]
    fn missing_local_serial(&self) -> bool {
        matches!(self, Consistency::Serial)
    }
}

#[test]
fn serial_guard_matches_the_wire_codes() {
    for code in 0..=10 {
        let level = Consistency::try_from(code).unwrap();
        assert_eq!(level.is_serial(), matches!(code, 8 | 9));
        match SerialConsistency::try_from(level) {
            Ok(serial) => {
                assert!(matches!(code, 8 | 9));
                assert_eq!(serial as u16, code);
            }
            Err(NonSerialConsistencyError(rejected)) => {
                assert!(!matches!(code, 8 | 9));
                assert_eq!(rejected, level);
            }
        }
    }
}

/// The requested consistency level is neither Serial nor LocalSerial.
#[derive(Debug, Error)]
#[error("Expected Consistency Serial or LocalSerial, got: {0}")]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct NonSerialConsistencyError(Consistency);

impl TryFrom<Consistency> for SerialConsistency {
    type Error = NonSerialConsistencyError;

    #[cpp_contracts_macros::contract(
        ensures(
            ((result.tag == 0) == (c.tag == 8 || c.tag == 9))
            && (c.tag != 8 || result.Ok == 8)
            && (c.tag != 9 || result.Ok == 9)
            && (result.tag == 0 || (result.tag == 1 && result.Err == c.tag))
        )
    )]
    fn try_from(c: Consistency) -> Result<Self, Self::Error> {
        match c {
            Consistency::Any
            | Consistency::One
            | Consistency::Two
            | Consistency::Three
            | Consistency::Quorum
            | Consistency::All
            | Consistency::LocalQuorum
            | Consistency::EachQuorum
            | Consistency::LocalOne => Err(NonSerialConsistencyError(c)),
            Consistency::Serial => Ok(SerialConsistency::Serial),
            Consistency::LocalSerial => Ok(SerialConsistency::LocalSerial),
        }
    }
}

impl std::fmt::Display for Consistency {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::fmt::Display for SerialConsistency {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_consistency(buf: &mut &[u8]) -> Result<Consistency, LowLevelDeserializationError> {
    let raw = read_short(buf)?;
    Consistency::try_from(raw).map_err(LowLevelDeserializationError::UnknownConsistency)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_short_length(buf: &mut &[u8]) -> Result<usize, std::io::Error> {
    let v = read_short(buf)?;
    let v: usize = v.into();
    Ok(v)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_string<'a>(buf: &mut &'a [u8]) -> Result<&'a str, LowLevelDeserializationError> {
    let len = read_short_length(buf)?;
    let raw = read_raw_bytes(len, buf)?;
    let v = str::from_utf8(raw)?;
    Ok(v)
}

#[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
pub fn read_string_list(buf: &mut &[u8]) -> Result<Vec<String>, LowLevelDeserializationError> {
    let len = read_short_length(buf)?;
    let mut v = Vec::with_capacity(len);
    for _ in 0..len {
        v.push(read_string(buf)?.to_owned());
    }
    Ok(v)
}

#[cpp_contracts_macros::contract(
    modifies(buf),
    ensures(result == (count <= old(buf.len)) && buf.len == if result { old(buf.len) - count } else { old(buf.len) })
)]
pub(crate) fn read_raw_bytes<'a>(
    count: usize,
    buf: &mut &'a [u8],
) -> Result<&'a [u8], LowLevelDeserializationError> {
    if buf.len() < count {
        return Err(LowLevelDeserializationError::TooFewBytesReceived {
            expected: count,
            received: buf.len(),
        });
    }
    let (ret, rest) = buf.split_at(count);
    *buf = rest;
    Ok(ret)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_short_bytes<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], LowLevelDeserializationError> {
    let len = read_short_length(buf)?;
    let v = read_raw_bytes(len, buf)?;
    Ok(v)
}

/// Reads `N` bytes, advancing the buffer past them.
#[cpp_contracts_macros::contract(ensures(true))]
fn read_array<const N: usize>(buf: &mut &[u8]) -> Result<[u8; N], std::io::Error> {
    let (bytes, rest) = buf
        .split_first_chunk()
        .ok_or(std::io::ErrorKind::UnexpectedEof)?;
    *buf = rest;
    Ok(*bytes)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn read_byte(buf: &mut &[u8]) -> Result<u8, std::io::Error> {
    let [byte] = read_array(buf)?;
    Ok(byte)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_int(buf: &mut &[u8]) -> Result<i32, std::io::Error> {
    read_array(buf).map(i32::from_be_bytes)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_int_length(buf: &mut &[u8]) -> Result<usize, LowLevelDeserializationError> {
    let v = read_int(buf)?;
    let v: usize = v.try_into()?;

    Ok(v)
}

// https://github.com/apache/cassandra/blob/trunk/doc/native_protocol_v4.spec#L208
#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_bytes_opt<'a>(
    buf: &mut &'a [u8],
) -> Result<Option<&'a [u8]>, LowLevelDeserializationError> {
    let len = read_int(buf)?;
    if len < 0 {
        return Ok(None);
    }
    let len = len as usize;
    let v = Some(read_raw_bytes(len, buf)?);
    Ok(v)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_short(buf: &mut &[u8]) -> Result<u16, std::io::Error> {
    read_array(buf).map(u16::from_be_bytes)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum RawValue<'a> {
    Null,
    Unset,
    Value(&'a [u8]),
}

impl<'a> RawValue<'a> {
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn as_value(&self) -> Option<&'a [u8]> {
        match self {
            RawValue::Value(v) => Some(v),
            RawValue::Null | RawValue::Unset => None,
        }
    }
}

#[repr(u8)]
enum ValueLength {
    Bytes = 0,
    Null = 1,
    Unset = 2,
    Invalid = 3,
}

#[cpp_contracts_macros::contract(
    ensures(result == if len >= 0 { 0 } else {
        if len == -1 { 1 } else { if len == -2 { 2 } else { 3 } }
    })
)]
fn classify_length(len: i32) -> ValueLength {
    match len {
        -2 => ValueLength::Unset,
        -1 => ValueLength::Null,
        0.. => ValueLength::Bytes,
        _ => ValueLength::Invalid,
    }
}

#[cfg(scylla_contract_mutations)]
#[allow(dead_code)]
#[cpp_contracts_macros::contract(
    ensures(result == if len >= 0 { 0 } else {
        if len == -1 { 1 } else { if len == -2 { 2 } else { 3 } }
    })
)]
fn malformed_length(len: i32) -> ValueLength {
    match len {
        -2 => ValueLength::Unset,
        -1 => ValueLength::Null,
        0.. => ValueLength::Bytes,
        _ => ValueLength::Unset,
    }
}

#[cfg(scylla_contract_mutations)]
#[allow(dead_code)]
#[cpp_contracts_macros::contract(
    ensures(result == if len >= 0 { 0 } else {
        if len == -1 { 1 } else { if len == -2 { 2 } else { 3 } }
    })
)]
fn swapped_sentinels(len: i32) -> ValueLength {
    match len {
        -2 => ValueLength::Null,
        -1 => ValueLength::Unset,
        0.. => ValueLength::Bytes,
        _ => ValueLength::Invalid,
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
pub fn read_value<'a>(buf: &mut &'a [u8]) -> Result<RawValue<'a>, LowLevelDeserializationError> {
    let len = read_int(buf)?;
    match classify_length(len) {
        ValueLength::Unset => Ok(RawValue::Unset),
        ValueLength::Null => Ok(RawValue::Null),
        ValueLength::Bytes => {
            let v = read_raw_bytes(len as usize, buf)?;
            Ok(RawValue::Value(v))
        }
        ValueLength::Invalid => Err(LowLevelDeserializationError::InvalidValueLength(len)),
    }
}

#[cpp_contracts_macros::contract(ensures(result == if v >= 0 { v * 2 } else { 0 - v * 2 - 1 }))]
fn zig_zag_encode(v: i64) -> u64 {
    ((v >> 63) ^ (v << 1)) as u64
}

#[cpp_contracts_macros::contract(ensures(result == if v % 2 == 0 { v / 2 } else { 0 - v / 2 - 1 }))]
fn zig_zag_decode(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

// One to eight bytes carry seven data bits per byte. The ninth-byte
// form has a full 0xff header and all eight bytes of the original value.
#[cpp_contracts_macros::contract(
    requires(zeros <= 64),
    ensures(result >= 1 && result <= 9 &&
        if zeros == 64 { result == 1 } else {
            if zeros < 8 { result == 9 } else {
                (result - 1) * 7 < 64 - zeros && 64 - zeros <= result * 7
            }
        })
)]
fn vint_width(zeros: u32) -> u32 {
    let width = (639 - 9 * zeros) >> 6;
    if width == 0 { 1 } else { width }
}

// The nine-byte representation stores all eight payload bytes after
// the 0xff escape. Its payload word contains no length bits.
#[cpp_contracts_macros::contract(
    requires(extra <= 8),
    ensures(result == if extra == 8 { 0 } else {
        (255u64 ^ (255u64 >> extra)) << 8u32.wrapping_mul(extra)
    })
)]
fn vint_flags(extra: u32) -> u64 {
    if extra == 8 {
        0
    } else {
        (0xffu64 ^ (0xffu64 >> extra)) << (8 * extra)
    }
}

#[cpp_contracts_macros::contract(ensures(result == (value | flags)))]
fn vint_pack(value: u64, flags: u64) -> u64 {
    value | flags
}

#[cpp_contracts_macros::contract(
    ensures(result == (word & (flags ^ 18446744073709551615u64)))
)]
fn vint_payload(word: u64, flags: u64) -> u64 {
    word & !flags
}

#[cfg(any(test, scylla_contract_mutations))]
#[cfg_attr(scylla_contract_mutations, allow(dead_code))]
#[cpp_contracts_macros::contract(
    requires((value & flags) == 0),
    ensures(result == value)
)]
fn vint_word_round_trip(value: u64, flags: u64) -> u64 {
    vint_payload(vint_pack(value, flags), flags)
}

#[cfg(scylla_contract_mutations)]
#[allow(dead_code)]
#[cpp_contracts_macros::contract(
    requires((value & flags) == 0),
    ensures(result == value)
)]
fn lost_payload_bit(value: u64, flags: u64) -> u64 {
    vint_payload(vint_pack(value, flags), flags | 1)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn unsigned_vint_encode(v: u64, buf: &mut impl BufMut) {
    let width = vint_width(v.leading_zeros());
    if width == 1 {
        return buf.put_u8(v as u8);
    }
    if width >= 9 {
        buf.put_u8(0xff);
        return buf.put_uint(v, 8);
    }
    let word = vint_pack(v, vint_flags(width.saturating_sub(1)));
    buf.put_uint(word, width as usize)
}

#[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
pub(crate) fn unsigned_vint_decode(buf: &mut &[u8]) -> Result<u64, std::io::Error> {
    let first = read_byte(buf)?;
    let extra = first.leading_ones();
    let suffix =
        read_raw_bytes(extra as usize, buf).map_err(|_| std::io::ErrorKind::UnexpectedEof)?;
    // In the nine-byte form the eighth shift discards the 0xff escape.
    let mut word = u64::from(first);
    for &byte in suffix {
        word = (word << 8) | u64::from(byte);
    }
    Ok(vint_payload(word, vint_flags(extra)))
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn vint_encode(v: i64, buf: &mut impl BufMut) {
    unsigned_vint_encode(zig_zag_encode(v), buf)
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn vint_decode(buf: &mut &[u8]) -> Result<i64, std::io::Error> {
    unsigned_vint_decode(buf).map(zig_zag_decode)
}

#[cfg(any(test, scylla_contract_mutations))]
#[cfg_attr(scylla_contract_mutations, allow(dead_code))]
#[cpp_contracts_macros::contract(ensures(result == v))]
fn zig_zag_round_trip(v: i64) -> i64 {
    zig_zag_decode(zig_zag_encode(v))
}

#[cfg(any(test, scylla_contract_mutations))]
#[cfg_attr(scylla_contract_mutations, allow(dead_code))]
#[cpp_contracts_macros::contract(ensures(result == v))]
fn zig_zag_reverse(v: u64) -> u64 {
    zig_zag_encode(zig_zag_decode(v))
}

// Corrupt the sign bit between the two production calls.
#[cfg(scylla_contract_mutations)]
#[allow(dead_code)]
#[cpp_contracts_macros::contract(ensures(result == v))]
fn wrong_round_trip(v: i64) -> i64 {
    zig_zag_decode(zig_zag_encode(v) ^ 1)
}

#[cfg(scylla_contract_mutations)]
#[allow(dead_code)]
#[cpp_contracts_macros::contract(ensures(result == v))]
fn wrong_reverse(v: u64) -> u64 {
    zig_zag_encode(zig_zag_decode(v) ^ i64::MIN)
}

#[test]
fn vint_header_lengths_and_truncated_suffixes() {
    for zeros in 0..=64 {
        let previous = (639 - 9 * zeros) >> 6;
        assert_eq!(vint_width(zeros), previous.max(1));
    }
    for first in 0u8..=255 {
        let extra = first.leading_ones() as usize;
        let expected_mask: u8 = if extra == 8 { 0 } else { 0xff >> extra };
        let flags = vint_flags(extra as u32);
        if extra == 8 {
            assert_eq!(flags, 0);
        } else {
            assert_eq!(flags, u64::from(!expected_mask) << (8 * extra));
        }
        let data = [first, 1, 2, 3, 4, 5, 6, 7, 8, 9];
        for available in 0..=extra {
            let mut cursor = &data[..1 + available];
            let result = unsigned_vint_decode(&mut cursor);
            if available < extra {
                assert_eq!(
                    result.unwrap_err().kind(),
                    std::io::ErrorKind::UnexpectedEof
                );
                assert!(std::ptr::eq(cursor, &data[1..1 + available]));
            } else {
                let expected = data[1..1 + extra]
                    .iter()
                    .fold(u64::from(first & expected_mask), |v, b| {
                        (v << 8) | u64::from(*b)
                    });
                assert_eq!(result.unwrap(), expected);
                assert_eq!(expected & flags, 0);
                assert_eq!(vint_word_round_trip(expected, flags), expected);
                assert!(cursor.is_empty());
            }
        }
    }
}

#[test]
fn zig_zag_and_vint_boundary_round_trips() {
    for value in [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX] {
        assert_eq!(zig_zag_round_trip(value), value);
    }
    for width in 0..=64 {
        let boundary = 1u128 << width;
        for n in [boundary - 1, boundary, boundary + 1] {
            let Ok(encoded) = u64::try_from(n) else {
                continue;
            };
            let value = zig_zag_decode(encoded);
            assert_eq!(zig_zag_reverse(encoded), encoded);
            let mut bytes = Vec::new();
            vint_encode(value, &mut bytes);
            let size = bytes.len();
            assert_eq!(
                size,
                ((64 - encoded.leading_zeros()) as usize)
                    .div_ceil(7)
                    .clamp(1, 9)
            );
            let flags = vint_flags((size - 1) as u32);
            assert_eq!(encoded & flags, 0);
            assert_eq!(vint_word_round_trip(encoded, flags), encoded);
            for end in 0..size {
                let mut truncated = &bytes[..end];
                assert_eq!(
                    vint_decode(&mut truncated).unwrap_err().kind(),
                    std::io::ErrorKind::UnexpectedEof
                );
            }
            bytes.extend_from_slice(&[0xaa, 0x55]);
            let mut input = bytes.as_slice();
            assert_eq!(vint_decode(&mut input).unwrap(), value);
            assert_eq!(input, &[0xaa, 0x55]);
        }
    }
}

#[test]
fn zig_zag_encode_test() {
    assert_eq!(zig_zag_encode(0), 0);
    assert_eq!(zig_zag_encode(-1), 1);
    assert_eq!(zig_zag_encode(1), 2);
    assert_eq!(zig_zag_encode(-2), 3);
    assert_eq!(zig_zag_encode(2), 4);
    assert_eq!(zig_zag_encode(-3), 5);
    assert_eq!(zig_zag_encode(3), 6);
}

#[test]
fn zig_zag_decode_test() {
    assert_eq!(zig_zag_decode(0), 0);
    assert_eq!(zig_zag_decode(1), -1);
    assert_eq!(zig_zag_decode(2), 1);
    assert_eq!(zig_zag_decode(3), -2);
    assert_eq!(zig_zag_decode(4), 2);
    assert_eq!(zig_zag_decode(5), -3);
    assert_eq!(zig_zag_decode(6), 3);
}

#[test]
fn unsigned_vint_encode_and_decode_test() {
    let unsigned_vint_encoding = vec![
        (0, vec![0]),
        (1, vec![1]),
        (2, vec![2]),
        ((1 << 2) - 1, vec![3]),
        (1 << 2, vec![4]),
        ((1 << 2) + 1, vec![5]),
        ((1 << 3) - 1, vec![7]),
        (1 << 3, vec![8]),
        ((1 << 3) + 1, vec![9]),
        ((1 << 4) - 1, vec![15]),
        (1 << 4, vec![16]),
        ((1 << 4) + 1, vec![17]),
        ((1 << 5) - 1, vec![31]),
        (1 << 5, vec![32]),
        ((1 << 5) + 1, vec![33]),
        ((1 << 6) - 1, vec![63]),
        (1 << 6, vec![64]),
        ((1 << 6) + 1, vec![65]),
        ((1 << 7) - 1, vec![127]),
        (1 << 7, vec![128, 128]),
        ((1 << 7) + 1, vec![128, 129]),
        ((1 << 8) - 1, vec![128, 255]),
        (1 << 8, vec![129, 0]),
        ((1 << 8) + 1, vec![129, 1]),
        ((1 << 9) - 1, vec![129, 255]),
        (1 << 9, vec![130, 0]),
        ((1 << 9) + 1, vec![130, 1]),
        ((1 << 10) - 1, vec![131, 255]),
        (1 << 10, vec![132, 0]),
        ((1 << 10) + 1, vec![132, 1]),
        ((1 << 11) - 1, vec![135, 255]),
        (1 << 11, vec![136, 0]),
        ((1 << 11) + 1, vec![136, 1]),
        ((1 << 12) - 1, vec![143, 255]),
        (1 << 12, vec![144, 0]),
        ((1 << 12) + 1, vec![144, 1]),
        ((1 << 13) - 1, vec![159, 255]),
        (1 << 13, vec![160, 0]),
        ((1 << 13) + 1, vec![160, 1]),
        ((1 << 14) - 1, vec![191, 255]),
        (1 << 14, vec![192, 64, 0]),
        ((1 << 14) + 1, vec![192, 64, 1]),
        ((1 << 15) - 1, vec![192, 127, 255]),
        (1 << 15, vec![192, 128, 0]),
        ((1 << 15) + 1, vec![192, 128, 1]),
        ((1 << 16) - 1, vec![192, 255, 255]),
        (1 << 16, vec![193, 0, 0]),
        ((1 << 16) + 1, vec![193, 0, 1]),
        ((1 << 17) - 1, vec![193, 255, 255]),
        (1 << 17, vec![194, 0, 0]),
        ((1 << 17) + 1, vec![194, 0, 1]),
        ((1 << 18) - 1, vec![195, 255, 255]),
        (1 << 18, vec![196, 0, 0]),
        ((1 << 18) + 1, vec![196, 0, 1]),
        ((1 << 19) - 1, vec![199, 255, 255]),
        (1 << 19, vec![200, 0, 0]),
        ((1 << 19) + 1, vec![200, 0, 1]),
        ((1 << 20) - 1, vec![207, 255, 255]),
        (1 << 20, vec![208, 0, 0]),
        ((1 << 20) + 1, vec![208, 0, 1]),
        ((1 << 21) - 1, vec![223, 255, 255]),
        (1 << 21, vec![224, 32, 0, 0]),
        ((1 << 21) + 1, vec![224, 32, 0, 1]),
        ((1 << 22) - 1, vec![224, 63, 255, 255]),
        (1 << 22, vec![224, 64, 0, 0]),
        ((1 << 22) + 1, vec![224, 64, 0, 1]),
        ((1 << 23) - 1, vec![224, 127, 255, 255]),
        (1 << 23, vec![224, 128, 0, 0]),
        ((1 << 23) + 1, vec![224, 128, 0, 1]),
        ((1 << 24) - 1, vec![224, 255, 255, 255]),
        (1 << 24, vec![225, 0, 0, 0]),
        ((1 << 24) + 1, vec![225, 0, 0, 1]),
        ((1 << 25) - 1, vec![225, 255, 255, 255]),
        (1 << 25, vec![226, 0, 0, 0]),
        ((1 << 25) + 1, vec![226, 0, 0, 1]),
        ((1 << 26) - 1, vec![227, 255, 255, 255]),
        (1 << 26, vec![228, 0, 0, 0]),
        ((1 << 26) + 1, vec![228, 0, 0, 1]),
        ((1 << 27) - 1, vec![231, 255, 255, 255]),
        (1 << 27, vec![232, 0, 0, 0]),
        ((1 << 27) + 1, vec![232, 0, 0, 1]),
        ((1 << 28) - 1, vec![239, 255, 255, 255]),
        (1 << 28, vec![240, 16, 0, 0, 0]),
        ((1 << 28) + 1, vec![240, 16, 0, 0, 1]),
        ((1 << 29) - 1, vec![240, 31, 255, 255, 255]),
        (1 << 29, vec![240, 32, 0, 0, 0]),
        ((1 << 29) + 1, vec![240, 32, 0, 0, 1]),
        ((1 << 30) - 1, vec![240, 63, 255, 255, 255]),
        (1 << 30, vec![240, 64, 0, 0, 0]),
        ((1 << 30) + 1, vec![240, 64, 0, 0, 1]),
        ((1 << 31) - 1, vec![240, 127, 255, 255, 255]),
        (1 << 31, vec![240, 128, 0, 0, 0]),
        ((1 << 31) + 1, vec![240, 128, 0, 0, 1]),
        ((1 << 32) - 1, vec![240, 255, 255, 255, 255]),
        (1 << 32, vec![241, 0, 0, 0, 0]),
        ((1 << 32) + 1, vec![241, 0, 0, 0, 1]),
        ((1 << 33) - 1, vec![241, 255, 255, 255, 255]),
        (1 << 33, vec![242, 0, 0, 0, 0]),
        ((1 << 33) + 1, vec![242, 0, 0, 0, 1]),
        ((1 << 34) - 1, vec![243, 255, 255, 255, 255]),
        (1 << 34, vec![244, 0, 0, 0, 0]),
        ((1 << 34) + 1, vec![244, 0, 0, 0, 1]),
        ((1 << 35) - 1, vec![247, 255, 255, 255, 255]),
        (1 << 35, vec![248, 8, 0, 0, 0, 0]),
        ((1 << 35) + 1, vec![248, 8, 0, 0, 0, 1]),
        ((1 << 36) - 1, vec![248, 15, 255, 255, 255, 255]),
        (1 << 36, vec![248, 16, 0, 0, 0, 0]),
        ((1 << 36) + 1, vec![248, 16, 0, 0, 0, 1]),
        ((1 << 37) - 1, vec![248, 31, 255, 255, 255, 255]),
        (1 << 37, vec![248, 32, 0, 0, 0, 0]),
        ((1 << 37) + 1, vec![248, 32, 0, 0, 0, 1]),
        ((1 << 38) - 1, vec![248, 63, 255, 255, 255, 255]),
        (1 << 38, vec![248, 64, 0, 0, 0, 0]),
        ((1 << 38) + 1, vec![248, 64, 0, 0, 0, 1]),
        ((1 << 39) - 1, vec![248, 127, 255, 255, 255, 255]),
        (1 << 39, vec![248, 128, 0, 0, 0, 0]),
        ((1 << 39) + 1, vec![248, 128, 0, 0, 0, 1]),
        ((1 << 40) - 1, vec![248, 255, 255, 255, 255, 255]),
        (1 << 40, vec![249, 0, 0, 0, 0, 0]),
        ((1 << 40) + 1, vec![249, 0, 0, 0, 0, 1]),
        ((1 << 41) - 1, vec![249, 255, 255, 255, 255, 255]),
        (1 << 41, vec![250, 0, 0, 0, 0, 0]),
        ((1 << 41) + 1, vec![250, 0, 0, 0, 0, 1]),
        ((1 << 42) - 1, vec![251, 255, 255, 255, 255, 255]),
        (1 << 42, vec![252, 4, 0, 0, 0, 0, 0]),
        ((1 << 42) + 1, vec![252, 4, 0, 0, 0, 0, 1]),
        ((1 << 43) - 1, vec![252, 7, 255, 255, 255, 255, 255]),
        (1 << 43, vec![252, 8, 0, 0, 0, 0, 0]),
        ((1 << 43) + 1, vec![252, 8, 0, 0, 0, 0, 1]),
        ((1 << 44) - 1, vec![252, 15, 255, 255, 255, 255, 255]),
        (1 << 44, vec![252, 16, 0, 0, 0, 0, 0]),
        ((1 << 44) + 1, vec![252, 16, 0, 0, 0, 0, 1]),
        ((1 << 45) - 1, vec![252, 31, 255, 255, 255, 255, 255]),
        (1 << 45, vec![252, 32, 0, 0, 0, 0, 0]),
        ((1 << 45) + 1, vec![252, 32, 0, 0, 0, 0, 1]),
        ((1 << 46) - 1, vec![252, 63, 255, 255, 255, 255, 255]),
        (1 << 46, vec![252, 64, 0, 0, 0, 0, 0]),
        ((1 << 46) + 1, vec![252, 64, 0, 0, 0, 0, 1]),
        ((1 << 47) - 1, vec![252, 127, 255, 255, 255, 255, 255]),
        (1 << 47, vec![252, 128, 0, 0, 0, 0, 0]),
        ((1 << 47) + 1, vec![252, 128, 0, 0, 0, 0, 1]),
        ((1 << 48) - 1, vec![252, 255, 255, 255, 255, 255, 255]),
        (1 << 48, vec![253, 0, 0, 0, 0, 0, 0]),
        ((1 << 48) + 1, vec![253, 0, 0, 0, 0, 0, 1]),
        ((1 << 49) - 1, vec![253, 255, 255, 255, 255, 255, 255]),
        (1 << 49, vec![254, 2, 0, 0, 0, 0, 0, 0]),
        ((1 << 49) + 1, vec![254, 2, 0, 0, 0, 0, 0, 1]),
        ((1 << 50) - 1, vec![254, 3, 255, 255, 255, 255, 255, 255]),
        (1 << 50, vec![254, 4, 0, 0, 0, 0, 0, 0]),
        ((1 << 50) + 1, vec![254, 4, 0, 0, 0, 0, 0, 1]),
        ((1 << 51) - 1, vec![254, 7, 255, 255, 255, 255, 255, 255]),
        (1 << 51, vec![254, 8, 0, 0, 0, 0, 0, 0]),
        ((1 << 51) + 1, vec![254, 8, 0, 0, 0, 0, 0, 1]),
        ((1 << 52) - 1, vec![254, 15, 255, 255, 255, 255, 255, 255]),
        (1 << 52, vec![254, 16, 0, 0, 0, 0, 0, 0]),
        ((1 << 52) + 1, vec![254, 16, 0, 0, 0, 0, 0, 1]),
        ((1 << 53) - 1, vec![254, 31, 255, 255, 255, 255, 255, 255]),
        (1 << 53, vec![254, 32, 0, 0, 0, 0, 0, 0]),
        ((1 << 53) + 1, vec![254, 32, 0, 0, 0, 0, 0, 1]),
        ((1 << 54) - 1, vec![254, 63, 255, 255, 255, 255, 255, 255]),
        (1 << 54, vec![254, 64, 0, 0, 0, 0, 0, 0]),
        ((1 << 54) + 1, vec![254, 64, 0, 0, 0, 0, 0, 1]),
        ((1 << 55) - 1, vec![254, 127, 255, 255, 255, 255, 255, 255]),
        (1 << 55, vec![254, 128, 0, 0, 0, 0, 0, 0]),
        ((1 << 55) + 1, vec![254, 128, 0, 0, 0, 0, 0, 1]),
        ((1 << 56) - 1, vec![254, 255, 255, 255, 255, 255, 255, 255]),
        (1 << 56, vec![255, 1, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 56) + 1, vec![255, 1, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 57) - 1,
            vec![255, 1, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 57, vec![255, 2, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 57) + 1, vec![255, 2, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 58) - 1,
            vec![255, 3, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 58, vec![255, 4, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 58) + 1, vec![255, 4, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 59) - 1,
            vec![255, 7, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 59, vec![255, 8, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 59) + 1, vec![255, 8, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 60) - 1,
            vec![255, 15, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 60, vec![255, 16, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 60) + 1, vec![255, 16, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 61) - 1,
            vec![255, 31, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 61, vec![255, 32, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 61) + 1, vec![255, 32, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 62) - 1,
            vec![255, 63, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 62, vec![255, 64, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 62) + 1, vec![255, 64, 0, 0, 0, 0, 0, 0, 1]),
        (
            (1 << 63) - 1,
            vec![255, 127, 255, 255, 255, 255, 255, 255, 255],
        ),
        (1 << 63, vec![255, 128, 0, 0, 0, 0, 0, 0, 0]),
        ((1 << 63) + 1, vec![255, 128, 0, 0, 0, 0, 0, 0, 1]),
        (u64::MAX, vec![255, 255, 255, 255, 255, 255, 255, 255, 255]),
    ];

    let mut buf = Vec::new();

    for (v, result) in unsigned_vint_encoding.into_iter() {
        unsigned_vint_encode(v, &mut buf);
        assert_eq!(buf, result);
        let decoded_v = unsigned_vint_decode(&mut buf.as_slice()).unwrap();
        assert_eq!(v, decoded_v);
        buf.clear();
    }
}

#[test]
fn vint_encode_and_decode_test() {
    let mut buf: Vec<u8> = Vec::with_capacity(128);

    let mut check = |n: i64| {
        vint_encode(n, &mut buf);
        assert_eq!(vint_decode(&mut buf.as_slice()).unwrap(), n);
        buf.clear();
    };

    for i in 0..63 {
        check((1 << i) - 1);
        check(1 - (1 << i));
        check(1 << i);
        check(-(1 << i));
        check((1 << i) + 1);
        check(-1 - (1 << i));
    }
    check(i64::MAX);
    check(-i64::MAX);
    check(i64::MIN)
}

#[test]
fn raw_bytes_preserve_the_unconsumed_suffix() {
    let data = [1, 2, 3, 4];
    for count in [0, 1, 2, 3, 4, 5, usize::MAX] {
        let mut input = data.as_slice();
        match read_raw_bytes(count, &mut input) {
            Ok(bytes) => {
                assert!(std::ptr::eq(bytes, &data[..count]));
                assert!(std::ptr::eq(input, &data[count..]));
            }
            Err(LowLevelDeserializationError::TooFewBytesReceived { expected, received }) => {
                assert!(count > data.len());
                assert_eq!((expected, received), (count, data.len()));
                assert!(std::ptr::eq(input, data.as_slice()));
            }
            other => panic!("unexpected read result {other:?}"),
        }
    }
}

#[test]
fn value_length_errors_and_sentinels_consume_only_the_header() {
    for size in 0..4 {
        let data = [0; 4];
        let mut input = &data[..size];
        assert!(read_value(&mut input).is_err());
        assert!(std::ptr::eq(input, &data[..size]));
    }
    for length in [i32::MIN, -3, -2, -1, 0, 1, 2, 3, i32::MAX] {
        let mut bytes = length.to_be_bytes().to_vec();
        bytes.extend_from_slice(&[0x12, 0x34]);
        let mut input = bytes.as_slice();
        let result = read_value(&mut input);
        let mut consumed = 4;
        match length {
            -2 => assert_eq!(result.unwrap(), RawValue::Unset),
            -1 => assert_eq!(result.unwrap(), RawValue::Null),
            0..=2 => {
                consumed += length as usize;
                assert_eq!(result.unwrap(), RawValue::Value(&bytes[4..consumed]));
            }
            3.. => assert!(matches!(result,
                Err(LowLevelDeserializationError::TooFewBytesReceived { expected, received: 2 })
                    if expected == length as usize)),
            _ => assert!(matches!(result,
                Err(LowLevelDeserializationError::InvalidValueLength(v)) if v == length)),
        }
        assert!(std::ptr::eq(input, &bytes[consumed..]));
    }
}

#[cfg(test)]
#[path = "vint_tests.rs"]
mod vint_tests;
