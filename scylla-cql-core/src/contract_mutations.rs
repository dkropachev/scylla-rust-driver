//! Negative controls for the production CQL codec contracts.

#![allow(dead_code)]

#[cpp_contracts_macros::contract(ensures(result == if v >= 0 { v * 2 } else { 0 - v * 2 - 1 }))]
fn wrong_encode(v: i64) -> u64 {
    ((v >> 62) ^ (v << 1)) as u64
}

#[cpp_contracts_macros::contract(ensures(result == if v % 2 == 0 { v / 2 } else { 0 - v / 2 - 1 }))]
fn wrong_decode(v: u64) -> i64 {
    ((v >> 1) as i64) ^ ((v & 1) as i64)
}

use crate::frame::frame_errors::LowLevelDeserializationError;

#[cpp_contracts_macros::contract(
    modifies(buf),
    ensures(result == (count <= old(buf.len)) && buf.len == if result { old(buf.len) - count } else { old(buf.len) })
)]
fn missing_consume<'a>(
    count: usize,
    buf: &mut &'a [u8],
) -> Result<&'a [u8], LowLevelDeserializationError> {
    if buf.len() < count {
        return Err(LowLevelDeserializationError::TooFewBytesReceived {
            expected: count,
            received: buf.len(),
        });
    }
    let (ret, _rest) = buf.split_at(count);
    Ok(ret)
}

#[cpp_contracts_macros::contract(
    modifies(buf),
    ensures(result == (count <= old(buf.len)) && buf.len == if result { old(buf.len) - count } else { old(buf.len) })
)]
fn reject_exact_length<'a>(
    count: usize,
    buf: &mut &'a [u8],
) -> Result<&'a [u8], LowLevelDeserializationError> {
    if buf.len() <= count {
        return Err(LowLevelDeserializationError::TooFewBytesReceived {
            expected: count,
            received: buf.len(),
        });
    }
    let (ret, rest) = buf.split_at(count);
    *buf = rest;
    Ok(ret)
}

#[cpp_contracts_macros::contract(
    requires(zeros <= 64),
    ensures(result >= 1 && result <= 9 &&
        if zeros == 64 { result == 1 } else {
            if zeros < 8 { result == 9 } else {
                (result - 1) * 7 < 64 - zeros && 64 - zeros <= result * 7
            }
        })
)]
fn wrong_width(zeros: u32) -> u32 {
    let width = (640 - 9 * zeros) >> 6;
    if width == 0 { 1 } else { width }
}

#[cpp_contracts_macros::contract(
    requires(extra <= 8),
    ensures(result == if extra == 8 { 0 } else {
        (255u64 ^ (255u64 >> extra)) << 8u32.wrapping_mul(extra)
    })
)]
fn wrong_mask(extra: u32) -> u64 {
    if extra == 8 {
        0
    } else {
        (0xfeu64 ^ (0xffu64 >> extra)) << (8 * extra)
    }
}

#[cpp_contracts_macros::contract(ensures(result == (value | flags)))]
fn lost_flags(value: u64, flags: u64) -> u64 {
    value & flags
}

#[cpp_contracts_macros::contract(
    ensures(result == (word & (flags ^ 18446744073709551615u64)))
)]
fn kept_flags(word: u64, flags: u64) -> u64 {
    word & flags
}

#[cpp_contracts_macros::contract(
    ensures(result == (mask.tag == 1 && (flags & mask.Some) == mask.Some))
)]
fn wrong_lwt_mark(mask: Option<u32>, flags: u32) -> bool {
    match mask {
        Some(m) => (flags & m) != 0,
        None => false,
    }
}

#[cpp_contracts_macros::contract(
    ensures(if n > 268435456usize { result.tag == 0 } else { result.tag == 1 && result.Some == n })
)]
fn wrong_request_size_limit(n: usize) -> Option<u32> {
    if n >= 268435456 { None } else { Some(n as u32) }
}
