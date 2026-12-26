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
