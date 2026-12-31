//! Mutations of the production scalar helpers with the original contracts.
//! These functions have no production callers.

#![allow(dead_code)]

#[cpp_contracts_macros::contract(ensures(result == bits.wrapping_add(9223372036854775808u64)))]
fn wrong_bias(bits: u64) -> u64 {
    bits.wrapping_add(0x4000_0000_0000_0000)
}

#[cpp_contracts_macros::contract(ensures(result == if millis == 0 { 1 } else { millis }))]
fn missing_floor(millis: u64) -> u64 {
    millis
}

#[cpp_contracts_macros::contract(requires(count > 0), ensures(result == port % count && result < count))]
fn wrong_port(port: u16, count: u16) -> u16 {
    port / count
}

#[cpp_contracts_macros::contract(
    requires(count > 0),
    ensures(result == token * count / 18446744073709551616 && result < count)
)]
fn wrong_scale(token: u64, count: u16) -> u32 {
    (((token as u128) * (count as u128)) >> 63) as u32
}

#[cpp_contracts_macros::contract(
    requires(count > 0),
    ensures(result == token * count / 18446744073709551616 && result < count)
)]
fn narrow_product(token: u64, count: u16) -> u32 {
    ((token.wrapping_mul(count as u64) as u128) >> 64) as u32
}

#[cpp_contracts_macros::contract(ensures(result == (received >= required && !data_present)))]
fn missing_reply(received: i32, required: i32, data_present: bool) -> bool {
    received > required && !data_present
}

#[cpp_contracts_macros::contract(ensures(result == (idempotent && batch_log)))]
fn missing_idempotency(idempotent: bool, batch_log: bool) -> bool {
    let _ = idempotent;
    batch_log
}

#[cpp_contracts_macros::contract(
    requires(count > 0 && shard < count),
    ensures(result >= start && result < start + count && result % count == shard)
)]
fn wrong_candidate(start: u16, shard: u16, count: u16) -> u32 {
    let current = start % count;
    let offset = if current < shard {
        shard as u32 - current as u32
    } else {
        count as u32 - current as u32 + shard as u32
    };
    start as u32 + offset
}

#[cpp_contracts_macros::contract(ensures(result == (candidate <= end)))]
fn wrong_range(candidate: u32, end: u16) -> bool {
    (candidate as u16) <= end
}

use std::sync::atomic::{AtomicU64, Ordering};

#[cpp_contracts_macros::contract(
    ordering(Acquire),
    modifies(word),
    ensures(result == old(word) && word == (old(word) | bit) && (word & bit) == bit)
)]
fn relaxed_claim(word: &AtomicU64, bit: u64) -> u64 {
    word.fetch_or(bit, Ordering::Relaxed)
}

#[cpp_contracts_macros::contract(ensures(result == ((previous & bit) == 0)))]
fn duplicate_claim(previous: u64, bit: u64) -> bool {
    previous & bit == bit
}

#[cpp_contracts_macros::contract(
    ordering(Release),
    modifies(word),
    ensures(result == old(word) && word == (old(word) & keep))
)]
fn wrong_clear(word: &AtomicU64, keep: u64) -> u64 {
    word.fetch_or(keep, Ordering::Release)
}

#[cpp_contracts_macros::contract(
    modifies(remaining),
    ensures(result == (old(remaining) > 0) &&
        remaining == if result { old(remaining) - 1 } else { 0 })
)]
fn free_retry(remaining: &mut usize) -> bool {
    *remaining > 0
}

#[cpp_contracts_macros::contract(
    requires(block < 512 && offset < 64),
    ensures(result >= 0 && result == block * 64 + offset &&
        result.cast_unsigned() / 64 == block && result.cast_unsigned() % 64 == offset)
)]
fn overlapping_blocks(block: usize, offset: u32) -> i16 {
    (block * 63 + offset as usize) as i16
}

#[cpp_contracts_macros::contract(
    requires(offset < 64),
    ensures(result == (1u64 << offset))
)]
fn wrong_stream_mask(offset: u32) -> u64 {
    2u64 << offset
}

#[cpp_contracts_macros::contract(
    requires(index < 16),
    ensures(
        (if index % 2 == 0 {
            result == ((index << 4u8) | (byte & 15u8))
        } else {
            result == ((index << 4u8) | (byte >> 4u8))
        }) && (result >> 4u8) == index
    )
)]
fn wrong_tablet_version_block(index: u8, byte: u8) -> u8 {
    let nibble = if index % 2 == 0 {
        byte >> 4
    } else {
        byte & 0xF
    };
    (index << 4) | nibble
}

#[cpp_contracts_macros::contract(
    requires(segment < 10),
    ensures(
        result >= 64
            && result == if segment == 0 { 64usize } else { 64usize << segment.wrapping_sub(1usize) }
    )
)]
fn wrong_segment_size(segment: usize) -> usize {
    if segment == 0 { 64 } else { 64 << segment }
}

#[cpp_contracts_macros::contract(ensures(result.is_some()))]
fn wrong_policy_as_any_none() -> Option<&'static dyn std::any::Any> {
    None
}

#[cpp_contracts_macros::contract(ensures(result.is_none()))]
fn wrong_policy_as_any_some(v: &'static u8) -> Option<&'static dyn std::any::Any> {
    Some(v)
}

#[cpp_contracts_macros::contract(ensures(result == (shard < nr_shards)))]
fn wrong_valid_shard_id(shard: u16, nr_shards: u16) -> bool {
    shard <= nr_shards
}

/// Negative control for Tier-0 `decreases(rank)` (#73 / G-3):
/// claims `decreases(remaining)` on a loop that increments `remaining` instead of decreasing it.
#[cpp_contracts_macros::contract(ensures(true), decreases(remaining))]
fn non_decreasing_loop(mut remaining: u64) -> u64 {
    while remaining < 10 {
        remaining = remaining.saturating_add(1);
    }
    remaining
}

/// Negative control for `TabletReplicas::mask_words` (#91 / D-11):
/// returns 0 for `len == 0`, violating `result >= 1`.
#[cpp_contracts_macros::contract(
    ensures(result >= 1 && if len == 0 { result == 1 } else { result == (len - 1) / 64 + 1 })
)]
fn wrong_mask_words(len: usize) -> usize {
    if len == 0 { 0 } else { (len - 1) / 64 + 1 }
}

/// Negative control for `ensures(result.is_ok())` (#91 / D-11):
/// claims `result.is_ok()` while returning `Err(())`.
#[cpp_contracts_macros::contract(ensures(result.is_ok()))]
fn wrong_tagged_ok_returns_err() -> Result<(), ()> {
    Err(())
}

/// Negative control for `ensures(result.is_err())` (#91 / D-11):
/// claims `result.is_err()` while returning `Ok(())`.
#[cpp_contracts_macros::contract(ensures(result.is_err()))]
fn wrong_tagged_err_returns_ok() -> Result<(), ()> {
    Ok(())
}

struct MutationPair {
    first: u64,
    second: u64,
}

/// Negative control for multi-field constructor `ensures(result.first == a && result.second == b)`:
/// swaps `a` and `b` in the returned struct.
#[cpp_contracts_macros::contract(ensures(result.first == a && result.second == b))]
fn wrong_constructor_field_binding(a: u64, b: u64) -> MutationPair {
    MutationPair {
        first: b,
        second: a,
    }
}

/// Negative control for struct getter `ensures(result == self.first)`:
/// returns `self.second` instead of `self.first`.
impl MutationPair {
    #[cpp_contracts_macros::contract(ensures(result == self.first))]
    fn wrong_getter_field(&self) -> u64 {
        self.second
    }
}
