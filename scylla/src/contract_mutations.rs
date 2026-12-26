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
    modifies(used),
    ensures(result == (!old(used) && eligible) && used == (old(used) || eligible))
)]
fn second_retry(used: &mut bool, eligible: bool) -> bool {
    if eligible {
        *used = true;
        true
    } else {
        false
    }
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
