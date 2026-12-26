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
