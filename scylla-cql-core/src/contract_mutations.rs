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
