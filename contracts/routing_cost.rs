//! Local example for the annotated and stripped copies in benchmark.py.

use scylla::routing::{ShardCount, Sharder, Token};
use std::hint::black_box;
use std::time::Instant;

fn main() {
    let sharder = Sharder::new(ShardCount::new(17).unwrap(), 12);
    let n = 20_000_000_i64;
    let start = Instant::now();
    let mut sum = 0_u64;
    for i in 0..n {
        let token = Token::new(black_box(i.wrapping_mul(0x1347_9ace_febe_f123)));
        sum += u64::from(black_box(sharder.shard_of(token)));
    }
    println!("{} {} {}", n, start.elapsed().as_nanos(), sum);
}
