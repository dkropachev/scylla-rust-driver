//! Exercise the benchmark API from a consumer of the ordinary driver library.
#![cfg(all(scylla_unstable, feature = "unstable-testing"))]

use scylla::frame::response::result::{ColumnType, NativeType};
use scylla::internal_testing::calculate_token_for_partition_key;
use scylla::routing::partitioner::PartitionerName;
use scylla::statement::prepared::TokenCalculationError;
use scylla_cql::serialize::row::SerializedValues;

#[test]
fn benchmark_api_forwards_the_partitioner_and_key_errors() {
    let mut key = SerializedValues::new();
    key.add_value(&-17_i64, &ColumnType::Native(NativeType::BigInt))
        .unwrap();
    // CDC uses the first eight bytes of a single key as its token.
    let token = calculate_token_for_partition_key(&key, &PartitionerName::CDC).unwrap();
    assert_eq!(token.value(), -17);

    // A composite key encodes each component length in two bytes.
    let too_long = usize::from(u16::MAX) + 1;
    key.add_value(&vec![0_u8; too_long], &ColumnType::Native(NativeType::Blob))
        .unwrap();
    assert_eq!(
        calculate_token_for_partition_key(&key, &PartitionerName::Murmur3),
        Err(TokenCalculationError::ValueTooLong(too_long))
    );
}
