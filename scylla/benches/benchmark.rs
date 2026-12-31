#![allow(missing_docs)]

cpp_contracts_macros::contract_macros!(ensures(true));

// Criterion discards measured return values. Abort a failed run before
// recording a partial result as a successful measurement.
#[cpp_contracts_macros::contract(ensures(true))]
fn benchmark_error<T>(error: impl std::fmt::Debug) -> T {
    use std::io::Write;
    let _ = writeln!(std::io::stderr(), "Benchmark failed: {error:?}");
    std::process::exit(1)
}

use criterion::{Criterion, criterion_group, criterion_main};

use bytes::BytesMut;
use scylla::internal_testing::calculate_token_for_partition_key;
use scylla::routing::partitioner::PartitionerName;
use scylla_cql::frame::response::result::{ColumnType, NativeType};
use scylla_cql::frame::types;
use scylla_cql::serialize::row::SerializedValues;

#[cpp_contracts_macros::contract(ensures(true))]
fn types_benchmark(c: &mut Criterion) {
    let mut buf = BytesMut::with_capacity(64);
    c.bench_function("short", |b| {
        b.iter(|| {
            buf.clear();
            types::write_short(u16::MAX, &mut buf);
            types::read_short(&mut buf.as_ref()).unwrap_or_else(benchmark_error);
        })
    });
    c.bench_function("int", |b| {
        b.iter(|| {
            buf.clear();
            types::write_int(-1, &mut buf);
            types::read_int(&mut buf.as_ref()).unwrap_or_else(benchmark_error);
        })
    });
    c.bench_function("long", |b| {
        b.iter(|| {
            buf.clear();
            types::write_long(-1, &mut buf);
            types::read_long(&mut buf.as_ref()).unwrap_or_else(benchmark_error);
        })
    });
    c.bench_function("string", |b| {
        b.iter(|| {
            buf.clear();
            types::write_string("hello, world", &mut buf).unwrap_or_else(benchmark_error);
            types::read_string(&mut buf.as_ref()).unwrap_or_else(benchmark_error);
        })
    });
}

#[cpp_contracts_macros::contract(ensures(true))]
fn calculate_token_bench(c: &mut Criterion) {
    let mut serialized_simple_pk = SerializedValues::new();
    serialized_simple_pk
        .add_value(&"I'm prepared!!!", &ColumnType::Native(NativeType::Text))
        .unwrap_or_else(benchmark_error);

    let mut serialized_simple_pk_long_column = SerializedValues::new();
    serialized_simple_pk_long_column
        .add_value(&17_i32, &ColumnType::Native(NativeType::Int))
        .unwrap_or_else(benchmark_error);
    serialized_simple_pk_long_column
        .add_value(&16_i32, &ColumnType::Native(NativeType::Int))
        .unwrap_or_else(benchmark_error);
    serialized_simple_pk_long_column
        .add_value(
            &String::from_iter(std::iter::repeat_n('.', 2000)),
            &ColumnType::Native(NativeType::Text),
        )
        .unwrap_or_else(benchmark_error);

    let mut serialized_complex_pk = SerializedValues::new();
    serialized_complex_pk
        .add_value(&17_i32, &ColumnType::Native(NativeType::Int))
        .unwrap_or_else(benchmark_error);
    serialized_complex_pk
        .add_value(&16_i32, &ColumnType::Native(NativeType::Int))
        .unwrap_or_else(benchmark_error);
    serialized_complex_pk
        .add_value(&"I'm prepared!!!", &ColumnType::Native(NativeType::Text))
        .unwrap_or_else(benchmark_error);

    let mut serialized_values_long_column = SerializedValues::new();
    serialized_values_long_column
        .add_value(&17_i32, &ColumnType::Native(NativeType::Int))
        .unwrap_or_else(benchmark_error);
    serialized_values_long_column
        .add_value(&16_i32, &ColumnType::Native(NativeType::Int))
        .unwrap_or_else(benchmark_error);
    serialized_values_long_column
        .add_value(
            &String::from_iter(std::iter::repeat_n('.', 2000)),
            &ColumnType::Native(NativeType::Text),
        )
        .unwrap_or_else(benchmark_error);

    c.bench_function("calculate_token_from_partition_key simple pk", |b| {
        b.iter(|| {
            calculate_token_for_partition_key(&serialized_simple_pk, &PartitionerName::Murmur3)
                .unwrap_or_else(benchmark_error)
        })
    });

    c.bench_function(
        "calculate_token_from_partition_key simple pk long column",
        |b| {
            b.iter(|| {
                calculate_token_for_partition_key(
                    &serialized_simple_pk_long_column,
                    &PartitionerName::Murmur3,
                )
                .unwrap_or_else(benchmark_error)
            })
        },
    );

    c.bench_function("calculate_token_from_partition_key complex pk", |b| {
        b.iter(|| {
            calculate_token_for_partition_key(&serialized_complex_pk, &PartitionerName::Murmur3)
                .unwrap_or_else(benchmark_error)
        })
    });

    c.bench_function(
        "calculate_token_from_partition_key complex pk long column",
        |b| {
            b.iter(|| {
                calculate_token_for_partition_key(
                    &serialized_values_long_column,
                    &PartitionerName::Murmur3,
                )
                .unwrap_or_else(benchmark_error)
            })
        },
    );
}

criterion_group!(benches, types_benchmark, calculate_token_bench);
criterion_main!(benches);
