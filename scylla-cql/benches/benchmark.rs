#![allow(missing_docs)]

cpp_contracts_macros::contract_macros!(ensures(true));

use std::borrow::Cow;

// Criterion discards measured return values. Abort a failed run before
// recording a partial result as a successful measurement.
#[cpp_contracts_macros::contract(ensures(true))]
fn benchmark_error<T>(error: impl std::fmt::Debug) -> T {
    use std::io::Write;
    let _ = writeln!(std::io::stderr(), "Benchmark failed: {error:?}");
    std::process::exit(1)
}

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};

use scylla_cql::frame::request::SerializableRequest;
use scylla_cql::frame::request::query::PagingState;
use scylla_cql::frame::response::result::{ColumnType, NativeType};
use scylla_cql::frame::{Compression, SerializedRequest, request::query};
use scylla_cql::serialize::row::SerializedValues;

#[cpp_contracts_macros::contract(ensures(true))]
fn make_query(contents: &str, values: SerializedValues) -> query::Query<'_> {
    query::Query {
        contents: Cow::Borrowed(contents),
        parameters: query::QueryParameters {
            consistency: scylla_cql::frame::types::Consistency::LocalQuorum,
            serial_consistency: None,
            values: Cow::Owned(values),
            skip_metadata: false,
            page_size: None,
            paging_state: PagingState::start(),
            timestamp: None,
        },
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn serialized_request_make_bench(c: &mut Criterion) {
    let mut values = SerializedValues::new();
    let mut group = c.benchmark_group("LZ4Compression.SerializedRequest");
    let query_args = [
        ("INSERT foo INTO ks.table_name (?)", {
            values
                .add_value(&1234, &ColumnType::Native(NativeType::Int))
                .unwrap_or_else(benchmark_error);
            values.clone()
        }),
        ("INSERT foo, bar, baz INTO ks.table_name (?, ?, ?)", {
            values
                .add_value(&"a value", &ColumnType::Native(NativeType::Text))
                .unwrap_or_else(benchmark_error);
            values
                .add_value(
                    &"i am storing a string",
                    &ColumnType::Native(NativeType::Text),
                )
                .unwrap_or_else(benchmark_error);
            values.clone()
        }),
        (
            "INSERT foo, bar, baz, boop, blah INTO longer_keyspace.a_big_table_name (?, ?, ?, ?, 1000)",
            {
                values
                    .add_value(
                        &"dc0c8cd7-d954-47c1-8722-a857941c43fb",
                        &ColumnType::Native(NativeType::Text),
                    )
                    .unwrap_or_else(benchmark_error);
                values.clone()
            },
        ),
    ];
    let queries = query_args.map(|(q, v)| make_query(q, v));

    for query in queries {
        let query_size = query.to_bytes().unwrap_or_else(benchmark_error).len();
        group.bench_with_input(
            BenchmarkId::new("SerializedRequest::make", query_size),
            &query,
            |b, query| {
                b.iter(|| {
                    std::hint::black_box(SerializedRequest::make(
                        query,
                        Some(Compression::Lz4),
                        false,
                    ).unwrap_or_else(benchmark_error));
                })
            },
        );
    }
}

criterion_group!(benches, serialized_request_make_bench);
criterion_main!(benches);
