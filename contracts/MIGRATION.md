# Migrating to the verification branch

The verification branch makes invalid input and configuration errors explicit.
Validate untrusted values when you read them, then pass the validated values
through the driver. The examples below use a caller that can return an error.

## Session and statement configuration

```rust
use scylla::statement::PageSize;
use scylla::statement::unprepared::Statement;
use std::num::NonZeroUsize;
use std::time::Duration;

fn configure(
    size: i32,
    capacity: usize,
    refresh: Duration,
) -> anyhow::Result<(Statement, NonZeroUsize, scylla::client::session::SessionConfig)> {
    let mut statement = Statement::new("SELECT * FROM ks.items");
    statement.set_page_size(PageSize::new(size)?);
    let capacity = NonZeroUsize::new(capacity)
        .ok_or_else(|| anyhow::anyhow!("cache capacity must be positive"))?;
    let mut config = scylla::client::session::SessionConfig::new();
    config.set_cluster_metadata_refresh_interval(refresh)?;
    Ok((statement, capacity, config))
}
```

* Pass a `PageSize` to statement and prepared statement page-size setters and
  to `with_page_size`. Zero and negative page sizes return `InvalidPageSize`.
* Pass a `NonZeroUsize` to `CachingSession::from`, `with_hasher` and
  `CachingSessionBuilder::max_capacity`.
* Read the refresh interval with `cluster_metadata_refresh_interval()`.
  Both the configuration setter and the session builder method reject zero.
* Handle `None` from the latency awareness builder's `scale`, `update_rate`
  and `exclusion_threshold` methods. Use positive durations and a finite
  positive threshold. Reconnect policy setters return an error for invalid
  jitter ranges or backoff limits.
* `Sharder::new` returns `None` for shifts of 64 or more. Read the validated
  shift with `msb_ignore()`. Source-port selection can return `None` when the
  requested shard has no usable port.

## Time and results

* Implement `TimestampGenerator::next_timestamp` with a return type of
  `Result<i64, TimestampOutOfRange>`. Handle timestamp generation errors when
  sending requests. The monotonic generator reports exhaustion at the upper
  limit.
* Use `CqlTimestamp::try_from(system_time)?` or `CqlTimestamp::now()?`.
  Use `checked_add` and `checked_sub` and handle `None` for out-of-range
  timestamps.
* `QueryResult`, `QueryRowsResult` and `IntoRowsResultError` carry a coordinator
  type parameter. The default preserves access to the serving coordinator.
  Internal results with `()` have no coordinator accessor.
* Paging can report a missing runtime or a missing response page. Handle
  these failures in addition to request and decoding failures.

## Protocol and test utilities

* With `enforce_order` and name checks, an `allow_missing` UDT field can
  be absent. A field that appears later in the schema is out of order.
  Serialization reports `NoSuchFieldInUdt` for a missing database field
  and `ValueMissingForUdtField` for a missing Rust value.
* A derived row with only empty flattened fields now reports that it
  is empty. An empty field no longer hides missing columns in later
  flattened fields.

* Typed tuples and `CqlValue::Tuple` now reject extra bytes after the last
  declared field. Omitted trailing fields can still decode as null.
* On truncated input, `VectorIterator::nth` consumes the same complete
  elements as repeated calls to `next`. A truncated row reports the same
  failing column for every remaining item in `RawRowIterator`.

* Replace `FrameSlice::split_at` with `split_at_checked`. Advance the frame
  through checked reads or keep the returned suffix. The mutable slice
  accessor is removed because it could detach bytes from the owning frame.
* `DbError::code` returns `None` when the required protocol extension was
  not negotiated. `BatchRoutingHint::with_routing_statement` also returns
  an option because the largest 16-bit index is reserved.
* The raw batch iterator for a vector of serialized rows is the remaining
  slice. Prefer the associated iterator type over a concrete slice iterator.
* Propagate errors from proxy node and NLB builders, response-rule updates
  and exclusive address allocation. Simulated nodes cannot install response
  rules intended for a real server.
* Replace the CCM version constant with `cluster_version()?`. Check the
  results of the CCM runners, client-routes session builder, event body
  construction and event injection. Tests should fail explicitly on errors.
  Unsupported cluster versions can still skip the client-routes test.
