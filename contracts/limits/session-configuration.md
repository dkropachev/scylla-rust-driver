# Session configuration and public errors

These candidate requirements for [#114](https://github.com/dkropachev/scylla-rust-driver/issues/114)
cover [session construction](../../scylla/src/client/session_builder.rs),
[configuration](../../scylla/src/client/session.rs) and
[public errors](../../scylla/src/errors.rs). They still need independent review.

## Public surface

The counts below come from rustdoc JSON for `scylla` at `4f96aa0e`.
They count public inherent functions, including constructors. The field
row counts public fields. Trait methods and re-exports need separate tracking.

| Item | Default | All features | All features and `scylla_unstable` |
| --- | ---: | ---: | ---: |
| `GenericSessionBuilder` | 52 | 53 | 53 |
| `SessionConfig` | 7 | 7 | 7 |
| `SessionConfig` fields | 43 | 44 | 46 |
| `Session` | 26 | 27 | 30 |
| `ExecutionProfileBuilder` | 7 | 7 | 7 |
| `ExecutionProfile` | 10 | 10 | 10 |
| Types declared in `errors.rs` (27 enums, 5 structs) | 6 | 6 | 6 |

`unstable-client-routes` adds the client routes constructor and configuration
field. Metrics adds `get_metrics`. With the corresponding features and
`scylla_unstable`, the configuration also exposes the reconnect policy and
host listener. Session adds `execute_unstable`, `execute_iter_preserialized`
and `await_schema_agreement_with_required_node_external`.

## Defaults and precedence

Each direct setter must return the updated builder with the named field
equal to the supplied argument. The last call for that option wins.
The 21 setters with field postconditions cover the following options.

| Option | Initial value |
| --- | --- |
| Execution limits, compression | No limits, no compression |
| Shard-aware local ports, pool size, disallow shard-aware port | Ephemeral range, one per shard, false |
| TCP no-delay, connect timeout, hostname resolution timeout | True, 5 s, 5 s |
| Fetch schema, fetch full schema, periodic fetch mode | True, true, affected keyspaces |
| Schema agreement interval, timeout, automatic wait, refresh on agreement | 200 ms, 60 s, true, true |
| Tracing attempts, interval, consistency | 10, 3 ms, One |
| Write coalescing, delay, driver configuration reporting | True, small nondeterministic delay, true |

Known nodes accumulate in insertion order. The initial list is empty.
TCP keepalive starts disabled and is independent of protocol keepalive,
which starts with a 30 s interval and a 30 s timeout. Disabling schema
fetching overrides the full-schema flag without changing its stored value.

The server metadata timeout defaults to 30 s and applies only to ScyllaDB.
The effective client timeout is the explicit override, otherwise the configured
server timeout plus 1 s (saturating), otherwise 30 s. Reversing the order of
the client and server setters must leave this rule intact. A shorter client
timeout produces a warning. The [configuration report](../../scylla/src/client/driver_config.rs)
must use the same effective timeouts and socket options as the session.

## Failure behavior

`build` validates a clone of the configuration. Validation reports
`EmptyKnownNodesList` first, then `IllegalConfig` for a zero keepalive
interval. Client routes require a nonempty proxy list. A manually configured
translator or TLS context with client routes is an `IllegalConfig` error.
These failures precede network access.

The refresh interval starts at 60 s. Setting a positive interval replaces it.
The mutable setter rejects zero with `IllegalConfig` and preserves the
previous interval. The by-value builder also rejects zero and consumes the
builder. Writing zero before validation must fail the rollback check.

When a connection fails, callers must be able to follow
`std::error::Error::source` to the original cause after conversion or cloning.
Preserve the following paths, including the first failed attempt when
preparation fails on every connection.

| Entry point | Required causes in order |
| --- | --- |
| `RequestError::into_execution_error` for a broken pool | Pool, connection, shared I/O error |
| `NewSessionError` during metadata fetch | Metadata, pool, connection, shared I/O error |
| `ExecutionError` during preparation | Prepare error, first request attempt, underlying failure |
| Broken connection during read | Broken connection reason, frame parse error, read error |
| Broken connection during write or keepalive | Broken connection reason, write or keepalive error |
| Translation failure | Address parsing error, DNS lookup error or shared I/O error, as applicable |
| Database rejection during setup or execution | Typed `DbError` with the server reason retained in the outer message |
| Tracing query on either system table | Row conversion, type check or deserialization error |

The four connection regression tests fail on `d5d6d3b9` with the original
runtime behavior. The pool chain ends at `ConnectionError::IoError`,
preparation stops at `AllAttemptsFailed`, and the write and translation
paths stop before the original causes. The follow-up exposes these causes
through `source()` and links both frame header and body reads to the
underlying I/O error. Callers can keep matching the same public variants.
Code walking the chain should expect additional sources. Shared I/O errors
downcast to `Arc<std::io::Error>`, owned read and write errors to
`std::io::Error`.

The database and tracing regressions still fail after the connection fix
at `0740f601`. The next change exposes the existing error fields without
changing how callers construct or match those variants.

## Evidence limits

Field equalities describe the supplied value on return. They do not prove
every other field unchanged, the final network behavior or progress. The
refresh rollback contract covers the interval on error. Reversing timeout
precedence and removing an individual source link must fail the corresponding
application tests. The verifier at `5d33ddc0` checks defaulted and
unconditionally empty source implementations. It cannot prove the chain
for every variant of a mixed implementation. The public counts above do
not establish workspace coverage or discharge the remaining requirements.
