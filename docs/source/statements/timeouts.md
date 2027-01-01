# Request timeouts

A request timeout lets the driver stop waiting for a CQL statement.
When the timer wins, a query returns `ExecutionError::RequestTimeout`.
The statement may still be running on the server. A retry can duplicate a write.

As a side note, if one wishes custom server-side timeouts (i.e. actual interruption of request processing),
one can use a[`USING TIMEOUT <duration>` directive supported in ScyllaDB](https://github.com/scylladb/scylladb/blob/master/docs/cql/cql-extensions.md#using-timeout)
(but not in Cassandra).

The statement timeout takes priority over the selected execution profile.
A statement with no override uses its own profile or the session's default profile.
The default is 30 seconds. Set the profile timeout to `None` to disable this
timer for statements without an override. The timer covers the execution
runner, including retries and speculative attempts.

The initial attempt gets a poll even at zero duration. The runner checks
the same deadline before starting a speculative fiber or admitting a
retry on the same or next target. It rechecks the deadline after the
speculative history callback. At expiry a ready success or terminal
failure from a sibling can still win. An error the speculative policy
would ignore cannot replace a timeout. An attempt admitted earlier may
continue through a callback or reach the server after the deadline.

```rust
# extern crate scylla;
# use std::error::Error;
# async fn timeouts() -> Result<(), Box<dyn Error>> {
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::statement::unprepared::Statement;
use std::time::Duration;

let uri = std::env::var("SCYLLA_URI")
    .unwrap_or_else(|_| "172.42.0.2:9042".to_string());

let no_timeout_profile_handle = ExecutionProfile::builder()
    .request_timeout(None) // no timeout
    .build()
    .into_handle();

let session: Session = SessionBuilder::new()
    .known_node(uri)
    .default_execution_profile_handle(no_timeout_profile_handle) // no per-session timeout
    .build()
    .await?;

// This statement, having no timeout, could block indefinitely if a queried node hangs.
session
    .query_unpaged("TRUNCATE keyspace.table", ())
    .await?;

let three_sec_timeout_profile_handle = ExecutionProfile::builder()
    .request_timeout(Some(Duration::from_secs(3)))
    .build()
    .into_handle();

// The runner uses a three-second timer for this statement.
let mut statement: Statement = "TRUNCATE keyspace.table".into();
statement.set_execution_profile_handle(Some(three_sec_timeout_profile_handle));
session
    .query_unpaged(statement, ())
    .await?;

#    Ok(())
# }
```

## Optional session limits

Set any combination of these limits on the session builder. Calling
`execution_limits` again replaces all three settings. Each defaults to
`None`, which disables that limit and retains the ordinary driver policies.

```rust
# extern crate scylla;
use scylla::client::session::ExecutionLimits;
use scylla::client::session_builder::SessionBuilder;
use std::time::Duration;

let builder = SessionBuilder::new().execution_limits(ExecutionLimits {
    max_retries: Some(2),
    max_request_duration: Some(Duration::from_secs(5)),
    orphan_lifetime: Some(Duration::from_secs(30)),
});
# let _ = builder;
```

* **Retries.** This example allows at most three attempts per query,
  prepared execution or batch. A speculative attempt, failed connection
  selection or retry after `UNPREPARED` also spends an attempt. Zero
  retries allows one attempt. A denied retry preserves the previous
  failure. Earlier attempts can still finish. Initial preparation is
  separate, so this limit alone does not bound the number of CQL frames.
* **Duration.** The outer timer starts on the first poll before admission.
  It covers query, execute, batch, prepare, prepare_batch and use_keyspace
  through result processing. A statement or profile timer runs inside it
  and cannot extend it. For automatic paging, the first interval covers
  pager creation and the first page. Each later fetch has its own timer
  and retry allowance. Waiting for the consumer to read a page is outside
  the timer. A manual page is a new request too. A `CachingSession` miss
  can make separate `Session` calls to prepare and execute, each with
  its own interval.
* **Orphan lifetime.** If a response is still outstanding when the driver
  drops its waiter, the driver tracks the stream as abandoned. A matching
  late response can release it. When the monitor sees even one abandoned
  stream at or beyond its lifetime, it closes the connection and fails
  other outstanding waiters. The pool attempts to open a replacement.
  Zero makes an abandoned stream eligible on the first check. The usual
  aggregate orphan threshold also remains active.

Tokio polls the operation first, even at zero duration. A ready result
wins over simultaneous expiry. Otherwise a ready timer cancels the local
future. The timeout error carries the winning duration. Standalone
preparation returns `PrepareError::RequestTimeout`, and a keyspace switch
returns `UseKeyspaceError::RequestTimeout`. A pager reports
`NextPageError::RequestFailure(RequestError::RequestTimeout(...))`,
wrapped in `PagerExecutionError::NextPageError` during creation.

Allow time for timer service, task scheduling and cancellation. A timer
cannot interrupt a blocking callback. An expired timer makes no claim
about which frames reached the peer, and does not undo a keyspace change.
