# Schema agreement

A schema change can reach different nodes at different times.
Each check takes a fresh cluster snapshot and asks each node with a working connection pool for its schema version.
For each node the driver tries connections until one reports a version.
A node whose connections all break can be skipped, but an automatic check requires a successful response from the coordinator.
If a node reports no version and has another kind of error, the check fails.

Agreement requires at least one reported version and the same UUID from every reporting node.
A single dissenting node prevents agreement. An unreachable node may have a different version.
A later check can have a different set of participants.

### Automated awaiting schema agreement

The driver automatically awaits schema agreement after a schema-altering statement is executed.
Waiting for schema agreement more than necessary is never a bug, but might slow down applications which do a lot of schema changes (e.g. a migration).
For instance, in case where somebody wishes to create a keyspace and then a lot of tables in it, it makes sense only to wait after creating a keyspace
and after creating all the tables rather than after every statement execution. Therefore, the said behaviour can be disabled:

```rust
# extern crate scylla;
# use scylla::client::session_builder::SessionBuilder;
# use std::error::Error;
# async fn check_only_compiles() -> Result<(), Box<dyn Error>> {
let session = SessionBuilder::new()
    .known_node("127.0.0.1:9042")
    .auto_await_schema_agreement(false)
    .build()
    .await?;
# Ok(())
# }
```

### Manually awaiting schema agreement

`Session::await_schema_agreement` returns `Ok(schema_version)` when a check reaches agreement.
The driver retries disagreement and transient errors. Other errors end the wait immediately.
When the configured timeout expires, the driver returns the last completed check's error if that check failed.
If the last check reported disagreement or no check finished, the driver returns `SchemaAgreementError::Timeout`.

```rust
# extern crate scylla;
# use scylla::client::session::Session;
# use std::error::Error;
# async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
session.await_schema_agreement().await?;
# Ok(())
# }
```

### Interval of checking for schema agreement

If the schema is not agreed upon, the driver sleeps for a duration before checking it again. The default value is 200 milliseconds,
but it can be changed with `SessionBuilder::schema_agreement_interval`.

```rust
# extern crate scylla;
# use scylla::client::session_builder::SessionBuilder;
# use std::error::Error;
# use std::time::Duration;
# async fn check_only_compiles() -> Result<(), Box<dyn Error>> {
SessionBuilder::new()
    .known_node("127.0.0.1:9042")
    .schema_agreement_interval(Duration::from_secs(1))
    .build()
    .await?;
# Ok(())
# }
```

### Checking if schema is in agreement now

If you want to check if schema is in agreement now, without retrying after failure, you can use `Session::check_schema_agreement` function.

```rust
# extern crate scylla;
# use scylla::client::session::Session;
# use std::error::Error;
# async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
if session.check_schema_agreement().await?.is_some() {
    println!("SCHEMA AGREED");
} else {
    println!("SCHEMA IS NOT IN AGREEMENT");
}
# Ok(())
# }
```
