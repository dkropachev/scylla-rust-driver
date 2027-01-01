# Connecting to the cluster

ScyllaDB is a distributed database, which means that it operates on multiple nodes running independently.
When creating a `Session` you can specify a few known nodes to which the driver will try connecting:
```rust
# extern crate scylla;
# extern crate tokio;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use std::error::Error;
use std::time::Duration;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let uri = std::env::var("SCYLLA_URI")
        .unwrap_or_else(|_| "172.42.0.2:9042".to_string());

    let session: Session = SessionBuilder::new()
        .known_node(uri)
        .known_node("127.0.0.72:4321")
        .known_node("localhost:8000")
        .connection_timeout(Duration::from_secs(3))
        .cluster_metadata_refresh_interval(Duration::from_secs(10))?
        .known_node_addr(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            9000,
        ))
        .build()
        .await?;

    Ok(())
}
```

After successfully connecting to some specified node the driver will fetch topology information about
other nodes in this cluster and connect to them as well.

## Best practices for using Session

:::{warning}
Always try to use only a single Session object per apllication because creating them is very expensive!
:::

The driver maintains its own pool of connections to each node and each connection is capable of handling multiple requests in parallel. Driver will also route requests to nodes / shards that actually own the data (unless the load balancing policy that you use doesn't support it).

For those reasons, we recommend using one instance of `Session` per application.

Creating short-lived `Session`'s (e.g. `Session` per request) is strongly discouraged because it will result in great performance penalties because creating a `Session` is a costly process - it requires estabilishing a lot of TCP connections.
Creating many `Session`'s in one application (e.g. `Session` per thread / per Tokio task) is also discouraged, because it wastes resources - as mentioned before, `Session` maintains a connection pool itself and can handle parallel queries, so you would be holding a lot of connections unnecessarily.

If you need to share `Session` with different threads / Tokio tasks etc. use `Arc<Session>` - all methods of `Session` take `&self`, so it doesn't hinder the functionality in any way.

## Session identification

Every connection the driver opens sends a `SESSION_ID` option in the CQL `STARTUP` message - a UUID generated once per `Session`.
The server exposes it in `system.clients.client_options`, so all rows belonging to one session can be told apart from other clients.

`Session::session_id()` returns that UUID; log it to correlate client-side observations with `system.clients`:
```rust
# extern crate scylla;
# use scylla::client::session::Session;
# fn check_only_compiles(session: &Session) {
println!("session id: {}", session.session_id());
# }
```

The control connection additionally sends a `DRIVER_CONFIG` option: a JSON document describing the configuration the session actually runs with - timeouts, connection pooling, load balancing, retry and speculative execution policies.
It surfaces in `system.clients.client_options` as well, and follows a schema shared by all ScyllaDB drivers, so the same query answers the question for any of them.

If the client's configuration should not be disclosed to the cluster, `SessionBuilder::driver_config_reporting(false)` turns the report off. That does not affect `SESSION_ID`.

## Metadata

The driver maintains a local view of the cluster topology, schema and configured client routes.
To read topology and schema from the same publication, keep the Arc returned by `Session::get_cluster_state()`.
That snapshot can outlive a node removal or a token move. Connections and node availability can change while you hold it.

`Session::refresh_metadata()` waits for publication of a full refresh. Concurrent requests can share a publication.
If a keyspace has inconsistent metadata, the driver can keep its last usable version or omit it until a later refresh.
Even a successful refresh can therefore contain older schema data.

Topology and client routes are refreshed in reaction to the server events announcing a change.
Schema changes are different: the keyspaces that `SCHEMA_CHANGE` events name are accumulated and re-read by a periodic refresh, which batches the burst of events that a single DDL statement produces.

That refresh runs every 60 seconds by default. Use `cluster_metadata_refresh_interval` to set a positive interval. The builder rejects zero. A shorter one picks schema changes up sooner, at the cost of more frequent metadata queries.

Only the affected keyspaces are re-read, not the whole schema.
If your cluster's events cannot be relied upon, `periodic_metadata_fetch_mode(PeriodicFetchMode::FullMetadata)` makes each refresh re-read the whole metadata instead.

## Shutting down a Session

You can call `Session::shutdown()` through any `Arc<Session>`.
All clones share the same shutdown state. The first poll closes admission.
A request future created before that poll still needs admission when you poll it.
Once admission closes, new requests receive a `SessionShutDown` error.

Graceful shutdown waits for admitted requests, then stops the session workers and closes the connections.
Keep polling the requests or drop them. A stalled refresh, a silent peer with no effective deadline,
or an unpolled future that already holds a request guard can delay graceful shutdown indefinitely.

`Session::shutdown_timeout()` limits the graceful phase, including worker teardown.
It returns `false` if this call had to force shutdown. Waiting for the workers to stop can take longer than the timeout.

```rust
# extern crate scylla;
# use scylla::client::session::Session;
# use std::time::Duration;
# async fn check_only_compiles(session: &Session) {
if !session.shutdown_timeout(Duration::from_secs(10)).await {
    eprintln!("Graceful shutdown timed out");
}
# }
```

`Session::shutdown_forced()` stops workers without waiting for callers.
It waits for worker cancellation and for blocking metadata calculations to finish.
Requests may fail with a broken connection or shutdown error. A racing response can still succeed.
The server can apply a write even if the client sees an error.

`Session::is_shutdown()` stays true once admission closes, including after cancellation.
Call a shutdown method again to complete an interrupted shutdown.
Dropping the final session owner requests forced shutdown without waiting for it.

A public `QueryPager` owns its continuation task. Each fetch requires admission.
A pending fetch can delay graceful shutdown. A buffered result waiting for you to read it holds no guard.
You can read buffered rows after shutdown. A new fetch will fail.
Drop the pager or stream when you no longer need it to cancel its worker.

```{eval-rst}
.. toctree::
   :hidden:
   :glob:

   compression
   authentication
   tls
   client-routes

```
