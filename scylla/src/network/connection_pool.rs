use super::connection::{
    Connection, ConnectionConfig, ErrorReceiver, HostConnectionConfig, TabletSender,
    VerifiedKeyspaceName, open_connection, open_connection_to_shard_aware_port,
};

use crate::errors::{
    BrokenConnectionErrorKind, ConnectionError, ConnectionPoolError, SessionShutDownError,
    UseKeyspaceError,
};
#[cfg(test)]
use crate::policies::reconnect::ExponentialReconnectPolicy;
use crate::policies::reconnect::{ReconnectPolicy, ReconnectPolicySession};
use crate::routing::{Shard, ShardCount, Sharder};

use crate::cluster::metadata::{PeerEndpoint, UntranslatedEndpoint};

use crate::observability::metrics::Metrics;

use crate::cluster::{NodeAddr, use_keyspace_broke_connection};
use crate::utils::safe_format::IteratorSafeFormatExt;

use crate::utils::background_tasks::TaskHandle;
use arc_swap::ArcSwap;
use futures::{Future, FutureExt, StreamExt, future::OptionFuture, stream::FuturesUnordered};
use rand::Rng;
use std::convert::TryInto;
use std::num::NonZeroUsize;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;
use uuid::Uuid;

use tokio::sync::{Notify, mpsc};
use tracing::{debug, error, trace, warn};

/// The target size of a per-node connection pool.
#[derive(Debug, Clone, Copy)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum PoolSize {
    /// Indicates that the pool should establish given number of connections to the node.
    ///
    /// If this option is used with a ScyllaDB cluster, it is not guaranteed that connections will be
    /// distributed evenly across shards. Use this option if you cannot use the shard-aware port
    /// and you suffer from the "connection storm" problems.
    PerHost(NonZeroUsize),

    /// Indicates that the pool should establish given number of connections to each shard on the node.
    ///
    /// Cassandra nodes will be treated as if they have only one shard.
    ///
    /// The recommended setting for ScyllaDB is one connection per shard - `PerShard(1)`.
    PerShard(NonZeroUsize),
}

impl Default for PoolSize {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn default() -> Self {
        PoolSize::PerShard(const { NonZeroUsize::new(1).unwrap() })
    }
}

/// What a connection pool needs, apart from the connection settings that
/// it shares with the control connection. These come from a separate
/// [`ConnectionConfig`].
#[derive(Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct PoolConfig {
    /// Passed to every connection of the pool, so that they can feed the
    /// tablet updater. Only pool connections get it.
    pub(crate) tablet_sender: TabletSender,
    pub(crate) pool_size: PoolSize,
    pub(crate) can_use_shard_aware_port: bool,
    pub(crate) reconnect_policy: Arc<dyn ReconnectPolicy>,
}

#[cfg(test)]
impl Default for PoolConfig {
    fn default() -> Self {
        // The receiver is dropped at once: tests do not update tablets, and
        // connections ignore a failed send of tablet info.
        let (tablet_sender, _) = mpsc::channel(1);
        Self {
            tablet_sender,
            pool_size: Default::default(),
            can_use_shard_aware_port: true,
            reconnect_policy: Arc::new(ExponentialReconnectPolicy::new()),
        }
    }
}

impl PoolConfig {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn to_host_pool_config(
        &self,
        connection_config: &ConnectionConfig,
        endpoint: &UntranslatedEndpoint,
    ) -> (HostPoolConfig, Box<dyn ReconnectPolicySession>) {
        let host_reconnect_policy = self.reconnect_policy.new_session();
        let host_pool_config = HostPoolConfig {
            connection_config: connection_config
                .for_regular_connection_host(endpoint, self.tablet_sender.clone()),
            pool_size: self.pool_size,
            can_use_shard_aware_port: self.can_use_shard_aware_port,
        };
        (host_pool_config, host_reconnect_policy)
    }
}

#[derive(Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
struct HostPoolConfig {
    pub(crate) connection_config: HostConnectionConfig,
    pub(crate) pool_size: PoolSize,
    pub(crate) can_use_shard_aware_port: bool,
}

#[cfg(test)]
impl Default for HostPoolConfig {
    fn default() -> Self {
        Self {
            connection_config: Default::default(),
            pool_size: Default::default(),
            can_use_shard_aware_port: true,
        }
    }
}

// Remove a single pool member or shard candidate without preserving order.
// An invalid index leaves the vector unchanged.
#[cpp_contracts_macros::contract(ensures(true))]
fn take_unordered<T>(items: &mut Vec<T>, index: usize) -> Option<T> {
    if index >= items.len() {
        return None;
    }
    let last = items.pop()?;
    Some(match items.get_mut(index) {
        Some(slot) => std::mem::replace(slot, last),
        None => last,
    })
}

enum MaybePoolConnections {
    // The pool is being filled for the first time
    Initializing,

    // The pool is empty because either initial filling failed or all connections
    // became broken. Keep the last attempt error when available.
    Broken(ConnectionPoolError),

    // The pool has some connections which are usable (or will be removed soon)
    Ready(PoolConnections),

    // The session was shut down. The refiller has stopped, and the pool holds
    // no connections. It is never refilled.
    Closed(SessionShutDownError),
}

impl std::fmt::Debug for MaybePoolConnections {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MaybePoolConnections::Initializing => write!(f, "Initializing"),
            MaybePoolConnections::Broken(err) => write!(f, "Broken({err:?})"),
            MaybePoolConnections::Ready(conns) => write!(f, "{conns:?}"),
            MaybePoolConnections::Closed(_) => write!(f, "Closed"),
        }
    }
}

#[derive(Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
enum PoolConnections {
    NotSharded(Vec<Arc<Connection>>),
    Sharded {
        sharder: Sharder,
        connections: Vec<Vec<Arc<Connection>>>,
    },
}

impl PoolConnections {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn members(&self) -> impl Iterator<Item = &Arc<Connection>> {
        let buckets = match self {
            Self::NotSharded(conns) => std::slice::from_ref(conns),
            Self::Sharded { connections, .. } => connections.as_slice(),
        };
        buckets.iter().flatten()
    }
}

struct ConnectionVectorWrapper<'a>(&'a Vec<Arc<Connection>>);
impl std::fmt::Debug for ConnectionVectorWrapper<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|conn| conn.get_connect_address()))
            .finish()
    }
}

struct ShardedConnectionVectorWrapper<'a>(&'a Vec<Vec<Arc<Connection>>>);
impl std::fmt::Debug for ShardedConnectionVectorWrapper<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(
                self.0
                    .iter()
                    .enumerate()
                    .map(|(shard_no, conn_vec)| (shard_no, ConnectionVectorWrapper(conn_vec))),
            )
            .finish()
    }
}

impl std::fmt::Debug for PoolConnections {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PoolConnections::NotSharded(conns) => {
                write!(f, "non-sharded: {:?}", ConnectionVectorWrapper(conns))
            }
            PoolConnections::Sharded {
                sharder,
                connections,
            } => write!(
                f,
                "sharded(nr_shards:{}, msb_ignore_bits:{}): {:?}",
                sharder.nr_shards,
                sharder.msb_ignore(),
                ShardedConnectionVectorWrapper(connections)
            ),
        }
    }
}

#[derive(Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct NodeConnectionPool {
    conns: Arc<ArcSwap<MaybePoolConnections>>,
    use_keyspace_request_sender: mpsc::Sender<UseKeyspaceRequest>,
    _refiller_handle: Arc<TaskHandle>,
    pool_updated_notify: Arc<Notify>,
    /// Signaled to make the pool refiller retry immediately, resetting
    /// its backoff. Used when client routes change makes previously
    /// untranslatable addresses translatable.
    refill_now_notify: Arc<Notify>,
    endpoint: Arc<RwLock<UntranslatedEndpoint>>,
}

impl std::fmt::Debug for NodeConnectionPool {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeConnectionPool")
            .field("conns", &self.conns)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

// These implementations are a temporary solution to the following problem:
// `QueryResult` used to implement `(Ref)UnwindSafe`, but then we wanted it to store a reference to `Node`.
// This, transitively, made it store `NodeConnectionPool`, which did not implement those traits.
// Thus, they would no longer be auto-implemented for `QueryResult`, breaking the public API.
// Not to introduce an API breakage in a minor release, we decided to manually hint that `NodeConnectionPool`
// is indeed unwind-safe. Even if our we are wrong and the hint is misleading, the documentation of those
// traits, not being `unsafe` traits, considers them merely guidelines, not strong guarantees.
impl UnwindSafe for NodeConnectionPool {}
impl RefUnwindSafe for NodeConnectionPool {}

impl NodeConnectionPool {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn new(
        endpoint: UntranslatedEndpoint,
        connection_config: &ConnectionConfig,
        pool_config: &PoolConfig,
        connectivity_events_sender: Option<(Uuid, mpsc::UnboundedSender<ConnectivityChangeEvent>)>,
        current_keyspace: Option<VerifiedKeyspaceName>,
        pool_empty_notifier: mpsc::Sender<()>,
        metrics: Metrics,
    ) -> Self {
        let (use_keyspace_request_sender, use_keyspace_request_receiver) = mpsc::channel(1);
        let pool_updated_notify = Arc::new(Notify::new());
        let refill_now_notify = Arc::new(Notify::new());

        let (host_pool_config, host_reconnect_policy) =
            pool_config.to_host_pool_config(connection_config, &endpoint);

        let arced_endpoint = Arc::new(RwLock::new(endpoint));

        let refiller = PoolRefiller::new(
            arced_endpoint.clone(),
            host_pool_config,
            connectivity_events_sender,
            current_keyspace,
            pool_updated_notify.clone(),
            refill_now_notify.clone(),
            pool_empty_notifier,
            metrics,
            host_reconnect_policy,
        );

        let conns = refiller.get_shared_connections();
        let refiller_handle = connection_config
            .background_tasks
            .spawn(refiller.run(use_keyspace_request_receiver));

        Self {
            conns,
            use_keyspace_request_sender,
            _refiller_handle: Arc::new(refiller_handle),
            pool_updated_notify,
            refill_now_notify,
            endpoint: arced_endpoint,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn is_connected(&self) -> bool {
        let maybe_conns = self.conns.load();
        match maybe_conns.as_ref() {
            MaybePoolConnections::Initializing => false,
            MaybePoolConnections::Broken(_) => false,
            MaybePoolConnections::Closed(_) => false,
            MaybePoolConnections::Ready(pool) => pool.members().any(|c| c.closed_error().is_none()),
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn update_endpoint(&self, new_endpoint: PeerEndpoint) {
        *self.endpoint.write().unwrap_or_else(|e| e.into_inner()) =
            UntranslatedEndpoint::Peer(new_endpoint);
    }

    /// Signals the pool refiller to retry immediately, resetting its backoff.
    ///
    /// Used when client routes are updated: previously untranslatable addresses
    /// may now be translatable, so the pool should retry without waiting for
    /// the exponential backoff timer.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn trigger_immediate_refill(&self) {
        self.refill_now_notify.notify_one();
    }

    /// Makes every connection currently in the pool issue a keepalive (`OPTIONS`)
    /// request immediately, instead of waiting for the next keepalive interval tick.
    ///
    /// Used upon a `STATUS_CHANGE DOWN` event for this node: the node is supposedly down,
    /// so its connections are likely defunct. The keepalives are expected to fail, which
    /// closes those connections; the pool then reports 0 connections and the node stops
    /// being targeted by the load balancing policy. If they succeed, the node is likely
    /// still alive (a stale event) and keeps being targeted.
    ///
    /// The `Result` is deliberately discarded: if the pool is `Initializing` or `Broken`,
    /// there are no connections to probe, which is exactly the case where the driver does
    /// not see the node as connected and the hint is pointless anyway.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn trigger_immediate_keepalive(&self) {
        let _ = self.with_connections(|pool_conns| match pool_conns {
            PoolConnections::NotSharded(conns) => {
                for conn in conns {
                    conn.trigger_keepalive();
                }
            }
            PoolConnections::Sharded { connections, .. } => {
                for conn in connections.iter().flatten() {
                    conn.trigger_keepalive();
                }
            }
        });
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn sharder(&self) -> Option<Sharder> {
        self.with_connections(|pool_conns| match pool_conns {
            PoolConnections::NotSharded(_) => None,
            PoolConnections::Sharded { sharder, .. } => Some(sharder.clone()),
        })
        .unwrap_or(None)
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn is_to_scylladb(&self) -> Option<bool> {
        self.with_connections(|pool_conns| {
            let conn = match pool_conns {
                PoolConnections::NotSharded(conns) => conns.first(),
                PoolConnections::Sharded { connections, .. } => connections.iter().flatten().next(),
            };
            conn.map(|conn| conn.is_to_scylladb())
        })
        .ok()
        .flatten()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn connection_for_shard(
        &self,
        shard: Shard,
    ) -> Result<Arc<Connection>, ConnectionPoolError> {
        trace!(shard = shard, "Selecting connection for shard");
        self.with_live_connections(|pool_conns| match pool_conns {
            PoolConnections::NotSharded(conns) => {
                Self::choose_random_connection_from_slice(conns)
            }
            PoolConnections::Sharded {
                connections,
                sharder
            } => {
                let shard = shard
                    .try_into()
                    // It's safer to use 0 rather that panic here, as shards are returned by `LoadBalancingPolicy`
                    // now, which can be implemented by a user in an arbitrary way.
                    .unwrap_or_else(|_| {
                        error!("The provided shard number: {} does not fit u16! Using 0 as the shard number. Check your LoadBalancingPolicy implementation.", shard);
                        0
                    });
                Self::connection_for_shard_helper(shard, sharder.nr_shards, connections.as_slice())
            }
        })
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn random_connection(&self) -> Result<Arc<Connection>, ConnectionPoolError> {
        trace!("Selecting random connection");
        self.with_live_connections(|pool_conns| match pool_conns {
            PoolConnections::NotSharded(conns) => Self::choose_random_connection_from_slice(conns),
            PoolConnections::Sharded {
                sharder,
                connections,
            } => {
                let shard: u16 = rand::rng().random_range(0..sharder.nr_shards.get());
                Self::connection_for_shard_helper(shard, sharder.nr_shards, connections.as_slice())
            }
        })
    }

    // Tries to get a connection to given shard, if it's broken returns any working connection
    #[cpp_contracts_macros::contract(ensures(true))]
    fn connection_for_shard_helper(
        shard: u16,
        nr_shards: ShardCount,
        shard_conns: &[Vec<Arc<Connection>>],
    ) -> Option<Arc<Connection>> {
        // Try getting the desired connection
        if let Some(conn) = shard_conns
            .get(shard as usize)
            .or_else(|| {
                warn!(
                    shard = shard,
                    "Requested shard is out of bounds.\
                    This is most probably a bug in custom LoadBalancingPolicy implementation!\
                    Targeting a random/arbitrary shard."
                );
                None
            })
            .and_then(|shard_conns| Self::choose_random_connection_from_slice(shard_conns))
        {
            trace!(shard = shard, "Found connection for the target shard");
            return Some(conn);
        }

        // If this fails try getting any other in random order
        // We may attempt the original shard again, but its not a problem.
        // An iteration of the loop below should be cheap for a shard with
        // no connections.
        let mut shards_to_try: Vec<u16> = (0..nr_shards.get()).collect();

        let orig_shard = shard;
        while !shards_to_try.is_empty() {
            let idx = rand::rng().random_range(0..shards_to_try.len());
            let shard = take_unordered(&mut shards_to_try, idx)?;

            if let Some(conn) = shard_conns
                .get(shard as usize)
                .and_then(|s| Self::choose_random_connection_from_slice(s))
            {
                trace!(
                    orig_shard = orig_shard,
                    shard = shard,
                    "Choosing connection for a different shard"
                );
                return Some(conn);
            }
        }

        None
    }

    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_signals_or_drops
            ),
            eventually(CompletedOrClosed)
        )
    )]
    pub(crate) async fn use_keyspace(
        &self,
        keyspace_name: VerifiedKeyspaceName,
    ) -> Result<(), UseKeyspaceError> {
        let (response_sender, response_receiver) = tokio::sync::oneshot::channel();

        // The other end of these channels is in the PoolRefiller. The refiller can be
        // gone only when the session or the runtime is shutting down.
        self.use_keyspace_request_sender
            .send(UseKeyspaceRequest {
                keyspace_name,
                response_sender,
            })
            .await
            .map_err(|_| SessionShutDownError)?;

        response_receiver.await.map_err(|_| SessionShutDownError)?
    }

    // Waits until the pool becomes initialized.
    // The pool is considered initialized either if the first connection has been
    // established or after first filling ends, whichever comes first.
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_signals_or_drops
            ),
            eventually(InitializedOrClosed)
        )
    )]
    pub(crate) async fn wait_until_initialized(&self) {
        // First, register for the notification
        // so that we don't miss it
        let notified = self.pool_updated_notify.notified();

        if let MaybePoolConnections::Initializing = **self.conns.load() {
            // If the pool is not initialized yet, wait until we get a notification
            notified.await;
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn get_working_connections(
        &self,
    ) -> Result<Vec<Arc<Connection>>, ConnectionPoolError> {
        self.with_live_connections(|pool| {
            let connections: Vec<_> = pool
                .members()
                .filter(|conn| conn.closed_error().is_none())
                .cloned()
                .collect();
            (!connections.is_empty()).then_some(connections)
        })
    }

    // The router publishes its error before the refiller processes the disconnect.
    // Keep the snapshot alive across selection. A selected member was open at the
    // snapshot load, since a closed stream table never reopens. It may fail later.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn with_live_connections<T>(
        &self,
        select: impl FnOnce(&PoolConnections) -> Option<T>,
    ) -> Result<T, ConnectionPoolError> {
        self.with_connections(|pool| {
            select(pool).ok_or_else(
                || match pool.members().find_map(|conn| conn.closed_error()) {
                    Some(last_connection_error) => ConnectionPoolError::Broken {
                        last_connection_error,
                    },
                    None => ConnectionPoolError::NoWorkingConnections,
                },
            )
        })?
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn choose_random_connection_from_slice(v: &[Arc<Connection>]) -> Option<Arc<Connection>> {
        trace!(
            connections = tracing::field::display(
                v.iter()
                    .map(|conn| conn.get_connect_address())
                    .safe_format(", ")
            ),
            "Available"
        );
        Self::choose_live(v)
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn choose_live(v: &[Arc<Connection>]) -> Option<Arc<Connection>> {
        let start = match v.len() {
            0 => return None,
            1 => 0,
            n => rand::rng().random_range(0..n),
        };
        let (before, after) = v.split_at_checked(start).unwrap_or((&[], v));
        after
            .iter()
            .chain(before)
            .find(|conn| conn.closed_error().is_none())
            .cloned()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn with_connections<T>(
        &self,
        f: impl FnOnce(&PoolConnections) -> T,
    ) -> Result<T, ConnectionPoolError> {
        let conns = self.conns.load_full();
        match &*conns {
            MaybePoolConnections::Ready(pool_connections) => Ok(f(pool_connections)),
            MaybePoolConnections::Broken(err) => Err(err.clone()),
            MaybePoolConnections::Initializing => Err(ConnectionPoolError::Initializing),
            MaybePoolConnections::Closed(err) => Err(ConnectionPoolError::Closed(err.clone())),
        }
    }
}

const EXCESS_CONNECTION_BOUND_PER_SHARD_MULTIPLIER: usize = 10;

/// For how long the driver refrains from using advanced shard awareness towards a node
/// after discovering that it does not work for that node.
///
/// Long enough not to waste connections on an attempt that is nearly certain to fail,
/// short enough for the driver to recover on its own if the network setup changes.
const ADVANCED_SHARD_AWARENESS_BLOCK_DURATION: Duration = Duration::from_secs(300);

struct PoolRefiller {
    // Following information identify the pool and do not change
    pool_config: HostPoolConfig,

    /// If set, used to send connectivity change events about node with given host_id.
    connectivity_events_sender: Option<(Uuid, mpsc::UnboundedSender<ConnectivityChangeEvent>)>,

    // Following information is subject to updates on topology refresh
    endpoint: Arc<RwLock<UntranslatedEndpoint>>,

    // Following fields are updated with information from OPTIONS
    shard_aware_port: Option<u16>,
    sharder: Option<Sharder>,
    // Only openings started under this layout can replace it. Each change
    // gets a fresh identity even if the node returns to a previous layout.
    sharding_generation: Arc<()>,

    // If set, advanced shard awareness (choosing the connection's source port so that ScyllaDB
    // assigns the desired shard to it) is not attempted until this instant.
    //
    // It is set upon discovering that a connection opened with advanced shard awareness landed
    // on a different shard than the requested one, which means that something in between
    // (most likely a NAT) rewrites our source ports. Further attempts would then have virtually
    // no chance of hitting the requested shard, so they would only waste connections.
    advanced_shard_awareness_blocked_until: Option<tokio::time::Instant>,

    // `shared_conns` is updated only after `conns` change
    shared_conns: Arc<ArcSwap<MaybePoolConnections>>,
    conns: Vec<Vec<Arc<Connection>>>,

    // Set to true if there was an error since the last refill,
    // set to false when refilling starts.
    had_error_since_last_refill: bool,

    refill_delay_strategy: Box<dyn ReconnectPolicySession>,

    // Receives information about connections becoming ready, i.e. newly connected
    // or after its keyspace was correctly set.
    // TODO: This should probably be a channel
    ready_connections:
        FuturesUnordered<Pin<Box<dyn Future<Output = OpenedConnectionEvent> + Send + 'static>>>,

    // Receives information about breaking connections
    connection_errors:
        FuturesUnordered<Pin<Box<dyn Future<Output = BrokenConnectionEvent> + Send + 'static>>>,

    // The `USE KEYSPACE` request that is currently in progress, if any.
    pending_keyspace_switch: Option<PendingKeyspaceSwitch>,

    // When connecting, ScyllaDB always assigns the shard which handles the least
    // number of connections. If there are some non-shard-aware clients
    // connected to the same node, they might cause the shard distribution
    // to be heavily biased and ScyllaDB will be very reluctant to assign some shards.
    //
    // In order to combat this, if the pool is not full and we get a connection
    // for a shard which was already filled, we keep those additional connections
    // in order to affect how ScyllaDB assigns shards. A similar method is used
    // in ScyllaDB's forks of the java and gocql drivers.
    //
    // The number of those connections is bounded by the number of shards multiplied
    // by a constant factor, and are all closed when they exceed this number.
    excess_connections: Vec<Arc<Connection>>,

    current_keyspace: Option<VerifiedKeyspaceName>,

    // Signaled when the connection pool is updated
    pool_updated_notify: Arc<Notify>,

    // Signaled to make the refiller retry immediately with reset backoff
    refill_now_notify: Arc<Notify>,

    // Signaled when the connection pool becomes empty
    pool_empty_notifier: mpsc::Sender<()>,

    metrics: Metrics,
}

/// Closes the pool when the refiller task stops. The task stops when it is
/// aborted, or when the pool is dropped. An abort runs only `Drop`.
impl Drop for PoolRefiller {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop(&mut self) {
        // The refiller is gone, so it can not publish connections again.
        // Release the connections now: user code can hold this pool
        // (through a Node) after the session shuts down.
        self.shared_conns
            .store(Arc::new(MaybePoolConnections::Closed(SessionShutDownError)));
        self.pool_updated_notify.notify_waiters();
        // The connections are dropped with the refiller, so remove them from
        // the metrics.
        self.decrement_total_connections(
            self.active_connection_count()
                .saturating_add(self.excess_connections.len()),
        );
    }
}

#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
struct UseKeyspaceRequest {
    keyspace_name: VerifiedKeyspaceName,
    response_sender: tokio::sync::oneshot::Sender<Result<(), UseKeyspaceError>>,
}

// A `USE KEYSPACE` request issued on the connections that were in the pool at the time,
// waiting for them to answer.
struct PendingKeyspaceSwitch {
    switches: FuturesUnordered<Pin<Box<dyn Future<Output = KeyspaceSwitchEvent> + Send + 'static>>>,

    // The connections that have not answered yet. Emptied as the results come in,
    // which is how the request is recognized as finished.
    outstanding: Vec<Arc<Connection>>,
    results: Vec<Result<(), UseKeyspaceError>>,
    response_sender: tokio::sync::oneshot::Sender<Result<(), UseKeyspaceError>>,
    deadline: tokio::time::Instant,
}

// The result of a `USE KEYSPACE` request on a single pooled connection.
struct KeyspaceSwitchEvent {
    connection: Arc<Connection>,
    result: Result<(), UseKeyspaceError>,
}

impl PoolRefiller {
    #[expect(clippy::too_many_arguments)]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn new(
        endpoint: Arc<RwLock<UntranslatedEndpoint>>,
        pool_config: HostPoolConfig,
        connectivity_events_sender: Option<(Uuid, mpsc::UnboundedSender<ConnectivityChangeEvent>)>,
        current_keyspace: Option<VerifiedKeyspaceName>,
        pool_updated_notify: Arc<Notify>,
        refill_now_notify: Arc<Notify>,
        pool_empty_notifier: mpsc::Sender<()>,
        metrics: Metrics,
        reconnect_policy: Box<dyn ReconnectPolicySession>,
    ) -> Self {
        // At the beginning, we assume the node does not have any shards
        // and assume that the node is a Cassandra node
        let conns = vec![Vec::new()];
        let shared_conns = Arc::new(ArcSwap::new(Arc::new(MaybePoolConnections::Initializing)));

        Self {
            endpoint,
            pool_config,
            connectivity_events_sender,

            shard_aware_port: None,
            sharder: None,
            sharding_generation: Arc::new(()),
            advanced_shard_awareness_blocked_until: None,

            shared_conns,
            conns,

            had_error_since_last_refill: false,
            refill_delay_strategy: reconnect_policy,

            ready_connections: FuturesUnordered::new(),
            connection_errors: FuturesUnordered::new(),
            pending_keyspace_switch: None,

            excess_connections: Vec::new(),

            current_keyspace,

            pool_updated_notify,
            refill_now_notify,
            pool_empty_notifier,

            metrics,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn endpoint_description(&self) -> NodeAddr {
        self.endpoint
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .address()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn get_shared_connections(&self) -> Arc<ArcSwap<MaybePoolConnections>> {
        self.shared_conns.clone()
    }

    // The main loop of the pool refiller
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                timer_eventually_fires,
                peer_eventually_responds_or_closes,
                peer_eventually_signals_or_drops
            ),
            eventually(Closed)
        )
    )]
    pub(crate) async fn run(
        mut self,
        mut use_keyspace_request_receiver: mpsc::Receiver<UseKeyspaceRequest>,
    ) {
        debug!(
            "[{}] Started asynchronous pool worker",
            self.endpoint_description()
        );

        struct ScheduledRefill {
            when: tokio::time::Instant,
        }

        let mut scheduled_refill = Some(ScheduledRefill {
            when: tokio::time::Instant::now(),
        });

        loop {
            // `Instant` is `Copy`, so reading the deadline out here keeps the `select!`
            // below from borrowing `pending_keyspace_switch` for two branches at once.
            let keyspace_switch_deadline = self
                .pending_keyspace_switch
                .as_ref()
                .map(|switch| switch.deadline);

            let accept_keyspace = self.pending_keyspace_switch.is_none();
            crate::utils::race::race! {
                _refill = crate::utils::race::some(OptionFuture::from(scheduled_refill.as_ref().map(|r| tokio::time::sleep_until(r.when)))) => {
                    self.had_error_since_last_refill = false;
                    self.start_filling();
                    scheduled_refill = None;
                }

                opened = crate::utils::race::some(self.ready_connections.next()) => {
                    let evt = opened;
                    self.handle_ready_connection(evt);

                    if self.is_full() {
                        debug!(
                            "[{}] Pool is full, clearing {} excess connections",
                            self.endpoint_description(),
                            self.excess_connections.len()
                        );
                        self.decrement_total_connections(
                            self.excess_connections.len()
                        );
                        self.excess_connections.clear();
                    }
                }

                disconnected = crate::utils::race::some(self.connection_errors.next()) => {
                    let evt = disconnected;
                    if let Some(conn) = evt.connection.upgrade() {
                        debug!("[{}] Got error for connection {:p}: {:?}", self.endpoint_description(), Arc::as_ptr(&conn), evt.error);
                        self.remove_connection(&conn, evt.error);
                    }
                }

                evt = crate::utils::race::some(OptionFuture::from(
                    self.pending_keyspace_switch
                        .as_mut()
                        .map(|switch| switch.switches.select_next_some()),
                )) => {
                    self.handle_keyspace_switch_event(evt);
                }

                _timeout = crate::utils::race::some(OptionFuture::from(
                    keyspace_switch_deadline.map(tokio::time::sleep_until),
                )) => {
                    self.time_out_keyspace_switch();
                }

                req = crate::utils::race::when(accept_keyspace, use_keyspace_request_receiver.recv()) => {
                    if let Some(req) = req {
                        debug!("[{}] Requested keyspace change: {}", self.endpoint_description(), req.keyspace_name.as_str());
                        self.use_keyspace(req.keyspace_name, req.response_sender);
                    } else {
                        // The keyspace request channel is dropped.
                        // This means that the corresponding pool is dropped.
                        // We can stop here.
                        trace!("[{}] Keyspace request channel dropped, stopping asynchronous pool worker", self.endpoint_description());
                        return;
                    }
                }

                _immediate = self.refill_now_notify.notified() => {
                    debug!(
                        "[{}] Immediate refill requested, resetting backoff",
                        self.endpoint_description()
                    );
                    // This resets the backoff, so the reconnect policy will go back to the initial delay after this.
                    self.refill_delay_strategy.on_successful_fill();
                    // This is best-effort reset. Note that a refill may be undergoing, and if a new error is encountered
                    // during that refill, this will be set to true again.
                    self.had_error_since_last_refill = false;

                    // Reschedule the refill with the possibly shorter delay.
                    // Rationale: we may have already scheduled a refill with a longer delay, but that's not a problem -
                    // we unschedule that refill here and then the block below will schedule a new refill with the correct delay.
                    scheduled_refill = None;
                }
            }
            trace!(
                pool_state = ?ShardedConnectionVectorWrapper(&self.conns)
            );

            // Schedule refilling here
            if scheduled_refill.is_none() && self.need_filling() {
                if self.had_error_since_last_refill {
                    self.refill_delay_strategy.on_fill_error();
                } else {
                    self.refill_delay_strategy.on_successful_fill();
                }
                let delay = self.refill_delay_strategy.get_delay();
                debug!(
                    "[{}] Scheduling next refill in {} ms",
                    self.endpoint_description(),
                    delay.as_millis(),
                );

                scheduled_refill = Some(ScheduledRefill {
                    // Policy jitter can saturate at Duration::MAX. Use Tokio's
                    // bounded delay instead of overflowing Instant addition.
                    when: tokio::time::sleep(delay).deadline(),
                });
            }
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn is_filling(&self) -> bool {
        !self.ready_connections.is_empty()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn is_full(&self) -> bool {
        match self.pool_config.pool_size {
            PoolSize::PerHost(target) => self.active_connection_count() >= target.get(),
            PoolSize::PerShard(target) => {
                self.conns.iter().all(|conns| conns.len() >= target.get())
            }
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn is_empty(&self) -> bool {
        self.conns.iter().all(|conns| conns.is_empty())
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn need_filling(&self) -> bool {
        !self.is_filling() && !self.is_full()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn can_use_shard_aware_port(&self) -> bool {
        self.sharder.is_some()
            && self.shard_aware_port.is_some()
            && self.pool_config.can_use_shard_aware_port
            && !self.is_advanced_shard_awareness_blocked()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn is_advanced_shard_awareness_blocked(&self) -> bool {
        self.advanced_shard_awareness_blocked_until
            .is_some_and(|until| tokio::time::Instant::now() < until)
    }

    /// Stops using advanced shard awareness towards this node for
    /// [`ADVANCED_SHARD_AWARENESS_BLOCK_DURATION`], after it turned out not to work.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn block_advanced_shard_awareness(&mut self) {
        // Nothing to log or update if a block is already in effect - the duration is constant,
        // so re-arming it could only postpone the retry indefinitely under a stream of mismatches.
        if self.is_advanced_shard_awareness_blocked() {
            return;
        }

        warn!(
            "[{}] A connection opened with advanced shard awareness landed on an unrequested shard, \
             which suggests that the source port is rewritten (e.g. by a NAT) on the way to the node. \
             Not using advanced shard awareness for this node for the next {} s. \
             Requests will still be routed to the correct shards, but the connection pool \
             will be filled less efficiently. If you intentionally want to not use shard aware port, \
             use `disallow_shard_aware_port` config option. Consider if it's possible to repair your network \
             configuration to prevent source port rewriting.",
            self.endpoint_description(),
            ADVANCED_SHARD_AWARENESS_BLOCK_DURATION.as_secs(),
        );
        self.advanced_shard_awareness_blocked_until =
            Some(tokio::time::Instant::now() + ADVANCED_SHARD_AWARENESS_BLOCK_DURATION);
    }

    // Begins opening a number of connections in order to fill the connection pool.
    // Futures which open the connections are pushed to the `ready_connections`
    // FuturesUnordered structure, and their results are processed in the main loop.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn start_filling(&mut self) {
        let endpoint = self.endpoint_description();

        if self.is_empty() {
            // If the pool is empty, it might mean that the node is not alive.
            // It is more likely than not that the next connection attempt will
            // fail, so there is no use in opening more than one connection now.
            trace!("[{}] Will open the first connection to the node", endpoint,);
            self.start_opening_connection(None);
            return;
        }

        if self.can_use_shard_aware_port() {
            // Only use the shard-aware port if we have a PerShard strategy
            if let PoolSize::PerShard(target) = self.pool_config.pool_size {
                // Try to fill up each shard up to `target` connections
                for (shard_id, shard_conns) in (0..self.conns.len()).zip(self.conns.iter()) {
                    let to_open_count = target.get().saturating_sub(shard_conns.len());
                    if to_open_count == 0 {
                        continue;
                    }
                    trace!(
                        "[{}] Will open {} connections to shard {}",
                        endpoint, to_open_count, shard_id,
                    );
                    for _ in 0..to_open_count {
                        self.start_opening_connection(Some(shard_id as Shard));
                    }
                }
                return;
            }
        }
        // Calculate how many more connections we need to open in order
        // to achieve the target connection count.
        let to_open_count = match self.pool_config.pool_size {
            PoolSize::PerHost(target) => {
                target.get().saturating_sub(self.active_connection_count())
            }
            PoolSize::PerShard(target) => self
                .conns
                .iter()
                .map(|conns| target.get().saturating_sub(conns.len()))
                .sum::<usize>(),
        };
        // When connecting to ScyllaDB through non-shard-aware port,
        // ScyllaDB alone will choose shards for us. We hope that
        // they will distribute across shards in the way we want,
        // but we have no guarantee, so we might have to retry
        // connecting later.
        trace!(
            "[{}] Will open {} non-shard-aware connections",
            endpoint, to_open_count,
        );
        for _ in 0..to_open_count {
            self.start_opening_connection(None);
        }
    }

    // Discard obsolete attempts before inspecting their result. A
    // successful setup may still need another round trip for USE.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn prepare_connection(
        &mut self,
        evt: OpenedConnectionEvent,
    ) -> Option<(Connection, ErrorReceiver, Option<RequestedShard>)> {
        if !Arc::ptr_eq(&evt.sharding_generation, &self.sharding_generation) {
            // Every successfully opened connection was counted, including
            // those that subsequently failed to set their keyspace.
            if !matches!(evt.result, Err(ConnectionSetupError::Connection(_))) {
                self.metrics.dec_total_connections();
            }
            return None;
        }
        let (connection, error_receiver) = match evt.result {
            Ok(pair) => pair,
            Err(err) => {
                self.handle_setup_error(err, evt.requested_shard);
                return None;
            }
        };
        // A successful handshake or USE can race a router failure.
        // A failed attempt must not replace the pool's sharder.
        if let Some(err) = connection.closed_error() {
            self.metrics.dec_total_connections();
            self.had_error_since_last_refill = true;
            if !self.is_filling() && self.is_empty() {
                self.update_shared_conns(Some(err));
            }
            return None;
        }

        // Before the connection can be put to the pool, we need
        // to make sure that it uses appropriate keyspace
        if let Some(keyspace) = &self.current_keyspace
            && evt.keyspace_name.as_ref() != Some(keyspace)
        {
            // Asynchronously start setting keyspace for this
            // connection. It will be received on the ready
            // connections channel and will travel through
            // this logic again, to be finally put into
            // the conns.
            self.start_setting_keyspace_for_connection(
                keyspace.clone(),
                connection,
                error_receiver,
                evt.requested_shard,
            );
            return None;
        }

        Some((connection, error_receiver, evt.requested_shard))
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn handle_setup_error(
        &mut self,
        err: ConnectionSetupError,
        requested_shard: Option<RequestedShard>,
    ) {
        let endpoint = self.endpoint_description();
        match err {
            ConnectionSetupError::Connection(err) => {
                if requested_shard.is_some() {
                    // If we failed to connect to a shard-aware port,
                    // fall back to the non-shard-aware port.
                    // Don't set `had_error_since_last_refill` here;
                    // the shard-aware port might be unreachable, but
                    // the regular port might be reachable. If we set
                    // `had_error_since_last_refill` here, it would cause
                    // the backoff to increase on each refill. With
                    // the non-shard aware port, multiple refills are sometimes
                    // necessary, so increasing the backoff would delay
                    // filling the pool even if the non-shard-aware port works
                    // and does not cause any errors.
                    debug!(
                        "[{}] Failed to open connection to the shard-aware port: {:?}, will retry with regular port",
                        endpoint, err,
                    );
                    self.start_opening_connection(None);
                } else {
                    // Encountered an error while connecting to the non-shard-aware
                    // port. Set the `had_error_since_last_refill` flag so that
                    // the next refill will be delayed more than this one.
                    self.had_error_since_last_refill = true;
                    debug!(
                        "[{}] Failed to open connection to the non-shard-aware port: {:?}",
                        endpoint, err,
                    );

                    // If all connection attempts in this fill attempt failed
                    // and the pool is empty, report this error.
                    if !self.is_filling() && self.is_empty() {
                        self.update_shared_conns(Some(err));
                    }
                }
            }
            ConnectionSetupError::Keyspace(err) => {
                self.metrics.dec_total_connections();
                self.had_error_since_last_refill = true;
                debug!(
                    "[{}] Failed to set keyspace for new connection: {}",
                    endpoint, err,
                );

                if !self.is_filling() && self.is_empty() {
                    self.update_shared_conns(Some(err.into()));
                }
            }
        }
    }

    // The refiller is the only writer. Check the capacity for this
    // completion after resharding, register its own disconnect callback
    // and publish the new snapshot before accepting another event.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn handle_ready_connection(&mut self, evt: OpenedConnectionEvent) {
        let Some((connection, error_receiver, requested_shard)) = self.prepare_connection(evt)
        else {
            return;
        };
        let shard_id = self.adopt_layout(&connection, requested_shard.as_ref());
        let active_connection_count = self.active_connection_count();
        // `ShardInfo::new` rejects out-of-range shard IDs; without shard info
        // we use shard 0. `maybe_reshard` has sized `self.conns` accordingly.
        let Some(shard_conns) = self.conns.get_mut(shard_id) else {
            return;
        };

        // Decide if the connection can be accepted, according to
        // the pool filling strategy
        let can_be_accepted = match self.pool_config.pool_size {
            PoolSize::PerHost(target) => active_connection_count < target.get(),
            PoolSize::PerShard(target) => shard_conns.len() < target.get(),
        };

        if !can_be_accepted {
            self.handle_excess(
                shard_id,
                connection,
                error_receiver,
                requested_shard.is_some(),
            );
            return;
        }

        let conn = track_connection(connection, error_receiver, &self.connection_errors);
        shard_conns.push(conn);
        self.update_shared_conns(None);
        self.trace_addition(shard_id, active_connection_count.saturating_add(1));
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn trace_addition(&self, shard_id: usize, total: usize) {
        if let Some(shard_conns) = self.conns.get(shard_id)
            && let Some(last) = shard_conns.last()
        {
            trace!(
                "[{}] Adding connection {:p} to shard {} pool, now there are {} for the shard, total {}",
                self.endpoint_description(),
                Arc::as_ptr(last),
                shard_id,
                shard_conns.len(),
                total,
            );
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn adopt_layout(
        &mut self,
        connection: &Connection,
        requested_shard: Option<&RequestedShard>,
    ) -> usize {
        // Do this after keyspace is set to avoid warning twice
        // for the same connection.
        self.verify_host_id(connection);

        // Update sharding and optionally reshard
        let shard_info = connection.get_shard_info().as_ref();
        let sharder = shard_info.map(crate::routing::ShardInfo::get_sharder);
        let shard_id = shard_info.map_or(0, |s| s.shard as usize);

        // If the connection was opened with advanced shard awareness - i.e. from a source
        // port picked so that ScyllaDB assigns `requested_shard` to the connection - but
        // ScyllaDB assigned another shard, then advanced shard awareness does not work
        // towards this node, so stop attempting it for a while.
        // The port is only meaningful for the shard count it was computed with, so a
        // mismatch counts only if the node still uses that very sharder; otherwise the
        // node resharded while the attempt was in flight and that alone explains it.
        if let Some(requested) = requested_shard
            && Some(&requested.sharder) == sharder.as_ref()
            && requested.shard != shard_id as Shard
        {
            self.block_advanced_shard_awareness();
        }

        self.maybe_reshard(sharder);

        // Update the shard-aware port
        if self.shard_aware_port != connection.get_shard_aware_port() {
            debug!(
                "[{}] Updating shard aware port: {:?}",
                self.endpoint_description(),
                connection.get_shard_aware_port(),
            );
            self.shard_aware_port = connection.get_shard_aware_port();
        }

        shard_id
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn handle_excess(
        &mut self,
        shard_id: usize,
        connection: Connection,
        error_receiver: ErrorReceiver,
        shard_aware: bool,
    ) {
        let endpoint = self.endpoint_description();
        if shard_aware {
            // This indicates that some shard-aware connections
            // missed the target shard (probably due to NAT).
            // Because we don't know how address translation
            // works here, it's better to leave the task
            // of choosing the shard to Scylla. We will retry
            // immediately with a non-shard-aware port here.
            debug!(
                "[{}] Excess shard-aware port connection for shard {}; will retry with non-shard-aware port",
                endpoint, shard_id,
            );

            self.metrics.dec_total_connections();
            self.start_opening_connection(None);
        } else {
            // We got unlucky and ScyllaDB didn't distribute
            // shards across connections evenly.
            // We will retry in the next iteration,
            // for now put it into the excess connection
            // pool.
            let conn = track_connection(connection, error_receiver, &self.connection_errors);
            trace!(
                "[{}] Storing excess connection {:p} for shard {}",
                endpoint,
                Arc::as_ptr(&conn),
                shard_id,
            );

            self.excess_connections.push(conn);

            let excess_connection_limit = self.excess_connection_limit();
            if self.excess_connections.len() > excess_connection_limit {
                debug!(
                    "[{}] Excess connection pool exceeded limit of {} connections - clearing",
                    endpoint, excess_connection_limit,
                );
                self.decrement_total_connections(self.excess_connections.len());
                self.excess_connections.clear();
            }
        }
    }

    /// Logs an error if the node that accepted the connection reported a host ID other than
    /// the one this pool serves.
    ///
    /// A mismatch means requests routed here reach a different node than the driver believes,
    /// which silently breaks token-aware routing; the likely causes are stale topology metadata
    /// (the node was replaced by another one reusing its address) or misconfigured address
    /// translation. Only ScyllaDB new enough to support host ID discovery reports its host ID
    /// in `SUPPORTED`, so a node that reports none is accepted without complaint.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn verify_host_id(&self, connection: &Connection) {
        let Some(reported_host_id) = connection.get_host_id() else {
            return;
        };
        let expected_host_id = match &*self.endpoint.read().unwrap_or_else(|e| e.into_inner()) {
            UntranslatedEndpoint::Peer(PeerEndpoint { host_id, .. }) => *host_id,
            // Pools are always created for a known peer (`Node::new`); a contact point endpoint
            // only occurs in unit tests, and then there is no host ID to expect.
            UntranslatedEndpoint::ContactPoint(_) => return,
        };

        if expected_host_id != reported_host_id {
            error!(
                "[{}] Node reported host ID {} but the pool serves host ID {}. \
                 Requests routed to this node reach a different node than the driver believes, \
                 breaking token-aware routing, and possibly the connection pool itself. \
                 Check for misconfigured address translation or network.",
                self.endpoint_description(),
                reported_host_id,
                expected_host_id,
            );
        }
    }

    // Starts opening a new connection in the background. The result of connecting
    // will be available on `ready_connections`. If the shard is specified and
    // the shard aware port is available, it will attempt to connect directly
    // to the shard using the port.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn start_opening_connection(&self, shard: Option<Shard>) {
        let cfg = self.pool_config.connection_config.clone();
        let mut endpoint = self
            .endpoint
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();

        let count_in_metrics = {
            let metrics = self.metrics.clone();
            move |connect_result: &Result<_, ConnectionError>| {
                if connect_result.is_ok() {
                    metrics.inc_total_connections();
                } else if let Err(ConnectionError::ConnectTimeout) = &connect_result {
                    metrics.inc_connection_timeouts();
                }
            }
        };

        let sharding_generation = Arc::clone(&self.sharding_generation);
        let fut = match (self.sharder.clone(), self.shard_aware_port, shard) {
            (Some(sharder), Some(port), Some(shard)) => async move {
                let shard_aware_endpoint = {
                    endpoint.set_port(port);
                    endpoint
                };
                let result = open_connection_to_shard_aware_port(
                    &shard_aware_endpoint,
                    shard,
                    sharder.clone(),
                    &cfg,
                )
                .await;

                count_in_metrics(&result);

                OpenedConnectionEvent {
                    sharding_generation,
                    result: result.map_err(ConnectionSetupError::Connection),
                    requested_shard: Some(RequestedShard { shard, sharder }),
                    keyspace_name: None,
                }
            }
            .boxed(),
            _ => async move {
                let non_shard_aware_endpoint = endpoint;
                let result = open_connection(&non_shard_aware_endpoint, None, &cfg).await;

                count_in_metrics(&result);

                OpenedConnectionEvent {
                    sharding_generation,
                    result: result.map_err(ConnectionSetupError::Connection),
                    requested_shard: None,
                    keyspace_name: None,
                }
            }
            .boxed(),
        };
        self.ready_connections.push(fut);
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn maybe_reshard(&mut self, new_sharder: Option<Sharder>) {
        if self.sharder == new_sharder {
            return;
        }

        debug!(
            "[{}] New sharder: {:?}, clearing all connections",
            self.endpoint_description(),
            new_sharder,
        );

        self.sharding_generation = Arc::new(());
        self.sharder.clone_from(&new_sharder);

        // If the sharder has changed, we can throw away all previous connections.
        // All connections to the same live node will have the same sharder,
        // so the old ones will become dead very soon anyway.
        self.decrement_total_connections(
            self.active_connection_count()
                .saturating_add(self.excess_connections.len()),
        );
        self.conns.clear();

        let shard_count = new_sharder.map_or(1, |s| s.nr_shards.get() as usize);
        self.conns.extend((0..shard_count).map(|_| Vec::new()));

        self.excess_connections.clear();
    }

    // Updates `shared_conns` based on `conns`.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn update_shared_conns(&mut self, last_error: Option<ConnectionError>) {
        let snapshot = if self.is_empty() {
            MaybePoolConnections::Broken(match last_error {
                Some(last_connection_error) => ConnectionPoolError::Broken {
                    last_connection_error,
                },
                None => ConnectionPoolError::NoWorkingConnections,
            })
        } else {
            match (&self.sharder, self.conns.as_slice()) {
                (Some(sharder), buckets)
                    if buckets.len() == usize::from(sharder.nr_shards.get()) =>
                {
                    MaybePoolConnections::Ready(PoolConnections::Sharded {
                        sharder: sharder.clone(),
                        connections: self.conns.clone(),
                    })
                }
                (None, [bucket]) => {
                    MaybePoolConnections::Ready(PoolConnections::NotSharded(bucket.clone()))
                }
                _ => MaybePoolConnections::Broken(ConnectionPoolError::NoWorkingConnections),
            }
        };
        let ready = matches!(snapshot, MaybePoolConnections::Ready(_));
        let new_conns = Arc::new(snapshot);

        // Make the connection list available.
        let old_conns = self.shared_conns.swap(new_conns);

        // Notify potential waiters.
        self.pool_updated_notify.notify_waiters();

        // Emit transition events.
        self.emit_events(old_conns.as_ref(), ready);
    }

    /// Emits connectivity change events if the pool transitioned
    /// between empty and non-empty states,
    /// provided that connectivity notifier is configured.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn emit_events(&self, old_conns: &MaybePoolConnections, ready: bool) {
        let Some((host_id, ref connectivity_notifier)) = self.connectivity_events_sender else {
            // No notifier configured, nothing to do.
            return;
        };

        // This is used to notify the ClusterWorker about host reachability
        // in case of non-control connection pool.

        let maybe_event = match (old_conns, ready) {
            (MaybePoolConnections::Initializing, true)
            | (MaybePoolConnections::Broken(_), true) => {
                // There was no connectivity before, now there are some connections.
                Some(ConnectivityChangeEvent::Established { host_id })
            }
            (MaybePoolConnections::Ready(_), false) => {
                // There was connectivity before, now there are no connections.
                Some(ConnectivityChangeEvent::Lost { host_id })
            }
            (MaybePoolConnections::Broken(_), false) => {
                // Already broken, no transition.
                None
            }
            (MaybePoolConnections::Ready(_), true) => {
                // Already ready, no transition.
                None
            }
            (MaybePoolConnections::Initializing, false) => {
                // Initially we optimistically assumed the node was alive,
                // now we have a hint that it is not.
                Some(ConnectivityChangeEvent::Lost { host_id })
            }
            (MaybePoolConnections::Closed(_), _) => None,
        };

        let Some(event) = maybe_event else {
            // No transition, nothing to do.
            return;
        };
        let endpoint = self.endpoint_description();
        match event {
            ConnectivityChangeEvent::Established { .. } => {
                debug!(
                    "[{} - {}] Connection pool is no longer empty, notifying listeners",
                    host_id, endpoint,
                );
            }
            ConnectivityChangeEvent::Lost { .. } => {
                debug!(
                    "[{} - {}] Connection pool is now empty, notifying listeners",
                    host_id, endpoint,
                );
            }
        }

        // Ignore failure to send. If there are no listeners, it's fine.
        let _ = connectivity_notifier.send(event);
    }

    // An old checkout can outlive its membership. Only the allocation
    // named by the callback may be removed, even in the same shard.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn remove_member(
        bucket: &mut Vec<Arc<Connection>>,
        connection: &Arc<Connection>,
        metrics: &Metrics,
    ) -> bool {
        let Some(index) = (0..bucket.len())
            .zip(bucket.iter())
            .find_map(|(i, member)| Arc::ptr_eq(connection, member).then_some(i))
        else {
            return false;
        };
        if take_unordered(bucket, index).is_none() {
            return false;
        }
        metrics.dec_total_connections();
        true
    }

    // Removes given connection from the pool. It looks both into active
    // connections and excess connections.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn remove_connection(&mut self, connection: &Arc<Connection>, last_error: ConnectionError) {
        let ptr = Arc::as_ptr(connection);

        let endpoint = self.endpoint_description();

        // First, look it up in the shard bucket
        // We might have resharded, so the bucket might not exist anymore
        let shard_id = connection
            .get_shard_info()
            .as_ref()
            .map_or(0, |s| s.shard as usize);
        if let Some(shard_conns) = self.conns.get_mut(shard_id)
            && Self::remove_member(shard_conns, connection, &self.metrics)
        {
            let shard_len = shard_conns.len();
            trace!(
                "[{}] Connection {:p} removed from shard {} pool, now there is {} for the shard, total {}",
                endpoint,
                ptr,
                shard_id,
                shard_len,
                self.active_connection_count(),
            );

            if self.is_empty() {
                // This is used to notify the ClusterWorker that the control connection has died.
                // `try_send()` is OK here because if the channel is full, the notification is already pending.
                let _ = self.pool_empty_notifier.try_send(());
            }

            self.update_shared_conns(Some(last_error));
            return;
        }

        // If we didn't find it, it might sit in the excess_connections bucket
        if Self::remove_member(&mut self.excess_connections, connection, &self.metrics) {
            trace!(
                "[{}] Connection {:p} removed from excess connection pool",
                endpoint, ptr,
            );
            return;
        }

        trace!("[{}] Connection {:p} was already removed", endpoint, ptr,);
    }

    // Sets current keyspace for available connections.
    // Connections which are being currently opened and future connections
    // will have this keyspace set when they appear on `ready_connections`.
    // Sends response to the `response_sender` when all current connections
    // have their keyspace set.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn use_keyspace(
        &mut self,
        keyspace_name: VerifiedKeyspaceName,
        response_sender: tokio::sync::oneshot::Sender<Result<(), UseKeyspaceError>>,
    ) {
        self.current_keyspace = Some(keyspace_name.clone());

        let outstanding: Vec<Arc<Connection>> =
            self.conns.iter().flatten().map(Arc::clone).collect();

        if outstanding.is_empty() {
            // There is nothing to switch; the connections opened from now on will
            // be set up with the new keyspace.
            let _ = response_sender.send(Ok(()));
            return;
        }

        let switches = outstanding
            .iter()
            .map(|conn| {
                let conn = Arc::clone(conn);
                let keyspace_name = keyspace_name.clone();
                async move {
                    let result = conn.use_keyspace(&keyspace_name).await;
                    KeyspaceSwitchEvent {
                        connection: conn,
                        result,
                    }
                }
                .boxed()
            })
            .collect();

        self.pending_keyspace_switch = Some(PendingKeyspaceSwitch {
            switches,
            outstanding,
            results: Vec::new(),
            response_sender,
            // FIXME: We could probably make USE KEYSPACE request timeout configurable in the future.
            deadline: tokio::time::sleep(self.pool_config.connection_config.connect_timeout)
                .deadline(),
        });
    }

    // Records the result of a `USE KEYSPACE` request on a single pooled connection,
    // and answers the pending request once all of them are in.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn handle_keyspace_switch_event(&mut self, evt: KeyspaceSwitchEvent) {
        // A connection that did not switch must not stay in the pool: it would keep
        // silently serving requests against the keyspace used before.
        if let Err(err) = &evt.result
            && !use_keyspace_broke_connection(err)
        {
            debug!(
                "[{}] Removing connection {:p} which failed to switch keyspace: {}",
                self.endpoint_description(),
                Arc::as_ptr(&evt.connection),
                err,
            );
            self.remove_connection(&evt.connection, err.clone().into());
        }

        // Taken rather than borrowed because answering the request consumes its results
        // and its response channel; put back while it is still unfinished.
        let Some(mut switch) = self.pending_keyspace_switch.take() else {
            // Unreachable: the event was yielded by this very request's `switches`.
            return;
        };

        if let Some(index) = (0..switch.outstanding.len())
            .zip(switch.outstanding.iter())
            .find_map(|(i, conn)| Arc::ptr_eq(conn, &evt.connection).then_some(i))
        {
            take_unordered(&mut switch.outstanding, index);
        }
        switch.results.push(evt.result);

        if !switch.outstanding.is_empty() {
            self.pending_keyspace_switch = Some(switch);
            return;
        }

        let result = crate::cluster::use_keyspace_result(switch.results.into_iter());
        let endpoint = self.endpoint_description();
        match &result {
            Ok(()) => debug!("[{}] Successfully changed current keyspace", endpoint),
            Err(err) => warn!("[{}] Failed to change keyspace: {:?}", endpoint, err),
        }
        let _ = switch.response_sender.send(result);
    }

    // Gives up on the pending keyspace switch, dropping the requests that did not finish
    // and the connections they were sent on.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn time_out_keyspace_switch(&mut self) {
        let Some(switch) = self.pending_keyspace_switch.take() else {
            return;
        };

        let connect_timeout = self.pool_config.connection_config.connect_timeout;
        let timeout_error = UseKeyspaceError::RequestTimeout(connect_timeout);
        for conn in switch.outstanding {
            warn!(
                "[{}] Removing connection {:p}: no answer to USE KEYSPACE within {:?}",
                self.endpoint_description(),
                Arc::as_ptr(&conn),
                connect_timeout,
            );
            self.remove_connection(&conn, timeout_error.clone().into());
        }

        let _ = switch.response_sender.send(Err(timeout_error));
    }

    // Requires the keyspace to be set
    // Requires that the event is for a successful connection
    #[cpp_contracts_macros::contract(ensures(true))]
    fn start_setting_keyspace_for_connection(
        &mut self,
        keyspace_name: VerifiedKeyspaceName,
        connection: Connection,
        error_receiver: ErrorReceiver,
        requested_shard: Option<RequestedShard>,
    ) {
        // TODO: We could probably make USE KEYSPACE request timeout configurable in the future.
        // For now it isn't just like in `use_keyspace`.

        let sharding_generation = Arc::clone(&self.sharding_generation);
        let timeout = self.pool_config.connection_config.connect_timeout;
        self.ready_connections.push(
            async move {
                let result = tokio::time::timeout(timeout, connection.use_keyspace(&keyspace_name))
                    .await
                    .map_err(|_elapsed| UseKeyspaceError::RequestTimeout(timeout))
                    .flatten() // Flattens both errors, getting a single Result out of a nested one.
                    .map(|()| (connection, error_receiver))
                    .map_err(ConnectionSetupError::Keyspace);
                OpenedConnectionEvent {
                    sharding_generation,
                    result,
                    requested_shard,
                    keyspace_name: Some(keyspace_name),
                }
            }
            .boxed(),
        );
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn active_connection_count(&self) -> usize {
        self.conns.iter().map(Vec::len).sum::<usize>()
    }

    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn decrement_total_connections(&self, count: usize) {
        for _ in 0..count {
            self.metrics.dec_total_connections();
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn excess_connection_limit(&self) -> usize {
        match self.pool_config.pool_size {
            PoolSize::PerShard(_) => EXCESS_CONNECTION_BOUND_PER_SHARD_MULTIPLIER.saturating_mul(
                self.sharder
                    .as_ref()
                    .map_or(1, |s| s.nr_shards.get() as usize),
            ),

            // In PerHost mode we do not need to keep excess connections
            PoolSize::PerHost(_) => 0,
        }
    }
}

// Register exactly one weak observer before publishing a new connection.
// The observer cannot keep a retired connection alive. The pool polls it
// only after construction, so it never sees a partially initialized Arc.
#[cpp_contracts_macros::contract(ensures(true))]
fn track_connection(
    connection: Connection,
    error_receiver: ErrorReceiver,
    errors: &FuturesUnordered<futures::future::BoxFuture<'static, BrokenConnectionEvent>>,
) -> Arc<Connection> {
    Arc::new_cyclic(|observer| {
        errors.push(wait_for_error(observer.clone(), error_receiver).boxed());
        connection
    })
}

struct BrokenConnectionEvent {
    connection: Weak<Connection>,
    error: ConnectionError,
}

#[cpp_contracts_macros::contract(
    ensures(true),
    progress(
        assumes(
            runnable_eventually_polled,
            wake_eventually_delivered,
            peer_eventually_signals_or_drops
        ),
        eventually(CompletedOrClosed)
    )
)]
async fn wait_for_error(
    connection: Weak<Connection>,
    error_receiver: ErrorReceiver,
) -> BrokenConnectionEvent {
    BrokenConnectionEvent {
        connection,
        error: error_receiver.await.unwrap_or_else(|_| {
            ConnectionError::BrokenConnection(BrokenConnectionErrorKind::ChannelError.into())
        }),
    }
}

/// The shard that a connection attempt targeted using advanced shard awareness, together with
/// the sharder that its source port was computed with.
///
/// The sharder is remembered because the node may reshard while the attempt is in flight: the
/// resulting shard mismatch is then explained by the stale shard count rather than by the source
/// port not surviving the way to the node, and must not be blamed on advanced shard awareness.
/// The pool's current sharder cannot answer that question - it may have already adopted the new
/// one from an earlier attempt of the same, now obsolete, generation.
struct RequestedShard {
    shard: Shard,
    sharder: Sharder,
}

struct OpenedConnectionEvent {
    sharding_generation: Arc<()>,
    result: Result<(Connection, ErrorReceiver), ConnectionSetupError>,
    requested_shard: Option<RequestedShard>,
    keyspace_name: Option<VerifiedKeyspaceName>,
}

enum ConnectionSetupError {
    Connection(ConnectionError),
    Keyspace(UseKeyspaceError),
}

/// Signals that connectivity to a node has changed.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) enum ConnectivityChangeEvent {
    /// A new connection to the node was established, while there were no working connections.
    Established { host_id: Uuid },

    /// The last working connection to the node was lost.
    Lost { host_id: Uuid },
}
impl ConnectivityChangeEvent {
    /// Returns the host ID associated with this event.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn host_id(&self) -> Uuid {
        match *self {
            ConnectivityChangeEvent::Established { host_id }
            | ConnectivityChangeEvent::Lost { host_id } => host_id,
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn unordered_removal_checks_bounds_and_preserves_other_members() {
        let mut items = vec![1, 2, 3];
        assert_eq!(super::take_unordered(&mut items, 3), None);
        assert_eq!(items, [1, 2, 3]);
        assert_eq!(super::take_unordered(&mut items, 0), Some(1));
        assert_eq!(items, [3, 2]);
        assert_eq!(super::take_unordered(&mut items, 1), Some(2));
        assert_eq!(super::take_unordered(&mut items, 0), Some(3));
        assert_eq!(super::take_unordered(&mut items, 0), None);
    }

    mod generations;
    use super::super::connection::{
        ConnectionConfig, HostConnectionConfig, VerifiedKeyspaceName, open_connection,
        open_connection_to_shard_aware_port,
    };
    use super::{
        ADVANCED_SHARD_AWARENESS_BLOCK_DURATION, ConnectionSetupError, HostPoolConfig,
        KeyspaceSwitchEvent, MaybePoolConnections, NodeConnectionPool, OpenedConnectionEvent,
        PoolConfig, PoolConnections, PoolRefiller, RequestedShard,
    };
    use crate::cluster::NodeAddr;
    use crate::cluster::metadata::{PeerEndpoint, UntranslatedEndpoint};
    use crate::cluster::node::ResolvedContactPoint;
    use crate::errors::{ConnectionError, RequestAttemptError, UseKeyspaceError};
    use crate::frame::request::options;
    use crate::network::TcpSocketOptions;
    use crate::observability::metrics::Metrics;
    use crate::policies::reconnect::{ExponentialReconnectPolicy, ReconnectPolicy as _};
    use crate::routing::{Shard, ShardCount, ShardInfo, Sharder};
    use crate::test_utils::{
        CapturedLogs, capturing_errors, dry_mode_handshake_rules, setup_tracing,
    };
    use bytes::Bytes;
    use futures::{FutureExt, StreamExt};
    use scylla_proxy::{
        Condition, Node, Proxy, ProxyError, Reaction as _, RequestFrame, RequestOpcode,
        RequestReaction, RequestRule, ResponseFrame, ResponseOpcode, RunningProxy, WorkerError,
    };
    use std::assert_matches;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{Arc, RwLock};
    use std::time::Duration;
    use tokio::sync::{Notify, mpsc};
    use uuid::Uuid;

    // Awaits the next result of the keyspace switch the refiller has in progress.
    async fn next_switch_event(refiller: &mut PoolRefiller) -> KeyspaceSwitchEvent {
        refiller
            .pending_keyspace_switch
            .as_mut()
            .unwrap()
            .switches
            .next()
            .await
            .unwrap()
    }

    /// A connection that failed to switch keyspace must not be left in the pool: it would
    /// keep serving requests against the keyspace used before.
    #[tokio::test]
    async fn keyspace_switch_failure_removes_connection() {
        setup_tracing();
        let proxy_addr = SocketAddr::new(
            scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
            9042,
        );

        // Connections always open successfully; only the `USE KEYSPACE` query is manipulated.
        let rules_with_query_reaction = |query_reaction| {
            [
                dry_mode_handshake_rules(),
                vec![RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Query),
                    query_reaction,
                )],
            ]
            .concat()
        };

        let mut proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .proxy_address(proxy_addr)
                    .request_rules(rules_with_query_reaction(
                        RequestReaction::forge().server_error(),
                    ))
                    .build_dry_mode()
                    .expect("valid test node"),
            )
            .build()
            .run()
            .await
            .unwrap();

        let endpoint = UntranslatedEndpoint::ContactPoint(ResolvedContactPoint {
            address: proxy_addr,
        });
        let connection_config = HostConnectionConfig::default();
        let metrics = Metrics::new().expect("valid histogram configuration");
        let (pool_empty_notifier, _pool_empty_receiver) = mpsc::channel(1);
        let mut refiller = PoolRefiller::new(
            Arc::new(RwLock::new(endpoint.clone())),
            HostPoolConfig::default(),
            None,
            None,
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            pool_empty_notifier,
            metrics.clone(),
            ExponentialReconnectPolicy::new().new_session(),
        );

        // The pool must consider a connection to be on its current keyspace already,
        // or it would first switch it instead of putting it in.
        let put_connection_in_pool = |refiller: &mut PoolRefiller, connection, error_receiver| {
            let keyspace_name = refiller.current_keyspace.clone();
            metrics.inc_total_connections();
            refiller.handle_ready_connection(OpenedConnectionEvent {
                sharding_generation: Arc::clone(&refiller.sharding_generation),
                result: Ok((connection, error_receiver)),
                requested_shard: None,
                keyspace_name,
            });
            assert_eq!(refiller.active_connection_count(), 1);
        };
        let switch_keyspace = |refiller: &mut PoolRefiller| {
            let (response_sender, response_receiver) = tokio::sync::oneshot::channel();
            refiller.use_keyspace(
                VerifiedKeyspaceName::new("keyspace".to_owned(), false).unwrap(),
                response_sender,
            );
            response_receiver
        };

        // Sub-case 1: the connection answers the switch with an error.
        let (connection, error_receiver) = open_connection(&endpoint, None, &connection_config)
            .await
            .unwrap();
        put_connection_in_pool(&mut refiller, connection, error_receiver);

        let response = switch_keyspace(&mut refiller);
        let event = next_switch_event(&mut refiller).await;
        refiller.handle_keyspace_switch_event(event);

        assert_eq!(refiller.active_connection_count(), 0);
        assert!(refiller.pending_keyspace_switch.is_none());
        assert_matches!(
            response.await.unwrap(),
            Err(UseKeyspaceError::RequestError(
                RequestAttemptError::DbError(..)
            ))
        );
        #[cfg(feature = "metrics")]
        assert_eq!(metrics.get_total_connections(), 0);

        // Sub-case 2: the connection does not answer the switch at all.
        proxy.running_nodes[0].change_request_rules(Some(rules_with_query_reaction(
            RequestReaction::drop_frame(),
        )));
        let (connection, error_receiver) = open_connection(&endpoint, None, &connection_config)
            .await
            .unwrap();
        put_connection_in_pool(&mut refiller, connection, error_receiver);

        let response = switch_keyspace(&mut refiller);
        refiller.time_out_keyspace_switch();

        assert_eq!(refiller.active_connection_count(), 0);
        assert!(refiller.pending_keyspace_switch.is_none());
        assert_matches!(
            response.await.unwrap(),
            Err(UseKeyspaceError::RequestTimeout(_))
        );
        #[cfg(feature = "metrics")]
        assert_eq!(metrics.get_total_connections(), 0);

        match proxy.finish().await {
            Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => {}
            Err(err) => panic!("{err}"),
        }
    }

    /// A `USE KEYSPACE` that gets no answer must time out, or the pool gets stuck: a new
    /// connection waiting for it keeps the pool from initializing or refilling, and a switch
    /// of the pooled connections blocks all later ones.
    #[tokio::test]
    async fn unanswered_use_keyspace_times_out() {
        setup_tracing();
        let proxy_addr = SocketAddr::new(
            scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
            9042,
        );

        let proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .proxy_address(proxy_addr)
                    .request_rules(
                        [
                            dry_mode_handshake_rules(),
                            vec![RequestRule(
                                Condition::RequestOpcode(RequestOpcode::Query),
                                RequestReaction::drop_frame(),
                            )],
                        ]
                        .concat(),
                    )
                    .build_dry_mode()
                    .expect("valid test node"),
            )
            .build()
            .run()
            .await
            .unwrap();

        let endpoint = UntranslatedEndpoint::ContactPoint(ResolvedContactPoint {
            address: proxy_addr,
        });
        let connection_config = ConnectionConfig {
            // It is also the `USE KEYSPACE` timeout, which the test waits for.
            connect_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        let pool_config = PoolConfig::default();
        let (pool_empty_notifier, _pool_empty_receiver) = mpsc::channel(1);
        let new_pool = |keyspace| {
            NodeConnectionPool::new(
                endpoint.clone(),
                &connection_config,
                &pool_config,
                None,
                keyspace,
                pool_empty_notifier.clone(),
                Metrics::new().expect("valid histogram configuration"),
            )
        };
        let keyspace = VerifiedKeyspaceName::new("keyspace".to_owned(), false).unwrap();

        // Sub-case 1: a pool with a keyspace switches each new connection to it before use.
        let pool = new_pool(Some(keyspace.clone()));
        pool.wait_until_initialized().await;
        assert_matches!(
            &**pool.conns.load(),
            MaybePoolConnections::Broken(crate::errors::ConnectionPoolError::Broken {
                last_connection_error: ConnectionError::UseKeyspaceError(
                    UseKeyspaceError::RequestTimeout(_)
                )
            })
        );

        // Sub-case 2: switching the keyspace of the pooled connections.
        let pool = new_pool(None);
        pool.wait_until_initialized().await;
        assert!(pool.is_connected());
        assert_matches!(
            pool.use_keyspace(keyspace).await,
            Err(UseKeyspaceError::RequestTimeout(_))
        );

        match proxy.finish().await {
            Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => {}
            Err(err) => panic!("{err}"),
        }
    }

    #[test]
    fn keyspace_setup_failure_triggers_refill() {
        let endpoint = Arc::new(RwLock::new(UntranslatedEndpoint::ContactPoint(
            ResolvedContactPoint {
                address: "127.0.0.1:9042".parse().unwrap(),
            },
        )));
        let metrics = Metrics::new().expect("valid histogram configuration");
        let (pool_empty_notifier, _pool_empty_receiver) = mpsc::channel(1);
        let pool_updated_notify = Arc::new(Notify::new());
        let mut pool_updated = Box::pin(pool_updated_notify.notified());
        assert!(!pool_updated.as_mut().enable());
        let mut refiller = PoolRefiller::new(
            endpoint,
            HostPoolConfig::default(),
            None,
            None,
            pool_updated_notify.clone(),
            Arc::new(Notify::new()),
            pool_empty_notifier,
            metrics.clone(),
            ExponentialReconnectPolicy::new().new_session(),
        );

        metrics.inc_total_connections();
        refiller.handle_ready_connection(OpenedConnectionEvent {
            sharding_generation: Arc::clone(&refiller.sharding_generation),
            result: Err(ConnectionSetupError::Keyspace(
                UseKeyspaceError::RequestTimeout(Duration::from_secs(1)),
            )),
            requested_shard: Some(RequestedShard {
                shard: 0,
                sharder: Sharder::new(ShardCount::new(1).unwrap(), 12).unwrap(),
            }),
            keyspace_name: None,
        });

        assert!(refiller.had_error_since_last_refill);
        assert!(refiller.ready_connections.is_empty());
        assert!(refiller.is_empty());
        assert!(refiller.need_filling());
        let shared = refiller.shared_conns.load_full();
        assert!(matches!(
            shared.as_ref(),
            MaybePoolConnections::Broken(crate::errors::ConnectionPoolError::Broken {
                last_connection_error: ConnectionError::UseKeyspaceError(
                    UseKeyspaceError::RequestTimeout(duration)
                )
            }) if *duration == Duration::from_secs(1)
        ));
        assert!(pool_updated.now_or_never().is_some());
        #[cfg(feature = "metrics")]
        assert_eq!(metrics.get_total_connections(), 0);
    }

    #[tokio::test]
    async fn keyspace_setup_failure_preserves_pool_state() {
        let proxy_addr = SocketAddr::new(
            scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
            9042,
        );
        let make_rules = |shard_info: Option<ShardInfo>, keyspace_succeeds: bool| {
            let query_reaction = if keyspace_succeeds {
                RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                    ResponseFrame::new(
                        frame.params.for_response(),
                        ResponseOpcode::Result,
                        Bytes::from_static(b"\0\0\0\x03\0\x08keyspace"),
                    )
                }))
            } else {
                RequestReaction::forge().server_error()
            };
            vec![
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Options),
                    RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                        ResponseFrame::forged_supported(frame.params, &{
                            let mut options = HashMap::new();
                            if let Some(shard_info) = shard_info.as_ref() {
                                shard_info.add_to_options(&mut options);
                            }
                            options
                        })
                        .unwrap()
                    })),
                ),
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Startup),
                    RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                        ResponseFrame::forged_ready(frame.params)
                    })),
                ),
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Query),
                    query_reaction,
                ),
            ]
        };
        let mut proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .proxy_address(proxy_addr)
                    .request_rules(make_rules(None, false))
                    .build_dry_mode()
                    .expect("valid test node"),
            )
            .build()
            .run()
            .await
            .unwrap();
        let endpoint = UntranslatedEndpoint::ContactPoint(ResolvedContactPoint {
            address: proxy_addr,
        });
        let connection_config = HostConnectionConfig::default();
        let (initial_connection, initial_error_receiver) =
            open_connection(&endpoint, None, &connection_config)
                .await
                .unwrap();
        let metrics = Metrics::new().expect("valid histogram configuration");
        let (pool_empty_notifier, _pool_empty_receiver) = mpsc::channel(1);
        let mut refiller = PoolRefiller::new(
            Arc::new(RwLock::new(endpoint.clone())),
            HostPoolConfig::default(),
            None,
            None,
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            pool_empty_notifier,
            metrics.clone(),
            ExponentialReconnectPolicy::new().new_session(),
        );

        metrics.inc_total_connections();
        refiller.handle_ready_connection(OpenedConnectionEvent {
            sharding_generation: Arc::clone(&refiller.sharding_generation),
            result: Ok((initial_connection, initial_error_receiver)),
            requested_shard: None,
            keyspace_name: None,
        });
        assert_eq!(refiller.active_connection_count(), 1);
        #[cfg(feature = "metrics")]
        assert_eq!(metrics.get_total_connections(), 1);
        let shared = refiller.shared_conns.load_full();
        assert!(matches!(
            shared.as_ref(),
            MaybePoolConnections::Ready(PoolConnections::NotSharded(connections))
                if connections.len() == 1
        ));

        refiller.current_keyspace =
            Some(VerifiedKeyspaceName::new("keyspace".to_owned(), false).unwrap());
        let shard_info = ShardInfo::new(0, ShardCount::new(2).unwrap(), 12).unwrap();
        proxy.running_nodes[0]
            .change_request_rules(Some(make_rules(Some(shard_info.clone()), false)));
        let (new_connection, new_error_receiver) =
            open_connection(&endpoint, None, &connection_config)
                .await
                .unwrap();

        metrics.inc_total_connections();
        refiller.handle_ready_connection(OpenedConnectionEvent {
            sharding_generation: Arc::clone(&refiller.sharding_generation),
            result: Ok((new_connection, new_error_receiver)),
            requested_shard: None,
            keyspace_name: None,
        });
        assert_eq!(refiller.active_connection_count(), 1);
        assert!(refiller.sharder.is_none());

        let event = refiller.ready_connections.next().await.unwrap();
        assert!(matches!(
            &event.result,
            Err(ConnectionSetupError::Keyspace(_))
        ));
        refiller.handle_ready_connection(event);

        assert_eq!(refiller.active_connection_count(), 1);
        assert!(refiller.sharder.is_none());
        #[cfg(feature = "metrics")]
        assert_eq!(metrics.get_total_connections(), 1);
        let shared = refiller.shared_conns.load_full();
        assert!(matches!(
            shared.as_ref(),
            MaybePoolConnections::Ready(PoolConnections::NotSharded(connections))
                if connections.len() == 1
        ));

        proxy.running_nodes[0].change_request_rules(Some(make_rules(Some(shard_info), true)));
        let (successful_connection, successful_error_receiver) =
            open_connection(&endpoint, None, &connection_config)
                .await
                .unwrap();

        metrics.inc_total_connections();
        refiller.handle_ready_connection(OpenedConnectionEvent {
            sharding_generation: Arc::clone(&refiller.sharding_generation),
            result: Ok((successful_connection, successful_error_receiver)),
            requested_shard: None,
            keyspace_name: None,
        });
        assert_eq!(refiller.active_connection_count(), 1);
        assert!(refiller.sharder.is_none());

        let event = refiller.ready_connections.next().await.unwrap();
        match &event.result {
            Err(ConnectionSetupError::Connection(err)) => panic!("connection setup failed: {err}"),
            Err(ConnectionSetupError::Keyspace(err)) => panic!("keyspace setup failed: {err}"),
            Ok(_) => {}
        }
        refiller.handle_ready_connection(event);

        assert_eq!(refiller.active_connection_count(), 1);
        #[cfg(feature = "metrics")]
        assert_eq!(metrics.get_total_connections(), 1);
        assert_eq!(refiller.sharder.as_ref().unwrap().nr_shards.get(), 2);
        let shared = refiller.shared_conns.load_full();
        assert!(matches!(
            shared.as_ref(),
            MaybePoolConnections::Ready(PoolConnections::Sharded {
                sharder,
                connections,
            }) if sharder.nr_shards.get() == 2
                && connections.iter().map(Vec::len).sum::<usize>() == 1
        ));

        match proxy.finish().await {
            Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => {}
            Err(err) => panic!("{err}"),
        }
        drop(refiller);
    }

    async fn test_many_connections_with_config(connection_config: HostConnectionConfig) {
        let connections_number = 400;

        // The node only has to accept the connections. They go over real sockets,
        // because port collisions are reported by the OS.
        let connect_address = SocketAddr::new(
            scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
            9042,
        );
        let proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .proxy_address(connect_address)
                    .request_rules(dry_mode_handshake_rules())
                    .build_dry_mode()
                    .expect("valid test node"),
            )
            .build()
            .run()
            .await
            .unwrap();

        // This does not have to be the real sharder,
        // the test is only about port collisions, not connecting
        // to the right shard
        let sharder = Sharder::new(ShardCount::new(3).unwrap(), 12).unwrap();

        let endpoint = UntranslatedEndpoint::ContactPoint(ResolvedContactPoint {
            address: connect_address,
        });

        // Open the connections
        let conns = (0..connections_number).map(|_| {
            open_connection_to_shard_aware_port(&endpoint, 0, sharder.clone(), &connection_config)
        });

        let joined = futures::future::try_join_all(conns).await.unwrap();
        drop(joined);

        match proxy.finish().await {
            Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => {}
            Err(err) => panic!("{err}"),
        }
    }

    // Open many connections to a node
    // Port collision should occur
    // If they are not handled this test will most likely fail
    #[tokio::test]
    async fn many_connections() {
        setup_tracing();

        test_many_connections_with_config(HostConnectionConfig {
            compression: None,
            tcp_socket_options: TcpSocketOptions {
                nodelay: true,
                ..Default::default()
            },
            tls_config: None,
            ..Default::default()
        })
        .await;

        test_many_connections_with_config(HostConnectionConfig {
            compression: None,
            tcp_socket_options: TcpSocketOptions {
                nodelay: true,
                reuse_address: Some(true),
                ..Default::default()
            },
            tls_config: None,
            ..Default::default()
        })
        .await;
    }

    fn mock_pool_refiller() -> PoolRefiller {
        mock_pool_refiller_for(UntranslatedEndpoint::ContactPoint(ResolvedContactPoint {
            address: SocketAddr::from(([127, 0, 0, 1], 9042)),
        }))
    }

    /// Like [mock_pool_refiller], but for a pool that serves the given endpoint.
    fn mock_pool_refiller_for(endpoint: UntranslatedEndpoint) -> PoolRefiller {
        // The receiver is dropped right away; the refiller only does a best-effort `try_send()`.
        let (pool_empty_notifier, _) = mpsc::channel(1);

        PoolRefiller::new(
            Arc::new(RwLock::new(endpoint)),
            HostPoolConfig::default(),
            None,
            None,
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            pool_empty_notifier,
            Metrics::new().expect("valid histogram configuration"),
            ExponentialReconnectPolicy::default().new_session(),
        )
    }

    /// Once the driver discovers that connections opened with advanced shard awareness land on
    /// shards other than the requested ones, it must stop attempting it - but only temporarily,
    /// so that it recovers on its own if the network setup changes.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn advanced_shard_awareness_is_blocked_temporarily() {
        setup_tracing();

        let mut refiller = mock_pool_refiller();
        // Pretend that OPTIONS revealed a sharded node with a shard-aware port.
        refiller.sharder = Some(Sharder::new(ShardCount::new(4).unwrap(), 12).unwrap());
        refiller.shard_aware_port = Some(19042);
        assert!(refiller.can_use_shard_aware_port());

        refiller.block_advanced_shard_awareness();
        assert!(!refiller.can_use_shard_aware_port());

        tokio::time::advance(ADVANCED_SHARD_AWARENESS_BLOCK_DURATION - Duration::from_secs(1))
            .await;
        assert!(!refiller.can_use_shard_aware_port());

        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(refiller.can_use_shard_aware_port());
    }

    /// The shard-aware port that the simulated node advertises, so that the pool is willing to
    /// use advanced shard awareness towards it in the first place.
    const SIMULATED_SHARD_AWARE_PORT: u16 = 19042;

    /// Starts a dry-mode proxy pretending to be a ScyllaDB node with the given sharding info.
    ///
    /// The assigned shard is something only the node can report (in SUPPORTED), so simulating the
    /// node is what makes shard mismatches reproducible without a real cluster - and independent
    /// of the cluster's shard count.
    async fn start_simulated_node(shard_info: ShardInfo) -> (RunningProxy, UntranslatedEndpoint) {
        let proxy_addr = SocketAddr::new(
            scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
            9042,
        );
        let rules = vec![
            // OPTIONS -> SUPPORTED, advertising the sharding info of the simulated node.
            RequestRule(
                Condition::RequestOpcode(RequestOpcode::Options),
                RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                    ResponseFrame::forged_supported(frame.params, &{
                        let mut options = HashMap::new();
                        shard_info.add_to_options(&mut options);
                        options.insert(
                            options::SCYLLA_SHARD_AWARE_PORT.to_owned(),
                            vec![SIMULATED_SHARD_AWARE_PORT.to_string()],
                        );
                        options
                    })
                    .unwrap()
                })),
            ),
            // STARTUP -> READY, so that the handshake completes.
            RequestRule(
                Condition::RequestOpcode(RequestOpcode::Startup),
                RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
                    ResponseFrame::forged_ready(frame.params)
                })),
            ),
        ];
        let proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .proxy_address(proxy_addr)
                    .request_rules(rules)
                    .build_dry_mode()
                    .expect("valid test node"),
            )
            .build()
            .run()
            .await
            .unwrap();

        let endpoint = UntranslatedEndpoint::ContactPoint(ResolvedContactPoint {
            address: proxy_addr,
        });
        (proxy, endpoint)
    }

    #[cfg(feature = "metrics")]
    async fn unrequested_connection_event(
        refiller: &PoolRefiller,
        endpoint: &UntranslatedEndpoint,
    ) -> OpenedConnectionEvent {
        let result = open_connection(endpoint, None, &HostConnectionConfig::default()).await;
        OpenedConnectionEvent {
            sharding_generation: Arc::clone(&refiller.sharding_generation),
            result: Ok(result.unwrap()),
            requested_shard: None,
            keyspace_name: None,
        }
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn resharding_discards_old_connections_and_balances_metrics() {
        setup_tracing();

        let initial_shard_info = ShardInfo::new(0, ShardCount::new(1).unwrap(), 12).unwrap();
        let (mut proxy, endpoint) = start_simulated_node(initial_shard_info).await;
        proxy.running_nodes[0].change_request_rules(Some(dry_mode_handshake_rules()));
        let mut refiller = mock_pool_refiller();
        let metrics = refiller.metrics.clone();

        metrics.inc_total_connections();
        refiller.handle_ready_connection(unrequested_connection_event(&refiller, &endpoint).await);
        assert!(refiller.sharder.is_none());

        let new_shard_info = ShardInfo::new(1, ShardCount::new(2).unwrap(), 12).unwrap();
        let new_sharder = new_shard_info.get_sharder();
        proxy.running_nodes[0].change_request_rules(Some(vec![
            RequestRule(
                Condition::RequestOpcode(RequestOpcode::Options),
                RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                    ResponseFrame::forged_supported(frame.params, &{
                        let mut options = HashMap::new();
                        new_shard_info.add_to_options(&mut options);
                        options.insert(
                            options::SCYLLA_SHARD_AWARE_PORT.to_owned(),
                            vec![SIMULATED_SHARD_AWARE_PORT.to_string()],
                        );
                        options
                    })
                    .unwrap()
                })),
            ),
            RequestRule(
                Condition::RequestOpcode(RequestOpcode::Startup),
                RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
                    ResponseFrame::forged_ready(frame.params)
                })),
            ),
        ]));

        metrics.inc_total_connections();
        refiller.handle_ready_connection(unrequested_connection_event(&refiller, &endpoint).await);

        assert_eq!(refiller.sharder.as_ref(), Some(&new_sharder));
        assert_eq!(refiller.active_connection_count(), 1);
        assert!(refiller.conns[0].is_empty());
        assert_eq!(refiller.conns[1].len(), 1);
        assert!(refiller.excess_connections.is_empty());
        assert_eq!(metrics.get_total_connections(), 1);

        drop(refiller);
        let _ = proxy.finish().await;
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn excess_connection_limit_clears_connections_and_balances_metrics() {
        setup_tracing();

        let shard_info = ShardInfo::new(0, ShardCount::new(1).unwrap(), 12).unwrap();
        let (proxy, endpoint) = start_simulated_node(shard_info).await;
        let mut refiller = mock_pool_refiller();
        let metrics = refiller.metrics.clone();
        let connection_count = refiller.excess_connection_limit() + 2;

        for _ in 0..connection_count {
            metrics.inc_total_connections();
            refiller
                .handle_ready_connection(unrequested_connection_event(&refiller, &endpoint).await);
        }

        assert_eq!(refiller.active_connection_count(), 1);
        assert!(refiller.excess_connections.is_empty());
        assert_eq!(metrics.get_total_connections(), 1);

        drop(refiller);
        let _ = proxy.finish().await;
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn full_pool_clears_excess_connections_and_balances_metrics() {
        setup_tracing();

        let shard_info = ShardInfo::new(0, ShardCount::new(1).unwrap(), 12).unwrap();
        let (proxy, endpoint) = start_simulated_node(shard_info).await;
        let mut refiller = mock_pool_refiller();
        let metrics = refiller.metrics.clone();

        for _ in 0..2 {
            metrics.inc_total_connections();
            refiller
                .handle_ready_connection(unrequested_connection_event(&refiller, &endpoint).await);
        }

        assert_eq!(refiller.active_connection_count(), 1);
        assert_eq!(refiller.excess_connections.len(), 1);
        assert_eq!(metrics.get_total_connections(), 2);

        metrics.inc_total_connections();
        let event = unrequested_connection_event(&refiller, &endpoint).await;
        refiller
            .ready_connections
            .push(futures::future::ready(event).boxed());
        let (use_keyspace_sender, use_keyspace_receiver) = mpsc::channel(1);
        let worker = tokio::spawn(refiller.run(use_keyspace_receiver));

        tokio::time::timeout(Duration::from_secs(5), async {
            while metrics.get_total_connections() != 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();

        drop(use_keyspace_sender);
        worker.await.unwrap();
        assert_eq!(metrics.get_total_connections(), 0);
        let _ = proxy.finish().await;
    }

    /// Opens a connection to the simulated node and wraps it in the event that the pool would
    /// receive had the connection been opened by an advanced shard awareness attempt targeting
    /// `shard` with a source port computed using `sharder`.
    async fn shard_aware_attempt_result(
        refiller: &PoolRefiller,
        endpoint: &UntranslatedEndpoint,
        shard: Shard,
        sharder: &Sharder,
    ) -> OpenedConnectionEvent {
        let result = open_connection(endpoint, None, &HostConnectionConfig::default()).await;
        refiller.metrics.inc_total_connections();
        OpenedConnectionEvent {
            sharding_generation: Arc::clone(&refiller.sharding_generation),
            result: Ok(result.unwrap()),
            requested_shard: Some(RequestedShard {
                shard,
                sharder: sharder.clone(),
            }),
            keyspace_name: None,
        }
    }

    /// A refiller in the state it would be in after learning the node's sharding.
    fn refiller_aware_of(sharder: &Sharder) -> PoolRefiller {
        let mut refiller = mock_pool_refiller();
        refiller.conns = vec![Vec::new(); sharder.nr_shards.get() as usize];
        refiller.sharder = Some(sharder.clone());
        refiller.shard_aware_port = Some(SIMULATED_SHARD_AWARE_PORT);
        refiller
    }

    /// Verifies the detection itself: a connection that reports a shard other than the requested
    /// one must put advanced shard awareness on hold, while a matching one must not.
    #[tokio::test]
    async fn shard_mismatch_blocks_advanced_shard_awareness() {
        setup_tracing();

        // The simulated node always reports shard 0.
        let shard_info = ShardInfo::new(0, ShardCount::new(4).unwrap(), 12).unwrap();
        let sharder = shard_info.get_sharder();
        let (proxy, endpoint) = start_simulated_node(shard_info).await;

        let mut refiller = refiller_aware_of(&sharder);

        // A connection that landed on the requested shard proves nothing about the network setup.
        refiller.handle_ready_connection(
            shard_aware_attempt_result(&refiller, &endpoint, 0, &sharder).await,
        );
        assert!(refiller.can_use_shard_aware_port());

        // A connection that landed elsewhere means that our source port did not reach the node
        // intact, so advanced shard awareness must be put on hold.
        refiller.handle_ready_connection(
            shard_aware_attempt_result(&refiller, &endpoint, 1, &sharder).await,
        );
        assert!(!refiller.can_use_shard_aware_port());

        // The refiller holds the connections, so drop it before the proxy stops serving them.
        drop(refiller);
        let _ = proxy.finish().await;
    }

    /// A node that reshards invalidates the source ports of the attempts that are still in flight:
    /// they were computed for a shard count the node no longer uses, so the shard they land on has
    /// nothing to do with whether the source port survived the way to the node. Such a mismatch
    /// must not block advanced shard awareness - and that must hold for every attempt of the
    /// obsolete generation, not just for the first one to arrive, even though that first one
    /// already makes the pool adopt the new sharder.
    #[tokio::test]
    async fn resharding_does_not_block_advanced_shard_awareness() {
        setup_tracing();

        // The node used to have 4 shards; it now reports 2 shards and always shard 0.
        let stale_sharder = Sharder::new(ShardCount::new(4).unwrap(), 12).unwrap();
        let shard_info = ShardInfo::new(0, ShardCount::new(2).unwrap(), 12).unwrap();
        let sharder = shard_info.get_sharder();
        let (proxy, endpoint) = start_simulated_node(shard_info).await;

        // The pool still believes in the old topology, as do the attempts it started.
        let mut refiller = refiller_aware_of(&stale_sharder);

        let first = shard_aware_attempt_result(&refiller, &endpoint, 1, &stale_sharder).await;
        let second = shard_aware_attempt_result(&refiller, &endpoint, 1, &stale_sharder).await;

        // First attempt of the obsolete generation: the mismatch is explained by the reshard,
        // which the pool learns about from this very connection.
        refiller.handle_ready_connection(first);
        assert_eq!(refiller.sharder.as_ref(), Some(&sharder));
        assert!(refiller.can_use_shard_aware_port());

        // Second attempt of the same generation: the pool has already adopted the new sharder,
        // but this attempt's source port still comes from the old one, so the mismatch is still
        // no evidence against advanced shard awareness.
        refiller.handle_ready_connection(second);
        assert!(refiller.can_use_shard_aware_port());

        // An attempt whose source port was computed with the sharder the node actually uses is
        // evidence, though - and must block.
        refiller.handle_ready_connection(
            shard_aware_attempt_result(&refiller, &endpoint, 1, &sharder).await,
        );
        assert!(!refiller.can_use_shard_aware_port());

        drop(refiller);
        let _ = proxy.finish().await;
    }

    /// Under client routes, the route alone decides where a node is reachable. The shard-aware
    /// port that the node advertises is a port of the node itself, which the route's endpoint
    /// does not have to expose, so advanced shard awareness attempts must go to the route too.
    #[cfg(feature = "unstable-client-routes")]
    #[tokio::test]
    async fn shard_aware_attempt_through_client_routes_reaches_route() {
        use crate::client::client_routes::{
            ClientRoutesAddressTranslator, ClientRoutesConfig, ClientRoutesProxy,
            ClientRoutesSubscriber as _,
        };
        use crate::cluster::metadata::{ClientRoute, ClientRoutes};

        setup_tracing();

        let shard_info = ShardInfo::new(0, ShardCount::new(4).unwrap(), 12).unwrap();
        let sharder = shard_info.get_sharder();
        // Listens only at the route, not at the shard-aware port it advertises.
        let (proxy, route_endpoint) = start_simulated_node(shard_info).await;
        let route_addr = route_endpoint.address().into_inner();

        let host_id = Uuid::new_v4();
        let connection_id = "conn".to_owned();
        let translator = ClientRoutesAddressTranslator::new(
            ClientRoutesConfig::new(vec![ClientRoutesProxy::new_with_connection_id(
                connection_id.clone(),
            )])
            .unwrap(),
            None,
            false,
        );
        let mut routes = ClientRoutes::default();
        routes.extend([ClientRoute {
            connection_id,
            host_id,
            hostname: route_addr.ip().to_string(),
            port: Some(route_addr.port()),
            tls_port: None,
        }]);
        translator.replace_client_routes(routes);

        let mut refiller = refiller_aware_of(&sharder);
        refiller.pool_config.connection_config.address_translator = Some(Arc::new(translator));
        // Nothing listens at the advertised address.
        *refiller.endpoint.write().unwrap() = UntranslatedEndpoint::Peer(PeerEndpoint {
            host_id,
            address: NodeAddr::Translatable(SocketAddr::new(
                scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
                9042,
            )),
            datacenter: None,
            rack: None,
        });

        refiller.start_opening_connection(Some(1));
        let event = refiller.ready_connections.next().await.unwrap();
        assert!(event.requested_shard.is_some());
        let Ok((connection, _error_receiver)) = event.result else {
            panic!("the shard-aware attempt did not reach the route");
        };
        assert_eq!(connection.get_connect_address(), route_addr);

        drop(connection);
        drop(refiller);
        let _ = proxy.finish().await;
    }

    #[tokio::test]
    async fn unexpected_host_id_is_reported() {
        setup_tracing();

        let proxy_addr = SocketAddr::new(
            scylla_proxy::get_exclusive_local_address().expect("test loopback address"),
            9042,
        );
        let make_rules = |host_id: Option<Uuid>| {
            vec![
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Options),
                    RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                        ResponseFrame::forged_supported(frame.params, &{
                            let mut options = HashMap::new();
                            if let Some(host_id) = host_id {
                                options.insert(
                                    options::SCYLLA_HOST_ID.to_owned(),
                                    vec![host_id.to_string()],
                                );
                            }
                            options
                        })
                        .unwrap()
                    })),
                ),
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Startup),
                    RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                        ResponseFrame::forged_ready(frame.params)
                    })),
                ),
            ]
        };

        let expected_host_id = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let other_host_id = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();

        let mut proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .proxy_address(proxy_addr)
                    .request_rules(make_rules(Some(expected_host_id)))
                    .build_dry_mode()
                    .expect("valid test node"),
            )
            .build()
            .run()
            .await
            .unwrap();

        let endpoint = UntranslatedEndpoint::Peer(PeerEndpoint {
            host_id: expected_host_id,
            address: NodeAddr::Untranslatable(proxy_addr),
            datacenter: None,
            rack: None,
        });
        let connection_config = HostConnectionConfig::default();
        let mut refiller = mock_pool_refiller_for(endpoint.clone());

        // Feeds one freshly opened connection through the pool, returning whatever was logged
        // at ERROR level while it was being handled.
        let handle_connection = async |refiller: &mut PoolRefiller| -> String {
            let (connection, error_receiver) = open_connection(&endpoint, None, &connection_config)
                .await
                .unwrap();
            let evt = OpenedConnectionEvent {
                sharding_generation: Arc::clone(&refiller.sharding_generation),
                result: Ok((connection, error_receiver)),
                requested_shard: None,
                keyspace_name: None,
            };
            let capture = CapturedLogs::default();
            capturing_errors(&capture, || refiller.handle_ready_connection(evt));
            capture.text()
        };

        // Sub-case 1: the node reports the host ID the pool expects - nothing to report.
        let logs = handle_connection(&mut refiller).await;
        assert!(
            logs.is_empty(),
            "matching host ID must not be logged, got: {logs}"
        );

        // Sub-case 2: the node reports a different host ID - both IDs must appear, exactly once.
        proxy.running_nodes[0].change_request_rules(Some(make_rules(Some(other_host_id))));
        let logs = handle_connection(&mut refiller).await;
        assert!(
            logs.contains(&expected_host_id.to_string()),
            "mismatch report must contain the expected host ID, got: {logs}"
        );
        assert!(
            logs.contains(&other_host_id.to_string()),
            "mismatch report must contain the reported host ID, got: {logs}"
        );
        assert_eq!(
            logs.lines().count(),
            1,
            "the mismatch must be reported exactly once, got: {logs}"
        );

        // Sub-case 3: the node reports no host ID at all (Cassandra / older ScyllaDB) - this must
        // not produce any log noise.
        proxy.running_nodes[0].change_request_rules(Some(make_rules(None)));
        let logs = handle_connection(&mut refiller).await;
        assert!(
            logs.is_empty(),
            "a node that reports no host ID must not be logged about, got: {logs}"
        );

        // Sub-case 4: a connection that must first switch keyspace travels through
        // `handle_ready_connection` twice, so the report must not be duplicated.
        refiller.current_keyspace =
            Some(VerifiedKeyspaceName::new("keyspace".to_owned(), false).unwrap());
        proxy.running_nodes[0].change_request_rules(Some({
            let mut rules = make_rules(Some(other_host_id));
            rules.push(RequestRule(
                Condition::RequestOpcode(RequestOpcode::Query),
                RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                    ResponseFrame::new(
                        frame.params.for_response(),
                        ResponseOpcode::Result,
                        Bytes::from_static(b"\0\0\0\x03\0\x08keyspace"),
                    )
                })),
            ));
            rules
        }));
        let (connection, error_receiver) = open_connection(&endpoint, None, &connection_config)
            .await
            .unwrap();
        let capture = CapturedLogs::default();
        capturing_errors(&capture, || {
            refiller.handle_ready_connection(OpenedConnectionEvent {
                sharding_generation: Arc::clone(&refiller.sharding_generation),
                result: Ok((connection, error_receiver)),
                requested_shard: None,
                keyspace_name: None,
            })
        });
        // The first pass only started the keyspace switch, so nothing is verified yet.
        assert!(
            capture.text().is_empty(),
            "the keyspace switch must not report anything on its own, got: {}",
            capture.text()
        );
        let evt = refiller.ready_connections.next().await.unwrap();
        capturing_errors(&capture, || refiller.handle_ready_connection(evt));
        let logs = capture.text();
        assert_eq!(
            logs.lines().count(),
            1,
            "a keyspace-bound connection must be reported exactly once, got: {logs}"
        );

        match proxy.finish().await {
            Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => {}
            Err(err) => panic!("{err}"),
        }
        drop(refiller);
    }
}
