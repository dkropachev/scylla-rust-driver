use crate::actions::{EvaluationContext, RequestRule, ResponseRule};
use crate::errors::{DoorkeeperError, NodeBuildError, ProxyError, WorkerError};
use crate::frame::{
    self, FrameOpcode, FrameParams, RequestFrame, ResponseFrame, ResponseOpcode,
    read_response_frame, write_frame,
};
use crate::prepared_statements::{ConnectionPreparedStatements, PreparedStatements};
use crate::{RequestOpcode, TargetShard, proxy_protocol};
use bytes::Bytes;
pub(crate) use compression::no_compression;
use itertools::Either;
use scylla_cql::frame::types::read_string_multimap;
use std::collections::HashMap;
use std::env::VarError;
use std::fmt::Display;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, error, info, trace, warn};

// The running handle owns the only sender. Dropping it also cancels
// doorkeepers still discovering shards and workers created during shutdown.
type TerminateNotifier = tokio::sync::watch::Receiver<()>;
type TerminateSignaler = tokio::sync::watch::Sender<()>;

/// Poll the stop condition first, including when both futures are ready.
#[cpp_contracts_macros::contract(ensures(true))]
async fn until_stopped<T>(stop: impl Future, work: impl Future<Output = T>) -> Option<T> {
    use futures::future::{Either, select};
    match select(std::pin::pin!(stop), std::pin::pin!(work)).await {
        Either::Left(_) => None,
        Either::Right((value, _)) => Some(value),
    }
}

// Used to tell all proxy workers working on same connection to stop when
// a rule being applied has connection drop set, or when the driver or the node
// disconnects.
type ConnectionCloseNotifier = tokio::sync::broadcast::Receiver<()>;
type ConnectionCloseSignaler = tokio::sync::broadcast::Sender<()>;

// Used to gather errors from all proxy workers and propagate them to the proxy user,
// returning the first of them from [RunningProxy::finish()].
type ErrorPropagator = mpsc::UnboundedSender<ProxyError>;
type ErrorSink = mpsc::UnboundedReceiver<ProxyError>;

static HARDCODED_OPTIONS_PARAMS: FrameParams = FrameParams {
    flags: 0,
    version: 0x04,
    stream: 0,
};

/// Specifies proxy's behaviour regarding shard awareness.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Copy, Debug)]
pub enum ShardAwareness {
    /// Acts as if the connection was made to the shard-unaware port.
    Unaware,
    /// The first time the driver attempts to connect to the particular node (through proxy),
    /// the related node is first queried on a temporary connection for its number of shards,
    /// and only then establishes another connection for the driver's real communication with the node.
    /// If the queried node does not provide sharding info (e.g. in case of a Cassandra node),
    /// then this mode behaves as Unaware.
    QueryNode,
    /// Binds to a port congruent to the driver's port modulo the shard count.
    /// A zero shard count is rejected by [Proxy::run].
    FixedNum(u16),
}

impl ShardAwareness {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn is_aware(&self) -> bool {
        !matches!(self, Self::Unaware)
    }
}

/// Node can be either Real (truly backed by a Scylla node) or Simulated
/// (driver believes it's real, but we merely simulate it with the proxy).
/// In Simulated mode, no node address is provided and proxy does not attempt
/// to establish connection with a Scylla node.
///
/// For Real node, all workers are created, so such frame flow is possible:
/// [driver] -> receiver_from_driver -> requests_processor -> sender_to_cluster -> [node] (ordinary request flow)
///                                        |                    /\
///     (forging response) ++--------------+      +-------------++ (forging request)
///                        \/                     |
/// [driver] <- sender_to_driver <- response_processor <- receiver_from_cluster <- [node] (ordinary response flow)
///
/// For Simulated node, it looks like this:
/// [driver] -> receiver_from_driver -> requests_processor -+
///                                                         |   (forging response)
/// [driver] <- sender_to_driver <--------------------------+
///
/// For Real node, the default reaction to a frame is to pass it to its intended addresse.
/// For Simulated node, the default reaction to a request is to drop it.
enum NodeType {
    Real {
        real_addr: SocketAddr,
        shard_awareness: ShardAwareness,
        response_rules: Option<Vec<ResponseRule>>,
    },
    Simulated,
}

pub struct Node {
    proxy_addr: SocketAddr,
    proxy_protocol: bool,
    request_rules: Option<Vec<RequestRule>>,
    node_type: NodeType,
}

impl Node {
    /// Creates an abstract node that is backed by a real Scylla node.
    #[cpp_contracts_macros::contract(ensures(result.proxy_addr == proxy_addr && result.request_rules == request_rules))]
    pub fn new(
        real_addr: SocketAddr,
        proxy_addr: SocketAddr,
        shard_awareness: ShardAwareness,
        request_rules: Option<Vec<RequestRule>>,
        response_rules: Option<Vec<ResponseRule>>,
    ) -> Self {
        Self {
            proxy_addr,
            proxy_protocol: false,
            request_rules,
            node_type: NodeType::Real {
                real_addr,
                shard_awareness,
                response_rules,
            },
        }
    }

    /// Creates a simulated node that is not backed by any real Scylla node.
    #[cpp_contracts_macros::contract(ensures(result.proxy_addr == proxy_addr && result.request_rules == request_rules))]
    pub fn new_dry_mode(proxy_addr: SocketAddr, request_rules: Option<Vec<RequestRule>>) -> Self {
        Self {
            proxy_addr,
            proxy_protocol: false,
            request_rules,
            node_type: NodeType::Simulated,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn builder() -> NodeBuilder {
        NodeBuilder {
            real_addr: None,
            proxy_addr: None,
            proxy_protocol: false,
            shard_awareness: None,
            request_rules: None,
            response_rules: None,
        }
    }
}

pub struct NodeBuilder {
    real_addr: Option<SocketAddr>,
    proxy_addr: Option<SocketAddr>,
    proxy_protocol: bool,
    shard_awareness: Option<ShardAwareness>,
    request_rules: Option<Vec<RequestRule>>,
    response_rules: Option<Vec<ResponseRule>>,
}

impl NodeBuilder {
    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub fn real_address(mut self, real_addr: SocketAddr) -> Self {
        self.real_addr = Some(real_addr);
        self
    }

    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub fn proxy_address(mut self, proxy_addr: SocketAddr) -> Self {
        self.proxy_addr = Some(proxy_addr);
        self
    }

    /// Makes the node expect a PROXY protocol v2 header at the start of each driver connection,
    /// as sent by a load balancer in front of it. The client address from the header then
    /// stands for the driver's address; in particular, shard awareness preserves its port.
    #[cpp_contracts_macros::contract(ensures(result == self && result.proxy_protocol == proxy_protocol))]
    pub fn proxy_protocol(mut self, proxy_protocol: bool) -> Self {
        self.proxy_protocol = proxy_protocol;
        self
    }

    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub fn shard_awareness(mut self, shard_awareness: ShardAwareness) -> Self {
        self.shard_awareness = Some(shard_awareness);
        self
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn request_rules(mut self, request_rules: Vec<RequestRule>) -> Self {
        self.request_rules = Some(request_rules);
        self
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn response_rules(mut self, response_rules: Vec<ResponseRule>) -> Self {
        self.response_rules = Some(response_rules);
        self
    }

    /// Builds a real node. Both addresses and the shard policy are required.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn build(self) -> Result<Node, NodeBuildError> {
        Ok(Node {
            proxy_addr: self.proxy_addr.ok_or(NodeBuildError::MissingProxyAddress)?,
            proxy_protocol: self.proxy_protocol,
            request_rules: self.request_rules,
            node_type: NodeType::Real {
                real_addr: self.real_addr.ok_or(NodeBuildError::MissingRealAddress)?,
                shard_awareness: self
                    .shard_awareness
                    .ok_or(NodeBuildError::MissingShardPolicy)?,
                response_rules: self.response_rules,
            },
        })
    }

    /// Builds a simulated node. Only the proxy address is required.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn build_dry_mode(self) -> Result<Node, NodeBuildError> {
        Ok(Node {
            proxy_addr: self.proxy_addr.ok_or(NodeBuildError::MissingProxyAddress)?,
            proxy_protocol: self.proxy_protocol,
            request_rules: self.request_rules,
            node_type: NodeType::Simulated,
        })
    }
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Copy)]
struct DisplayableRealAddrOption(Option<SocketAddr>);
impl Display for DisplayableRealAddrOption {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(addr) = self.0 {
            write!(f, "{addr}")
        } else {
            write!(f, "<dry mode>")
        }
    }
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Copy)]
struct DisplayableShard(Option<TargetShard>);
impl Display for DisplayableShard {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(shard) = self.0 {
            write!(f, "shard {shard}")
        } else {
            write!(f, "unknown shard")
        }
    }
}

enum InternalNode {
    Real {
        real_addr: SocketAddr,
        proxy_addr: SocketAddr,
        proxy_protocol: bool,
        shard_awareness: ShardAwareness,
        request_rules: Arc<Mutex<Vec<RequestRule>>>,
        response_rules: Arc<Mutex<Vec<ResponseRule>>>,
    },
    Simulated {
        proxy_addr: SocketAddr,
        proxy_protocol: bool,
        request_rules: Arc<Mutex<Vec<RequestRule>>>,
    },
}

impl InternalNode {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn proxy_addr(&self) -> SocketAddr {
        match *self {
            InternalNode::Real { proxy_addr, .. } => proxy_addr,
            InternalNode::Simulated { proxy_addr, .. } => proxy_addr,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    fn proxy_protocol(&self) -> bool {
        match *self {
            InternalNode::Real { proxy_protocol, .. } => proxy_protocol,
            InternalNode::Simulated { proxy_protocol, .. } => proxy_protocol,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    fn real_addr(&self) -> Option<SocketAddr> {
        match *self {
            InternalNode::Real { real_addr, .. } => Some(real_addr),
            InternalNode::Simulated { .. } => None,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    fn request_rules(&self) -> &Arc<Mutex<Vec<RequestRule>>> {
        match self {
            InternalNode::Real { request_rules, .. } => request_rules,
            InternalNode::Simulated { request_rules, .. } => request_rules,
        }
    }
}

impl From<Node> for InternalNode {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from(node: Node) -> Self {
        match node.node_type {
            NodeType::Real {
                real_addr,
                shard_awareness,
                response_rules,
            } => InternalNode::Real {
                real_addr,
                proxy_addr: node.proxy_addr,
                proxy_protocol: node.proxy_protocol,
                shard_awareness,
                request_rules: node
                    .request_rules
                    .map(|rules| Arc::new(Mutex::new(rules)))
                    .unwrap_or_default(),
                response_rules: response_rules
                    .map(|rules| Arc::new(Mutex::new(rules)))
                    .unwrap_or_default(),
            },
            NodeType::Simulated => InternalNode::Simulated {
                proxy_addr: node.proxy_addr,
                proxy_protocol: node.proxy_protocol,
                request_rules: node
                    .request_rules
                    .map(|rules| Arc::new(Mutex::new(rules)))
                    .unwrap_or_default(),
            },
        }
    }
}

pub struct ProxyBuilder {
    nodes: Vec<Node>,
}

impl ProxyBuilder {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn with_node(mut self, node: Node) -> ProxyBuilder {
        self.nodes.push(node);
        self
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn build(self) -> Proxy {
        Proxy::new(self.nodes)
    }
}

pub struct Proxy {
    nodes: Vec<InternalNode>,
}

impl Proxy {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(nodes: impl IntoIterator<Item = Node>) -> Self {
        Proxy {
            nodes: nodes.into_iter().map(|node| node.into()).collect(),
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn builder() -> ProxyBuilder {
        ProxyBuilder { nodes: vec![] }
    }

    /// Build a translation map based on provided proxy and node addresses.
    /// The map can be passed to `Session` `address_translator()` to ensure
    /// that the driver contacts the nodes through the proxy (and not directly).
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub fn translation_map(&self) -> HashMap<SocketAddr, SocketAddr> {
        let mut translation_map = HashMap::new();
        for node in self.nodes.iter() {
            if let &InternalNode::Real {
                real_addr,
                proxy_addr,
                ..
            } = node
            {
                translation_map.insert(real_addr, proxy_addr);
                let shard_aware_real_addr = SocketAddr::new(real_addr.ip(), 19042);
                translation_map.insert(shard_aware_real_addr, proxy_addr);
            }
        }
        translation_map
    }

    /// Runs the [Proxy], i.e. makes it ready for accepting drivers' connections.
    /// Returns a [RunningProxy] handle that can be used to stop the proxy or change the rules.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub async fn run(self) -> Result<RunningProxy, DoorkeeperError> {
        let (terminate_signaler, terminate_notifier) = tokio::sync::watch::channel(());

        let (error_propagator, error_sink) = mpsc::unbounded_channel();
        let prepared_statements = PreparedStatements::default();
        let (addresses_and_doorkeepers, running_nodes): (Vec<_>, Vec<RunningNode>) = self
            .nodes
            .into_iter()
            .map(|node| {
                let cc_event_sender = Arc::new(Mutex::new(HashMap::new()));
                let running = {
                    let (request_rules, response_rules) = match node {
                        InternalNode::Real {
                            ref request_rules,
                            ref response_rules,
                            ..
                        } => (request_rules, Some(response_rules)),
                        InternalNode::Simulated {
                            ref request_rules, ..
                        } => (request_rules, None),
                    };
                    RunningNode {
                        request_rules: request_rules.clone(),
                        response_rules: response_rules.cloned(),
                        cc_event_sender: cc_event_sender.clone(),
                    }
                };
                let proxy_addr = node.proxy_addr();
                let doorkeeper = {
                    Doorkeeper::spawn(
                        node,
                        terminate_notifier.clone(),
                        error_propagator.clone(),
                        cc_event_sender,
                        prepared_statements.clone(),
                    )
                };
                let address_and_doorkeeper = async move { Ok((proxy_addr, doorkeeper.await?)) };
                (address_and_doorkeeper, running)
            })
            .unzip();

        let mut duplex_submitter_map = HashMap::new();
        for address_and_doorkeeper in addresses_and_doorkeepers {
            let (proxy_addr, duplex_submitter) = address_and_doorkeeper.await?; // await doorkeeper creation, including binding to a socket
            duplex_submitter_map.insert(proxy_addr, duplex_submitter);
        }

        let transport_factory = Arc::new(TransportFactory {
            duplex_submitter_map,
        });

        Ok(RunningProxy {
            terminate_signaler,
            running_nodes,
            error_sink,
            transport_factory,
        })
    }
}

/// Creates [`DuplexStream`]s that directly connect to the associated proxy's
/// nodes.
///
/// This is an alternative method of establishing a transport layer connection
/// to the proxy nodes. The purpose of this alternative method is to allow
/// writing tests that use tokio's paused time feature. The advantage of using
/// a channel is that, when some data is sent on the channel, the waiting
/// task will be immediately notified and scheduled for execution. For
/// system sockets this is not guaranteed and the receiving task may be
/// notified after a real-time delay, which can trick tokio's timer auto-advance
/// and make it move the time forward, even if the task on the receiving
/// side would have been notified earlier in a real scenario.
pub struct TransportFactory {
    duplex_submitter_map: HashMap<SocketAddr, UnboundedSender<(DuplexStream, SocketAddr)>>,
}

impl TransportFactory {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn connect(
        &self,
        connect_address: SocketAddr,
        source_ip: Option<IpAddr>,
        source_port: Option<u16>,
    ) -> Result<tokio::io::DuplexStream, std::io::Error> {
        let sender = self
            .duplex_submitter_map
            .get(&connect_address)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::HostUnreachable,
                    format!("No host under address {connect_address}"),
                )
            })?;

        let source_ip = source_ip.unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let source_port = source_port.unwrap_or_else(|| rand::random_range(49152..=65535));
        let source_address = SocketAddr::from((source_ip, source_port));

        let (duplex1, duplex2) = tokio::io::duplex(8 * 1024);
        sender.send((duplex2, source_address)).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                format!("The proxy node {connect_address} no longer accepts connections"),
            )
        })?;
        Ok(duplex1)
    }
}

/// A handle that can be used to change the rules regarding the particular node.
pub struct RunningNode {
    request_rules: Arc<Mutex<Vec<RequestRule>>>,
    response_rules: Option<Arc<Mutex<Vec<ResponseRule>>>>,

    /// Senders to the driver-facing sockets of all control connections (those
    /// that sent REGISTER). Keyed by `connection_no` so that each connection
    /// can be individually removed on close without affecting others.
    ///
    /// Populated by `request_processor` when it sees a REGISTER frame,
    /// entries removed when the corresponding connection closes.
    ///
    /// Used by [`inject_event_to_cc`](Self::inject_event_to_cc) to push
    /// unsolicited EVENT frames to every registered control connection.
    cc_event_sender: Arc<Mutex<HashMap<usize, mpsc::UnboundedSender<ResponseFrame>>>>,
}

// These locks protect plain containers. Recover their contents after a
// worker unwinds and release the guard before dropping replaced callbacks.
#[cpp_contracts_macros::contract(ensures(true))]
fn lock_state<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cpp_contracts_macros::contract(ensures(true))]
fn replace_rules<T>(lock: &Mutex<Vec<T>>, rules: Vec<T>) {
    let old = std::mem::replace(&mut *lock_state(lock), rules);
    drop(old);
}

impl RunningNode {
    /// Replaces the previous request rules with the new ones.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn change_request_rules(&mut self, rules: Option<Vec<RequestRule>>) {
        replace_rules(&self.request_rules, rules.unwrap_or_default());
    }

    /// Adds new request rules to the end of the list (so with lowest priority)
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn append_request_rules(&mut self, mut rules: Vec<RequestRule>) {
        lock_state(&self.request_rules).append(&mut rules);
    }

    /// Adds new request rules to the beginning of the list (so with highest priority)
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn prepend_request_rules(&mut self, rules: Vec<RequestRule>) {
        let mut new_rules = rules;
        let mut old_rules_guard = lock_state(&self.request_rules);
        new_rules.append(&mut *old_rules_guard);
        *old_rules_guard = new_rules;
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn response_rules(&self) -> Result<&Mutex<Vec<ResponseRule>>, ProxyError> {
        self.response_rules
            .as_deref()
            .ok_or(ProxyError::SimulatedNode)
    }

    /// Replaces response rules, or returns an error for a simulated node.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn change_response_rules(
        &mut self,
        rules: Option<Vec<ResponseRule>>,
    ) -> Result<(), ProxyError> {
        replace_rules(self.response_rules()?, rules.unwrap_or_default());
        Ok(())
    }

    /// Appends low-priority rules, or returns an error for a simulated node.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn append_response_rules(
        &mut self,
        mut rules: Vec<ResponseRule>,
    ) -> Result<(), ProxyError> {
        lock_state(self.response_rules()?).append(&mut rules);
        Ok(())
    }

    /// Prepends high-priority rules, or returns an error for a simulated node.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn prepend_response_rules(
        &mut self,
        mut rules: Vec<ResponseRule>,
    ) -> Result<(), ProxyError> {
        let mut old = lock_state(self.response_rules()?);
        rules.append(&mut old);
        *old = rules;
        Ok(())
    }

    /// Injects a CQL EVENT frame into all registered control connections.
    ///
    /// Builds an EVENT frame (stream = −1, flags = 0, opcode = Event) with the
    /// supplied `body`. Each call snapshots the registered connections before
    /// sending. New registrations take effect on the next call. Closing a
    /// connection during delivery can still cause the send to fail.
    ///
    /// Returns `true` if the frame was successfully enqueued to at least one
    /// control connection, `false` if no control connections are currently
    /// registered or all sends failed.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn inject_event_to_cc(&self, body: Bytes) -> bool {
        // Sending can wake a receiver immediately. It must be able to
        // register or retire a connection while this call is in progress.
        let senders = lock_state(&self.cc_event_sender).clone();
        let mut any_sent = false;
        for (connection, tx) in senders {
            let frame = ResponseFrame::new(
                FrameParams {
                    version: 4,
                    flags: 0,
                    stream: -1,
                }
                .for_response(),
                ResponseOpcode::Event,
                body.clone(),
            );
            if tx.send(frame).is_ok() {
                any_sent = true;
            } else {
                // Another registration may already own the same number.
                let mut current = lock_state(&self.cc_event_sender);
                if current
                    .get(&connection)
                    .is_some_and(|registered| registered.same_channel(&tx))
                {
                    current.remove(&connection);
                }
            }
        }
        any_sent
    }
}

/// A handle that can be used to stop the proxy or change the rules.
pub struct RunningProxy {
    terminate_signaler: TerminateSignaler,
    pub running_nodes: Vec<RunningNode>,
    error_sink: ErrorSink,
    transport_factory: Arc<TransportFactory>,
}

impl RunningProxy {
    /// Disables all the rules in the proxy, effectively making it a pass-through-only proxy.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub fn turn_off_rules(&mut self) {
        for (request_rules, response_rules) in self
            .running_nodes
            .iter_mut()
            .map(|node| (&node.request_rules, &node.response_rules))
        {
            replace_rules(request_rules, Vec::new());
            if let Some(response_rules) = response_rules {
                replace_rules(response_rules, Vec::new());
            }
        }
    }

    /// Attempts to fetch the first error that has occurred in proxy since last check.
    /// If no errors occurred, returns Ok(()).
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn sanity_check(&mut self) -> Result<(), ProxyError> {
        match self.error_sink.try_recv() {
            Ok(err) => Err(err),
            Err(TryRecvError::Empty) => Ok(()),
            Err(TryRecvError::Disconnected) => {
                // As we haven't awaited finish of all workers yet, there must be a faulty case without proper error handling.
                Err(ProxyError::SanityCheckFailure)
            }
        }
    }

    /// Waits until an error occurs in proxy. If proxy finishes with no errors occurred, returns Err(()).
    #[cpp_contracts_macros::contract(ensures(true))]
    pub async fn wait_for_error(&mut self) -> Option<ProxyError> {
        self.error_sink.recv().await
    }

    /// Returns the [`TransportFactory`] object associated with the proxy.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn transport_factory(&self) -> Arc<TransportFactory> {
        Arc::clone(&self.transport_factory)
    }

    /// Requests termination of all proxy workers and awaits its completion.
    /// Returns the first error that occurred in proxy.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub async fn finish(mut self) -> Result<(), ProxyError> {
        drop(self.terminate_signaler);
        // Each worker, including delayed rule actions, owns a sender until
        // its work is complete. Drain all failures before returning the first.
        let mut first = None;
        while let Some(error) = self.error_sink.recv().await {
            first.get_or_insert(error);
        }
        info!("All workers have finished.");
        first.map_or(Ok(()), Err)
    }
}

/// Backlog of the sockets listening for driver's connections.
///
/// The backlog of `TcpListener::bind` is 128. Connection attempts that do not fit
/// in it are dropped, and the client retries them only after a second, which slows
/// down tests opening many connections at once.
const LISTEN_BACKLOG: u32 = 1024;

/// Like `TcpListener::bind`, but listens with [`LISTEN_BACKLOG`].
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn bind_listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => TcpSocket::new_v4(),
        SocketAddr::V6(_) => TcpSocket::new_v6(),
    }?;
    // Like `TcpListener::bind` does.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(LISTEN_BACKLOG)
}

/// A worker corresponding to a particular node. It listens in a loop for driver's connections
/// on specified proxy bind address, respects ports regarding advanced shard-awareness (if set),
/// to this end obtaining number of shards from the node (if set), then establishes connection
/// to the node, spawns workers for this connection and continues to listen.
struct Doorkeeper {
    node: InternalNode,
    listener: TcpListener,
    terminate_notifier: TerminateNotifier,
    shards_count: Option<u16>,
    error_propagator: ErrorPropagator,
    cc_event_sender: Arc<Mutex<HashMap<usize, mpsc::UnboundedSender<ResponseFrame>>>>,
    prepared_statements: PreparedStatements,
    duplex_receiver: UnboundedReceiver<(DuplexStream, SocketAddr)>,
    // The other side of the `duplex_receiver`. Not used directly by the doorkeeper
    // but kept as a field in order to keep `duplex_receiver` open which allows
    // to simplify some logic and not care about it getting closed.
    _duplex_submitter: UnboundedSender<(DuplexStream, SocketAddr)>,
}

impl Doorkeeper {
    #[cpp_contracts_macros::contract(ensures(true))]
    async fn spawn(
        node: InternalNode,
        terminate_notifier: TerminateNotifier,
        error_propagator: ErrorPropagator,
        cc_event_sender: Arc<Mutex<HashMap<usize, mpsc::UnboundedSender<ResponseFrame>>>>,
        prepared_statements: PreparedStatements,
    ) -> Result<UnboundedSender<(DuplexStream, SocketAddr)>, DoorkeeperError> {
        if matches!(
            node,
            InternalNode::Real {
                shard_awareness: ShardAwareness::FixedNum(0),
                ..
            }
        ) {
            return Err(DoorkeeperError::ObtainingShardNumberGotZero);
        }
        let listener = bind_listener(node.proxy_addr())
            .map_err(|err| DoorkeeperError::DriverConnectionAttempt(node.proxy_addr(), err))?;

        if let InternalNode::Real {
            shard_awareness,
            real_addr,
            ..
        } = node
        {
            info!(
                "Spawned a {} doorkeeper for pair real:{} - proxy:{}.",
                if shard_awareness.is_aware() {
                    "shard-aware"
                } else {
                    "shard-unaware"
                },
                real_addr,
                node.proxy_addr(),
            );
        } else {
            info!(
                "Spawned a dry-mode doorkeeper for proxy:{}.",
                node.proxy_addr(),
            )
        };

        let (duplex_submitter, duplex_receiver) = mpsc::unbounded_channel();
        let doorkeeper = Doorkeeper {
            shards_count: None, // temporarily, until Doorkeeper examines its ShardAwareness
            node,
            listener,
            terminate_notifier,
            error_propagator,
            cc_event_sender,
            prepared_statements,
            duplex_receiver,
            _duplex_submitter: duplex_submitter.clone(),
        };
        crate::spawn(doorkeeper.run());
        Ok(duplex_submitter)
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn run(mut self) {
        let mut stop = self.terminate_notifier.clone();
        if until_stopped(stop.changed(), self.update_shards_count())
            .await
            .is_none()
        {
            return;
        }
        let mut connection_no: usize = 0;
        while let Some(result) =
            until_stopped(stop.changed(), self.accept_connection(connection_no)).await
        {
            if let Err(err) = result {
                error!(
                    "Error in doorkeeper with addr {} for node {}: {}",
                    self.node.proxy_addr(),
                    DisplayableRealAddrOption(self.node.real_addr()),
                    err
                );
                let _ = self.error_propagator.send(err.into());
                break;
            }
            let Some(next) = connection_no.checked_add(1) else {
                let _ = self
                    .error_propagator
                    .send(DoorkeeperError::ConnectionLimit.into());
                break;
            };
            connection_no = next;
        }
        debug!(
            "Doorkeeper exits: proxy {}, node {}.",
            self.node.proxy_addr(),
            DisplayableRealAddrOption(self.node.real_addr())
        );
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn update_shards_count(&mut self) {
        if let InternalNode::Real {
            real_addr,
            shard_awareness,
            ..
        } = self.node
        {
            self.shards_count = match shard_awareness {
                ShardAwareness::Unaware => None,
                ShardAwareness::FixedNum(shards_num) => Some(shards_num),
                ShardAwareness::QueryNode => match self.obtain_shards_count(real_addr).await {
                    Ok(shards) => Some(shards),
                    // If a node offers no sharding info, change proxy ShardAwareness to Unaware.
                    Err(DoorkeeperError::ObtainingShardNumberNoShardInfo) => {
                        info!(
                            "Doorkeeper with addr {} found no shard info in node {}; falling back to ShardAwareness::Unaware",
                            self.node.proxy_addr(),
                            DisplayableRealAddrOption(self.node.real_addr()),
                        );
                        None
                    }
                    Err(e) => {
                        error!(
                            "Error in doorkeeper with addr {} while querying shard info from node {}: {}",
                            self.node.proxy_addr(),
                            DisplayableRealAddrOption(self.node.real_addr()),
                            e
                        );
                        None
                    }
                },
            }
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn spawn_workers(
        &mut self,
        driver_addr: SocketAddr,
        connection_no: usize,
        driver_read: impl AsyncRead + Send + Unpin + 'static,
        driver_write: impl AsyncWrite + Send + Unpin + 'static,
        cluster: Option<(TcpStream, Arc<Mutex<Vec<ResponseRule>>>)>,
        shard: Option<TargetShard>,
    ) {
        // The receivers are spawned last, after all other workers have subscribed
        // to `connection_close_tx`: a close signal originates from them (directly,
        // or from the frames they pass on), and a later subscriber would miss it.
        let (connection_close_tx, _) = broadcast::channel::<()>(2);
        let new_worker = || ProxyWorker {
            terminate_notifier: self.terminate_notifier.clone(),
            connection_close_notifier: connection_close_tx.subscribe(),
            error_propagator: self.error_propagator.clone(),
            driver_addr,
            real_addr: self.node.real_addr(),
            proxy_addr: self.node.proxy_addr(),
            shard,
        };

        let (tx_request, rx_request) = mpsc::unbounded_channel::<RequestFrame>();
        let (tx_response, rx_response) = mpsc::unbounded_channel::<ResponseFrame>();
        let (tx_cluster, rx_cluster) = mpsc::unbounded_channel::<RequestFrame>();
        let (tx_driver, rx_driver) = mpsc::unbounded_channel::<ResponseFrame>();
        let event_register_flag = Arc::new(AtomicBool::new(false));
        let prepared_statements = self.prepared_statements.for_new_connection();

        let (
            compression_writer_request_processor,
            compression_reader_receiver_from_driver,
            compression_reader_receiver_from_cluster,
            compression_reader_sender_to_driver,
            compression_reader_sender_to_cluster,
        ) = compression::make_compression_infra();

        {
            let worker = new_worker();
            let conn_close_sub = connection_close_tx.subscribe();
            let term_sub = self.terminate_notifier.clone();
            crate::spawn(async move {
                worker
                    .sender_to_driver(
                        driver_write,
                        rx_driver,
                        conn_close_sub,
                        term_sub,
                        compression_reader_sender_to_driver,
                    )
                    .await;
            });
        }
        {
            let worker = new_worker();
            let request_rules = Arc::clone(self.node.request_rules());
            let conn_close = connection_close_tx.clone();
            let event_flag = Arc::clone(&event_register_flag);
            let prepared_statements = prepared_statements.clone();
            let tx_driver_clone = tx_driver.clone();
            let tx_cluster_clone = tx_cluster.clone();
            let cc_sender = Arc::clone(&self.cc_event_sender);
            crate::spawn(async move {
                worker
                    .request_processor(
                        rx_request,
                        tx_driver_clone,
                        tx_cluster_clone,
                        connection_no,
                        request_rules,
                        conn_close,
                        event_flag,
                        prepared_statements,
                        compression_writer_request_processor,
                        cc_sender,
                    )
                    .await;
            });
        }
        if let Some((cluster_stream, response_rules)) = cluster {
            let (cluster_read, cluster_write) = cluster_stream.into_split();
            {
                let worker = new_worker();
                let conn_close_sub = connection_close_tx.subscribe();
                let term_sub = self.terminate_notifier.clone();
                crate::spawn(async move {
                    worker
                        .sender_to_cluster(
                            cluster_write,
                            rx_cluster,
                            conn_close_sub,
                            term_sub,
                            compression_reader_sender_to_cluster,
                        )
                        .await;
                });
            }
            {
                let worker = new_worker();
                let conn_close = connection_close_tx.clone();
                let event_flag = Arc::clone(&event_register_flag);
                let prepared_statements = prepared_statements.clone();
                crate::spawn(async move {
                    worker
                        .response_processor(
                            rx_response,
                            tx_driver,
                            tx_cluster,
                            connection_no,
                            response_rules,
                            conn_close,
                            event_flag,
                            prepared_statements,
                        )
                        .await;
                });
            }
            {
                let worker = new_worker();
                let conn_close = connection_close_tx.clone();
                crate::spawn(async move {
                    worker
                        .receiver_from_cluster(
                            cluster_read,
                            tx_response,
                            conn_close,
                            compression_reader_receiver_from_cluster,
                        )
                        .await;
                });
            }
        }
        {
            let worker = new_worker();
            let conn_close = connection_close_tx.clone();
            crate::spawn(async move {
                worker
                    .receiver_from_driver(
                        driver_read,
                        tx_request,
                        conn_close,
                        compression_reader_receiver_from_driver,
                    )
                    .await;
            });
        }
        debug!(
            "Doorkeeper with addr {} of node {} spawned workers.",
            self.node.proxy_addr(),
            DisplayableRealAddrOption(self.node.real_addr())
        );
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn accept_connection(&mut self, connection_no: usize) -> Result<(), DoorkeeperError> {
        let (driver_stream, driver_addr) = self.make_driver_stream(connection_no).await?;
        let (cluster_stream, shard) = match self.node {
            InternalNode::Real {
                real_addr,
                ref response_rules,
                ..
            } => {
                let rules = Arc::clone(response_rules);
                let (cluster_stream, shard) =
                    self.make_cluster_stream(driver_addr, real_addr).await?;
                (Some((cluster_stream, rules)), shard)
            }
            InternalNode::Simulated { .. } => (None, None),
        };

        let (driver_read, driver_write): (
            Box<dyn AsyncRead + Send + Unpin + 'static>,
            Box<dyn AsyncWrite + Send + Unpin + 'static>,
        ) = driver_stream
            .map_either(TcpStream::into_split, tokio::io::split)
            .either(
                |(l, r)| (Box::new(l) as _, Box::new(r) as _),
                |(l, r)| (Box::new(l) as _, Box::new(r) as _),
            );

        self.spawn_workers(
            driver_addr,
            connection_no,
            driver_read,
            driver_write,
            cluster_stream,
            shard,
        )
        .await;

        Ok(())
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn make_driver_stream(
        &mut self,
        connection_no: usize,
    ) -> Result<(Either<TcpStream, DuplexStream>, SocketAddr), DoorkeeperError> {
        // Alternate polling priority so that neither source can starve the other.
        let tcp = std::pin::pin!(self.listener.accept());
        let duplex = std::pin::pin!(self.duplex_receiver.recv());
        let incoming = if connection_no & 1 == 0 {
            match futures::future::select(tcp, duplex).await {
                futures::future::Either::Left((v, _)) => Either::Left(v),
                futures::future::Either::Right((v, _)) => Either::Right(v),
            }
        } else {
            match futures::future::select(duplex, tcp).await {
                futures::future::Either::Left((v, _)) => Either::Right(v),
                futures::future::Either::Right((v, _)) => Either::Left(v),
            }
        };
        let driver_connection_error =
            |err| DoorkeeperError::DriverConnectionAttempt(self.node.proxy_addr(), err);
        let (driver_stream, driver_addr) = match incoming {
            Either::Left(v) => {
                let (mut stream, mut addr) = v.map_err(driver_connection_error)?;
                stream.set_nodelay(true).map_err(driver_connection_error)?;
                if self.node.proxy_protocol() {
                    addr = proxy_protocol::read_header(&mut stream)
                        .await
                        .map_err(driver_connection_error)?;
                }
                (Either::Left(stream), addr)
            }
            Either::Right(Some((duplex, addr))) => (Either::Right(duplex), addr),
            Either::Right(None) => {
                return Err(driver_connection_error(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "duplex connection channel closed",
                )));
            }
        };
        info!(
            "Connected driver from {} to {}, connection no={}.",
            driver_addr,
            self.node.proxy_addr(),
            connection_no
        );
        Ok((driver_stream, driver_addr))
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn make_cluster_stream(
        &mut self,
        driver_addr: SocketAddr,
        real_addr: SocketAddr,
    ) -> Result<(TcpStream, Option<TargetShard>), DoorkeeperError> {
        let mut cluster_stream = if let Some(shards) = self.shards_count {
            let (socket, mut desired_addr) =
                open_shard_aware_socket_to_real_node(real_addr, driver_addr.port())
                    .map_err(DoorkeeperError::SocketCreate)?;

            let shards = std::num::NonZeroU16::new(shards)
                .ok_or(DoorkeeperError::ObtainingShardNumberGotZero)?;
            let port = shard_ports(driver_addr.port(), shards)
                .find(|&port| {
                    desired_addr.set_port(port);
                    socket.bind(desired_addr).is_ok()
                })
                .ok_or(DoorkeeperError::NoMorePorts)?;
            let stream = socket.connect(real_addr).await;
            if let Ok(ok) = &stream {
                info!(
                    "Connected to the cluster from {:?} at {}, intended shard {}.",
                    ok.local_addr(),
                    real_addr,
                    port % shards
                );
            }
            stream
        } else {
            let stream = TcpStream::connect(real_addr).await;
            if stream.is_ok() {
                info!("Connected to the cluster at {}.", real_addr);
            }
            stream
        }
        .map_err(|err| DoorkeeperError::NodeConnectionAttempt(real_addr, err))?;
        // Without this, Nagle's algorithm together with the peer's delayed ACK
        // can hold back a frame for ~40 ms, which adds up to seconds over a session.
        cluster_stream
            .set_nodelay(true)
            .map_err(|err| DoorkeeperError::NodeConnectionAttempt(real_addr, err))?;

        // If ShardAwareness is aware (QueryNode or FixedNum variants) and the
        // proxy succeeded to know the shards count (in FixedNum we get it for
        // free, in QueryNode the initial Options query succeeded and Supported
        // contained SCYLLA_SHARDS_NUM), then upon opening each connection to the
        // node, the proxy issues another Options requests and acknowledges the
        // shard it got connected to.
        let shard = if self.shards_count.is_some() {
            self.obtain_shard_number(real_addr, &mut cluster_stream)
                .await?
        } else {
            None
        };

        Ok((cluster_stream, shard))
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn get_supported_options(
        connection: &mut TcpStream,
    ) -> Result<HashMap<String, Vec<String>>, DoorkeeperError> {
        write_frame(
            HARDCODED_OPTIONS_PARAMS,
            FrameOpcode::Request(RequestOpcode::Options),
            &Bytes::new(),
            connection,
            &no_compression(),
        )
        .await
        .map_err(DoorkeeperError::ObtainingShardNumber)?;

        let supported_frame = read_response_frame(connection, &compression::no_compression())
            .await
            .map_err(DoorkeeperError::ObtainingShardNumberFrame)?;

        let options = read_string_multimap(&mut supported_frame.body.as_ref())
            .map_err(DoorkeeperError::ObtainingShardNumberParseOptions)?;

        Ok(options)
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn obtain_shards_count(&self, real_addr: SocketAddr) -> Result<u16, DoorkeeperError> {
        let mut connection = TcpStream::connect(real_addr)
            .await
            .map_err(|err| DoorkeeperError::NodeConnectionAttempt(real_addr, err))?;
        let options = Self::get_supported_options(&mut connection).await?;
        let nr_shards_entry = options.get("SCYLLA_NR_SHARDS");
        let shards = match nr_shards_entry
            .and_then(|vec| vec.first())
            .ok_or(DoorkeeperError::ObtainingShardNumberNoShardInfo)?
            .parse::<u16>()
            .map_err(DoorkeeperError::ObtainingShardNumberParseShardNumber)?
        {
            0u16 => Err(DoorkeeperError::ObtainingShardNumberGotZero),
            num => Ok(num),
        }?;
        info!("Obtained shards number on node {}: {}", real_addr, shards);
        Ok(shards)
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn obtain_shard_number(
        &self,
        real_addr: SocketAddr,
        connection: &mut TcpStream,
    ) -> Result<Option<TargetShard>, DoorkeeperError> {
        let options = Self::get_supported_options(connection).await?;
        let shard_entry = options.get("SCYLLA_SHARD");
        let shard = shard_entry
            .and_then(|vec| vec.first())
            .map(|s| {
                s.parse::<u16>()
                    .map_err(DoorkeeperError::ObtainingShardNumberParseShardNumber)
            })
            .transpose()?;
        info!("Connected to node {}, shard {:?}", real_addr, shard);
        Ok(shard)
    }
}

mod compression {
    use std::sync::{Arc, OnceLock};

    use bytes::Bytes;
    use scylla_cql::frame::frame_errors::{
        CqlRequestSerializationError, FrameBodyExtensionsParseError,
    };
    use scylla_cql::frame::request::{
        DeserializableRequest as _, RequestDeserializationError, Startup, options,
    };
    use scylla_cql::frame::{Compression, compress_append, decompress, flag};
    use tracing::{error, warn};

    #[cpp_contracts_macros::contract_derives(ensures(true))]
    #[derive(Debug, thiserror::Error)]
    pub(crate) enum CompressionError {
        /// The compressor rejected the request body.
        #[error("Frame compression failed: {0}")]
        Compression(#[from] CqlRequestSerializationError),

        /// Frame is to be compressed, but no compression was negotiated for the connection.
        #[error("Frame is to be compressed, but no compression negotiated for connection.")]
        NoCompressionNegotiated,
    }

    type CompressionInfo = Arc<OnceLock<Option<Compression>>>;

    /// The write end of compression config for a connection.
    ///
    /// Used by the request processor upon STARTUP frame captured
    /// and compression setting retrieved from it.
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    #[derive(Debug, Clone)]
    pub(crate) struct CompressionWriter(CompressionInfo);
    impl CompressionWriter {
        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn set(
            &self,
            compression: Option<Compression>,
        ) -> Result<(), Option<Compression>> {
            self.0.set(compression)
        }

        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn set_from_startup(
            &self,
            mut body: &[u8],
        ) -> Result<Option<Compression>, RequestDeserializationError> {
            let startup = Startup::deserialize(&mut body, &Default::default())?;
            let maybe_compression = startup.options.get(options::COMPRESSION);
            let maybe_compression = maybe_compression.and_then(|compression| {
                compression
                    .parse::<Compression>()
                    .inspect_err(|err| error!("STARTUP compression error: {}", err))
                    .ok()
            });
            let _ = self.set(maybe_compression).inspect_err(|_| {
                warn!("Captured second or further STARTUP frame on the same connection")
            });

            Ok(maybe_compression)
        }
    }

    /// The read end of compression config for a connection.
    ///
    /// Used by frame (de)serializers.
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    #[derive(Debug, Clone)]
    pub(crate) struct CompressionReader(CompressionInfo);
    impl CompressionReader {
        /// Return the compression negotiated for the connection.
        ///
        /// Outer Option signifies whether the negotiation took place,
        /// inner Option is the compression (or lack of it) negotiated.
        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn get(&self) -> Option<Option<Compression>> {
            self.0.get().copied()
        }

        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn maybe_compress_body(
            &self,
            flags: u8,
            body: &[u8],
        ) -> Result<Option<Bytes>, CompressionError> {
            match (flags & flag::COMPRESSION != 0, self.get().flatten()) {
                (true, Some(compression)) => {
                    let mut buf = Vec::new();
                    compress_append(body, compression, &mut buf)?;
                    Ok(Some(Bytes::from(buf)))
                }
                (true, None) => Err(CompressionError::NoCompressionNegotiated),
                (false, _) => Ok(None),
            }
        }

        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn maybe_decompress_body(
            &self,
            flags: u8,
            body: Bytes,
        ) -> Result<Bytes, FrameBodyExtensionsParseError> {
            match (flags & flag::COMPRESSION != 0, self.get().flatten()) {
                (true, Some(compression)) => decompress(&body, compression).map(Into::into),
                (true, None) => Err(FrameBodyExtensionsParseError::NoCompressionNegotiated),
                (false, _) => Ok(body),
            }
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn make_compression_infra() -> (
        CompressionWriter,
        CompressionReader,
        CompressionReader,
        CompressionReader,
        CompressionReader,
    ) {
        let info = Arc::new(OnceLock::new());
        (
            CompressionWriter(info.clone()),
            CompressionReader(info.clone()),
            CompressionReader(info.clone()),
            CompressionReader(info.clone()),
            CompressionReader(info),
        )
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn mock_compression_reader(compression: Option<Compression>) -> CompressionReader {
        CompressionReader(Arc::new(OnceLock::from(compression)))
    }

    // Compression explicitly turned off.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn no_compression() -> CompressionReader {
        mock_compression_reader(None)
    }

    // Compression explicitly turned on.
    #[cfg(test)] // Currently only used for tests.
    pub(crate) fn with_compression(compression: Compression) -> CompressionReader {
        mock_compression_reader(Some(compression))
    }
}
pub(crate) use compression::{CompressionReader, CompressionWriter};

struct ProxyWorker {
    terminate_notifier: TerminateNotifier,
    connection_close_notifier: ConnectionCloseNotifier,
    error_propagator: ErrorPropagator,
    driver_addr: SocketAddr,
    real_addr: Option<SocketAddr>,
    proxy_addr: SocketAddr,
    shard: Option<TargetShard>,
}

impl ProxyWorker {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn exit(self, duty: &'static str) {
        debug!(
            "Worker exits: [driver: {}, proxy: {}, node: {}, {}]::{}.",
            self.driver_addr,
            self.proxy_addr,
            DisplayableRealAddrOption(self.real_addr),
            DisplayableShard(self.shard),
            duty
        );
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn run_until_interrupted(
        mut self,
        worker_name: &'static str,
        f: impl AsyncFnOnce(SocketAddr, SocketAddr, Option<SocketAddr>) -> Result<(), ProxyError>,
    ) {
        let fut = f(self.driver_addr, self.proxy_addr, self.real_addr);

        // Shutdown and connection closure take priority over late socket errors.
        if let Some(Some(Err(err))) = until_stopped(
            self.terminate_notifier.changed(),
            until_stopped(self.connection_close_notifier.recv(), fut),
        )
        .await
        {
            let _ = self.error_propagator.send(err);
        }
        self.exit(worker_name);
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn receiver_from_driver(
        self,
        mut read_half: impl AsyncRead + Unpin,
        request_processor_tx: mpsc::UnboundedSender<RequestFrame>,
        connection_close_signaler: ConnectionCloseSignaler,
        compression: CompressionReader,
    ) {
        let shard = self.shard;
        self.run_until_interrupted(
            "receiver_from_driver",
            async move |driver_addr, proxy_addr, _real_addr| {
                loop {
                    let frame = frame::read_request_frame(&mut read_half, &compression)
                        .await
                        .map_err(|err| {
                            warn!("Request reception from {} error: {}", driver_addr, err);
                            // Don't keep the connection to the node open without the driver.
                            let _ = connection_close_signaler.send(());
                            WorkerError::DriverDisconnected(driver_addr)
                        })?;

                    debug!(
                        "Intercepted Driver ({}) -> Cluster ({}) ({}) frame. opcode: {:?}.",
                        driver_addr,
                        proxy_addr,
                        DisplayableShard(shard),
                        &frame.opcode
                    );
                    if request_processor_tx.send(frame).is_err() {
                        warn!("request_processor had exited.");
                        return Result::<(), ProxyError>::Ok(());
                    }
                }
            },
        )
        .await
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn receiver_from_cluster(
        self,
        mut read_half: impl AsyncRead + Unpin,
        response_processor_tx: mpsc::UnboundedSender<ResponseFrame>,
        connection_close_signaler: ConnectionCloseSignaler,
        compression: CompressionReader,
    ) {
        let shard = self.shard;
        self.run_until_interrupted(
            "receiver_from_cluster",
            async move |driver_addr, _proxy_addr, real_addr| {
                let real_addr = real_addr.ok_or(ProxyError::SimulatedNode)?;
                loop {
                    let frame = frame::read_response_frame(&mut read_half, &compression)
                        .await
                        .map_err(|err| {
                            warn!("Response reception from {} error: {}", real_addr, err);
                            // Don't keep the connection to the driver open without the node.
                            let _ = connection_close_signaler.send(());
                            WorkerError::NodeDisconnected(real_addr)
                        })?;

                    debug!(
                        "Intercepted Cluster ({}) ({}) -> Driver ({}) frame. opcode: {:?}.",
                        real_addr,
                        DisplayableShard(shard),
                        driver_addr,
                        &frame.opcode
                    );

                    if response_processor_tx.send(frame).is_err() {
                        warn!("response_processor had exited.");
                        return Ok::<(), ProxyError>(());
                    }
                }
            },
        )
        .await;
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn sender_to_driver(
        self,
        mut write_half: impl AsyncWrite + Unpin,
        mut responses_rx: mpsc::UnboundedReceiver<ResponseFrame>,
        mut connection_close_notifier: ConnectionCloseNotifier,
        terminate_notifier: TerminateNotifier,
        compression: CompressionReader,
    ) {
        let shard = self.shard;
        self.run_until_interrupted(
            "sender_to_driver",
            async move |driver_addr, proxy_addr, _real_addr| {
                loop {
                    let Some(response) = responses_rx.recv().await else {
                        if matches!(terminate_notifier.has_changed(), Ok(false))
                            && connection_close_notifier.try_recv().is_err()
                        {
                            warn!("Response processor had exited");
                        }
                        return Ok(());
                    };

                    debug!(
                        "Sending Proxy ({}) ({}) -> Driver ({}) frame. opcode: {:?}.",
                        proxy_addr,
                        DisplayableShard(shard),
                        driver_addr,
                        &response.opcode
                    );
                    if response.write(&mut write_half, &compression).await.is_err() {
                        if matches!(terminate_notifier.has_changed(), Ok(false))
                            && connection_close_notifier.try_recv().is_err()
                        {
                            warn!("Driver dropped connection");
                            return Err(WorkerError::DriverDisconnected(driver_addr).into());
                        }
                        return Ok(());
                    }
                }
            },
        )
        .await;
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    async fn sender_to_cluster(
        self,
        mut write_half: impl AsyncWrite + Unpin,
        mut requests_rx: mpsc::UnboundedReceiver<RequestFrame>,
        mut connection_close_notifier: ConnectionCloseNotifier,
        terminate_notifier: TerminateNotifier,
        compression: CompressionReader,
    ) {
        let shard = self.shard;
        self.run_until_interrupted(
            "sender_to_cluster",
            async move |_driver_addr, proxy_addr, real_addr| {
                let real_addr = real_addr.ok_or(ProxyError::SimulatedNode)?;
                loop {
                    let Some(request) = requests_rx.recv().await else {
                        if matches!(terminate_notifier.has_changed(), Ok(false))
                            && connection_close_notifier.try_recv().is_err()
                        {
                            warn!("Request processor had exited");
                        }
                        return Ok(());
                    };

                    debug!(
                        "Sending Proxy ({}) -> Cluster ({}) ({}) frame. opcode: {:?}.",
                        proxy_addr,
                        real_addr,
                        DisplayableShard(shard),
                        &request.opcode
                    );

                    if request.write(&mut write_half, &compression).await.is_err() {
                        if matches!(terminate_notifier.has_changed(), Ok(false))
                            && connection_close_notifier.try_recv().is_err()
                        {
                            warn!("Node {} dropped connection", real_addr);
                            return Err(WorkerError::NodeDisconnected(real_addr).into());
                        }
                        return Ok(());
                    }
                }
            },
        )
        .await;
    }

    #[expect(clippy::too_many_arguments)]
    #[cpp_contracts_macros::contract(ensures(true))]
    async fn request_processor(
        self,
        mut requests_rx: mpsc::UnboundedReceiver<RequestFrame>,
        driver_tx: mpsc::UnboundedSender<ResponseFrame>,
        cluster_tx: mpsc::UnboundedSender<RequestFrame>,
        connection_no: usize,
        request_rules: Arc<Mutex<Vec<RequestRule>>>,
        connection_close_signaler: ConnectionCloseSignaler,
        event_registered_flag: Arc<AtomicBool>,
        prepared_statements: ConnectionPreparedStatements,
        compression: CompressionWriter,
        cc_event_sender: Arc<Mutex<HashMap<usize, mpsc::UnboundedSender<ResponseFrame>>>>,
    ) {
        let shard = self.shard;
        let (driver_addr, real_addr) = (self.driver_addr, self.real_addr);
        let registered = Arc::clone(&event_registered_flag);
        let cc_senders = Arc::clone(&cc_event_sender);
        let _completion = self.error_propagator.clone();
        let errors = self.error_propagator.clone();
        let stop = self.terminate_notifier.clone();
        self.run_until_interrupted("request_processor", async move |driver_addr, _, real_addr| {
            'mainloop: loop {
                match requests_rx.recv().await {
                    Some(request) => {
                        if request.opcode == RequestOpcode::Register {
                            event_registered_flag.store(true, Ordering::Relaxed);
                            // Expose this connection's driver-facing sender so
                            // that RunningNode::inject_event_to_cc() can push
                            // unsolicited EVENT frames to this control connection.
                            lock_state(&cc_event_sender).insert(connection_no, driver_tx.clone());
                            info!(
                                "REGISTER seen on connection {} ({} →  {} ({})); registered cc_event_sender",
                                connection_no,
                                driver_addr,
                                DisplayableRealAddrOption(real_addr),
                                DisplayableShard(shard),
                            );
                        } else if request.opcode == RequestOpcode::Startup {
                            match compression.set_from_startup(&request.body) {
                                Err(err) => error!("Failed to deserialize STARTUP frame: {}", err),
                                Ok(read_compression) => info!(
                                    "Intercepted STARTUP frame ({} -> {} ({})), so set compression accordingly to {:?}.",
                                    driver_addr,
                                    DisplayableRealAddrOption(real_addr),
                                    DisplayableShard(shard),
                                    read_compression
                                )
                            };
                        }

                        let executed_query = {
                            let statements = &prepared_statements;
                            match request.opcode {
                                RequestOpcode::Prepare => {
                                    statements.on_prepare_request(request.params.stream, &request.body);
                                    None
                                }
                                RequestOpcode::Execute => statements.query_of_execute(&request.body),
                                _ => None,
                            }
                        };
                        let ctx = EvaluationContext {
                            connection_seq_no: connection_no,
                            opcode: FrameOpcode::Request(request.opcode),
                            frame_body: request.body.clone(),
                            connection_has_events: event_registered_flag.load(Ordering::Relaxed),
                            executed_query,
                        };
                        let mut guard = lock_state(&request_rules);
                        let mut i = 0usize;
                        while let Some(request_rule) = guard.get_mut(i) {
                            if !request_rule.0.eval(&ctx) {
                                // A successful lookup puts i below the slice length.
                                i = i.saturating_add(1);
                                continue;
                            }
                            // Both tracing and feedback can synchronously reenter
                            // rule management. Keep this match across replacement.
                            let request_rule = request_rule.clone();
                            drop(guard);
                            debug!("Applying rule no={} to request ({} -> {} ({})).", i, driver_addr, DisplayableRealAddrOption(real_addr), DisplayableShard(shard));
                            debug!("-> Applied rule: {:?}", request_rule);
                            debug!("-> To request: {:?}", ctx.opcode);
                            trace!("{:?}", request);

                            if let Some(ref tx) = request_rule.1.feedback_channel {
                                tx.send((request.clone(), shard)).unwrap_or_else(|err|
                                    warn!("Could not send received request as feedback: {}", err)
                                );
                            }

                            let to_addressee_action = request_rule.1.to_addressee;
                            let to_sender_action = request_rule.1.to_sender;
                            let drop_connection_action = request_rule.1.drop_connection;

                            let cluster_tx_clone = cluster_tx.clone();
                            let request_clone = request.clone();
                            let pass_action = async move {
                                if let Some(ref pass_action) = to_addressee_action {
                                    if let Some(time) = pass_action.delay {
                                        tokio::time::sleep(time).await;
                                    }
                                    let passed_frame = match pass_action.msg_processor {
                                        Some(ref processor) => processor(request_clone),
                                        None => request_clone,
                                    };
                                    let _ = cluster_tx_clone.send(passed_frame);
                                };
                            };

                            let driver_tx_clone = driver_tx.clone();
                            let request_clone = request.clone();
                            let forge_errors = errors.clone();
                            let close_on_error = connection_close_signaler.clone();
                            let forge_action = async move {
                                if let Some(ref forge_action) = to_sender_action {
                                    if let Some(time) = forge_action.delay {
                                        tokio::time::sleep(time).await;
                                    }
                                    let result = match &forge_action.msg_processor {
                                        Some(processor) => processor(request_clone).map_err(WorkerError::ErrorResponse),
                                        None => Err(WorkerError::MissingProcessor),
                                    };
                                    match result {
                                        Ok(frame) => { let _ = driver_tx_clone.send(frame); }
                                        Err(err) => {
                                            let _ = forge_errors.send(err.into());
                                            let _ = close_on_error.send(());
                                        }
                                    }
                                };
                            };

                            let connection_close_signaler_clone =
                                connection_close_signaler.clone();
                            let drop_action = async move {
                                if let Some(ref delay) = drop_connection_action {
                                    if let Some(time) = delay {
                                        tokio::time::sleep(*time).await;
                                    }
                                    // close connection.
                                    info!(
                                        "Dropping connection between {} and {} ({}) (as requested by a proxy rule)!",
                                        driver_addr,
                                        DisplayableRealAddrOption(real_addr),
                                        DisplayableShard(shard),
                                    );
                                    let _ = connection_close_signaler_clone.send(());
                                }
                            };

                            let mut stop = stop.clone();
                            let completion = errors.clone();
                            crate::spawn(async move {
                                let work = futures::future::join3(pass_action, forge_action, drop_action);
                                let _ = until_stopped(stop.changed(), work).await;
                                drop(completion);
                            });

                            continue 'mainloop; // only one rule can be applied to one frame
                        }
                        drop(guard);
                        let _ = cluster_tx.send(request); // default action
                    }
                    None => return Ok(()),
                }
            }
        })
        .await;

        // Connection closed. If this was the control connection (REGISTER was seen),
        // remove only this connection's sender from the shared map. This is done here,
        // as the worker's future is dropped if the close signal (sent also on a
        // disconnect) or the terminate signal stops it.
        if registered.load(Ordering::Relaxed) {
            lock_state(&cc_senders).remove(&connection_no);
            info!(
                "Control connection {} ({} →  {} ({})) closed; removed cc_event_sender",
                connection_no,
                driver_addr,
                DisplayableRealAddrOption(real_addr),
                DisplayableShard(shard),
            );
        }
    }

    #[expect(clippy::too_many_arguments)]
    #[cpp_contracts_macros::contract(ensures(true))]
    async fn response_processor(
        self,
        mut responses_rx: mpsc::UnboundedReceiver<ResponseFrame>,
        driver_tx: mpsc::UnboundedSender<ResponseFrame>,
        cluster_tx: mpsc::UnboundedSender<RequestFrame>,
        connection_no: usize,
        response_rules: Arc<Mutex<Vec<ResponseRule>>>,
        connection_close_signaler: ConnectionCloseSignaler,
        event_registered_flag: Arc<AtomicBool>,
        prepared_statements: ConnectionPreparedStatements,
    ) {
        let shard = self.shard;
        let errors = self.error_propagator.clone();
        let stop = self.terminate_notifier.clone();
        self.run_until_interrupted("response_processor", async move |driver_addr, _, real_addr| {
            'mainloop: loop {
                match responses_rx.recv().await {
                    Some(response) => {
                        prepared_statements.on_response(
                            response.params.stream,
                            response.opcode,
                            &response.body,
                        );
                        let ctx = EvaluationContext {
                            connection_seq_no: connection_no,
                            opcode: FrameOpcode::Response(response.opcode),
                            frame_body: response.body.clone(),
                            connection_has_events: event_registered_flag.load(Ordering::Relaxed),
                            executed_query: None,
                        };
                        let mut guard = lock_state(&response_rules);
                        let mut i = 0usize;
                        while let Some(response_rule) = guard.get_mut(i) {
                            if !response_rule.0.eval(&ctx) {
                                // A successful lookup puts i below the slice length.
                                i = i.saturating_add(1);
                                continue;
                            }
                            // Use the same lock boundary as the request worker.
                            let response_rule = response_rule.clone();
                            drop(guard);
                            debug!("Applying rule no={} to response ({} -> {} ({})).", i, DisplayableRealAddrOption(real_addr), driver_addr, DisplayableShard(shard));
                            debug!("-> Applied rule: {:?}", response_rule);
                            debug!("-> To response: {:?}", ctx.opcode);
                            trace!("{:?}", response);

                            if let Some(ref tx) = response_rule.1.feedback_channel {
                                tx.send((response.clone(), shard)).unwrap_or_else(|err| warn!(
                                    "Could not send received response as feedback: {}", err
                                ));
                            }

                            let to_addressee_action = response_rule.1.to_addressee;
                            let to_sender_action = response_rule.1.to_sender;
                            let drop_connection_action = response_rule.1.drop_connection;

                            let response_clone = response.clone();
                            let driver_tx_clone = driver_tx.clone();
                            let pass_action = async move {
                                if let Some(ref pass_action) = to_addressee_action {
                                    if let Some(time) = pass_action.delay {
                                        tokio::time::sleep(time).await;
                                    }
                                    let passed_frame = match pass_action.msg_processor {
                                        Some(ref processor) => processor(response_clone),
                                        None => response_clone,
                                    };
                                    let _ = driver_tx_clone.send(passed_frame);
                                };
                            };

                            let response_clone = response.clone();
                            let cluster_tx_clone = cluster_tx.clone();
                            let forge_errors = errors.clone();
                            let close_on_error = connection_close_signaler.clone();
                            let forge_action = async move {
                                if let Some(ref forge_action) = to_sender_action {
                                    if let Some(time) = forge_action.delay {
                                        tokio::time::sleep(time).await;
                                    }
                                    let result = match &forge_action.msg_processor {
                                        Some(processor) => Ok(processor(response_clone)),
                                        None => Err(WorkerError::MissingProcessor),
                                    };
                                    match result {
                                        Ok(frame) => { let _ = cluster_tx_clone.send(frame); }
                                        Err(err) => {
                                            let _ = forge_errors.send(err.into());
                                            let _ = close_on_error.send(());
                                        }
                                    }
                                };
                            };

                            let connection_close_signaler_clone =
                                connection_close_signaler.clone();
                            let drop_action = async move {
                                if let Some(ref delay) = drop_connection_action {
                                    if let Some(time) = delay {
                                        tokio::time::sleep(*time).await;
                                    }
                                    // close connection.
                                    info!(
                                        "Dropping connection between {} and {} ({}) (as requested by a proxy rule)!",
                                        driver_addr,
                                        DisplayableRealAddrOption(real_addr),
                                        DisplayableShard(shard)
                                    );
                                    let _ = connection_close_signaler_clone.send(());
                                }
                            };

                            let mut stop = stop.clone();
                            let completion = errors.clone();
                            crate::spawn(async move {
                                let work = futures::future::join3(pass_action, forge_action, drop_action);
                                let _ = until_stopped(stop.changed(), work).await;
                                drop(completion);
                            });

                            continue 'mainloop;
                        }
                        drop(guard);
                        let _ = driver_tx.send(response); // default action
                    }
                    None => return Ok(()),
                }
            }
        })
        .await
    }
}

// Try the original port first, then each larger and smaller port for
// the same shard. Wrapping u16 addition would change the residue for
// shard counts that do not divide 65536. Port zero asks the OS to choose.
#[cpp_contracts_macros::contract(ensures(true))]
fn shard_ports(port: u16, count: std::num::NonZeroU16) -> impl Iterator<Item = u16> {
    let step = count.get();
    let higher = std::iter::successors(Some(port), move |n| n.checked_add(step));
    let lower = std::iter::successors(port.checked_sub(step), move |n| n.checked_sub(step));
    higher.chain(lower).filter(|&n| n != 0)
}

#[cpp_contracts_macros::contract(ensures(true))]
fn open_shard_aware_socket_to_real_node(
    real_addr: SocketAddr,
    source_port: u16,
) -> std::io::Result<(TcpSocket, SocketAddr)> {
    let (socket, unspecified_ip) = match real_addr.ip() {
        IpAddr::V4(_) => (
            TcpSocket::new_v4()?,
            IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        ),
        IpAddr::V6(_) => (
            TcpSocket::new_v6()?,
            IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
        ),
    };

    Ok((socket, SocketAddr::new(unspecified_ip, source_port)))
}

/// Allocates a loopback address for concurrent tests. Invalid nextest slots
/// and exhausted address pools are reported without wrapping the counter.
#[cpp_contracts_macros::contract(ensures(true))]
pub fn get_exclusive_local_address() -> std::io::Result<IpAddr> {
    use std::io::{Error, ErrorKind};
    match std::env::var("NEXTEST_TEST_GLOBAL_SLOT") {
        Ok(slot) => {
            static LAST_OCTET: AtomicU8 = AtomicU8::new(255);
            let slot = slot
                .parse::<u16>()
                .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
            nextest_address(slot, &LAST_OCTET)
        }
        Err(VarError::NotPresent) => {
            static NEXT: AtomicU32 = AtomicU32::new(4242);
            let next = NEXT
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    if n > 0x00ff_ffff {
                        None
                    } else {
                        n.checked_add(1)
                    }
                })
                .map_err(|_| {
                    Error::new(
                        ErrorKind::AddrNotAvailable,
                        "loopback address pool exhausted",
                    )
                })?;
            let [_, a, b, c] = next.to_be_bytes();
            Ok(IpAddr::V4(Ipv4Addr::new(127, a, b, c)))
        }
        Err(err) => Err(Error::new(ErrorKind::InvalidInput, err)),
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn nextest_address(slot: u16, last: &AtomicU8) -> std::io::Result<IpAddr> {
    use std::io::{Error, ErrorKind};
    // Leave the first 16 ranges free to reduce clashes with other processes.
    let [a, b] = slot
        .checked_add(16)
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "nextest slot out of range"))?
        .to_be_bytes();
    let c = last
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
        .map_err(|_| {
            Error::new(
                ErrorKind::AddrNotAvailable,
                "nextest address pool exhausted",
            )
        })?;
    Ok(IpAddr::V4(Ipv4Addr::new(127, a, b, c)))
}

#[cfg(test)]
mod callback_tests;

#[cfg(test)]
mod tests {
    use super::compression::no_compression;
    use super::*;
    use crate::errors::ReadFrameError;
    use crate::frame::{read_request_frame, read_response_frame};
    use crate::nlb::NlbFrontend;
    use crate::proxy::compression::with_compression;
    use crate::{
        Condition, Reaction as _, RequestReaction, ResponseOpcode, ResponseReaction, setup_tracing,
    };
    use bytes::{BufMut, BytesMut};
    use futures::future::{join, join3};
    use rand::RngCore;
    use scylla_cql::frame::request::options;
    use scylla_cql::frame::request::{SerializableRequest as _, Startup};
    use scylla_cql::frame::types::write_string_multimap;
    use scylla_cql::frame::{Compression, flag};
    use std::assert_matches;
    use std::collections::HashMap;
    use std::mem;
    use std::str::FromStr;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::sync::oneshot;

    #[test]
    fn open_shard_aware_socket_to_real_node_uses_real_node_ip_family() {
        for (real_addr, unspecified_ip) in [
            (
                SocketAddr::from(([127, 0, 0, 1], 9042)),
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            ),
            (
                SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 9042)),
                IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
            ),
        ] {
            let (socket, bind_addr) = loop {
                let port_probe =
                    std::net::TcpListener::bind(SocketAddr::new(unspecified_ip, 0)).unwrap();
                let source_port = port_probe.local_addr().unwrap().port();
                drop(port_probe);

                let (socket, bind_addr) =
                    open_shard_aware_socket_to_real_node(real_addr, source_port).unwrap();
                assert_eq!(bind_addr, SocketAddr::new(unspecified_ip, source_port));
                match socket.bind(bind_addr) {
                    Ok(()) => break (socket, bind_addr),
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => continue,
                    Err(error) => panic!("failed to bind shard-aware socket: {error}"),
                }
            };
            assert_eq!(socket.local_addr().unwrap(), bind_addr);
            assert_eq!(socket.local_addr().unwrap().is_ipv4(), real_addr.is_ipv4());
        }
    }

    #[test]
    fn shard_ports_stay_on_the_requested_shard() {
        for port in [0u16, 1, 30000, u16::MAX] {
            for count in [1u16, 3, 7, 128, u16::MAX] {
                let mut ports: Vec<_> =
                    shard_ports(port, std::num::NonZeroU16::new(count).unwrap()).collect();
                if port != 0 {
                    assert_eq!(ports.first(), Some(&port));
                }
                ports.sort_unstable();
                let expected: Vec<_> = (1..=u16::MAX)
                    .filter(|n| n % count == port % count)
                    .collect();
                assert_eq!(ports, expected);
            }
        }
    }

    #[tokio::test]
    async fn rejects_zero_shards_at_startup() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let node = Node::new(addr, addr, ShardAwareness::FixedNum(0), None, None);
        assert!(matches!(
            Proxy::new([node]).run().await,
            Err(DoorkeeperError::ObtainingShardNumberGotZero)
        ));
    }

    #[tokio::test]
    async fn shutdown_cancels_stalled_shard_discovery() {
        let localhost = SocketAddr::from(([127, 0, 0, 1], 0));
        let listener = TcpListener::bind(localhost).await.unwrap();
        let node = Node::new(
            listener.local_addr().unwrap(),
            localhost,
            ShardAwareness::QueryNode,
            None,
            None,
        );
        let proxy = Proxy::new([node]).run().await.unwrap();
        let (_stalled, _) = listener.accept().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), proxy.finish())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_before_first_worker_poll() {
        let node = Node::new_dry_mode(SocketAddr::from(([127, 0, 0, 1], 0)), None);
        let proxy = Proxy::new([node]).run().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), proxy.finish())
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn nextest_addresses_do_not_wrap() {
        let last = AtomicU8::new(1);
        assert!(nextest_address(u16::MAX, &last).is_err());
        assert_eq!(
            nextest_address(1, &last).unwrap(),
            IpAddr::V4(Ipv4Addr::new(127, 0, 17, 1))
        );
        assert!(nextest_address(1, &last).is_err());
        assert!(nextest_address(1, &last).is_err());
    }

    #[test]
    fn missing_node_fields_return_errors() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 0));
        assert!(matches!(
            Node::builder().build_dry_mode(),
            Err(NodeBuildError::MissingProxyAddress)
        ));
        assert!(matches!(
            Node::builder().proxy_address(addr).build(),
            Err(NodeBuildError::MissingRealAddress)
        ));
        assert!(matches!(
            Node::builder()
                .proxy_address(addr)
                .real_address(addr)
                .build(),
            Err(NodeBuildError::MissingShardPolicy)
        ));
    }

    #[test]
    fn simulated_nodes_reject_response_rules() {
        let mut node = RunningNode {
            request_rules: Arc::default(),
            response_rules: None,
            cc_event_sender: Arc::default(),
        };
        for result in [
            node.change_response_rules(None),
            node.prepend_response_rules(Vec::new()),
            node.append_response_rules(Vec::new()),
        ] {
            assert!(matches!(result, Err(ProxyError::SimulatedNode)));
        }
    }

    #[tokio::test]
    async fn shard_aware_proxy_connects_to_ipv6_node_from_ipv4_listener() {
        setup_tracing();
        let mock_node_listener = TcpListener::bind("[::1]:0").await.unwrap();
        let real_addr = mock_node_listener.local_addr().unwrap();
        let (proxy_addr, running_proxy) = loop {
            let proxy_port_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let proxy_addr = proxy_port_probe.local_addr().unwrap();
            drop(proxy_port_probe);
            let proxy = Proxy::new([Node::new(
                real_addr,
                proxy_addr,
                ShardAwareness::FixedNum(1),
                None,
                None,
            )]);
            match proxy.run().await {
                Ok(running_proxy) => break (proxy_addr, running_proxy),
                Err(DoorkeeperError::DriverConnectionAttempt(_, error))
                    if error.kind() == std::io::ErrorKind::AddrInUse => {}
                Err(error) => panic!("failed to start mixed-family proxy: {error}"),
            }
        };

        let connect_driver = TcpStream::connect(proxy_addr);
        let accept_node = mock_node_listener.accept();
        let (driver, node) = tokio::join!(connect_driver, accept_node);
        let _driver = driver.unwrap();
        let (_node, peer_addr) = node.unwrap();
        assert!(peer_addr.is_ipv6());

        running_proxy.finish().await.unwrap();
    }

    fn random_body() -> Bytes {
        let body_len = (rand::random::<u32>() % 1000) as usize;
        let mut body = BytesMut::zeroed(body_len);
        rand::rng().fill_bytes(body.as_mut());
        body.freeze()
    }

    async fn respond_with_supported(
        conn: &mut TcpStream,
        supported_options: &HashMap<String, Vec<String>>,
        compression: &CompressionReader,
    ) {
        let RequestFrame {
            params: recvd_params,
            opcode: recvd_opcode,
            body: recvd_body,
            wire_body_len: _,
        } = read_request_frame(conn, compression).await.unwrap();
        assert_eq!(recvd_params, HARDCODED_OPTIONS_PARAMS);
        assert_eq!(recvd_opcode, RequestOpcode::Options);
        assert_eq!(recvd_body, Bytes::new()); // body should be empty

        let mut body = BytesMut::new();
        write_string_multimap(supported_options, &mut body).unwrap();

        let body = body.freeze();

        write_frame(
            HARDCODED_OPTIONS_PARAMS.for_response(),
            FrameOpcode::Response(ResponseOpcode::Supported),
            &body,
            conn,
            &no_compression(),
        )
        .await
        .unwrap();
    }

    fn supported_shards_count(shards_count: u16) -> HashMap<String, Vec<String>> {
        let mut sharded_info = HashMap::new();
        sharded_info.insert(
            String::from("SCYLLA_NR_SHARDS"),
            vec![shards_count.to_string()],
        );
        sharded_info
    }

    fn supported_shard_number(shard_num: TargetShard) -> HashMap<String, Vec<String>> {
        let mut sharded_info = HashMap::new();
        sharded_info.insert(String::from("SCYLLA_SHARD"), vec![shard_num.to_string()]);
        sharded_info
    }

    async fn respond_with_shards_count(
        conn: &mut TcpStream,
        shards_count: u16,
        compression: &CompressionReader,
    ) {
        respond_with_supported(conn, &supported_shards_count(shards_count), compression).await;
    }

    async fn respond_with_shard_num(
        conn: &mut TcpStream,
        shard_num: TargetShard,
        compression: &CompressionReader,
    ) {
        respond_with_supported(conn, &supported_shard_number(shard_num), compression).await;
    }

    fn next_local_address_with_port(port: u16) -> SocketAddr {
        SocketAddr::new(
            get_exclusive_local_address().expect("test loopback address"),
            port,
        )
    }

    async fn identity_proxy_does_not_mutate_frames(shard_awareness: ShardAwareness) {
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            shard_awareness,
            None,
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let opcode = FrameOpcode::Request(RequestOpcode::Options);

        let body = random_body();

        let send_frame_to_shard = async {
            let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();

            write_frame(params, opcode, &body, &mut conn, &no_compression())
                .await
                .unwrap();
            conn
        };

        let mock_node_action = async {
            if let ShardAwareness::QueryNode = shard_awareness {
                respond_with_shards_count(
                    &mut mock_node_listener.accept().await.unwrap().0,
                    1,
                    &no_compression(),
                )
                .await;
            }
            let (mut conn, _) = mock_node_listener.accept().await.unwrap();
            if shard_awareness.is_aware() {
                respond_with_shard_num(&mut conn, 1, &no_compression()).await;
            }
            let RequestFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = read_request_frame(&mut conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(recvd_params, params);
            assert_eq!(FrameOpcode::Request(recvd_opcode), opcode);
            assert_eq!(recvd_body, body);
            conn
        };

        // we keep the connections open until proxy finishes to let it perform clean exit with no disconnects
        let (_node_conn, _driver_conn) = join(mock_node_action, send_frame_to_shard).await;
        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn identity_shard_unaware_proxy_does_not_mutate_frames() {
        setup_tracing();
        identity_proxy_does_not_mutate_frames(ShardAwareness::Unaware).await
    }

    #[tokio::test]
    async fn identity_shard_aware_proxy_does_not_mutate_frames() {
        setup_tracing();
        identity_proxy_does_not_mutate_frames(ShardAwareness::QueryNode).await
    }

    #[tokio::test]
    async fn shard_aware_proxy_is_transparent_for_connection_to_shards() {
        setup_tracing();
        async fn test_for_shards_num(shards_num: u16) {
            let node1_real_addr = next_local_address_with_port(9876);
            let node1_proxy_addr = next_local_address_with_port(9876);
            let proxy = Proxy::new([Node::new(
                node1_real_addr,
                node1_proxy_addr,
                ShardAwareness::FixedNum(shards_num),
                None,
                None,
            )]);
            let running_proxy = proxy.run().await.unwrap();

            let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

            let (driver_addr_tx, driver_addr_rx) = oneshot::channel::<SocketAddr>();

            let send_frame_to_shard = async {
                let socket = TcpSocket::new_v4().unwrap();
                socket
                    .bind(SocketAddr::from_str("0.0.0.0:0").unwrap())
                    .unwrap();
                let conn = socket.connect(node1_proxy_addr).await.unwrap();
                driver_addr_tx.send(conn.local_addr().unwrap()).unwrap();
                conn
            };

            let mock_node_action = async {
                let (conn, remote_addr) = mock_node_listener.accept().await.unwrap();
                let driver_addr = driver_addr_rx.await.unwrap();
                assert_eq!(
                    driver_addr.port() % shards_num,
                    remote_addr.port() % shards_num
                );
                conn
            };

            // we keep the connections open until proxy finishes to let it perform clean exit with no disconnects
            let (_node_conn, _driver_conn) = join(mock_node_action, send_frame_to_shard).await;
            running_proxy.finish().await.unwrap();
        }

        for shard_num in 1..6 {
            test_for_shards_num(shard_num).await;
        }
    }

    /// Behind an NLB, the proxy sees the NLB's source ports instead of the driver's,
    /// unless the NLB passes the driver's address on with the PROXY protocol.
    #[tokio::test]
    async fn shard_aware_proxy_behind_nlb_with_proxy_protocol_preserves_driver_shard() {
        setup_tracing();
        // A large shard count makes a match by chance unlikely.
        let shards_num = 1000;
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let running_proxy = Proxy::new([Node::builder()
            .real_address(node_real_addr)
            .proxy_address(node_proxy_addr)
            .shard_awareness(ShardAwareness::FixedNum(shards_num))
            .proxy_protocol(true)
            .build()
            .expect("valid test node")])
        .run()
        .await
        .unwrap();
        let nlb = NlbFrontend::builder()
            .listen_addr(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
            .backend(node_proxy_addr)
            .proxy_protocol(true)
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        let driver_conn = TcpStream::connect(nlb.listen_addr()).await.unwrap();
        let (node_conn, driver_addr_seen_by_node) = mock_node_listener.accept().await.unwrap();
        assert_eq!(
            driver_addr_seen_by_node.port() % shards_num,
            driver_conn.local_addr().unwrap().port() % shards_num
        );

        // The node connection is kept open until the proxy finishes to let it exit cleanly.
        drop(driver_conn);
        nlb.finish().await;
        running_proxy.finish().await.unwrap();
        drop(node_conn);
    }

    #[tokio::test]
    async fn shard_aware_proxy_queries_shards_number() {
        setup_tracing();
        async fn test_for_shards_num(shards_num: u16) {
            for shard_num in 0..shards_num {
                let node1_real_addr = next_local_address_with_port(9876);
                let node1_proxy_addr = next_local_address_with_port(9876);
                let proxy = Proxy::new([Node::new(
                    node1_real_addr,
                    node1_proxy_addr,
                    ShardAwareness::QueryNode,
                    None,
                    None,
                )]);
                let running_proxy = proxy.run().await.unwrap();

                let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

                let (driver_addr_tx, driver_addr_rx) = oneshot::channel::<SocketAddr>();

                let mock_driver_addr = next_local_address_with_port(shards_num * 1234 + shard_num);
                let send_frame_to_shard = async {
                    let socket = TcpSocket::new_v4().unwrap();
                    socket
                        .bind(mock_driver_addr)
                        .unwrap_or_else(|_| panic!("driver_addr failed: {mock_driver_addr}"));
                    driver_addr_tx.send(socket.local_addr().unwrap()).unwrap();
                    socket.connect(node1_proxy_addr).await.unwrap()
                };

                let mock_node_action = async {
                    respond_with_shards_count(
                        &mut mock_node_listener.accept().await.unwrap().0,
                        shards_num,
                        &no_compression(),
                    )
                    .await;
                    let (conn, remote_addr) = mock_node_listener.accept().await.unwrap();
                    let driver_addr = driver_addr_rx.await.unwrap();
                    assert_eq!(
                        driver_addr.port() % shards_num,
                        remote_addr.port() % shards_num
                    );
                    conn
                };

                let (_node_conn, _driver_conn) = join(mock_node_action, send_frame_to_shard).await;
                running_proxy.finish().await.unwrap();
            }
        }

        for shard_num in 1..6 {
            test_for_shards_num(shard_num).await;
        }
    }

    #[tokio::test]
    async fn forger_proxy_forges_response() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);

        let this_shall_pass = b"This.Shall.Pass.";
        let test_msg = b"Test";

        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Register),
                    RequestReaction::forge_response(Arc::new(|RequestFrame { params, .. }| {
                        ResponseFrame::new(
                            params.for_response(),
                            ResponseOpcode::Event,
                            Bytes::from_static(test_msg),
                        )
                    })),
                ),
                RequestRule(
                    Condition::BodyContainsCaseSensitive(Box::new(*this_shall_pass)),
                    RequestReaction::noop(),
                ),
                RequestRule(
                    Condition::True, // only the first matching rule is applied, so "True" covers all remaining cases
                    RequestReaction::forge_response(Arc::new(|RequestFrame { params, .. }| {
                        ResponseFrame::new(
                            params.for_response(),
                            ResponseOpcode::Ready,
                            Bytes::new(),
                        )
                    })),
                ),
            ]),
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let params1 = FrameParams {
            flags: 2,
            version: 0x42,
            stream: 42,
        };
        let opcode1 = FrameOpcode::Request(RequestOpcode::Startup);

        let params2 = FrameParams {
            flags: 4,
            version: 0x04,
            stream: 17,
        };
        let opcode2 = FrameOpcode::Request(RequestOpcode::Register);

        let params3 = FrameParams {
            flags: 8,
            version: 0x04,
            stream: 11,
        };
        let opcode3 = FrameOpcode::Request(RequestOpcode::Execute);

        let body1 = random_body();
        let body2 = random_body();
        let body3 = {
            let mut body = BytesMut::new();
            body.put(&b"uSeLeSs JuNk"[..]);
            body.put(&this_shall_pass[..]);
            body.freeze()
        };

        let send_frame_to_shard = async {
            let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();

            write_frame(params1, opcode1, &body1, &mut conn, &no_compression())
                .await
                .unwrap();
            write_frame(params2, opcode2, &body2, &mut conn, &no_compression())
                .await
                .unwrap();
            write_frame(params3, opcode3, &body3, &mut conn, &no_compression())
                .await
                .unwrap();

            let ResponseFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = read_response_frame(&mut conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(recvd_params, params1.for_response());
            assert_eq!(recvd_opcode, ResponseOpcode::Ready);
            assert_eq!(recvd_body, Bytes::new());

            let ResponseFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = read_response_frame(&mut conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(recvd_params, params2.for_response());
            assert_eq!(recvd_opcode, ResponseOpcode::Event);
            assert_eq!(recvd_body, Bytes::from_static(test_msg));

            conn
        };

        let mock_node_action = async {
            let (mut conn, _) = mock_node_listener.accept().await.unwrap();
            let RequestFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = read_request_frame(&mut conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(recvd_params, params3);
            assert_eq!(FrameOpcode::Request(recvd_opcode), opcode3);
            assert_eq!(recvd_body, body3);

            conn
        };

        let (mut node_conn, mut driver_conn) = join(mock_node_action, send_frame_to_shard).await;

        running_proxy.finish().await.unwrap();

        assert_matches!(driver_conn.read(&mut [0u8; 1]).await, Ok(0));
        assert_matches!(node_conn.read(&mut [0u8; 1]).await, Ok(0));
    }

    #[tokio::test]
    async fn ad_hoc_rules_changing() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let mut running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let opcode = FrameOpcode::Request(RequestOpcode::Options);

        let body = random_body();

        let (mut driver, mut node) = {
            let results = join(
                TcpStream::connect(node1_proxy_addr),
                mock_node_listener.accept(),
            )
            .await;
            (results.0.unwrap(), results.1.unwrap().0)
        };

        async fn request(
            driver: &mut TcpStream,
            node: &mut TcpStream,
            params: FrameParams,
            opcode: FrameOpcode,
            body: &Bytes,
        ) -> Result<RequestFrame, ReadFrameError> {
            let (send_res, recv_res) = join(
                write_frame(params, opcode, &body.clone(), driver, &no_compression()),
                read_request_frame(node, &no_compression()),
            )
            .await;
            send_res.unwrap();
            recv_res
        }
        {
            // one run still without custom rules
            let RequestFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = request(&mut driver, &mut node, params, opcode, &body)
                .await
                .unwrap();
            assert_eq!(recvd_params, params);
            assert_eq!(FrameOpcode::Request(recvd_opcode), opcode);
            assert_eq!(recvd_body, body);
        }
        running_proxy.running_nodes[0].change_request_rules(Some(vec![RequestRule(
            Condition::True,
            RequestReaction::drop_frame(),
        )]));

        {
            // one run with custom rules
            tokio::select! {
                res = request(&mut driver, &mut node, params, opcode, &body) => panic!("Rules did not work: received response {:?}", res),
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => (),
            };
        }

        running_proxy.turn_off_rules();

        {
            // one run already without custom rules
            let RequestFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = request(&mut driver, &mut node, params, opcode, &body)
                .await
                .unwrap();
            assert_eq!(recvd_params, params);
            assert_eq!(FrameOpcode::Request(recvd_opcode), opcode);
            assert_eq!(recvd_body, body);
        }

        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn limited_times_condition_expires() {
        setup_tracing();
        const FAILING_TRIES: usize = 4;
        const PASSING_TRIES: usize = 5;

        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![
                RequestRule(
                    // this will be always fired after first PASSING_TRIES + FAILING_TRIES
                    Condition::not(Condition::TrueForLimitedTimes(
                        FAILING_TRIES + PASSING_TRIES,
                    )),
                    RequestReaction::drop_frame(),
                ),
                RequestRule(
                    // this will be fired for PASSING_TRIES after first FAILING_TRIES
                    Condition::not(Condition::TrueForLimitedTimes(FAILING_TRIES)),
                    RequestReaction::noop(),
                ),
                RequestRule(
                    // this will be fired for first FAILING_TRIES
                    Condition::True,
                    RequestReaction::drop_frame(),
                ),
            ]),
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let opcode = FrameOpcode::Request(RequestOpcode::Options);
        let body = random_body();

        let (mut driver, mut node) = {
            let results = join(
                TcpStream::connect(node1_proxy_addr),
                mock_node_listener.accept(),
            )
            .await;
            (results.0.unwrap(), results.1.unwrap().0)
        };

        async fn request(
            driver: &mut TcpStream,
            node: &mut TcpStream,
            params: FrameParams,
            opcode: FrameOpcode,
            body: &Bytes,
        ) -> Result<RequestFrame, ReadFrameError> {
            let (send_res, recv_res) = join(
                write_frame(params, opcode, &body.clone(), driver, &no_compression()),
                read_request_frame(node, &no_compression()),
            )
            .await;
            send_res.unwrap();
            recv_res
        }

        for _ in 0..FAILING_TRIES {
            tokio::select! {
                res = request(&mut driver, &mut node, params, opcode, &body) => panic!("Rules did not work: received response {:?}", res),
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => (),
            };
        }

        for _ in 0..PASSING_TRIES {
            let RequestFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = request(&mut driver, &mut node, params, opcode, &body)
                .await
                .unwrap();
            assert_eq!(recvd_params, params);
            assert_eq!(FrameOpcode::Request(recvd_opcode), opcode);
            assert_eq!(recvd_body, body);
        }

        for _ in 0..3 {
            // any further number of requests should fail
            tokio::select! {
                res = request(&mut driver, &mut node, params, opcode, &body) => panic!("Rules did not work: received response {:?}", res),
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => (),
            };
        }

        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn proxy_reports_requests_and_responses_as_feedback() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);

        let (request_feedback_tx, mut request_feedback_rx) = mpsc::unbounded_channel();
        let (response_feedback_tx, mut response_feedback_rx) = mpsc::unbounded_channel();
        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![RequestRule(
                Condition::True,
                RequestReaction::drop_frame().with_feedback_when_performed(request_feedback_tx),
            )]),
            Some(vec![ResponseRule(
                Condition::True,
                ResponseReaction::drop_frame().with_feedback_when_performed(response_feedback_tx),
            )]),
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let node = &running_proxy.running_nodes[0];
        let mut request_wake =
            callback_tests::observe_wake(&node.request_rules, &mut request_feedback_rx);
        let mut response_wake = callback_tests::observe_wake(
            node.response_rules.as_ref().unwrap(),
            &mut response_feedback_rx,
        );

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let request_opcode = FrameOpcode::Request(RequestOpcode::Options);
        let response_opcode = FrameOpcode::Response(ResponseOpcode::Ready);

        let body = random_body();

        let send_frame_to_shard = async {
            let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();
            write_frame(params, request_opcode, &body, &mut conn, &no_compression())
                .await
                .unwrap();
            conn
        };

        let mock_node_action = async {
            let (mut conn, _) = mock_node_listener.accept().await.unwrap();
            write_frame(
                params.for_response(),
                response_opcode,
                &body,
                &mut conn,
                &no_compression(),
            )
            .await
            .unwrap();
            conn
        };

        // we keep the connections open until proxy finishes to let it perform clean exit with no disconnects
        let (_node_conn, _driver_conn) = join(mock_node_action, send_frame_to_shard).await;

        let wake_results = tokio::time::timeout(
            Duration::from_secs(5),
            join(request_wake.recv(), response_wake.recv()),
        )
        .await
        .unwrap();
        assert_eq!(
            wake_results,
            (Some(true), Some(true)),
            "rules lock held during wake"
        );
        let (feedback_request, _shard) = request_feedback_rx.try_recv().unwrap();
        assert_eq!(feedback_request.params, params);
        assert_eq!(
            FrameOpcode::Request(feedback_request.opcode),
            request_opcode
        );
        assert_eq!(feedback_request.body, body);
        let (feedback_response, _shard) = response_feedback_rx.try_recv().unwrap();
        assert_eq!(feedback_response.params, params.for_response());
        assert_eq!(
            FrameOpcode::Response(feedback_response.opcode),
            response_opcode
        );
        assert_eq!(feedback_response.body, body);

        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn sanity_check_reports_errors() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let mut running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let send_frame_to_shard = async {
            let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();

            conn.write_all(b"uselessJunk").await.unwrap();
            conn
        };

        let mock_node_action = async {
            let (conn, _) = mock_node_listener.accept().await.unwrap();
            conn
        };

        let (_node_conn, driver_conn) = join(mock_node_action, send_frame_to_shard).await;

        running_proxy.sanity_check().unwrap();

        mem::drop(driver_conn);
        assert_matches!(
            running_proxy.wait_for_error().await,
            Some(ProxyError::Worker(WorkerError::DriverDisconnected(_)))
        );
        running_proxy.sanity_check().unwrap();

        // The proxy closes the connection to the node once the driver is gone,
        // so a node disconnect needs another connection.
        let (node_conn2, _driver_conn2) = join(
            async { mock_node_listener.accept().await.unwrap().0 },
            async { TcpStream::connect(node1_proxy_addr).await.unwrap() },
        )
        .await;
        mem::drop(node_conn2);
        assert_matches!(
            running_proxy.wait_for_error().await,
            Some(ProxyError::Worker(WorkerError::NodeDisconnected(_)))
        );
        running_proxy.sanity_check().unwrap();

        // we keep the connections open until proxy finishes to let it perform clean exit with no disconnects
        let _ = running_proxy.finish().await;
    }

    #[tokio::test]
    async fn proxy_processes_requests_concurrently() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);

        let delay = Duration::from_millis(60);

        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![RequestRule(
                Condition::TrueForLimitedTimes(1),
                RequestReaction::delay(delay),
            )]),
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let params1 = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let opcode1 = FrameOpcode::Request(RequestOpcode::Options);

        let body1 = random_body();

        let params2 = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let opcode2 = FrameOpcode::Request(RequestOpcode::Register);

        let body2 = random_body();

        let send_frame_to_shard = async {
            let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();

            write_frame(params1, opcode1, &body1, &mut conn, &no_compression())
                .await
                .unwrap();
            write_frame(params2, opcode2, &body2, &mut conn, &no_compression())
                .await
                .unwrap();
            conn
        };

        let mock_node_action = async {
            let (mut conn, _) = mock_node_listener.accept().await.unwrap();
            let RequestFrame {
                params: recvd_params,
                opcode: recvd_opcode,
                body: recvd_body,
                wire_body_len: _,
            } = read_request_frame(&mut conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(recvd_params, params2);
            assert_eq!(FrameOpcode::Request(recvd_opcode), opcode2);
            assert_eq!(recvd_body, body2);
            conn
        };

        // we keep the connections open until proxy finishes to let it perform clean exit with no disconnects
        let (_node_conn, _driver_conn) =
            tokio::time::timeout(delay, join(mock_node_action, send_frame_to_shard))
                .await
                .expect("Request processing was not concurrent");
        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn dry_mode_proxy_drops_incoming_frames() {
        setup_tracing();
        let node1_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new_dry_mode(node1_proxy_addr, None)]);
        let running_proxy = proxy.run().await.unwrap();

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let opcode = FrameOpcode::Request(RequestOpcode::Options);

        let body = random_body();

        let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();

        write_frame(params, opcode, &body, &mut conn, &no_compression())
            .await
            .unwrap();
        // We assert that after sufficiently long time, no error happens inside proxy.
        tokio::time::sleep(Duration::from_millis(3)).await;
        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn invalid_forged_errors_reach_the_worker_error_channel() {
        use scylla_cql::frame::response::error::{DbError, OperationType};
        let params = FrameParams {
            flags: 0,
            version: 4,
            stream: 23,
        };
        let limit = usize::from(u16::MAX);
        let valid = ResponseFrame::forged_error(params, DbError::Invalid, Some(&"x".repeat(limit)))
            .unwrap();
        assert_eq!(valid.body.len(), 6 + limit);
        assert_eq!(valid.params, params.for_response());
        assert_matches!(
            ResponseFrame::forged_error(params, DbError::Invalid, Some(&"x".repeat(limit + 1))),
            Err(crate::ForgeError::FieldTooLong(_))
        );

        let addr = next_local_address_with_port(9876);
        let reaction =
            RequestReaction::forge_with_error_lazy(Box::new(|| DbError::RateLimitReached {
                op_type: OperationType::Read,
                rejected_by_coordinator: true,
            }));
        let proxy = Proxy::new([Node::new_dry_mode(
            addr,
            Some(vec![RequestRule(Condition::True, reaction)]),
        )]);
        let mut running = proxy.run().await.unwrap();
        let mut conn = TcpStream::connect(addr).await.unwrap();
        write_frame(
            params,
            FrameOpcode::Request(RequestOpcode::Options),
            &[],
            &mut conn,
            &no_compression(),
        )
        .await
        .unwrap();
        assert_matches!(
            tokio::time::timeout(Duration::from_secs(5), running.wait_for_error())
                .await
                .unwrap(),
            Some(ProxyError::Worker(WorkerError::ErrorResponse(
                crate::ForgeError::UnnegotiatedCode
            )))
        );
        running.finish().await.unwrap();
    }

    #[tokio::test]
    async fn dry_mode_forger_proxy_forges_response() {
        setup_tracing();
        let node1_proxy_addr = next_local_address_with_port(9876);

        let this_shall_pass = b"This.Shall.Pass.";
        let test_msg = b"Test";

        let proxy = Proxy::new([Node::new_dry_mode(
            node1_proxy_addr,
            Some(vec![
                RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Register),
                    RequestReaction::forge_response(Arc::new(|RequestFrame { params, .. }| {
                        ResponseFrame::new(
                            params.for_response(),
                            ResponseOpcode::Event,
                            Bytes::from_static(test_msg),
                        )
                    })),
                ),
                RequestRule(
                    Condition::BodyContainsCaseSensitive(Box::new(*this_shall_pass)),
                    RequestReaction::noop(),
                ),
                RequestRule(
                    Condition::True, // only the first matching rule is applied, so "True" covers all remaining cases
                    RequestReaction::forge_response(Arc::new(|RequestFrame { params, .. }| {
                        ResponseFrame::new(
                            params.for_response(),
                            ResponseOpcode::Ready,
                            Bytes::new(),
                        )
                    })),
                ),
            ]),
        )]);
        let running_proxy = proxy.run().await.unwrap();

        let params1 = FrameParams {
            flags: 2,
            version: 0x42,
            stream: 42,
        };
        let opcode1 = FrameOpcode::Request(RequestOpcode::Startup);

        let params2 = FrameParams {
            flags: 4,
            version: 0x04,
            stream: 17,
        };
        let opcode2 = FrameOpcode::Request(RequestOpcode::Register);

        let params3 = FrameParams {
            flags: 8,
            version: 0x04,
            stream: 11,
        };
        let opcode3 = FrameOpcode::Request(RequestOpcode::Execute);

        let body1 = random_body();
        let body2 = random_body();
        let body3 = {
            let mut body = BytesMut::new();
            body.put(&b"uSeLeSs JuNk"[..]);
            body.put(&this_shall_pass[..]);
            body.freeze()
        };

        let mut conn = TcpStream::connect(node1_proxy_addr).await.unwrap();

        write_frame(params1, opcode1, &body1, &mut conn, &no_compression())
            .await
            .unwrap();
        write_frame(params2, opcode2, &body2, &mut conn, &no_compression())
            .await
            .unwrap();
        write_frame(params3, opcode3, &body3, &mut conn, &no_compression())
            .await
            .unwrap();

        let ResponseFrame {
            params: recvd_params,
            opcode: recvd_opcode,
            body: recvd_body,
            wire_body_len: _,
        } = read_response_frame(&mut conn, &no_compression())
            .await
            .unwrap();
        assert_eq!(recvd_params, params1.for_response());
        assert_eq!(recvd_opcode, ResponseOpcode::Ready);
        assert_eq!(recvd_body, Bytes::new());

        let ResponseFrame {
            params: recvd_params,
            opcode: recvd_opcode,
            body: recvd_body,
            wire_body_len: _,
        } = read_response_frame(&mut conn, &no_compression())
            .await
            .unwrap();
        assert_eq!(recvd_params, params2.for_response());
        assert_eq!(recvd_opcode, ResponseOpcode::Event);
        assert_eq!(recvd_body, Bytes::from_static(test_msg));

        running_proxy.finish().await.unwrap();

        assert_matches!(conn.read(&mut [0u8; 1]).await, Ok(0));
    }

    // The test asserts that once a (mock) driver connects to the proxy from some port,
    // the proxy will connect to a shard corresponding to that port and that the target
    // shard number will be sent through the feedback channel.
    #[tokio::test]
    async fn proxy_reports_target_shard_as_feedback() {
        setup_tracing();

        let node_port = 10101;
        let node_real_addr = next_local_address_with_port(node_port);
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        let request_opcode = FrameOpcode::Request(RequestOpcode::Options);
        let response_opcode = FrameOpcode::Response(ResponseOpcode::Ready);

        let body = random_body();

        for shards_count in 2..9 {
            // Two driver connections are simulated, each to a different shard.
            let driver1_shard = shards_count - 1;
            let driver2_shard = shards_count - 2;
            let node_proxy_addr = next_local_address_with_port(node_port);

            let (request_feedback_tx, mut request_feedback_rx) = mpsc::unbounded_channel();
            let (response_feedback_tx, mut response_feedback_rx) = mpsc::unbounded_channel();

            let proxy = Proxy::new([Node::new(
                node_real_addr,
                node_proxy_addr,
                ShardAwareness::FixedNum(shards_count),
                Some(vec![RequestRule(
                    Condition::True,
                    RequestReaction::drop_frame().with_feedback_when_performed(request_feedback_tx),
                )]),
                Some(vec![ResponseRule(
                    Condition::True,
                    ResponseReaction::drop_frame()
                        .with_feedback_when_performed(response_feedback_tx),
                )]),
            )]);
            let running_proxy = proxy.run().await.unwrap();

            /// Choose a source port `p` such that `shard == shard_of_source_port(p)`.
            fn draw_source_port_for_shard(shards_count: u16, shard: u16) -> u16 {
                assert!(shard < shards_count);
                49152u16.next_multiple_of(shards_count) + shard
            }

            async fn bind_socket_for_shard(shards_count: u16, shard: u16) -> TcpSocket {
                let socket = TcpSocket::new_v4().unwrap();
                let initial_port = draw_source_port_for_shard(shards_count, shard);

                let mut desired_addr =
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), initial_port);
                while socket.bind(desired_addr).is_err() {
                    // in search for a port that translates to the desired shard
                    let next_port = desired_addr.port().wrapping_add(shards_count);
                    if next_port == initial_port {
                        panic!("No more ports left");
                    }
                    desired_addr.set_port(next_port);
                }

                socket
            }

            let body_ref = &body;
            let send_frame_to_shard = |driver_shard: u16| async move {
                let socket = bind_socket_for_shard(shards_count, driver_shard).await;
                let mut conn = socket.connect(node_proxy_addr).await.unwrap();

                write_frame(
                    params,
                    request_opcode,
                    body_ref,
                    &mut conn,
                    &no_compression(),
                )
                .await
                .unwrap();
                conn
            };

            let mock_driver1_action = send_frame_to_shard(driver1_shard);
            let mock_driver2_action = send_frame_to_shard(driver2_shard);

            // Accepts two connections and sends a response to each of them.
            let mock_node_action = async {
                let mut conns_futs = (0..2)
                    .map(|_| async {
                        let (mut conn, driver_addr) = mock_node_listener.accept().await.unwrap();
                        respond_with_shard_num(
                            &mut conn,
                            driver_addr.port() % shards_count,
                            &no_compression(),
                        )
                        .await;
                        write_frame(
                            params.for_response(),
                            response_opcode,
                            body_ref,
                            &mut conn,
                            &no_compression(),
                        )
                        .await
                        .unwrap();
                        conn
                    })
                    .collect::<Vec<_>>();
                let conn2 = conns_futs.pop().unwrap().await;
                let conn1 = conns_futs.pop().unwrap().await;
                (conn1, conn2)
            };

            // we keep the connections open until proxy finishes to let it perform clean exit with no disconnects
            let (_node_conns, _driver1_conn, _driver2_conn) =
                join3(mock_node_action, mock_driver1_action, mock_driver2_action).await;

            let assert_feedback_request = |feedback_request: RequestFrame| {
                assert_eq!(feedback_request.params, params);
                assert_eq!(
                    FrameOpcode::Request(feedback_request.opcode),
                    request_opcode
                );
                assert_eq!(feedback_request.body, body);
            };

            let assert_feedback_response = |feedback_response: ResponseFrame| {
                assert_eq!(feedback_response.params, params.for_response());
                assert_eq!(
                    FrameOpcode::Response(feedback_response.opcode),
                    response_opcode
                );
                assert_eq!(feedback_response.body, body);
            };

            let (feedback_request, shard1) = request_feedback_rx.recv().await.unwrap();
            assert_feedback_request(feedback_request);
            let (feedback_request, shard2) = request_feedback_rx.recv().await.unwrap();
            assert_feedback_request(feedback_request);
            let (feedback_response, shard3) = response_feedback_rx.recv().await.unwrap();
            assert_feedback_response(feedback_response);
            let (feedback_response, shard4) = response_feedback_rx.recv().await.unwrap();
            assert_feedback_response(feedback_response);

            // expected: {driver1_shard request, driver1_shard response, driver2_shard request, driver2_shard response}
            let mut expected_shards = [driver1_shard, driver1_shard, driver2_shard, driver2_shard];
            expected_shards.sort_unstable();

            let mut got_shards = [
                shard1.unwrap(),
                shard2.unwrap(),
                shard3.unwrap(),
                shard4.unwrap(),
            ];
            got_shards.sort_unstable();

            assert_eq!(expected_shards, got_shards);

            running_proxy.finish().await.unwrap();
        }
    }

    #[tokio::test]
    async fn proxy_ignores_control_connection_messages() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);

        let (request_feedback_tx, mut request_feedback_rx) = mpsc::unbounded_channel();
        let (response_feedback_tx, mut response_feedback_rx) = mpsc::unbounded_channel();
        let proxy = Proxy::new([Node::new(
            node1_real_addr,
            node1_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![RequestRule(
                Condition::not(Condition::ConnectionRegisteredAnyEvent),
                RequestReaction::noop().with_feedback_when_performed(request_feedback_tx),
            )]),
            Some(vec![ResponseRule(
                Condition::not(Condition::ConnectionRegisteredAnyEvent),
                ResponseReaction::noop().with_feedback_when_performed(response_feedback_tx),
            )]),
        )]);
        let running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        let (mut client_socket, mut server_socket) = join(
            async { TcpStream::connect(node1_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;

        async fn perform_reqest_response<'a>(
            req_opcode: RequestOpcode,
            resp_opcode: ResponseOpcode,
            client_socket_ref: &'a mut TcpStream,
            server_socket_ref: &'a mut TcpStream,
            body_base: &'a str,
        ) {
            let params = FrameParams {
                flags: 0,
                version: 0x04,
                stream: 0,
            };

            write_frame(
                params,
                FrameOpcode::Request(req_opcode),
                (body_base.to_string() + "|request|").as_bytes(),
                client_socket_ref,
                &no_compression(),
            )
            .await
            .unwrap();

            let received_request = read_request_frame(server_socket_ref, &no_compression())
                .await
                .unwrap();
            assert_eq!(received_request.opcode, req_opcode);

            write_frame(
                params.for_response(),
                FrameOpcode::Response(resp_opcode),
                (body_base.to_string() + "|response|").as_bytes(),
                server_socket_ref,
                &no_compression(),
            )
            .await
            .unwrap();

            let received_response = read_response_frame(client_socket_ref, &no_compression())
                .await
                .unwrap();
            assert_eq!(received_response.opcode, resp_opcode);
        }

        // Messages before REGISTER should be fed back to channels
        for i in 0..5 {
            perform_reqest_response(
                RequestOpcode::Query,
                ResponseOpcode::Result,
                &mut client_socket,
                &mut server_socket,
                &format!("message_before_{i}"),
            )
            .await
        }

        perform_reqest_response(
            RequestOpcode::Register,
            ResponseOpcode::Result,
            &mut client_socket,
            &mut server_socket,
            "message_register",
        )
        .await;

        // Messages after REGISTER should be passed through without feedback
        for i in 0..5 {
            perform_reqest_response(
                RequestOpcode::Query,
                ResponseOpcode::Result,
                &mut client_socket,
                &mut server_socket,
                &format!("message_after_{i}"),
            )
            .await
        }

        running_proxy.finish().await.unwrap();

        for _ in 0..5 {
            let (feedback_request, _shard) = request_feedback_rx.recv().await.unwrap();
            assert_eq!(feedback_request.opcode, RequestOpcode::Query);
            let (feedback_response, _shard) = response_feedback_rx.recv().await.unwrap();
            assert_eq!(feedback_response.opcode, ResponseOpcode::Result);
        }

        // Response to REGISTER and further requests / responses should be ignored
        let _ = request_feedback_rx.try_recv().unwrap_err();
        let _ = response_feedback_rx.try_recv().unwrap_err();
    }

    #[tokio::test]
    async fn proxy_compresses_and_decompresses_frames_iff_compression_negotiated() {
        setup_tracing();
        let node1_real_addr = next_local_address_with_port(9876);
        let node1_proxy_addr = next_local_address_with_port(9876);

        let (request_feedback_tx, mut request_feedback_rx) = mpsc::unbounded_channel();
        let (response_feedback_tx, mut response_feedback_rx) = mpsc::unbounded_channel();
        let proxy = Proxy::builder()
            .with_node(
                Node::builder()
                    .real_address(node1_real_addr)
                    .proxy_address(node1_proxy_addr)
                    .shard_awareness(ShardAwareness::Unaware)
                    .request_rules(vec![RequestRule(
                        Condition::True,
                        RequestReaction::noop().with_feedback_when_performed(request_feedback_tx),
                    )])
                    .response_rules(vec![ResponseRule(
                        Condition::True,
                        ResponseReaction::noop().with_feedback_when_performed(response_feedback_tx),
                    )])
                    .build()
                    .expect("valid test node"),
            )
            .build();
        let running_proxy = proxy.run().await.unwrap();

        let mock_node_listener = TcpListener::bind(node1_real_addr).await.unwrap();

        const PARAMS_REQUEST_NO_COMPRESSION: FrameParams = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        const PARAMS_REQUEST_COMPRESSION: FrameParams = FrameParams {
            flags: flag::COMPRESSION,
            ..PARAMS_REQUEST_NO_COMPRESSION
        };
        const PARAMS_RESPONSE_NO_COMPRESSION: FrameParams =
            PARAMS_REQUEST_NO_COMPRESSION.for_response();
        const PARAMS_RESPONSE_COMPRESSION: FrameParams =
            PARAMS_REQUEST_NO_COMPRESSION.for_response();

        let make_driver_conn = async { TcpStream::connect(node1_proxy_addr).await.unwrap() };
        let make_node_conn = async { mock_node_listener.accept().await.unwrap() };

        let (mut driver_conn, (mut node_conn, _)) = join(make_driver_conn, make_node_conn).await;

        /* Outline of the test:
         * 1. "driver" sends an uncompressed, e.g., QUERY frame, feedback returns its uncompressed body,
         *    and "node" receives the uncompressed frame.
         * 2. "node" responds with an uncompressed RESULT frame, feedback returns its uncompressed body,
         *    and "driver" receives the uncompressed frame.
         * 3. "driver" sends an uncompressed STARTUP frame, feedback returns its uncompressed body,
         *    and "node" receives the uncompressed frame. This step also triggers `CompressionWriter::set()`
         *    in the proxy, so the associated `CompressionReader`s are notified about it (and can use
         *    the negotiated compression algorithm to (de)compress the frames sent in steps 4. and 5.).
         * 4. "driver" sends a compressed, e.g., QUERY frame, feedback returns its uncompressed body,
         *    and "node" receives the compressed frame.
         * 5. "node" responds with a compressed RESULT frame, feedback returns its uncompressed body,
         *    and "driver" receives the compressed frame.
         */

        // 1. "driver" sends an uncompressed, e.g., QUERY frame, feedback returns its uncompressed body,
        //    and "node" receives the uncompressed frame.
        {
            let sent_frame = RequestFrame::new(
                PARAMS_REQUEST_NO_COMPRESSION,
                RequestOpcode::Query,
                random_body(),
            );

            sent_frame
                .write(&mut driver_conn, &no_compression())
                .await
                .unwrap();

            let (captured_frame, _) = request_feedback_rx.recv().await.unwrap();
            assert_eq!(captured_frame, sent_frame);

            let received_frame = read_request_frame(&mut node_conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(received_frame, sent_frame);
        }

        // 2. "node" responds with an uncompressed RESULT frame, feedback returns its uncompressed body,
        //    and "driver" receives the uncompressed frame.
        {
            let sent_frame = ResponseFrame::new(
                PARAMS_RESPONSE_NO_COMPRESSION,
                ResponseOpcode::Result,
                random_body(),
            );

            sent_frame
                .write(&mut node_conn, &no_compression())
                .await
                .unwrap();

            let (captured_frame, _) = response_feedback_rx.recv().await.unwrap();
            assert_eq!(captured_frame, sent_frame);

            let received_frame = read_response_frame(&mut driver_conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(received_frame, sent_frame);
        }

        // 3. "driver" sends an uncompressed STARTUP frame, feedback returns its uncompressed body,
        //    and "node" receives the uncompressed frame. This step also triggers `CompressionWriter::set()`
        //    in the proxy, so the associated `CompressionReader`s are notified about it (and can use
        //    the negotiated compression algorithm to (de)compress the frames sent in steps 4. and 5.).
        {
            let startup_body = Startup {
                options: std::iter::once((
                    options::COMPRESSION.into(),
                    Compression::Lz4.as_str().into(),
                ))
                .collect(),
            }
            .to_bytes()
            .unwrap();

            let sent_frame = RequestFrame::new(
                PARAMS_REQUEST_NO_COMPRESSION,
                RequestOpcode::Startup,
                startup_body,
            );

            sent_frame
                .write(&mut driver_conn, &no_compression())
                .await
                .unwrap();

            let (captured_frame, _) = request_feedback_rx.recv().await.unwrap();
            assert_eq!(captured_frame, sent_frame);

            let received_frame = read_request_frame(&mut node_conn, &no_compression())
                .await
                .unwrap();
            assert_eq!(received_frame, sent_frame);
        }

        // 4. "driver" sends a compressed, e.g., QUERY frame, feedback returns its uncompressed body,
        //    and "node" receives the compressed frame.
        {
            let sent_frame = RequestFrame::new(
                PARAMS_REQUEST_COMPRESSION,
                RequestOpcode::Query,
                random_body(),
            );

            sent_frame
                .write(&mut driver_conn, &with_compression(Compression::Lz4))
                .await
                .unwrap();

            let (captured_frame, _) = request_feedback_rx.recv().await.unwrap();
            assert_eq!(captured_frame, sent_frame);

            let received_frame =
                read_request_frame(&mut node_conn, &with_compression(Compression::Lz4))
                    .await
                    .unwrap();
            assert_eq!(received_frame, sent_frame);
        }

        // 5. "node" responds with a compressed RESULT frame, feedback returns its uncompressed body,
        //    and "driver" receives the compressed frame.
        {
            let sent_frame = ResponseFrame::new(
                PARAMS_RESPONSE_COMPRESSION,
                ResponseOpcode::Result,
                random_body(),
            );

            sent_frame
                .write(&mut node_conn, &with_compression(Compression::Lz4))
                .await
                .unwrap();

            let (captured_frame, _) = response_feedback_rx.recv().await.unwrap();
            assert_eq!(captured_frame, sent_frame);

            let received_frame =
                read_response_frame(&mut driver_conn, &with_compression(Compression::Lz4))
                    .await
                    .unwrap();
            assert_eq!(received_frame, sent_frame);
        }

        running_proxy.finish().await.unwrap();
    }

    /// Helper: send a REGISTER frame from the driver side and wait until
    /// the mock node receives it. This is enough for the proxy's
    /// request_processor to register the cc_event_sender for that
    /// connection — no response is needed.
    async fn send_register(driver_conn: &mut TcpStream, node_conn: &mut TcpStream) {
        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        write_frame(
            params,
            FrameOpcode::Request(RequestOpcode::Register),
            b"",
            driver_conn,
            &no_compression(),
        )
        .await
        .unwrap();

        // Wait until the mock node receives the REGISTER so we know the
        // proxy has already processed it and registered the sender.
        let _req = read_request_frame(node_conn, &no_compression())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn inject_event_to_cc_returns_false_when_no_control_connections() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let _mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        // No connections at all — inject should return false.
        assert!(
            !running_proxy.running_nodes[0].inject_event_to_cc(Bytes::from_static(b"test")),
            "inject_event_to_cc should return false with no control connections"
        );

        // finish() may report errors because no real node accepted connections.
        let _ = running_proxy.finish().await;
    }

    #[tokio::test]
    async fn inject_event_to_cc_returns_false_when_connection_did_not_register() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        // Connect but do NOT send REGISTER.
        let _driver_conn = TcpStream::connect(node_proxy_addr).await.unwrap();
        let (_node_conn, _) = mock_node_listener.accept().await.unwrap();

        // Connection exists but hasn't sent REGISTER — inject should return false.
        assert!(
            !running_proxy.running_nodes[0].inject_event_to_cc(Bytes::from_static(b"test")),
            "inject_event_to_cc should return false when no REGISTER was sent"
        );

        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn inject_event_to_cc_delivers_event_after_register() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        let (mut driver_conn, mut node_conn) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;

        // Complete the REGISTER handshake so the proxy registers the cc sender.
        send_register(&mut driver_conn, &mut node_conn).await;

        // Inject an event.
        let event_body = Bytes::from_static(b"injected_event_payload");
        assert!(
            running_proxy.running_nodes[0].inject_event_to_cc(event_body.clone()),
            "inject_event_to_cc should return true after REGISTER"
        );

        // Read the injected frame on the driver side.
        let frame = tokio::time::timeout(
            Duration::from_millis(100),
            read_response_frame(&mut driver_conn, &no_compression()),
        )
        .await
        .expect("timed out waiting for injected event")
        .expect("failed to read injected event frame");

        assert_eq!(frame.opcode, ResponseOpcode::Event);
        assert_eq!(frame.body, event_body);
        assert_eq!(frame.params.stream, -1);

        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn inject_event_to_cc_prunes_closed_connections() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        // Establish first control connection.
        let (mut driver_conn1, mut node_conn1) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        send_register(&mut driver_conn1, &mut node_conn1).await;

        // Establish second control connection.
        let (mut driver_conn2, mut node_conn2) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        send_register(&mut driver_conn2, &mut node_conn2).await;

        // Both connections registered — inject should succeed.
        assert!(running_proxy.running_nodes[0].inject_event_to_cc(Bytes::from_static(b"ev1")));

        // Read event from both.
        let f1 = read_response_frame(&mut driver_conn1, &no_compression())
            .await
            .unwrap();
        let f2 = read_response_frame(&mut driver_conn2, &no_compression())
            .await
            .unwrap();
        assert_eq!(f1.body, Bytes::from_static(b"ev1"));
        assert_eq!(f2.body, Bytes::from_static(b"ev1"));

        // Close connection 1 (both sides).
        drop(driver_conn1);
        drop(node_conn1);

        // Give the proxy a moment to detect the closed connection and clean up
        // its cc_event_sender entry.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Inject again — should still succeed via connection 2, and prune
        // the dead sender for connection 1.
        assert!(running_proxy.running_nodes[0].inject_event_to_cc(Bytes::from_static(b"ev2")));

        let f2 = read_response_frame(&mut driver_conn2, &no_compression())
            .await
            .unwrap();
        assert_eq!(f2.body, Bytes::from_static(b"ev2"));

        // Close connection 2 as well.
        drop(driver_conn2);
        drop(node_conn2);

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Now all control connections are gone — inject should return false.
        assert!(
            !running_proxy.running_nodes[0].inject_event_to_cc(Bytes::from_static(b"ev3")),
            "inject_event_to_cc should return false after all control connections closed"
        );

        // finish() may report DriverDisconnected errors from the intentionally
        // dropped connections — that's expected.
        let _ = running_proxy.finish().await;
    }

    #[tokio::test]
    async fn drop_connection_drops_only_the_matching_connection() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![RequestRule(
                Condition::ConnectionSeqNo(0),
                RequestReaction::drop_connection(),
            )]),
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        let (mut driver_conn0, mut node_conn0) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        let (mut driver_conn1, mut node_conn1) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        // Makes sure that the workers of connection 1 are already running when
        // connection 0 gets dropped.
        send_register(&mut driver_conn1, &mut node_conn1).await;

        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        write_frame(
            params,
            FrameOpcode::Request(RequestOpcode::Options),
            b"",
            &mut driver_conn0,
            &no_compression(),
        )
        .await
        .unwrap();
        assert_matches!(driver_conn0.read(&mut [0u8; 1]).await, Ok(0));
        assert_matches!(node_conn0.read(&mut [0u8; 1]).await, Ok(0));

        // Connection 1 still forwards requests.
        send_register(&mut driver_conn1, &mut node_conn1).await;

        running_proxy.finish().await.unwrap();
    }

    #[tokio::test]
    async fn proxy_closes_connection_when_either_side_disconnects() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            None,
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();

        let (driver_conn, mut node_conn) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        mem::drop(driver_conn);
        assert_matches!(node_conn.read(&mut [0u8; 1]).await, Ok(0));

        let (mut driver_conn, node_conn) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        mem::drop(node_conn);
        assert_matches!(driver_conn.read(&mut [0u8; 1]).await, Ok(0));

        // Only the first error is reported.
        assert_matches!(
            running_proxy.finish().await,
            Err(ProxyError::Worker(WorkerError::DriverDisconnected(_)))
        );
    }

    #[tokio::test]
    async fn closed_control_connection_is_unregistered() {
        setup_tracing();
        let node_real_addr = next_local_address_with_port(9876);
        let node_proxy_addr = next_local_address_with_port(9876);
        let proxy = Proxy::new([Node::new(
            node_real_addr,
            node_proxy_addr,
            ShardAwareness::Unaware,
            Some(vec![RequestRule(
                Condition::RequestOpcode(RequestOpcode::Options),
                RequestReaction::drop_connection(),
            )]),
            None,
        )]);
        let running_proxy = proxy.run().await.unwrap();
        let mock_node_listener = TcpListener::bind(node_real_addr).await.unwrap();
        let cc_event_sender = Arc::clone(&running_proxy.running_nodes[0].cc_event_sender);
        let wait_until_unregistered = || async {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !lock_state(&cc_event_sender).is_empty() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("closed control connection is still registered");
        };

        // Closed by a drop_connection rule.
        let (mut driver_conn, mut node_conn) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        send_register(&mut driver_conn, &mut node_conn).await;
        assert_eq!(lock_state(&cc_event_sender).len(), 1);
        let params = FrameParams {
            flags: 0,
            version: 0x04,
            stream: 0,
        };
        write_frame(
            params,
            FrameOpcode::Request(RequestOpcode::Options),
            b"",
            &mut driver_conn,
            &no_compression(),
        )
        .await
        .unwrap();
        wait_until_unregistered().await;

        // Closed by the driver.
        let (mut driver_conn, mut node_conn) = join(
            async { TcpStream::connect(node_proxy_addr).await.unwrap() },
            async { mock_node_listener.accept().await.unwrap().0 },
        )
        .await;
        send_register(&mut driver_conn, &mut node_conn).await;
        assert_eq!(lock_state(&cc_event_sender).len(), 1);
        mem::drop(driver_conn);
        wait_until_unregistered().await;

        assert_matches!(
            running_proxy.finish().await,
            Err(ProxyError::Worker(WorkerError::DriverDisconnected(_)))
        );
    }
}
