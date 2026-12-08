//! This module provides async functionality for connecting to Redis / Valkey Clusters.
//!
//! The cluster connection is meant to abstract the fact that a cluster is composed of multiple nodes,
//! and to provide an API which is as close as possible to that of a single node connection. In order to do that,
//! the cluster connection maintains connections to each node in the Redis/ Valkey cluster, and can route
//! requests automatically to the relevant nodes. In cases that the cluster connection receives indications
//! that the cluster topology has changed, it will query nodes in order to find the current cluster topology.
//! If it disconnects from some nodes, it will automatically reconnect to those nodes.
//!
//! By default, [`ClusterConnection`] makes use of [`MultiplexedConnection`] and maintains a pool
//! of connections to each node in the cluster.
//!
//! # Requests sent to multiple nodes
//! Some requests are split between nodes by their keys, like `MSET` or `DEL`, or sent to several
//! nodes, like `FLUSHALL`, and their replies are combined according to the request's
//! [`ResponsePolicy`]. An error from such a request might
//! still mean that the request succeeded on some of the nodes.
//!
//! # Example
//! ```rust,no_run
//! use redis::cluster::ClusterClient;
//! use redis::AsyncTypedCommands;
//!
//! async fn fetch_an_integer() -> String {
//!     let nodes = vec!["redis://127.0.0.1/"];
//!     let client = ClusterClient::new(nodes).unwrap();
//!     let mut connection = client.get_async_connection().await.unwrap();
//!     connection.set("test", "test_data").await.unwrap();
//!     let rv = connection.get("test").await.unwrap().unwrap();
//!     return rv;
//! }
//! ```
//!
//! # Pipelining
//! ```rust,no_run
//! use redis::cluster::ClusterClient;
//! use redis::{Value, AsyncCommands};
//!
//! async fn fetch_an_integer() -> redis::RedisResult<()> {
//!     let nodes = vec!["redis://127.0.0.1/"];
//!     let client = ClusterClient::new(nodes).unwrap();
//!     let mut connection = client.get_async_connection().await.unwrap();
//!     let key = "test";
//!
//!     redis::pipe()
//!         .rpush(key, "123").ignore()
//!         .ltrim(key, -10, -1).ignore()
//!         .expire(key, 60).ignore()
//!         .exec_async(&mut connection).await
//! }
//! ```
//!
//! # Pubsub
//!
//! Pubsub, and generally receiving push messages from the cluster nodes, is now supported
//! when defining a connection with [crate::ProtocolVersion::RESP3] and some
//! [crate::aio::AsyncPushSender] to receive the messages on.
//!
//! ```rust,no_run
//! use redis::cluster::ClusterClientBuilder;
//! use redis::{Value, AsyncCommands};
//!
//! async fn fetch_an_integer() -> redis::RedisResult<()> {
//!     let nodes = vec!["redis://127.0.0.1/?protocol=3"];
//!     let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
//!     let client = ClusterClientBuilder::new(nodes)
//!         .use_protocol(redis::ProtocolVersion::RESP3)
//!         .push_sender(tx).build()?;
//!     let mut connection = client.get_async_connection().await?;
//!     connection.subscribe("channel").await?;
//!     while let Some(msg) = rx.recv().await {
//!         println!("Got: {:?}", msg);
//!     }
//!     Ok(())
//! }
//! ```
//!
//! # Sending request to specific node
//! In some cases you'd want to send a request to a specific node in the cluster, instead of
//! letting the cluster connection decide by itself to which node it should send the request.
//! This can happen, for example, if you want to send SCAN commands to each node in the cluster.
//!
//! ```rust,no_run
//! use redis::cluster::ClusterClient;
//! use redis::{Value, AsyncCommands};
//! use redis::cluster_routing::{ RoutingInfo, SingleNodeRoutingInfo };
//!
//! async fn fetch_an_integer() -> redis::RedisResult<Value> {
//!     let nodes = vec!["redis://127.0.0.1/"];
//!     let client = ClusterClient::new(nodes)?;
//!     let mut connection = client.get_async_connection().await?;
//!     let routing_info = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress{
//!         host: "redis://127.0.0.1".to_string(),
//!         port: 6378
//!     });
//!     connection.route_command(redis::cmd("PING"), routing_info).await
//! }
//! ```
use std::{
    collections::{HashMap, HashSet},
    fmt,
    future::Future,
    io,
    ops::Deref,
    pin::{Pin, pin},
    sync::{Arc, Mutex},
    task::{self, Poll},
    time::Duration,
};

mod addressed_push_sender;
mod request;
mod routing;
use crate::{
    AsyncConnectionConfig, Cmd, ConnectionInfo, ErrorKind, IntoConnectionInfo, PushInfo,
    RedisError, RedisFuture, RedisResult, ToRedisArgs, Value,
    aio::{
        ConnectionLike, HandleContainer, MultiplexedConnection, Runtime, SubscribeLikeCommand,
        send_subscribe_like_command,
    },
    check_resp3,
    cluster_async::{addressed_push_sender::AddressedPushSender, request::ResultExpectation},
    cluster_handling::{
        NodeAddress,
        client::ClusterParams,
        get_connection_info,
        read_routing::ReadRoutingStrategy,
        routing::{
            MultipleNodeRoutingInfo, Redirect, ResponsePolicy, Route, RoutingInfo,
            SingleNodeRoutingInfo, SlotAddr,
        },
        slot_cmd,
        slot_map::{SlotMap, SlotRange},
        topology::parse_slots,
    },
    cmd,
    errors::closed_connection_error,
    subscription_tracker::SubscriptionTracker,
};

use crate::ProtocolVersion;
#[cfg(feature = "cache-aio")]
use crate::caching::{CacheManager, CacheStatistics};
use futures_channel::mpsc::UnboundedSender;
use futures_util::{
    future::{self, BoxFuture, FutureExt, select},
    ready,
    sink::Sink,
    stream::{self, Stream, StreamExt},
};
use log::{debug, error, info, trace, warn};
use rand::{rng, seq::IteratorRandom};
use request::{CmdArg, PendingRequest, Request, RequestOutput, RequestState, Retry};
use routing::{InternalRoutingInfo, InternalSingleNodeRouting, route_for_pipeline};
use tokio::sync::{mpsc, oneshot};

struct ClientSideState {
    protocol: ProtocolVersion,
    _task_handle: HandleContainer,
    overall_response_timeout: Option<Duration>,
    runtime: Runtime,
    #[cfg(feature = "cache-aio")]
    cache_manager: Option<CacheManager>,
}

/// This represents an async Redis Cluster connection.
///
/// It stores the underlying connections maintained for each node in the cluster,
/// as well as common parameters for connecting to nodes and executing commands.
#[derive(Clone)]
pub struct ClusterConnection<C = MultiplexedConnection> {
    state: Arc<ClientSideState>,
    sender: mpsc::Sender<Message<C>>,
}

impl<C> ClusterConnection<C>
where
    C: ConnectionLike + Connect + Clone + Send + Sync + Unpin + 'static,
{
    pub(crate) async fn new(
        initial_nodes: &[ConnectionInfo],
        cluster_params: ClusterParams,
    ) -> RedisResult<Self> {
        let (connection, connect_receiver) = Self::new_inner(initial_nodes, cluster_params);
        connect_receiver.await.map_err(|_| {
            RedisError::from((ErrorKind::Io, "Cluster connection task were dropped"))
        })??;
        Ok(connection)
    }

    pub(crate) fn new_pending(
        initial_nodes: &[ConnectionInfo],
        cluster_params: ClusterParams,
    ) -> Self {
        let (connection, _connect_receiver) = Self::new_inner(initial_nodes, cluster_params);
        connection
    }

    pub(crate) fn new_inner(
        initial_nodes: &[ConnectionInfo],
        mut cluster_params: ClusterParams,
    ) -> (Self, oneshot::Receiver<RedisResult<()>>) {
        let protocol = cluster_params.protocol.unwrap_or_default();
        let overall_response_timeout = cluster_params.overall_response_timeout;
        #[cfg(feature = "cache-aio")]
        let cache_manager = cluster_params.cache_manager.clone();
        let runtime = Runtime::locate();

        let (push_sender, mut push_receiver) = futures_channel::mpsc::unbounded();
        let external_push_sender = cluster_params.async_push_sender.take();
        let has_push_sender = external_push_sender.is_some();
        let (sender, mut receiver) = mpsc::channel::<Message<_>>(100);
        let weak_sender = sender.downgrade();

        let mut inner =
            ClusterConnInner::new(initial_nodes, cluster_params, push_sender, has_push_sender);

        let reconnect_from_pushes_task = if protocol.supports_resp3() {
            async move {
                while let Some((addr, msg)) = push_receiver.next().await {
                    if msg.kind == crate::PushKind::Disconnection
                        && let Some(sender) = weak_sender.upgrade()
                    {
                        _ = sender
                            .send(Message {
                                cmd: CmdArg::Reconnect(addr.clone()),
                                sender: ResultExpectation::Internal,
                            })
                            .await;
                    }
                    if let Some(push_sender) = &external_push_sender {
                        crate::aio::send_push(push_sender.as_ref(), msg);
                    }
                }
            }
            .boxed()
        } else {
            future::pending().boxed()
        };

        let (connect_sender, connect_receiver) = oneshot::channel::<RedisResult<()>>();
        let request_stream = async move {
            let connect_result = inner.wait_for_initial_connection().await;
            let _ = connect_sender
                .send(connect_result)
                .inspect_err(|e| debug!("failed internal sending with {e:?}"));

            let _ = stream::poll_fn(move |cx| receiver.poll_recv(cx))
                .map(Ok)
                .forward(inner)
                .await;
        };
        let _task_handle = HandleContainer::new(runtime.spawn(async move {
            select(pin!(request_stream), pin!(reconnect_from_pushes_task)).await;
        }));

        (
            Self {
                sender,
                state: Arc::new(ClientSideState {
                    protocol,
                    _task_handle,
                    overall_response_timeout,
                    runtime,
                    #[cfg(feature = "cache-aio")]
                    cache_manager,
                }),
            },
            connect_receiver,
        )
    }

    /// Send a command to the given `routing`, and aggregate the response according to `response_policy`.
    pub async fn route_command(&mut self, cmd: Cmd, routing: RoutingInfo) -> RedisResult<Value> {
        trace!("send_packed_command");
        let (sender, receiver) = oneshot::channel();
        let request = async {
            self.sender
                .send(Message {
                    cmd: CmdArg::Cmd {
                        cmd: Arc::new(cmd),
                        routing: routing.into(),
                    },
                    sender: ResultExpectation::External(sender),
                })
                .await
                .map_err(|_| {
                    RedisError::from(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "redis_cluster: Unable to send command",
                    ))
                })?;

            receiver
                .await
                .unwrap_or_else(|_| {
                    Err(RedisError::from(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "redis_cluster: Unable to receive command",
                    )))
                })
                .map(|response| match response {
                    Response::Single(value) => value,
                    Response::Multiple(_) => unreachable!(),
                })
        };

        match self.state.overall_response_timeout {
            Some(duration) => self.state.runtime.timeout(duration, request).await?,
            None => request.await,
        }
    }

    /// Send commands in `pipeline` to the given `route`. If `route` is [None], it will be sent to a random node.
    pub async fn route_pipeline(
        &mut self,
        pipeline: crate::Pipeline,
        offset: usize,
        count: usize,
        route: SingleNodeRoutingInfo,
    ) -> RedisResult<Vec<Value>> {
        let (sender, receiver) = oneshot::channel();

        let request = async {
            self.sender
                .send(Message {
                    cmd: CmdArg::Pipeline {
                        pipeline: Arc::new(pipeline),
                        offset,
                        count,
                        route: route.into(),
                    },
                    sender: ResultExpectation::External(sender),
                })
                .await
                .map_err(|_| closed_connection_error())?;
            receiver
                .await
                .unwrap_or_else(|_| Err(closed_connection_error()))
                .map(|response| match response {
                    Response::Multiple(values) => values,
                    Response::Single(_) => unreachable!(),
                })
        };

        match self.state.overall_response_timeout {
            Some(duration) => self.state.runtime.timeout(duration, request).await?,
            None => request.await,
        }
    }

    /// Subscribes to a new channel(s).
    ///
    /// Updates from the sender will be sent on the push sender that was passed to the manager.
    /// If the manager was configured without a push sender, the connection won't be able to pass messages back to the user.
    ///
    /// This method is only available when the connection is using RESP3 protocol, and will return an error otherwise.
    /// It should be noted that the subscription will be automatically resubscribed after disconnections, so the user might
    /// receive additional pushes with [crate::PushKind::Subscribe], later after the subscription completed.
    ///
    /// ```rust,no_run
    /// # async fn func() -> redis::RedisResult<()> {
    /// let nodes = vec!["redis://127.0.0.1/protocol=3"];
    /// let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    /// let client = redis::cluster::ClusterClientBuilder::new(nodes)
    ///   .use_protocol(redis::ProtocolVersion::RESP3)
    ///   .push_sender(tx).build()?;
    /// let mut con = client.get_async_connection().await?;
    /// con.subscribe(&["channel_1", "channel_2"]).await?;
    /// con.unsubscribe(&["channel_1", "channel_2"]).await?;
    /// # Ok(()) }
    /// ```
    pub async fn subscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        check_resp3!(self.state.protocol);
        send_subscribe_like_command(self, SubscribeLikeCommand::Subscribe, channel_name).await
    }

    /// Unsubscribes from channel(s).
    ///
    /// This method is only available when the connection is using RESP3 protocol, and will return an error otherwise.
    pub async fn unsubscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        check_resp3!(self.state.protocol);
        send_subscribe_like_command(self, SubscribeLikeCommand::Unsubscribe, channel_name).await
    }

    /// Subscribes to new channel(s) with pattern(s).
    ///
    /// Updates from the sender will be sent on the push sender that was passed to the manager.
    /// If the manager was configured without a push sender, the manager won't be able to pass messages back to the user.
    ///
    /// This method is only available when the connection is using RESP3 protocol, and will return an error otherwise.
    /// It should be noted that the subscription will be automatically resubscribed after disconnections, so the user might
    /// receive additional pushes with [crate::PushKind::PSubscribe], later after the subscription completed.
    ///
    /// ```rust,no_run
    /// # #[cfg(feature = "aio")]
    /// # async fn do_something() -> redis::RedisResult<()> {
    /// let nodes = vec!["redis://127.0.0.1/protocol=3"];
    /// let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    /// let client = redis::cluster::ClusterClientBuilder::new(nodes)
    ///   .use_protocol(redis::ProtocolVersion::RESP3)
    ///   .push_sender(tx).build()?;
    /// let mut connection = client.get_async_connection().await?;
    /// connection.psubscribe("channel*_1").await?;
    /// connection.psubscribe(&["channel*_2", "channel*_3"]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn psubscribe(&mut self, channel_pattern: impl ToRedisArgs) -> RedisResult<()> {
        check_resp3!(self.state.protocol);
        send_subscribe_like_command(self, SubscribeLikeCommand::PSubscribe, channel_pattern).await
    }

    /// Unsubscribes from channel pattern(s).
    ///
    /// This method is only available when the connection is using RESP3 protocol, and will return an error otherwise.
    pub async fn punsubscribe(&mut self, channel_pattern: impl ToRedisArgs) -> RedisResult<()> {
        check_resp3!(self.state.protocol);
        send_subscribe_like_command(self, SubscribeLikeCommand::PUnsubscribe, channel_pattern).await
    }

    /// Subscribes to a new sharded channel(s).
    ///
    /// Updates from the sender will be sent on the push sender that was passed to the manager.
    /// If the manager was configured without a push sender, the manager won't be able to pass messages back to the user.
    ///
    /// This method is only available when the connection is using RESP3 protocol, and will return an error otherwise.
    /// It should be noted that the subscription will be automatically resubscribed after disconnections, so the user might
    /// receive additional pushes with [crate::PushKind::SSubscribe], later after the subscription completed.
    ///
    /// ```rust,no_run
    /// # async fn func() -> redis::RedisResult<()> {
    /// let nodes = vec!["redis://127.0.0.1/protocol=3"];
    /// let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    /// let client = redis::cluster::ClusterClientBuilder::new(nodes)
    ///   .use_protocol(redis::ProtocolVersion::RESP3)
    ///   .push_sender(tx).build()?;
    /// let mut connection = client.get_async_connection().await?;
    /// connection.ssubscribe(&["channel_1", "channel_2"]).await?;
    /// connection.sunsubscribe(&["channel_1", "channel_2"]).await?;
    /// # Ok(()) }
    /// ```
    pub async fn ssubscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        check_resp3!(self.state.protocol);
        send_subscribe_like_command(self, SubscribeLikeCommand::SSubscribe, channel_name).await
    }

    /// Unsubscribes from sharded channel(s).
    ///
    /// This method is only available when the connection is using RESP3 protocol, and will return an error otherwise.
    pub async fn sunsubscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        check_resp3!(self.state.protocol);
        send_subscribe_like_command(self, SubscribeLikeCommand::SUnsubscribe, channel_name).await
    }
    /// Gets [`CacheStatistics`] for cluster connection if caching is enabled.
    #[cfg(feature = "cache-aio")]
    #[cfg_attr(docsrs, doc(cfg(feature = "cache-aio")))]
    pub fn get_cache_statistics(&self) -> Option<CacheStatistics> {
        self.state.cache_manager.as_ref().map(|cm| cm.statistics())
    }
}

type ConnectionMap<C> = HashMap<NodeAddress, ConnState<C>>;

/// The cluster-wide subscription tracker, present only when the cluster tracks subscriptions (i.e.
/// it has a push sender). Every node's connection shares it, so the subscriptions confirmed by all
/// nodes are tracked in one place.
type SharedSubscriptionTracker = Option<Arc<Mutex<SubscriptionTracker>>>;

#[derive(Clone, Copy)]
enum RefreshMode {
    /// Initial connection or reconnect from initial nodes: eagerly connect primaries and replicas.
    Initial,
    /// Runtime slot refresh: verify primaries (1 attempt) and defer replicas/failed primaries to
    /// background `reconnect_loop`.
    Runtime,
}

enum NodeCheckResult<C> {
    /// Existing connection responded to `PING`.
    Healthy(C),
    /// A new connection was established via `connect_and_check` (or initial connect).
    Replaced(C),
    /// Verification / connect attempt failed.
    Failed { had_existing: bool },
}

#[derive(Clone)]
enum ConnState<C> {
    // Connection has been successfully established at some point.
    Connected(C),
    // Connection is being repaired/reconnected. The old C is retained for faster reconnect.
    Reconnecting(C),
    // New connection that we are trying to connect to.
    Connecting,
}

impl<C> std::fmt::Debug for ConnState<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connected(_) => f.debug_tuple("Connected").finish(),
            Self::Reconnecting(_) => f.debug_tuple("Reconnecting").finish(),
            Self::Connecting => write!(f, "Connecting"),
        }
    }
}

impl<C> ConnState<C> {
    fn connected(&self) -> Option<C>
    where
        C: Clone,
    {
        match self {
            Self::Connected(conn) => Some(conn.clone()),
            Self::Reconnecting(_) | Self::Connecting => None,
        }
    }

    // Get the underlying connection anyway whether it is being reconnected or not.
    fn connected_or_reconnecting(&self) -> Option<C>
    where
        C: Clone,
    {
        match self {
            Self::Connected(conn) | Self::Reconnecting(conn) => Some(conn.clone()),
            Self::Connecting => None,
        }
    }

    fn into_conn(self) -> Option<C> {
        match self {
            Self::Connected(conn) | Self::Reconnecting(conn) => Some(conn),
            Self::Connecting => None,
        }
    }
}

fn mark_reconnecting<C>(connections: &mut ConnectionMap<C>, addr: NodeAddress) {
    connections
        .entry(addr.clone())
        .and_modify(|state| {
            *state = match std::mem::replace(state, ConnState::Connecting) {
                ConnState::Connected(conn) => {
                    warn!("ClusterConnInner: connection to {addr:?} lost; repairing in background");
                    ConnState::Reconnecting(conn)
                }
                other => other,
            };
        })
        .or_insert(ConnState::Connecting);
}

/// This is the internal representation of an async Redis Cluster connection. It stores the
/// underlying connections maintained for each node in the cluster, as well
/// as common parameters for connecting to nodes and executing commands.
struct InnerCore<C> {
    conn_lock: Mutex<(ConnectionMap<C>, SlotMap)>,
    cluster_params: ClusterParams,
    pending_requests_tx: mpsc::UnboundedSender<PendingRequest<C>>,
    initial_nodes: Vec<ConnectionInfo>,
    subscription_tracker: SharedSubscriptionTracker,
    routing_strategy: Option<Box<dyn ReadRoutingStrategy>>,
    push_sender: UnboundedSender<(NodeAddress, PushInfo)>,
}

/// This is a clonable wrapper.
#[derive(Clone)]
struct Core<C>(Arc<InnerCore<C>>);

impl<C> Deref for Core<C> {
    type Target = InnerCore<C>;

    fn deref(&self) -> &InnerCore<C> {
        &self.0
    }
}

impl<C> Core<C>
where
    C: ConnectionLike + Connect + Clone + Send + Sync + 'static,
{
    async fn execute_on_multiple_nodes<'a>(
        &self,
        cmd: &'a Arc<Cmd>,
        routing: &'a MultipleNodeRoutingInfo,
        response_policy: Option<ResponsePolicy>,
    ) -> OperationResult {
        let (receivers, requests): (Vec<_>, Vec<_>) = {
            let guard = self.conn_lock.lock().unwrap();
            if guard.0.is_empty() {
                return (
                    OperationTarget::FanOut,
                    Result::Err(
                        (
                            ErrorKind::ClusterConnectionNotFound,
                            "No connections found for multi-node operation",
                        )
                            .into(),
                    ),
                );
            }
            let to_request = |(addr, cmd): (&NodeAddress, Arc<Cmd>)| {
                guard
                    .0
                    .get(addr)
                    // For a fan-out, we do not want to silently return a partial response
                    // by skipping a shard because of a connection issue.
                    // We are intentionally using a connection under repair (Reconnecting state).
                    // It may or may not succeed. But the aggregate response will be honest.
                    .and_then(ConnState::connected_or_reconnecting)
                    .map(|conn| {
                        let (sender, receiver) = oneshot::channel();
                        let addr = addr.clone();
                        (
                            (addr.clone(), receiver),
                            PendingRequest {
                                retry: 0,
                                sender: request::ResultExpectation::External(sender),
                                cmd: CmdArg::Cmd {
                                    cmd,
                                    routing: InternalSingleNodeRouting::Connection {
                                        identifier: addr,
                                        conn,
                                    }
                                    .into(),
                                },
                            },
                        )
                    })
            };
            let slot_map = &guard.1;

            // TODO - these filter_map calls mean that we ignore nodes that are missing, so the request might
            // succeed although it wasn't sent to some of them, while the sync connection fails it. Now that
            // the policies wait for every node, mapping a missing node to an error here wouldn't keep the
            // requests to the other nodes from being sent.
            match routing {
                MultipleNodeRoutingInfo::AllNodes => slot_map
                    .addresses_for_all_nodes()
                    .into_iter()
                    .filter_map(|addr| to_request((addr, cmd.clone())))
                    .unzip(),
                MultipleNodeRoutingInfo::AllMasters => slot_map
                    .addresses_for_all_primaries()
                    .into_iter()
                    .filter_map(|addr| to_request((addr, cmd.clone())))
                    .unzip(),
                MultipleNodeRoutingInfo::MultiSlot((routes, _)) => slot_map
                    .addresses_for_multi_slot(routes, self.routing_strategy.as_deref())
                    .enumerate()
                    .filter_map(|(index, addr_opt)| {
                        addr_opt.and_then(|addr| {
                            let (_, indices) = routes.get(index).unwrap();
                            let cmd =
                                Arc::new(crate::cluster_routing::command_for_multi_slot_indices(
                                    cmd.as_ref(),
                                    indices.iter(),
                                ));
                            to_request((addr, cmd))
                        })
                    })
                    .unzip(),
            }
        };
        for request in requests {
            let _ = self.pending_requests_tx.send(request);
        }

        (
            OperationTarget::FanOut,
            Self::aggregate_results(receivers, routing, response_policy)
                .await
                .map(Response::Single),
        )
    }

    async fn aggregate_results(
        receivers: Vec<(NodeAddress, oneshot::Receiver<RedisResult<Response>>)>,
        routing: &MultipleNodeRoutingInfo,
        response_policy: Option<ResponsePolicy>,
    ) -> RedisResult<Value> {
        if receivers.is_empty() {
            return Err((
                ErrorKind::ClusterConnectionNotFound,
                "No nodes found for multi-node operation",
            )
                .into());
        }

        let extract_result = |response| match response {
            Response::Single(value) => value,
            Response::Multiple(_) => unreachable!(),
        };

        let convert_result = |res: Result<RedisResult<Response>, _>| {
            res.map_err(|_| {
                RedisError::from((
                    ErrorKind::Client,
                    "request wasn't handled due to internal failure",
                ))
            }) // this happens only if the result sender is dropped before usage.
            .and_then(|res| res.map(extract_result))
        };

        // A node that replied with an error failed its part of the request, like a node that
        // couldn't be reached. Only the `Special` policy passes the nodes' errors on as values.
        let get_receiver = |(_, receiver): (_, oneshot::Receiver<RedisResult<Response>>)| async {
            match convert_result(receiver.await)? {
                Value::ServerError(err) => Err(err.into()),
                value => Ok(value),
            }
        };

        // Waits for every node, even after one of them failed, so that the other nodes' parts of
        // the request aren't dropped while they wait to be retried, and returns the first error
        // in the nodes' order.
        let get_all_results = |receivers: Vec<_>| {
            future::join_all(receivers.into_iter().map(get_receiver))
                .map(|results| results.into_iter().collect::<RedisResult<Vec<_>>>())
        };

        match response_policy.unwrap_or(ResponsePolicy::Special) {
            ResponsePolicy::AllSucceeded => {
                get_all_results(receivers).await.and_then(|mut results| {
                    results.pop().ok_or_else(|| {
                        (
                            ErrorKind::ClusterConnectionNotFound,
                            "No results received for multi-node operation",
                        )
                            .into()
                    })
                })
            }
            ResponsePolicy::OneSucceeded => future::select_ok(
                receivers
                    .into_iter()
                    .map(|tuple| Box::pin(get_receiver(tuple))),
            )
            .await
            .map(|(result, _)| result),
            ResponsePolicy::FirstSucceededNonEmptyOrAllEmpty => {
                // We want to see each response as it arrives, and:
                //  • If we see `Value::Nil`, increment a counter.
                //  • If we see an error, remember it as `last_err`.
                //  • If we see `other_value`, return it immediately.
                //
                // Once the stream is exhausted:
                //  – if all successes were Nil → return Value::Nil (indicates that all shards are empty).
                //  – else → return the last error we saw (or a generic “all‐unavailable” error).
                //
                // If we received a mix of errors and `Nil`s, we can't determine if all shards are empty, thus we return the last received error instead of `Nil`.
                let mut nil_counter = 0;
                let mut last_err = None;
                let resolved = future::join_all(receivers.into_iter().map(get_receiver)).await;
                let num_results = resolved.len();

                for val in resolved {
                    match val {
                        Ok(Value::Nil) => nil_counter += 1,
                        Ok(val) => return Ok(val),
                        Err(err) => {
                            last_err = Some(err);
                        }
                    }
                }

                if nil_counter == num_results {
                    Ok(Value::Nil)
                } else {
                    Err(last_err.unwrap_or_else(|| {
                        (
                            ErrorKind::ClusterConnectionNotFound,
                            "Couldn't find any connection",
                        )
                            .into()
                    }))
                }
            }
            ResponsePolicy::Aggregate(op) => get_all_results(receivers)
                .await
                .and_then(|results| crate::cluster_routing::aggregate(results, op)),
            ResponsePolicy::AggregateLogical(op) => get_all_results(receivers)
                .await
                .and_then(|results| crate::cluster_routing::logical_aggregate(results, op)),
            ResponsePolicy::AggregateArray(op) => get_all_results(receivers)
                .await
                .and_then(|results| crate::cluster_routing::aggregate_array(results, op)),
            ResponsePolicy::CombineArrays => {
                get_all_results(receivers)
                    .await
                    .and_then(|results| match routing {
                        MultipleNodeRoutingInfo::MultiSlot((vec, pattern)) => {
                            crate::cluster_routing::combine_and_sort_array_results(
                                results, vec, pattern,
                            )
                        }
                        _ => crate::cluster_routing::combine_array_results(results),
                    })
            }
            ResponsePolicy::CombineMaps => {
                let resolved = get_all_results(receivers).await?;
                crate::cluster_routing::combine_map_results(resolved)
            }
            ResponsePolicy::Special => {
                // This is our assumption - if there's no coherent way to aggregate the responses, we just map each response to the sender, and pass it to the user.
                let results =
                    future::join_all(receivers.into_iter().map(|(addr, receiver)| async move {
                        let result =
                            convert_result(receiver.await).or_else(|err| match err.try_into() {
                                Ok(server_error) => Ok(Value::ServerError(server_error)),
                                Err(err) => Err(err),
                            })?;
                        Ok::<_, RedisError>((
                            Value::BulkString(addr.to_string().into_bytes()),
                            result,
                        ))
                    }))
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Value::Map(results))
            }
        }
    }

    async fn try_cmd_request(
        &self,
        cmd: Arc<Cmd>,
        routing: InternalRoutingInfo<C>,
    ) -> OperationResult {
        let route = match routing {
            InternalRoutingInfo::SingleNode(single_node_routing) => single_node_routing,
            InternalRoutingInfo::MultiNode((multi_node_routing, response_policy)) => {
                return self
                    .execute_on_multiple_nodes(&cmd, &multi_node_routing, response_policy)
                    .await;
            }
        };

        match self.get_connection(route).await {
            Ok((addr, mut conn)) => (
                addr.into(),
                conn.req_packed_command(&cmd).await.map(Response::Single),
            ),
            Err(err) => (OperationTarget::NotFound, Err(err)),
        }
    }

    async fn try_pipeline_request(
        &self,
        pipeline: Arc<crate::Pipeline>,
        offset: usize,
        count: usize,
        route: InternalSingleNodeRouting<C>,
    ) -> OperationResult {
        match self.get_connection(route).await {
            Ok((addr, mut conn)) => (
                OperationTarget::Node { address: addr },
                conn.req_packed_commands(&pipeline, offset, count)
                    .await
                    .map(Response::Multiple),
            ),
            Err(err) => (OperationTarget::NotFound, Err(err)),
        }
    }

    async fn try_request(self, cmd: CmdArg<C>) -> OperationResult {
        match cmd {
            CmdArg::Reconnect(addr) => (
                OperationTarget::Node { address: addr },
                // this is intended to make the caller trigger reconnection
                Err(RedisError::from((ErrorKind::Io, "connection dropped"))),
            ),
            CmdArg::Cmd { cmd, routing } => self.try_cmd_request(cmd, routing).await,
            CmdArg::Pipeline {
                pipeline,
                offset,
                count,
                route,
            } => {
                self.try_pipeline_request(pipeline, offset, count, route)
                    .await
            }
        }
    }

    async fn get_connection(
        &self,
        route: InternalSingleNodeRouting<C>,
    ) -> RedisResult<(NodeAddress, C)> {
        let route = match route {
            InternalSingleNodeRouting::Random => {
                let guard = self.conn_lock.lock().unwrap();
                return match get_random_connection(&guard.0) {
                    Some((addr, conn)) => Ok((addr, conn)),
                    None => {
                        Err((ErrorKind::ClusterConnectionNotFound, "No connections found").into())
                    }
                };
            }
            InternalSingleNodeRouting::SpecificNode(route) => route,
            InternalSingleNodeRouting::Connection { identifier, conn } => {
                return Ok((identifier, conn));
            }
            InternalSingleNodeRouting::Redirect { redirect, .. } => {
                // redirected requests shouldn't use a random connection, so they have a separate codepath.
                return self.get_redirected_connection(redirect).await;
            }
            InternalSingleNodeRouting::ByAddress(address) => {
                let guard = self.conn_lock.lock().unwrap();
                return match guard.0.get(&address).and_then(ConnState::connected) {
                    Some(conn) => Ok((address, conn)),
                    None => Err((
                        ErrorKind::ClusterConnectionNotFound,
                        "Requested connection not found",
                        address.to_string(),
                    )
                        .into()),
                };
            }
        };

        let guard = self.conn_lock.lock().unwrap();
        let preferred = guard
            .1
            .slot_addr_for_route(route, self.routing_strategy.as_deref())
            .cloned();

        if let Some(ref addr) = preferred
            && let Some(conn) = guard.0.get(addr).and_then(ConnState::connected)
        {
            return Ok((addr.clone(), conn));
        }

        // The preferred node is not connected (e.g. it is being repaired by the `reconnect_loop` future).
        // Instead of erroring or waiting we try a fallback (within the same shard).
        let fallback = guard
            .1
            .shard_fallback_addrs(route)
            .into_iter()
            .find_map(|candidate| {
                guard
                    .0
                    .get(&candidate)
                    .and_then(ConnState::connected)
                    .map(|conn| (candidate, conn))
            });
        if let Some(found) = fallback {
            return Ok(found);
        }

        // Pick the random connection under the same lock as the slot lookup: a recovery in between
        // would have changed the connections and the slot map it was made against.
        if let Some((random_addr, random_conn)) = get_random_connection(&guard.0) {
            return Ok((random_addr, random_conn));
        }

        Err((ErrorKind::ClusterConnectionNotFound, "No connections found").into())
    }

    async fn get_redirected_connection(&self, redirect: Redirect) -> RedisResult<(NodeAddress, C)> {
        let asking = matches!(redirect, Redirect::Ask(_));
        let addr = match redirect {
            Redirect::Moved(addr) | Redirect::Ask(addr) => addr,
        };
        let conn = self
            .conn_lock
            .lock()
            .unwrap()
            .0
            .get(&addr)
            .and_then(ConnState::connected);
        let mut conn = match conn {
            Some(conn) => conn,
            None => self.connect_check_and_add(&addr).await?,
        };
        if asking {
            let mut asking_cmd = crate::cmd::cmd("ASKING");
            asking_cmd.skip_concurrency_limit = true;
            conn.req_packed_command(&asking_cmd)
                .await
                .and_then(|value| value.extract_error())?;
        }

        Ok((addr, conn))
    }

    async fn connect_check_and_add(&self, addr: &NodeAddress) -> RedisResult<C> {
        let subscription_tracker = self.subscription_tracker.clone();
        let conn = connect_and_check::<C>(
            addr,
            &self.cluster_params,
            &self.push_sender,
            subscription_tracker,
        )
        .await?;
        let (conn, newly_installed) = {
            let mut guard = self.conn_lock.lock().unwrap();
            if let Some(ConnState::Connected(existing)) = guard.0.get(addr) {
                (existing.clone(), false)
            } else {
                guard
                    .0
                    .insert(addr.clone(), ConnState::Connected(conn.clone()));
                (conn, true)
            }
        };
        if newly_installed {
            self.resubscribe_node(addr);
        }
        Ok(conn)
    }

    async fn query_slots(conn: &mut C, addr: &NodeAddress, slots: &mut SlotMap) -> RedisResult<()> {
        let mut slot_refresh_cmd = slot_cmd();
        slot_refresh_cmd.skip_concurrency_limit = true;
        let value = conn
            .req_packed_command(&slot_refresh_cmd)
            .await
            .and_then(|value| value.extract_error())?;
        let v: Vec<SlotRange> = parse_slots(value, addr.host())?;
        build_slot_map(slots, v)
    }

    // Query a node to discover slot-> master mappings.
    async fn refresh_slots(self) -> RedisResult<HashSet<NodeAddress>> {
        let (connections, current_primaries) = {
            let guard = self.conn_lock.lock().unwrap();
            let primaries = guard
                .1
                .addresses_for_all_primaries()
                .into_iter()
                .cloned()
                .collect();
            (guard.0.clone(), primaries)
        };
        self.refresh_slots_from(connections, &current_primaries, RefreshMode::Runtime)
            .await
    }

    /// Discovers the topology through `connections`, verifies primary connections (or all nodes on
    /// initial connect), merges the updated routing state into `conn_lock`, and returns addresses
    /// that should be connected or repaired in the background by `reconnect_loop`.
    async fn refresh_slots_from(
        &self,
        mut connections: ConnectionMap<C>,
        current_primaries: &HashSet<NodeAddress>,
        mode: RefreshMode,
    ) -> RedisResult<HashSet<NodeAddress>> {
        let mut query_order = Vec::with_capacity(connections.len());
        query_order.extend(
            connections
                .keys()
                .filter(|addr| current_primaries.contains(*addr))
                .cloned(),
        );
        query_order.extend(
            connections
                .keys()
                .filter(|addr| !current_primaries.contains(*addr))
                .cloned(),
        );

        let mut slots = SlotMap::new();
        let mut found = false;
        let mut last_err = None;
        let mut pass1_failed = HashSet::new();

        // First pass: query previously-known good connections, trying primaries ahead of replicas.
        for addr in &query_order {
            let Some(ConnState::Connected(conn)) = connections.get_mut(addr) else {
                continue;
            };
            match Self::query_slots(conn, addr, &mut slots).await {
                Ok(()) => {
                    found = true;
                    break;
                }
                Err(err) => {
                    pass1_failed.insert(addr.clone());
                    last_err = Some(err);
                }
            }
        }

        // Second pass: repair connections on-demand in the same primary-first order.
        let mut pass2_succeeded = None;
        let mut pass2_failed = HashSet::new();
        if !found {
            for addr in &query_order {
                let prev = connections
                    .get_mut(addr)
                    .and_then(|state| std::mem::replace(state, ConnState::Connecting).into_conn());
                match get_or_create_conn(
                    addr,
                    prev,
                    &self.cluster_params,
                    &self.push_sender,
                    self.subscription_tracker.clone(),
                )
                .await
                {
                    Ok(mut conn) => match Self::query_slots(&mut conn, addr, &mut slots).await {
                        Ok(()) => {
                            pass1_failed.remove(addr);
                            pass2_succeeded = Some((addr.clone(), conn));
                            found = true;
                            break;
                        }
                        Err(err) => {
                            pass2_failed.insert(addr.clone());
                            last_err = Some(err);
                        }
                    },
                    Err(err) => {
                        pass2_failed.insert(addr.clone());
                        last_err = Some(err);
                    }
                }
            }
        }

        if !found {
            return Err(last_err.unwrap_or_else(|| {
                (ErrorKind::ClusterConnectionNotFound, "No connections found").into()
            }));
        }

        let all_nodes: HashSet<NodeAddress> = slots.values().flatten().cloned().collect();
        let primaries: HashSet<NodeAddress> = slots
            .addresses_for_all_primaries()
            .into_iter()
            .cloned()
            .collect();

        let pass2_succeeded_addr = pass2_succeeded.as_ref().map(|(addr, _)| addr);
        let to_check: Vec<(NodeAddress, Option<C>)> = match mode {
            RefreshMode::Initial => all_nodes
                .iter()
                .filter(|addr| pass2_succeeded_addr != Some(*addr) && !pass2_failed.contains(*addr))
                .map(|addr| {
                    let conn = connections.remove(addr).and_then(ConnState::into_conn);
                    (addr.clone(), conn)
                })
                .collect(),
            RefreshMode::Runtime => {
                let guard = self.conn_lock.lock().unwrap();
                primaries
                    .iter()
                    .filter(|addr| {
                        pass2_succeeded_addr != Some(*addr) && !pass2_failed.contains(*addr)
                    })
                    .filter_map(|addr| match guard.0.get(addr) {
                        // Already being repaired by a background `reconnect_loop`.
                        Some(ConnState::Reconnecting(_) | ConnState::Connecting) => None,
                        Some(ConnState::Connected(conn)) => {
                            Some((addr.clone(), Some(conn.clone())))
                        }
                        None => Some((addr.clone(), None)),
                    })
                    .collect()
            }
        };

        let check_results = self.check_nodes(to_check, mode).await;

        if let Some(ref strategy) = self.routing_strategy {
            strategy.on_topology_changed(slots.topology());
        }

        let mut reconnect_addrs = HashSet::new();
        {
            let mut guard = self.conn_lock.lock().unwrap();
            let (live_conns, live_slots) = &mut *guard;

            // The tracker keeps subscriptions of nodes that left the topology: their slots may now
            // be served by another node, which the resubscription below moves the subscriptions to.
            live_conns.retain(|addr, _| all_nodes.contains(addr));

            if let Some((addr, conn)) = pass2_succeeded
                && all_nodes.contains(&addr)
            {
                live_conns.insert(addr, ConnState::Connected(conn));
            }

            for addr in pass2_failed {
                if !all_nodes.contains(&addr) {
                    continue;
                }
                match live_conns.get(&addr) {
                    Some(ConnState::Reconnecting(_) | ConnState::Connecting) => {}
                    Some(ConnState::Connected(_)) => {
                        live_conns.remove(&addr);
                        reconnect_addrs.insert(addr);
                    }
                    None => {
                        reconnect_addrs.insert(addr);
                    }
                }
            }

            for (addr, result) in check_results {
                match result {
                    NodeCheckResult::Healthy(conn) => {
                        if matches!(live_conns.get(&addr), None | Some(ConnState::Connecting)) {
                            live_conns.insert(addr, ConnState::Connected(conn));
                        }
                    }
                    NodeCheckResult::Replaced(conn) => {
                        live_conns.insert(addr, ConnState::Connected(conn));
                    }
                    NodeCheckResult::Failed { had_existing } => match live_conns.get(&addr) {
                        Some(ConnState::Reconnecting(_) | ConnState::Connecting) => {}
                        Some(ConnState::Connected(_))
                            if !had_existing && matches!(mode, RefreshMode::Runtime) => {}
                        Some(ConnState::Connected(_)) => {
                            live_conns.remove(&addr);
                            reconnect_addrs.insert(addr);
                        }
                        None => {
                            reconnect_addrs.insert(addr);
                        }
                    },
                }
            }

            // In runtime refreshes, replicas are neither pinged nor dialed synchronously: keep
            // existing states intact and hand missing or Pass-1-failed replicas to `reconnect_loop`.
            if matches!(mode, RefreshMode::Runtime) {
                for addr in all_nodes.iter().filter(|addr| !primaries.contains(*addr)) {
                    match live_conns.get(addr) {
                        None => {
                            reconnect_addrs.insert(addr.clone());
                        }
                        Some(ConnState::Connected(_)) if pass1_failed.contains(addr) => {
                            reconnect_addrs.insert(addr.clone());
                        }
                        Some(
                            ConnState::Connected(_)
                            | ConnState::Reconnecting(_)
                            | ConnState::Connecting,
                        ) => {}
                    }
                }
            }

            *live_slots = slots;
        }

        // The slot map may have changed, so resubscribe currently connected nodes to the
        // subscriptions whose slots they now own. Background-reconnected nodes run
        // `resubscribe_node` once their reconnect finishes.
        self.resubscribe_all(&reconnect_addrs);

        Ok(reconnect_addrs)
    }

    async fn check_nodes(
        &self,
        nodes: Vec<(NodeAddress, Option<C>)>,
        mode: RefreshMode,
    ) -> Vec<(NodeAddress, NodeCheckResult<C>)> {
        let concurrency = nodes.len().max(8);
        let checks = nodes.into_iter().map(|(addr, existing)| async move {
            let result = match mode {
                RefreshMode::Initial => {
                    match get_or_create_conn(
                        &addr,
                        existing,
                        &self.cluster_params,
                        &self.push_sender,
                        self.subscription_tracker.clone(),
                    )
                    .await
                    {
                        Ok(conn) => NodeCheckResult::Replaced(conn),
                        Err(_) => NodeCheckResult::Failed {
                            had_existing: false,
                        },
                    }
                }
                RefreshMode::Runtime => {
                    let had_existing = existing.is_some();
                    if let Some(mut conn) = existing
                        && check_connection(&mut conn).await.is_ok()
                    {
                        NodeCheckResult::Healthy(conn)
                    } else {
                        match connect_and_check(
                            &addr,
                            &self.cluster_params,
                            &self.push_sender,
                            self.subscription_tracker.clone(),
                        )
                        .await
                        {
                            Ok(conn) => NodeCheckResult::Replaced(conn),
                            Err(_) => NodeCheckResult::Failed { had_existing },
                        }
                    }
                }
            };
            (addr, result)
        });

        stream::iter(checks)
            .buffer_unordered(concurrency)
            .collect()
            .await
    }

    /// Re-subscribes every currently connected node to the tracked subscriptions whose slots it
    /// currently owns, skipping nodes that are about to be repaired by `reconnect_loop`.
    fn resubscribe_all(&self, pending_reconnects: &HashSet<NodeAddress>) {
        let Some(tracker) = self.subscription_tracker.as_ref() else {
            return;
        };
        let (mut pipelines, connected_addrs) = {
            let tracker = tracker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let guard = self.conn_lock.lock().unwrap();
            let pipelines =
                subscription_pipelines(&tracker, &guard.1, self.routing_strategy.as_deref());
            let connected_addrs: Vec<NodeAddress> = guard
                .0
                .iter()
                .filter(|(addr, state)| {
                    matches!(state, ConnState::Connected(_)) && !pending_reconnects.contains(addr)
                })
                .map(|(addr, _)| addr.clone())
                .collect();
            (pipelines, connected_addrs)
        };

        for addr in connected_addrs {
            if let Some(subscription_pipe) = pipelines.remove(&addr) {
                self.send_subscription_pipeline(&addr, subscription_pipe);
            }
        }
    }

    /// Re-subscribes a reconnected connection to the tracked subscriptions whose slots it owns.
    fn resubscribe_node(&self, reconnected_addr: &NodeAddress) {
        let Some(tracker) = self.subscription_tracker.as_ref() else {
            return;
        };
        let subscription_pipe = subscriptions_for_node(
            &tracker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            &self.conn_lock.lock().unwrap().1,
            reconnected_addr,
            self.routing_strategy.as_deref(),
        );

        self.send_subscription_pipeline(reconnected_addr, subscription_pipe);
    }

    fn send_subscription_pipeline(&self, addr: &NodeAddress, subscription_pipe: crate::Pipeline) {
        for cmd in subscription_pipe.into_cmd_iter() {
            let request = PendingRequest {
                retry: 0,
                sender: request::ResultExpectation::Internal,
                cmd: CmdArg::Cmd {
                    cmd: Arc::new(cmd),
                    routing: InternalSingleNodeRouting::<C>::ByAddress(addr.clone()).into(),
                },
            };
            let _ = self
                .pending_requests_tx
                .send(request)
                .inspect_err(|e| debug!("Failed internal send {e:?}"));
        }
    }
}

/// This is the sink for requests sent by the user.
/// It holds the stream of requests which are "in flight", E.G. on their way to the server,
/// and the inner representation of the connection.
struct ClusterConnInner<C> {
    inner: Core<C>,
    state: ConnectionState,
    #[allow(clippy::complexity)]
    in_flight_requests: stream::FuturesUnordered<Pin<Box<Request<C>>>>,
    reconnect_futures: stream::FuturesUnordered<BoxFuture<'static, NodeAddress>>,
    pending_requests_rx: mpsc::UnboundedReceiver<PendingRequest<C>>,
    refresh_error: Option<RedisError>,
}

// Keep trying to repair `addr` until it is re-connected, or the node
// has left the topology.
// This is a continuous attempt to reconnect rather than one-shot.
async fn reconnect_loop<C>(core: Core<C>, addr: NodeAddress) -> NodeAddress
where
    C: ConnectionLike + Connect + Clone + Send + Sync + 'static,
{
    {
        let mut guard = core.conn_lock.lock().unwrap();
        if !guard.1.addresses_for_all_nodes().contains(&addr)
            || matches!(
                guard.0.get(&addr),
                Some(ConnState::Reconnecting(_) | ConnState::Connecting)
            )
        {
            return addr;
        }
        mark_reconnecting(&mut guard.0, addr.clone());
    }

    let mut backoff = Duration::from_millis(50);
    let mut attempts = 0;
    loop {
        attempts += 1;
        if core
            .cluster_params
            .max_connection_attempts
            .is_some_and(|max| max.get() < attempts)
        {
            let mut guard = core.conn_lock.lock().unwrap();
            if !matches!(guard.0.get(&addr), Some(ConnState::Connected(_))) {
                guard.0.remove(&addr);
            }
            break;
        }
        let prev = {
            let mut guard = core.conn_lock.lock().unwrap();
            if matches!(guard.0.get(&addr), Some(ConnState::Connected(_))) {
                break;
            }
            if !guard.1.addresses_for_all_nodes().contains(&addr) {
                guard.0.remove(&addr);
                break;
            }
            guard
                .0
                .get(&addr)
                .and_then(ConnState::connected_or_reconnecting)
        };

        match get_or_create_conn(
            &addr,
            prev,
            &core.cluster_params,
            &core.push_sender,
            core.subscription_tracker.clone(),
        )
        .await
        {
            Ok(conn) => {
                let newly_installed = {
                    let mut guard = core.conn_lock.lock().unwrap();
                    let in_topology = guard.1.addresses_for_all_nodes().contains(&addr);

                    if !in_topology || matches!(guard.0.get(&addr), Some(ConnState::Connected(_))) {
                        false
                    } else {
                        guard.0.insert(addr.clone(), ConnState::Connected(conn));
                        true
                    }
                };

                if newly_installed {
                    info!("ClusterConnInner: reconnected to {addr:?} ");
                    core.resubscribe_node(&addr);
                }
                break;
            }
            Err(err) => {
                debug!("repair_node: failed to reconnect {addr:?}: {err:?}");
            }
        }

        boxed_sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
    addr
}

fn boxed_sleep(duration: Duration) -> BoxFuture<'static, ()> {
    Box::pin(Runtime::locate_and_sleep(duration))
}

#[derive(Debug, PartialEq)]
pub(crate) enum Response {
    Single(Value),
    Multiple(Vec<Value>),
}

#[derive(Debug)]
enum OperationTarget {
    Node { address: NodeAddress },
    NotFound,
    FanOut,
}
type OperationResult = (OperationTarget, Result<Response, RedisError>);

impl From<NodeAddress> for OperationTarget {
    fn from(address: NodeAddress) -> Self {
        Self::Node { address }
    }
}

struct Message<C> {
    cmd: CmdArg<C>,
    sender: ResultExpectation,
}

enum RecoverFuture {
    RecoverSlots(BoxFuture<'static, RedisResult<HashSet<NodeAddress>>>),
    ReconnectInitial(BoxFuture<'static, RedisResult<HashSet<NodeAddress>>>),
}

enum ConnectionState {
    PollComplete,
    Recover(RecoverFuture),
}

impl fmt::Debug for ConnectionState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::PollComplete => "PollComplete",
                Self::Recover(_) => "Recover",
            }
        )
    }
}

fn build_slot_map(slot_map: &mut SlotMap, slots_data: Vec<SlotRange>) -> RedisResult<()> {
    slot_map.clear();
    slot_map.fill_slots(slots_data);
    trace!("{slot_map:?}");
    Ok(())
}

impl<C> ClusterConnInner<C>
where
    C: ConnectionLike + Connect + Clone + Send + Sync + 'static,
{
    fn new(
        initial_nodes: &[ConnectionInfo],
        cluster_params: ClusterParams,
        push_sender: UnboundedSender<(NodeAddress, PushInfo)>,
        has_push_sender: bool,
    ) -> Self {
        let subscription_tracker =
            has_push_sender.then(|| Arc::new(Mutex::new(SubscriptionTracker::default())));

        let routing_strategy = cluster_params
            .read_routing_factory
            .as_ref()
            .map(|f| f.create_strategy());

        let (pending_requests_tx, pending_requests_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(InnerCore {
            conn_lock: Mutex::new((Default::default(), SlotMap::new())),
            cluster_params,
            pending_requests_tx,
            initial_nodes: initial_nodes.to_vec(),
            subscription_tracker,
            routing_strategy,
            push_sender,
        });
        let core = Core(inner);
        let mut inner = Self {
            inner: core,
            in_flight_requests: Default::default(),
            reconnect_futures: Default::default(),
            pending_requests_rx,
            refresh_error: None,
            state: ConnectionState::PollComplete,
        };
        inner.state = ConnectionState::Recover(RecoverFuture::ReconnectInitial(Box::pin(
            inner.reconnect_to_initial_nodes(),
        )));
        inner
    }

    async fn create_initial_connections(
        initial_nodes: &[ConnectionInfo],
        params: &ClusterParams,
        push_sender: &UnboundedSender<(NodeAddress, PushInfo)>,
        subscription_tracker: &SharedSubscriptionTracker,
    ) -> RedisResult<ConnectionMap<C>> {
        let (connections, error) = stream::iter(initial_nodes.iter().cloned())
            .map(async move |info| {
                let addr = NodeAddress::try_from(&info.addr)?;
                let result =
                    connect_and_check(&addr, params, push_sender, subscription_tracker.clone())
                        .await;
                match result {
                    Ok(conn) => Ok((addr, conn)),
                    Err(e) => {
                        debug!("Failed to connect to initial node: {e:?}");
                        Err(e)
                    }
                }
            })
            .buffer_unordered(initial_nodes.len())
            .fold(
                (ConnectionMap::<C>::with_capacity(initial_nodes.len()), None),
                |(mut connections, mut error), result| async move {
                    match result {
                        Ok((addr, conn)) => {
                            connections.insert(addr, ConnState::Connected(conn));
                        }
                        Err(err) => {
                            // Store at least one error to use as detail in the connection error if
                            // all connections fail.
                            error = Some(err);
                        }
                    }
                    (connections, error)
                },
            )
            .await;
        if connections.is_empty() {
            if let Some(err) = error {
                return Err(RedisError::from((
                    ErrorKind::Io,
                    "Failed to create initial connections",
                    err.to_string(),
                )));
            } else {
                return Err(RedisError::from((
                    ErrorKind::Io,
                    "Failed to create initial connections",
                )));
            }
        }
        Ok(connections)
    }

    fn reconnect_to_initial_nodes(
        &mut self,
    ) -> impl Future<Output = RedisResult<HashSet<NodeAddress>>> + use<C> {
        debug!("Received request to reconnect to initial nodes");
        let inner = self.inner.clone();
        async move {
            let connection_map = Self::create_initial_connections(
                &inner.initial_nodes,
                &inner.cluster_params,
                &inner.push_sender,
                &inner.subscription_tracker,
            )
            .await?;
            let current_primaries = inner
                .conn_lock
                .lock()
                .unwrap()
                .1
                .addresses_for_all_primaries()
                .into_iter()
                .cloned()
                .collect();
            // The initial connections are installed together with the slots they discover, so
            // that no request routes by them alone.
            inner
                .refresh_slots_from(connection_map, &current_primaries, RefreshMode::Initial)
                .await
        }
    }

    // Create reconnecting futures and register them into `reconnect_futures`
    // so we can poll them at the next poll_flush iteration.
    fn register_reconnect_futures(&mut self, addrs: HashSet<NodeAddress>) {
        // This is best-effort, non-blocking, opportunistic check to see
        // if there is already a repair in progress.
        // This is not load-bearing since the real dedupe logic lives inside reconnect_loop.
        let opportunistic_guard = self.inner.conn_lock.try_lock().ok();
        for addr in addrs {
            if let Some(guard) = &opportunistic_guard
                && matches!(
                    guard.0.get(&addr),
                    Some(ConnState::Reconnecting(_) | ConnState::Connecting)
                )
            {
                continue;
            }
            self.reconnect_futures
                .push(Box::pin(reconnect_loop(self.inner.clone(), addr)));
        }
    }

    fn poll_reconnects(&mut self, cx: &mut task::Context<'_>) {
        while let Poll::Ready(Some(_)) = Pin::new(&mut self.reconnect_futures).poll_next(cx) {}
    }

    async fn wait_for_initial_connection(&mut self) -> RedisResult<()> {
        if let ConnectionState::Recover(fut) =
            std::mem::replace(&mut self.state, ConnectionState::PollComplete)
        {
            let reconnect_addrs = match fut {
                RecoverFuture::RecoverSlots(fut) | RecoverFuture::ReconnectInitial(fut) => {
                    fut.await?
                }
            };
            self.register_reconnect_futures(reconnect_addrs);
        }
        Ok(())
    }

    fn poll_recover(&mut self, cx: &mut task::Context<'_>) -> Poll<Result<(), RedisError>> {
        let recover_future = match &mut self.state {
            ConnectionState::PollComplete => return Poll::Ready(Ok(())),
            ConnectionState::Recover(future) => future,
        };
        let res = match recover_future {
            RecoverFuture::RecoverSlots(future) => match ready!(future.as_mut().poll(cx)) {
                Ok(reconnect_addrs) => {
                    info!("async cluster client recovery: slot refresh complete");
                    self.state = ConnectionState::PollComplete;
                    self.register_reconnect_futures(reconnect_addrs);
                    Ok(())
                }
                Err(err) => {
                    error!("async cluster client recovery: slot refresh failed: `{err}`");
                    *future = Box::pin(self.inner.clone().refresh_slots());
                    Err(err)
                }
            },
            RecoverFuture::ReconnectInitial(future) => {
                match ready!(future.as_mut().poll(cx)) {
                    Ok(reconnect_addrs) => {
                        info!("async cluster client recovery: reconnect to initial nodes complete");
                        self.register_reconnect_futures(reconnect_addrs);
                    }
                    Err(err) => {
                        error!(
                            "async cluster client recovery: reconnect to initial nodes failed: `{err}`"
                        );
                    }
                }
                self.state = ConnectionState::PollComplete;
                Ok(())
            }
        };
        Poll::Ready(res)
    }

    fn handle_retries(&mut self, request_handling: Option<Retry<C>>) {
        match request_handling {
            Some(Retry::MoveToPending { request }) => {
                let _ = self.inner.pending_requests_tx.send(request);
            }
            Some(Retry::Immediately { request }) => {
                let future = self.inner.clone().try_request(request.cmd.clone());
                self.in_flight_requests.push(Box::pin(Request {
                    request: Some(request),
                    future: RequestState::Future {
                        future: Box::pin(future),
                    },
                }));
            }
            Some(Retry::AfterSleep {
                request,
                sleep_duration,
            }) => {
                let future = RequestState::Sleep {
                    sleep: boxed_sleep(sleep_duration),
                };
                self.in_flight_requests.push(Box::pin(Request {
                    request: Some(request),
                    future,
                }));
            }
            None => {}
        }
    }

    fn dispatch_pending(&mut self, cx: &mut task::Context<'_>) {
        // `poll_recv` registers the waker when the queue is empty, so that requests queued later
        // wake the task instead of being stranded.
        while let Poll::Ready(Some(request)) = self.pending_requests_rx.poll_recv(cx) {
            // Drop the request if no-one is waiting for a response to free up resources for
            // requests callers care about (load shedding). It will be ambiguous whether the
            // request actually goes through regardless.
            if request.sender.is_closed() {
                continue;
            }

            let future = self.inner.clone().try_request(request.cmd.clone()).boxed();
            self.in_flight_requests.push(Box::pin(Request {
                request: Some(request),
                future: RequestState::Future { future },
            }));
        }
    }

    fn poll_in_flight(&mut self, cx: &mut task::Context<'_>) -> Poll<PollFlushAction> {
        let mut poll_flush_action = PollFlushAction::None;

        loop {
            let (request_handling, next) =
                match Pin::new(&mut self.in_flight_requests).poll_next(cx) {
                    Poll::Ready(Some(RequestOutput::Abandoned)) => continue,
                    Poll::Ready(Some(RequestOutput::ReadyToRetry(request))) => {
                        (Some(Retry::Immediately { request }), PollFlushAction::None)
                    }
                    Poll::Ready(Some(RequestOutput::Completed { result, request })) => {
                        request::choose_response(
                            result,
                            request,
                            &self.inner.cluster_params.retry_params,
                            |slot, addr| {
                                self.inner
                                    .conn_lock
                                    .lock()
                                    .unwrap()
                                    .1
                                    .primary_for_slot(slot)
                                    == Some(addr)
                            },
                        )
                    }
                    Poll::Ready(None) | Poll::Pending => break,
                };

            self.handle_retries(request_handling);
            poll_flush_action = poll_flush_action.change_state(next);
        }

        if !matches!(poll_flush_action, PollFlushAction::None) || self.in_flight_requests.is_empty()
        {
            Poll::Ready(poll_flush_action)
        } else {
            Poll::Pending
        }
    }

    fn poll_complete(&mut self, cx: &mut task::Context<'_>) -> Poll<PollFlushAction> {
        self.dispatch_pending(cx);
        self.poll_in_flight(cx)
    }

    fn send_refresh_error(&mut self) {
        let Some(refresh_error) = self.refresh_error.take() else {
            return;
        };

        let mut inflight_requests = Vec::new();
        for mut request in Pin::new(&mut self.in_flight_requests).iter_pin_mut() {
            let mut request = request.as_mut();
            let Some(pending_request) = request.request.take() else {
                continue;
            };

            inflight_requests.push(pending_request);
        }
        if inflight_requests.is_empty() {
            // Use a separate binding for this to release the lock guard before calling send.
            let maybe_request = self.pending_requests_rx.try_recv().ok();
            if let Some(request) = maybe_request {
                inflight_requests.push(request);
            }
        }
        for pending_request in inflight_requests {
            self.handle_retries(
                request::choose_response(
                    (OperationTarget::NotFound, Err(refresh_error.clone())),
                    pending_request,
                    &self.inner.cluster_params.retry_params,
                    |_, _| false,
                )
                .0,
            );
        }
    }
}

fn subscription_pipelines(
    tracker: &SubscriptionTracker,
    slot_map: &SlotMap,
    routing_strategy: Option<&dyn ReadRoutingStrategy>,
) -> HashMap<NodeAddress, crate::Pipeline> {
    tracker.get_subscription_pipelines_by(|subscription| {
        subscription_owner(slot_map, subscription, routing_strategy)
    })
}

fn subscriptions_for_node(
    tracker: &SubscriptionTracker,
    slot_map: &SlotMap,
    addr: &NodeAddress,
    routing_strategy: Option<&dyn ReadRoutingStrategy>,
) -> crate::Pipeline {
    tracker.get_subscription_pipeline_for_owner(addr, |subscription| {
        subscription_owner(slot_map, subscription, routing_strategy)
    })
}

fn subscription_owner(
    slot_map: &SlotMap,
    subscription: &[u8],
    routing_strategy: Option<&dyn ReadRoutingStrategy>,
) -> Option<NodeAddress> {
    slot_map
        .slot_addr_for_route(
            // Subscription commands are routed by their first channel, and are marked read-only,
            // so they use `ReplicaOptional` like `RoutingInfo` does.
            Route::with_key(subscription, SlotAddr::ReplicaOptional),
            routing_strategy,
        )
        .cloned()
}

async fn get_or_create_conn<C>(
    addr: &NodeAddress,
    conn_option: Option<C>,
    params: &ClusterParams,
    push_sender: &UnboundedSender<(NodeAddress, PushInfo)>,
    subscription_tracker: Option<Arc<Mutex<SubscriptionTracker>>>,
) -> RedisResult<C>
where
    C: Connect + ConnectionLike + Clone + Send + Sync + 'static,
{
    if let Some(mut conn) = conn_option
        && check_connection(&mut conn).await.is_ok()
    {
        Ok(conn)
    } else {
        connect_and_check(addr, params, push_sender, subscription_tracker).await
    }
}

#[derive(Debug, PartialEq)]
enum PollFlushAction {
    None,
    RebuildSlots,
    Reconnect(HashSet<NodeAddress>),
    ReconnectFromInitialConnections,
}

impl PollFlushAction {
    fn change_state(self, next_state: Self) -> Self {
        match (self, next_state) {
            (Self::None, next_state) | (next_state, Self::None) => next_state,
            (Self::ReconnectFromInitialConnections, _)
            | (_, Self::ReconnectFromInitialConnections) => Self::ReconnectFromInitialConnections,

            (Self::RebuildSlots, _) | (_, Self::RebuildSlots) => Self::RebuildSlots,

            (Self::Reconnect(mut addrs), Self::Reconnect(new_addrs)) => {
                addrs.extend(new_addrs);
                Self::Reconnect(addrs)
            }
        }
    }
}

impl<C> Sink<Message<C>> for ClusterConnInner<C>
where
    C: ConnectionLike + Connect + Clone + Send + Sync + Unpin + 'static,
{
    type Error = ();

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut task::Context) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: Message<C>) -> Result<(), Self::Error> {
        trace!("start_send");
        let Message { cmd, sender } = item;

        let _ = self.inner.pending_requests_tx.send(PendingRequest {
            retry: 0,
            sender,
            cmd,
        });
        Ok(())
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
    ) -> Poll<Result<(), Self::Error>> {
        trace!("poll_flush: {:?}", self.state);
        loop {
            self.send_refresh_error();

            // If we have a recovery future, poll it until completion first.
            let Poll::Ready(recovered) = self.as_mut().poll_recover(cx) else {
                // In-flight requests and reconnects keep making progress while the recovery runs.
                // The action the completed requests ask for is discarded: the running recovery
                // refreshes the topology and checks every connection anyway, and whatever it
                // misses is reported again by the next request that hits it. New requests aren't
                // dispatched until the recovery completes.
                self.poll_reconnects(cx);
                let _ = self.poll_in_flight(cx);
                return Poll::Pending;
            };
            if let Err(err) = recovered {
                self.refresh_error = Some(err);

                // Give other tasks a chance to progress before we try to recover
                // again. Since the future may not have registered a wake up we do so
                // now so the task is not forgotten
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.poll_reconnects(cx);

            match ready!(self.poll_complete(cx)) {
                PollFlushAction::None => return Poll::Ready(Ok(())),
                PollFlushAction::RebuildSlots => {
                    warn!("async cluster client recovery: beginning slot refresh");
                    self.state = ConnectionState::Recover(RecoverFuture::RecoverSlots(Box::pin(
                        self.inner.clone().refresh_slots(),
                    )));
                }
                PollFlushAction::Reconnect(addrs) => {
                    self.register_reconnect_futures(addrs);
                }
                PollFlushAction::ReconnectFromInitialConnections => {
                    warn!("async cluster client recovery: beginning reconnect to initial nodes");
                    self.state = ConnectionState::Recover(RecoverFuture::ReconnectInitial(
                        Box::pin(self.reconnect_to_initial_nodes()),
                    ));
                }
            }
        }
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
    ) -> Poll<Result<(), Self::Error>> {
        // Try to drive any in flight requests to completion
        match self.poll_complete(cx) {
            Poll::Ready(PollFlushAction::None) | Poll::Pending => (),
            Poll::Ready(_) => Err(())?,
        }
        // If we no longer have any requests in flight we are done (skips any reconnection
        // attempts)
        if self.in_flight_requests.is_empty() {
            return Poll::Ready(Ok(()));
        }

        self.poll_flush(cx)
    }
}

impl<C> ConnectionLike for ClusterConnection<C>
where
    C: ConnectionLike + Send + Clone + Unpin + Sync + Connect + 'static,
{
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        let routing = RoutingInfo::for_routable(cmd)
            .unwrap_or(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random));
        self.route_command(cmd.clone(), routing).boxed()
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a crate::Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        async move {
            let route = route_for_pipeline(pipeline)?;
            self.route_pipeline(pipeline.clone(), offset, count, route.into())
                .await
        }
        .boxed()
    }

    fn get_db(&self) -> i64 {
        0
    }
}
/// Implements the process of connecting to a Redis server
/// and obtaining a connection handle.
pub trait Connect: Sized {
    /// Connect to a node, returning handle for command execution.
    fn connect_with_config<'a, T>(info: T, config: AsyncConnectionConfig) -> RedisFuture<'a, Self>
    where
        T: IntoConnectionInfo + Send + 'a;
}

impl Connect for MultiplexedConnection {
    fn connect_with_config<'a, T>(info: T, config: AsyncConnectionConfig) -> RedisFuture<'a, Self>
    where
        T: IntoConnectionInfo + Send + 'a,
    {
        async move {
            let connection_info = info.into_connection_info()?;
            let client = crate::Client::open(connection_info)?;
            client
                .get_multiplexed_async_connection_with_config(&config)
                .await
        }
        .boxed()
    }
}

async fn connect_and_check<C>(
    node: &NodeAddress,
    params: &ClusterParams,
    push_sender: &UnboundedSender<(NodeAddress, PushInfo)>,
    subscription_tracker: Option<Arc<Mutex<SubscriptionTracker>>>,
) -> RedisResult<C>
where
    C: ConnectionLike + Connect + Send + 'static,
{
    let info = get_connection_info(node, params);
    let mut config =
        AsyncConnectionConfig::default().set_connection_timeout(Some(params.connection_timeout));
    config = config.set_response_timeout(params.response_timeout);

    if let Some(subscription_tracker) = subscription_tracker {
        config = config.set_subscription_tracker_internal(subscription_tracker);
    }

    if info.redis.protocol.supports_resp3() {
        config =
            config.set_push_sender(AddressedPushSender::new(node.clone(), push_sender.clone()));
    }
    if let Some(resolver) = &params.async_dns_resolver {
        config = config.set_dns_resolver_internal(resolver.clone());
    }
    #[cfg(feature = "cache-aio")]
    if let Some(cache_manager) = &params.cache_manager {
        config = config.set_cache_manager(cache_manager.clone_and_increase_epoch());
    }
    #[cfg(feature = "token-based-authentication")]
    if let Some(credentials_provider) = &params.credentials_provider {
        config = config.set_credentials_provider_internal(credentials_provider.clone());
    }
    if let Some(limit) = params.connection_concurrency_limit {
        config = config.set_concurrency_limit(limit);
    }
    if let Some(boundary) = params.write_backpressure_boundary {
        config = config.set_write_backpressure_boundary(boundary);
    }
    let mut conn = match C::connect_with_config(info, config).await {
        Ok(conn) => conn,
        Err(err) => {
            warn!("Failed to connect to node: {node:?}, due to: {err:?}");
            return Err(err);
        }
    };
    let mut readonly_cmd = if params.read_routing_factory.is_some() {
        // If READONLY is sent to primary nodes, it will have no effect.
        // We set this conditionally, because we don't know whether we'll be making read calls
        // to replicas. (We allow overriding routing per-call)
        cmd("READONLY")
    } else {
        // if readonly reading isn't set, we don't want to send READONLY, since some Redis providers don't support this command
        // (for example, azure managed redis - https://redis.io/docs/latest/operate/rs/references/compatibility/commands/cluster/)
        cmd("PING")
    };
    readonly_cmd.skip_concurrency_limit = true;
    conn.req_packed_command(&readonly_cmd).await?;
    Ok(conn)
}

async fn check_connection<C>(conn: &mut C) -> RedisResult<()>
where
    C: ConnectionLike + Send + 'static,
{
    let mut ping_cmd = cmd("PING");
    ping_cmd.skip_concurrency_limit = true;
    conn.req_packed_command(&ping_cmd)
        .await
        .and_then(|v| v.extract_error())?;
    Ok(())
}

fn get_random_connection<C>(connections: &ConnectionMap<C>) -> Option<(NodeAddress, C)>
where
    C: Clone,
{
    connections
        .iter()
        .filter_map(|(addr, state)| state.connected().map(|conn| (addr.clone(), conn)))
        .choose(&mut rng())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{
        cluster_handling::{
            read_routing::ReadCandidates,
            routing::AggregateOp,
            slot_map::{SlotMap, SlotRange},
        },
        pipe,
        subscription_tracker::SubscriptionAction,
    };

    fn addr(value: &str) -> NodeAddress {
        NodeAddress::try_from(value).unwrap()
    }

    fn subscribe(tracker: &mut SubscriptionTracker, action: SubscriptionAction, args: &[&str]) {
        tracker.update_with_request(action, args.iter().map(|arg| arg.as_bytes().to_vec()));
    }

    #[test]
    fn subscription_pipelines_follow_the_owned_slots() {
        let node1 = addr("node1:6379");
        let node2 = addr("node2:6379");
        let slot_map = SlotMap::from_slots(vec![
            SlotRange::new(0, 10_000, node1.clone(), vec![]),
            SlotRange::new(10_001, 16_383, node2.clone(), vec![]),
        ]);

        let mut tracker = SubscriptionTracker::default();
        // "foo" hashes to slot 12182, while "bar" hashes to slot 5061.
        subscribe(&mut tracker, SubscriptionAction::Subscribe, &["foo", "bar"]);
        subscribe(
            &mut tracker,
            SubscriptionAction::PSubscribe,
            &["{foo}pattern", "{bar}pattern"],
        );
        subscribe(
            &mut tracker,
            SubscriptionAction::SSubscribe,
            &["{foo}shard", "{bar}shard"],
        );

        let pipelines = subscription_pipelines(&tracker, &slot_map, None);
        assert_eq!(pipelines.len(), 2);

        let mut expected = pipe();
        expected
            .cmd("SUBSCRIBE")
            .arg("bar")
            .cmd("SSUBSCRIBE")
            .arg("{bar}shard")
            .cmd("PSUBSCRIBE")
            .arg("{bar}pattern");
        assert_eq!(
            pipelines[&node1].get_packed_pipeline(),
            expected.get_packed_pipeline()
        );

        let mut expected = pipe();
        expected
            .cmd("SUBSCRIBE")
            .arg("foo")
            .cmd("SSUBSCRIBE")
            .arg("{foo}shard")
            .cmd("PSUBSCRIBE")
            .arg("{foo}pattern");
        assert_eq!(
            pipelines[&node2].get_packed_pipeline(),
            expected.get_packed_pipeline()
        );
    }

    #[test]
    fn subscriptions_follow_slots_when_ownership_changes() {
        let node1 = addr("node1:6379");
        let node2 = addr("node2:6379");

        let mut tracker = SubscriptionTracker::default();
        subscribe(&mut tracker, SubscriptionAction::Subscribe, &["foo"]);

        let before = SlotMap::from_slots(vec![SlotRange::new(0, 16_383, node1.clone(), vec![])]);
        let after = SlotMap::from_slots(vec![SlotRange::new(0, 16_383, node2.clone(), vec![])]);

        let mut expected = pipe();
        expected.cmd("SUBSCRIBE").arg("foo");

        assert_eq!(
            subscriptions_for_node(&tracker, &before, &node1, None).get_packed_pipeline(),
            expected.get_packed_pipeline()
        );
        assert_eq!(
            subscriptions_for_node(&tracker, &before, &node2, None).get_packed_pipeline(),
            pipe().get_packed_pipeline()
        );

        assert_eq!(
            subscriptions_for_node(&tracker, &after, &node1, None).get_packed_pipeline(),
            pipe().get_packed_pipeline()
        );
        assert_eq!(
            subscriptions_for_node(&tracker, &after, &node2, None).get_packed_pipeline(),
            expected.get_packed_pipeline()
        );
    }

    #[derive(Default)]
    struct AlternatingReplicaStrategy {
        calls: AtomicUsize,
    }

    impl ReadRoutingStrategy for AlternatingReplicaStrategy {
        fn route_read<'a>(&self, candidates: &ReadCandidates<'a>) -> &'a NodeAddress {
            let replicas = match candidates {
                ReadCandidates::AnyNode(candidates) => candidates.replicas(),
                ReadCandidates::ReplicasOnly(candidates) => candidates.replicas(),
            };
            let index = self.calls.fetch_add(1, Ordering::Relaxed);
            replicas.get(index % replicas.len()).expect("non-empty")
        }
    }

    #[test]
    fn subscriptions_are_resolved_once_per_resubscription_pass() {
        let primary = addr("primary:6379");
        let replica1 = addr("replica1:6379");
        let replica2 = addr("replica2:6379");
        let slot_map = SlotMap::from_slots(vec![SlotRange::new(
            0,
            16_383,
            primary,
            vec![replica1.clone(), replica2],
        )]);

        let mut tracker = SubscriptionTracker::default();
        subscribe(&mut tracker, SubscriptionAction::Subscribe, &["foo"]);

        let strategy = AlternatingReplicaStrategy::default();
        let pipelines = subscription_pipelines(&tracker, &slot_map, Some(&strategy));

        // The strategy alternates between the replicas, so resolving the owner more than once could
        // send the same subscription to both replicas.
        assert_eq!(strategy.calls.load(Ordering::Relaxed), 1);
        assert_eq!(pipelines.len(), 1);

        let mut expected = pipe();
        expected.cmd("SUBSCRIBE").arg("foo");
        assert_eq!(
            pipelines[&replica1].get_packed_pipeline(),
            expected.get_packed_pipeline()
        );
    }

    /// Aggregates the replies of a request sent to all primaries, received in the given order.
    fn aggregate(replies: &[&str], response_policy: ResponsePolicy) -> RedisResult<Value> {
        let receivers = replies
            .iter()
            .enumerate()
            .map(|(index, reply)| {
                let (sender, receiver) = oneshot::channel();
                let _ =
                    sender.send(crate::parse_redis_value(reply.as_bytes()).map(Response::Single));
                (addr(&format!("node{index}:6379")), receiver)
            })
            .collect();
        Core::<MultiplexedConnection>::aggregate_results(
            receivers,
            &MultipleNodeRoutingInfo::AllMasters,
            Some(response_policy),
        )
        .now_or_never()
        .unwrap()
    }

    #[test]
    fn all_succeeded_fails_if_a_node_replies_with_an_error() {
        let result = aggregate(
            &[
                "-OOM command not allowed when used memory > 'maxmemory'.\r\n",
                "+OK\r\n",
            ],
            ResponsePolicy::AllSucceeded,
        );
        assert_eq!(result.unwrap_err().code(), Some("OOM"));
    }

    #[test]
    fn one_succeeded_skips_the_nodes_that_reply_with_an_error() {
        let result = aggregate(
            &["-NOTBUSY No scripts in execution right now.\r\n", "+OK\r\n"],
            ResponsePolicy::OneSucceeded,
        );
        assert_eq!(result.unwrap(), Value::Okay);

        let result = aggregate(
            &[
                "-NOTBUSY No scripts in execution right now.\r\n",
                "-NOTBUSY No scripts in execution right now.\r\n",
            ],
            ResponsePolicy::OneSucceeded,
        );
        assert_eq!(result.unwrap_err().code(), Some("NOTBUSY"));
    }

    #[test]
    fn aggregate_fails_with_the_error_a_node_replies_with() {
        let result = aggregate(
            &[
                ":1\r\n",
                "-NOPERM this user has no permissions to run the 'dbsize' command\r\n",
            ],
            ResponsePolicy::Aggregate(AggregateOp::Sum),
        );
        assert_eq!(result.unwrap_err().code(), Some("NOPERM"));
    }

    #[test]
    fn all_succeeded_passes_on_an_error_inside_a_reply() {
        // Like the reply to a script that returns a table with an error in it.
        let reply = "*2\r\n:1\r\n-ERR from the script\r\n";
        let result = aggregate(&[reply, reply], ResponsePolicy::AllSucceeded);
        assert_eq!(
            result.unwrap(),
            crate::parse_redis_value(reply.as_bytes()).unwrap()
        );
    }

    #[test]
    fn all_succeeded_waits_for_every_node_and_returns_the_first_nodes_error() {
        let reply = |reply: &str| crate::parse_redis_value(reply.as_bytes()).map(Response::Single);
        let (first_sender, first_receiver) = oneshot::channel();
        let (second_sender, second_receiver) = oneshot::channel();
        let routing = MultipleNodeRoutingInfo::AllMasters;
        let mut result = Box::pin(Core::<MultiplexedConnection>::aggregate_results(
            vec![
                (addr("node0:6379"), first_receiver),
                (addr("node1:6379"), second_receiver),
            ],
            &routing,
            Some(ResponsePolicy::AllSucceeded),
        ));

        let _ = second_sender.send(reply("-NOPERM this user has no permissions\r\n"));
        // The first node's part of the request might be waiting to be retried, so it must not be
        // dropped.
        assert!((&mut result).now_or_never().is_none());
        assert!(!first_sender.is_closed());

        let _ = first_sender.send(reply(
            "-OOM command not allowed when used memory > 'maxmemory'.\r\n",
        ));
        assert_eq!(
            result.now_or_never().unwrap().unwrap_err().code(),
            Some("OOM")
        );
    }

    type ReconnectTestHandler =
        Arc<dyn Fn(u16, Vec<u8>) -> BoxFuture<'static, RedisResult<Value>> + Send + Sync>;

    static RECONNECT_TEST_HANDLERS: std::sync::LazyLock<
        Mutex<HashMap<String, ReconnectTestHandler>>,
    > = std::sync::LazyLock::new(Default::default);

    #[derive(Clone)]
    struct ReconnectTestConn {
        port: u16,
        handler: ReconnectTestHandler,
    }

    impl Connect for ReconnectTestConn {
        fn connect_with_config<'a, T>(
            info: T,
            _config: AsyncConnectionConfig,
        ) -> RedisFuture<'a, Self>
        where
            T: IntoConnectionInfo + Send + 'a,
        {
            let info = info.into_connection_info().unwrap();
            let (host, port) = match info.addr() {
                crate::ConnectionAddr::Tcp(host, port) => (host.clone(), *port),
                _ => unreachable!(),
            };
            let handler = RECONNECT_TEST_HANDLERS
                .lock()
                .unwrap()
                .get(&host)
                .unwrap()
                .clone();
            Box::pin(future::ok(Self { port, handler }))
        }
    }

    impl ConnectionLike for ReconnectTestConn {
        fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
            (self.handler)(self.port, cmd.get_packed_command())
        }

        fn req_packed_commands<'a>(
            &'a mut self,
            _pipeline: &'a crate::Pipeline,
            _offset: usize,
            _count: usize,
        ) -> RedisFuture<'a, Vec<Value>> {
            Box::pin(future::ok(Vec::new()))
        }

        fn get_db(&self) -> i64 {
            0
        }
    }

    struct ReconnectTestGuard(String);

    impl Drop for ReconnectTestGuard {
        fn drop(&mut self) {
            RECONNECT_TEST_HANDLERS.lock().unwrap().remove(&self.0);
        }
    }

    fn make_test_core(
        host: &str,
        slot_map: SlotMap,
        max_connection_attempts: Option<std::num::NonZeroUsize>,
        handler: ReconnectTestHandler,
    ) -> (Core<ReconnectTestConn>, ReconnectTestGuard) {
        RECONNECT_TEST_HANDLERS
            .lock()
            .unwrap()
            .insert(host.to_string(), handler);
        let (pending_requests_tx, _pending_requests_rx) = mpsc::unbounded_channel();
        let (push_sender, _push_receiver) = futures_channel::mpsc::unbounded();
        let cluster_params = ClusterParams {
            max_connection_attempts,
            ..Default::default()
        };
        let core = Core(Arc::new(InnerCore {
            conn_lock: Mutex::new((HashMap::new(), slot_map)),
            cluster_params,
            pending_requests_tx,
            initial_nodes: Vec::new(),
            subscription_tracker: None,
            routing_strategy: None,
            push_sender,
        }));
        (core, ReconnectTestGuard(host.to_string()))
    }

    #[test]
    fn reconnect_loop_does_not_reinsert_departed_node() {
        let host = "reconnect_loop_does_not_reinsert_departed_node";
        let target = NodeAddress::new(host, 6380);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_clone = entered.clone();
        let release_clone = release.clone();

        let slot_map = SlotMap::from_slots(vec![SlotRange::new(
            0,
            16_383,
            NodeAddress::new(host, 6379),
            vec![target.clone()],
        )]);
        let (core, _guard) = make_test_core(
            host,
            slot_map,
            None,
            Arc::new(move |_port, _cmd| {
                let entered = entered_clone.clone();
                let release = release_clone.clone();
                Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(Value::SimpleString("PONG".into()))
                })
            }),
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let task = tokio::spawn(reconnect_loop(core.clone(), target.clone()));
            entered.notified().await;

            // Remove `target` from the topology while `connect_and_check` is in flight.
            {
                let mut guard = core.conn_lock.lock().unwrap();
                guard.0.remove(&target);
                guard.1 = SlotMap::from_slots(vec![SlotRange::new(
                    0,
                    16_383,
                    NodeAddress::new(host, 6379),
                    vec![],
                )]);
            }

            release.notify_one();
            task.await.unwrap();
        });

        assert!(!core.conn_lock.lock().unwrap().0.contains_key(&target));
    }

    #[test]
    fn reconnect_loop_max_attempts_does_not_delete_concurrent_connected_entry() {
        let host = "reconnect_loop_max_attempts_does_not_delete_concurrent_connected_entry";
        let target = NodeAddress::new(host, 6380);
        let attempt_failed = Arc::new(tokio::sync::Notify::new());
        let attempt_failed_clone = attempt_failed.clone();

        let slot_map = SlotMap::from_slots(vec![SlotRange::new(
            0,
            16_383,
            NodeAddress::new(host, 6379),
            vec![target.clone()],
        )]);
        let handler: ReconnectTestHandler = Arc::new(move |_port, _cmd| {
            let attempt_failed = attempt_failed_clone.clone();
            Box::pin(async move {
                attempt_failed.notify_one();
                Err(RedisError::from(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "mock-io-error",
                )))
            })
        });
        let (core, _guard) = make_test_core(
            host,
            slot_map,
            std::num::NonZeroUsize::new(1),
            handler.clone(),
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let task = tokio::spawn(reconnect_loop(core.clone(), target.clone()));
            attempt_failed.notified().await;

            // Install a live Connected entry while `reconnect_loop` sleeps before checking
            // `max_connection_attempts` on its next iteration.
            core.conn_lock.lock().unwrap().0.insert(
                target.clone(),
                ConnState::Connected(ReconnectTestConn {
                    port: 6380,
                    handler,
                }),
            );

            task.await.unwrap();
        });

        assert!(matches!(
            core.conn_lock.lock().unwrap().0.get(&target),
            Some(ConnState::Connected(_))
        ));
    }

    fn slot_reply(slots: &[(i64, i64, &str, i64)]) -> Value {
        Value::Array(
            slots
                .iter()
                .map(|(start, end, host, port)| {
                    Value::Array(vec![
                        Value::Int(*start),
                        Value::Int(*end),
                        Value::Array(vec![
                            Value::BulkString(host.as_bytes().to_vec()),
                            Value::Int(*port),
                        ]),
                    ])
                })
                .collect(),
        )
    }

    #[test]
    fn runtime_refresh_skips_primary_already_in_connecting_state() {
        let host = "runtime_refresh_skips_primary_already_in_connecting_state";
        let healthy = NodeAddress::new(host, 6379);
        let connecting = NodeAddress::new(host, 6380);
        let connecting_calls = Arc::new(AtomicUsize::new(0));
        let connecting_calls_clone = connecting_calls.clone();

        let slot_map = SlotMap::from_slots(vec![
            SlotRange::new(0, 8191, healthy.clone(), vec![]),
            SlotRange::new(8192, 16_383, connecting.clone(), vec![]),
        ]);
        let handler: ReconnectTestHandler = Arc::new(move |port, cmd| {
            let cmd_str = String::from_utf8_lossy(&cmd);
            if port == 6380 {
                connecting_calls_clone.fetch_add(1, Ordering::SeqCst);
                return Box::pin(future::err(RedisError::from(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "connecting primary should be skipped",
                ))));
            }
            if cmd_str.contains("SLOTS") {
                return Box::pin(future::ok(slot_reply(&[
                    (0, 8191, host, 6379),
                    (8192, 16_383, host, 6380),
                ])));
            }
            Box::pin(future::ok(Value::SimpleString("PONG".into())))
        });
        let (core, _guard) = make_test_core(host, slot_map, None, handler.clone());
        {
            let mut guard = core.conn_lock.lock().unwrap();
            guard.0.insert(
                healthy,
                ConnState::Connected(ReconnectTestConn {
                    port: 6379,
                    handler,
                }),
            );
            guard.0.insert(connecting.clone(), ConnState::Connecting);
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let reconnects = rt.block_on(core.clone().refresh_slots()).unwrap();

        assert_eq!(connecting_calls.load(Ordering::SeqCst), 0);
        assert!(!reconnects.contains(&connecting));
        assert!(matches!(
            core.conn_lock.lock().unwrap().0.get(&connecting),
            Some(ConnState::Connecting)
        ));
    }

    #[test]
    fn initial_refresh_evicts_stale_connected_entry_on_check_failure() {
        let host = "initial_refresh_evicts_stale_connected_entry_on_check_failure";
        let healthy = NodeAddress::new(host, 6379);
        let stale = NodeAddress::new(host, 6380);

        let slot_map = SlotMap::from_slots(vec![
            SlotRange::new(0, 8191, healthy.clone(), vec![]),
            SlotRange::new(8192, 16_383, stale.clone(), vec![]),
        ]);
        let handler: ReconnectTestHandler = Arc::new(move |port, cmd| {
            let cmd_str = String::from_utf8_lossy(&cmd);
            if port == 6380 {
                return Box::pin(future::err(RedisError::from(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "stale node down",
                ))));
            }
            if cmd_str.contains("SLOTS") {
                return Box::pin(future::ok(slot_reply(&[
                    (0, 8191, host, 6379),
                    (8192, 16_383, host, 6380),
                ])));
            }
            Box::pin(future::ok(Value::SimpleString("PONG".into())))
        });
        let (core, _guard) = make_test_core(host, slot_map, None, handler.clone());
        {
            let mut guard = core.conn_lock.lock().unwrap();
            guard.0.insert(
                healthy.clone(),
                ConnState::Connected(ReconnectTestConn {
                    port: 6379,
                    handler: handler.clone(),
                }),
            );
            guard.0.insert(
                stale.clone(),
                ConnState::Connected(ReconnectTestConn {
                    port: 6380,
                    handler: handler.clone(),
                }),
            );
        }

        let mut initial_map = HashMap::new();
        initial_map.insert(
            healthy.clone(),
            ConnState::Connected(ReconnectTestConn {
                port: 6379,
                handler,
            }),
        );
        let current_primaries: HashSet<_> = [healthy, stale.clone()].into_iter().collect();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let reconnects = rt
            .block_on(core.refresh_slots_from(
                initial_map,
                &current_primaries,
                RefreshMode::Initial,
            ))
            .unwrap();

        assert!(reconnects.contains(&stale));
        assert!(!core.conn_lock.lock().unwrap().0.contains_key(&stale));
    }

    #[test]
    fn connect_check_and_add_resubscribes_when_installing_over_non_connected() {
        let host = "connect_check_and_add_resubscribes_when_installing_over_non_connected";
        let target = NodeAddress::new(host, 6379);
        RECONNECT_TEST_HANDLERS.lock().unwrap().insert(
            host.to_string(),
            Arc::new(|_port, _cmd| Box::pin(future::ok(Value::SimpleString("PONG".into())))),
        );
        let _guard = ReconnectTestGuard(host.to_string());

        let (pending_requests_tx, mut pending_requests_rx) = mpsc::unbounded_channel();
        let (push_sender, _push_receiver) = futures_channel::mpsc::unbounded();
        let mut tracker = SubscriptionTracker::default();
        tracker.update_with_request(
            SubscriptionAction::SSubscribe,
            [b"ch1".to_vec()].into_iter(),
        );
        let slot_map = SlotMap::from_slots(vec![SlotRange::new(0, 16_383, target.clone(), vec![])]);
        let core = Core::<ReconnectTestConn>(Arc::new(InnerCore {
            conn_lock: Mutex::new((
                HashMap::from([(target.clone(), ConnState::Connecting)]),
                slot_map,
            )),
            cluster_params: ClusterParams::default(),
            pending_requests_tx,
            initial_nodes: Vec::new(),
            subscription_tracker: Some(Arc::new(Mutex::new(tracker))),
            routing_strategy: None,
            push_sender,
        }));

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(core.connect_check_and_add(&target)).unwrap();

        let queued = pending_requests_rx.try_recv().unwrap();
        assert!(matches!(queued.cmd, CmdArg::Cmd { .. }));
    }
}
