//! Helpers for exercising the Search module against a cluster.
use super::TestClusterContext;
use redis::cluster_read_routing::RandomReplicaStrategy;
use redis_test::cluster::RedisClusterConfiguration;
use redis_test::server::Module;

/// Per-peer shard connection states from `_FT.DEBUG SHARD_CONNECTION_STATES`: `(peer, states)` pairs.
type ShardConnectionStates = Vec<(String, Vec<String>)>;

/// Build a 3-primary cluster with the search module loaded on every node.
///
/// Check the server version before calling [`PrimaryConnections::from_cluster`],
/// because it sends commands that only RediSearch supports.
pub fn setup_cluster_with_search_module() -> TestClusterContext {
    let ctx = TestClusterContext::new_with_config(RedisClusterConfiguration {
        num_nodes: 3,
        modules: vec![Module::Search],
        ..Default::default()
    });
    ctx.wait_for_cluster_up();
    ctx
}

/// Build a 3-primary cluster with 1 replica each and the search module loaded on every node.
/// The client reads from replicas and doesn't retry, so a write that reaches a replica fails.
///
/// Check the server version before calling [`wait_for_search_ready`],
/// because it sends commands that only RediSearch supports.
pub fn setup_cluster_with_replicas_and_search_module() -> TestClusterContext {
    let ctx = TestClusterContext::new_with_config_and_builder(
        RedisClusterConfiguration {
            modules: vec![Module::Search],
            ..RedisClusterConfiguration::single_replica_config()
        },
        |builder| {
            builder
                .read_routing_strategy(RandomReplicaStrategy)
                .retries(0)
        },
    );
    ctx.wait_for_cluster_up();
    ctx
}

/// Wait until the Search module on every primary can reach its peers.
pub fn wait_for_search_ready(ctx: &TestClusterContext) {
    PrimaryConnections::from_cluster(ctx);
}

/// Maintains one direct connection per primary, allowing each node to be polled
/// without incurring the cost of reconnecting for every index check.
pub struct PrimaryConnections {
    connections: Vec<(redis::ConnectionAddr, redis::Connection)>,
}

impl PrimaryConnections {
    /// Connect to every primary and wait until their Search shard connections are established.
    /// Replicas are skipped, so the cluster may have any number of them.
    pub fn from_cluster(ctx: &TestClusterContext) -> Self {
        let connections = ctx
            .cluster
            .iter_servers()
            .filter_map(|server| {
                let addr = server.client_addr().clone();
                let mut connection = redis::Client::open(server.connection_info())
                    .unwrap()
                    .get_connection()
                    .unwrap();
                let role: redis::Role = redis::cmd("ROLE").query(&mut connection).unwrap();
                matches!(role, redis::Role::Primary { .. }).then_some((addr, connection))
            })
            .collect();
        let mut primaries = Self { connections };
        primaries.wait_for_search_shard_connections();
        primaries
    }

    /// Wait until every primary's outbound Search shard connection pool is fully established.
    /// Otherwise, FT.CREATE commands issued during the brief post-bootstrap window may succeed on the originating primary
    /// while replication to one or more peers is silently dropped.
    fn wait_for_search_shard_connections(&mut self) {
        const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
        const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

        let primary_addrs: Vec<String> = self
            .connections
            .iter()
            .map(|(addr, _)| addr.to_string())
            .collect();
        let deadline = std::time::Instant::now() + TIMEOUT;
        loop {
            let mut pending: Option<(redis::ConnectionAddr, ShardConnectionStates)> = None;
            for (addr, connection) in &mut self.connections {
                let states: ShardConnectionStates = redis::cmd("_FT.DEBUG")
                    .arg("SHARD_CONNECTION_STATES")
                    .query(connection)
                    .unwrap();
                // Match by address, because some RediSearch versions also list replicas in the pool.
                let ready = primary_addrs
                    .iter()
                    .all(|addr| states.iter().any(|(peer, _)| peer == addr))
                    && states.iter().all(|(_, conns)| {
                        !conns.is_empty() && conns.iter().all(|s| s == "Connected")
                    });
                if !ready {
                    pending = Some((addr.clone(), states));
                    break;
                }
            }
            if pending.is_none() {
                return;
            }
            if std::time::Instant::now() >= deadline {
                let (addr, states) = pending.unwrap();
                panic!(
                    "shard connections never converged on {addr:?} within {TIMEOUT:?}; current states: {states:?}",
                );
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    /// Poll each primary directly with `FT._LIST` until it reports `index_name`.
    /// The Search module propagates a successful `FT.CREATE` to peer primaries via internal `_FT.CREATE` calls.
    /// A successful `FT.CREATE` only confirms that the command was accepted by the originating primary.
    /// This check waits until every primary reports the index locally, ensuring that index creation has propagated cluster-wide.
    pub fn assert_index_propagated(&mut self, index_name: &str) {
        const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(25);
        const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);
        for (addr, connection) in &mut self.connections {
            let deadline = std::time::Instant::now() + TIMEOUT;
            loop {
                let indexes: Vec<String> = redis::cmd("FT._LIST").query(connection).unwrap();
                if indexes.iter().any(|name| name == index_name) {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    panic!(
                        "index {index_name:?} never propagated to {addr:?} within {TIMEOUT:?}; got {indexes:?}",
                    );
                }
                std::thread::sleep(POLL_INTERVAL);
            }
        }
    }
}
