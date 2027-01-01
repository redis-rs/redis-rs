#![cfg(feature = "cluster")]
#![allow(dead_code)]

use std::convert::identity;
use std::thread::sleep;
use std::time::Duration;

use redis::Connection;
use redis::ConnectionInfo;
use redis::ErrorKind;
use redis::ProtocolVersion;
use redis::RedisResult;
use redis::Value;
#[cfg(feature = "cluster-async")]
use redis::aio::ConnectionLike;
#[cfg(feature = "cluster-async")]
use redis::cluster_async::Connect;
use redis_test::cluster::{RedisCluster, RedisClusterConfiguration};
use redis_test::server::{RedisServer, use_protocol};
use redis_test::utils::{build_single_client, start_tls_crypto_provider};
use redis_test::{AvailableComponents, TestContextVersioning};

#[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
use redis_test::utils::load_certs_from_file;

pub struct TestClusterContext {
    pub cluster: RedisCluster,
    pub client: redis::cluster::ClusterClient,
    pub mtls_enabled: bool,
    pub nodes: Vec<ConnectionInfo>,
    pub protocol: ProtocolVersion,
}

impl TestClusterContext {
    pub fn new() -> Self {
        Self::new_with_config(RedisClusterConfiguration::default().insecure_tls())
    }

    pub fn new_with_mtls() -> Self {
        let cfg = RedisClusterConfiguration::default()
            .mtls_enabled()
            .insecure_tls();
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        let cfg = cfg.cluster_type(redis_test::cluster::ClusterType::TcpTls);

        Self::new_with_config_and_builder(cfg, identity)
    }

    pub fn new_without_ip_alts() -> Self {
        Self::new_with_config_and_builder(
            RedisClusterConfiguration::default()
                .insecure_tls()
                .certs_without_ip_alts(),
            identity,
        )
    }

    pub fn new_with_config(cluster_config: RedisClusterConfiguration) -> Self {
        Self::new_with_config_and_builder(cluster_config, identity)
    }

    pub fn new_with_cluster_client_builder<F>(initializer: F) -> Self
    where
        F: FnOnce(redis::cluster::ClusterClientBuilder) -> redis::cluster::ClusterClientBuilder,
    {
        Self::new_with_config_and_builder(
            RedisClusterConfiguration::default().insecure_tls(),
            initializer,
        )
    }

    pub fn new_insecure_with_cluster_client_builder<F>(initializer: F) -> Self
    where
        F: FnOnce(redis::cluster::ClusterClientBuilder) -> redis::cluster::ClusterClientBuilder,
    {
        Self::new_with_config_and_builder(RedisClusterConfiguration::default(), initializer)
    }

    pub fn new_with_config_and_protocol(
        cluster_config: RedisClusterConfiguration,
        protocol: ProtocolVersion,
    ) -> Self {
        Self::new_with_config_and_builder_and_protocol(cluster_config, identity, protocol)
    }

    pub fn new_with_config_and_builder<F>(
        cluster_config: RedisClusterConfiguration,
        initializer: F,
    ) -> Self
    where
        F: FnOnce(redis::cluster::ClusterClientBuilder) -> redis::cluster::ClusterClientBuilder,
    {
        Self::new_with_config_and_builder_and_protocol(cluster_config, initializer, use_protocol())
    }

    pub fn new_with_config_and_builder_and_protocol<F>(
        cluster_config: RedisClusterConfiguration,
        initializer: F,
        protocol: ProtocolVersion,
    ) -> Self
    where
        F: FnOnce(redis::cluster::ClusterClientBuilder) -> redis::cluster::ClusterClientBuilder,
    {
        start_tls_crypto_provider();
        let mtls_enabled = cluster_config.get_mtls_enabled();
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        let require_secure_tls = cluster_config.get_require_secure_tls();
        let cluster = RedisCluster::new(cluster_config);
        let initial_nodes: Vec<ConnectionInfo> = cluster
            .iter_servers()
            .map(RedisServer::connection_info)
            .collect();
        let mut builder =
            redis::cluster::ClusterClientBuilder::new(initial_nodes.clone()).use_protocol(protocol);

        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        if (mtls_enabled || (cluster.tls_paths.is_some() && !require_secure_tls))
            && let Some(tls_file_paths) = &cluster.tls_paths
        {
            builder = builder.certs(load_certs_from_file(tls_file_paths));
        }

        builder = initializer(builder);

        let client = builder.build().unwrap();

        Self {
            cluster,
            client,
            mtls_enabled,
            nodes: initial_nodes,
            protocol,
        }
    }

    /// Builds an additional cluster client against the same cluster.
    pub fn new_client_with_builder<F>(&self, initializer: F) -> redis::cluster::ClusterClient
    where
        F: FnOnce(redis::cluster::ClusterClientBuilder) -> redis::cluster::ClusterClientBuilder,
    {
        #[allow(unused_mut)]
        let mut builder = redis::cluster::ClusterClientBuilder::new(self.nodes.clone())
            .use_protocol(self.protocol);

        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        if (self.mtls_enabled || self.cluster.tls_paths.is_some())
            && let Some(tls_file_paths) = &self.cluster.tls_paths
        {
            builder = builder.certs(load_certs_from_file(tls_file_paths));
        }

        initializer(builder).build().unwrap()
    }

    /// Returns a new context against the same (already-running) servers, but with
    /// the cluster client rebuilt through the given builder initializer.
    pub fn with_cluster_client_builder<F>(self, initializer: F) -> Self
    where
        F: FnOnce(redis::cluster::ClusterClientBuilder) -> redis::cluster::ClusterClientBuilder,
    {
        let client = self.new_client_with_builder(initializer);
        Self { client, ..self }
    }

    pub fn connection(&self) -> redis::cluster::ClusterConnection {
        self.client.get_connection().unwrap()
    }

    #[cfg(feature = "cluster-async")]
    pub async fn async_connection(&self) -> redis::cluster_async::ClusterConnection {
        self.client.get_async_connection().await.unwrap()
    }
    #[cfg(feature = "cluster-async")]
    pub async fn async_connection_with_config(
        &self,
        config: redis::cluster::ClusterConfig,
    ) -> redis::cluster_async::ClusterConnection {
        self.client
            .get_async_connection_with_config(config)
            .await
            .unwrap()
    }
    #[cfg(feature = "cluster-async")]
    pub async fn async_generic_connection<
        C: ConnectionLike + Connect + Clone + Send + Sync + Unpin + 'static,
    >(
        &self,
    ) -> redis::cluster_async::ClusterConnection<C> {
        self.client
            .get_async_generic_connection::<C>()
            .await
            .unwrap()
    }

    pub fn wait_for_cluster_up(&self) {
        let mut con = self.connection();
        let mut c = redis::cmd("CLUSTER");
        c.arg("INFO");

        for _ in 0..100 {
            let r: String = c.query::<String>(&mut con).unwrap();
            if r.starts_with("cluster_state:ok") {
                return;
            }

            sleep(Duration::from_millis(25));
        }

        panic!("failed waiting for cluster to be ready");
    }

    /// Gets a single direct connection to the given server
    ///
    /// # Arguments
    ///
    /// * `server` - The server to connect to
    pub fn build_single_client_connection(&self, server: &RedisServer) -> RedisResult<Connection> {
        let client = build_single_client(
            server.connection_info(),
            &self.cluster.tls_paths,
            self.mtls_enabled,
        )?;

        client.get_connection()
    }

    pub fn disable_default_user(&self) {
        for server in &self.cluster.servers {
            let mut con = self.build_single_client_connection(server).unwrap();
            redis::cmd("ACL")
                .arg("SETUSER")
                .arg("default")
                .arg("off")
                .exec(&mut con)
                .unwrap();

            // subsequent unauthenticated command should fail:
            if let Ok(mut con) = self.build_single_client_connection(server) {
                let err = redis::cmd("PING").exec(&mut con).unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Extension);
                assert_eq!(err.code(), Some("NOAUTH"));
            }
        }
    }

    pub fn get_ports(&self) -> Vec<u16> {
        self.nodes
            .iter()
            .map(|info| match info.addr() {
                redis::ConnectionAddr::Tcp(_, port)
                | redis::ConnectionAddr::TcpTls { port, .. } => *port,
                _ => {
                    panic!("Unsupported address type for cluster tests")
                }
            })
            .collect()
    }

    /// Returns connections to the primary that owns `key`'s slot and to another primary, and the
    /// slot.
    fn key_slot_owner_and_other_primary(&self, key: &str) -> (Connection, Connection, u16) {
        let mut primaries: Vec<Connection> = self
            .cluster
            .iter_servers()
            .map(|server| self.build_single_client_connection(server).unwrap())
            .filter_map(|mut con| {
                let role: Vec<Value> = redis::cmd("ROLE").query(&mut con).unwrap();
                (role.first() == Some(&Value::BulkString(b"master".to_vec()))).then_some(con)
            })
            .collect();
        let owner = primaries
            .iter_mut()
            .position(|con| redis::cmd("EXISTS").arg(key).query::<i64>(con).is_ok())
            .unwrap();
        let mut owner = primaries.swap_remove(owner);
        let other = primaries.pop().unwrap();
        let slot: u16 = redis::cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(key)
            .query(&mut owner)
            .unwrap();
        (owner, other, slot)
    }

    fn node_id(con: &mut Connection) -> String {
        redis::cmd("CLUSTER").arg("MYID").query(con).unwrap()
    }

    /// Moves `key`'s (empty) slot to another primary, without the client noticing.
    /// Requests for the slot sent to the old owner are answered with `MOVED`.
    pub fn move_key_slot(&self, key: &str) {
        self.start_key_slot_migration(key).finish();
    }

    /// Starts migrating `key`'s slot to another primary. Requests for missing keys in the slot sent
    /// to the owner are answered with `ASK`, until the returned migration is finished.
    pub fn start_key_slot_migration(&self, key: &str) -> KeySlotMigration {
        let (mut owner, mut target, slot) = self.key_slot_owner_and_other_primary(key);
        let owner_id = Self::node_id(&mut owner);
        let target_id = Self::node_id(&mut target);
        let setslot = |state: &str, node_id: &str| {
            redis::cmd("CLUSTER")
                .arg("SETSLOT")
                .arg(slot)
                .arg(state)
                .arg(node_id)
                .take()
        };
        // The target has to be importing the slot before it becomes the owner. Otherwise it keeps its
        // config epoch, and the old owner's claim to the slot can win.
        setslot("IMPORTING", &owner_id).exec(&mut target).unwrap();
        setslot("MIGRATING", &target_id).exec(&mut owner).unwrap();
        KeySlotMigration {
            owner,
            target,
            slot,
            target_id,
        }
    }
}

/// A slot that is being moved to another primary, see
/// [`TestClusterContext::start_key_slot_migration`].
pub struct KeySlotMigration {
    owner: Connection,
    target: Connection,
    slot: u16,
    target_id: String,
}

impl KeySlotMigration {
    /// Moves `key` itself to the new owner.
    pub fn migrate_key(&mut self, key: &str) {
        let (host, port) = node_address(&mut self.target);
        redis::cmd("MIGRATE")
            .arg(host)
            .arg(port)
            .arg(key)
            .arg(0)
            .arg(5000)
            .exec(&mut self.owner)
            .unwrap();
    }

    /// Makes the new primary the owner of the slot. Requests for the slot sent to the old owner are
    /// answered with `MOVED`.
    pub fn finish(mut self) {
        let setslot = redis::cmd("CLUSTER")
            .arg("SETSLOT")
            .arg(self.slot)
            .arg("NODE")
            .arg(&self.target_id)
            .take();
        setslot.exec(&mut self.target).unwrap();

        // While the old owner still has keys in the slot, it refuses the command until it has heard
        // about the new owner from the cluster.
        let mut result = setslot.exec(&mut self.owner);
        for _ in 0..200 {
            if result.is_ok() {
                break;
            }
            sleep(Duration::from_millis(10));
            result = setslot.exec(&mut self.owner);
        }
        result.unwrap();
    }
}

/// The host and port that the other nodes of the cluster use for this one.
fn node_address(con: &mut Connection) -> (String, u16) {
    let nodes: String = redis::cmd("CLUSTER").arg("NODES").query(con).unwrap();
    let myself = nodes.lines().find(|line| line.contains("myself")).unwrap();
    let address = myself.split(' ').nth(1).unwrap();
    let (host, port) = address.split_once('@').unwrap().0.rsplit_once(':').unwrap();
    (host.to_string(), port.parse().unwrap())
}

impl TestContextVersioning for TestClusterContext {
    fn get_available_components(&self) -> AvailableComponents {
        let server = self.cluster.servers.first().unwrap();
        let mut conn = self.build_single_client_connection(server).unwrap();

        AvailableComponents::from(&mut conn)
    }
}
