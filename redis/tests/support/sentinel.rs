use redis::ConnectionAddr;
use redis::ConnectionInfo;
use redis::ProtocolVersion;
use redis::TlsMode;
use redis::sentinel::SentinelNodeConnectionInfo;
use redis_test::sentinel::{RedisSentinelCluster, wait_for_master_server, wait_for_replica};
use redis_test::server::{RedisServer, use_protocol};
use redis_test::utils::start_tls_crypto_provider;

const MTLS_NOT_ENABLED: bool = false;

pub struct TestSentinelContext {
    pub cluster: RedisSentinelCluster,
    pub sentinel: redis::sentinel::Sentinel,
    pub sentinels_connection_info: Vec<ConnectionInfo>,
    pub protocol: ProtocolVersion,
    mtls_enabled: bool, // for future tests
}

impl TestSentinelContext {
    pub fn new(nodes: u16, replicas: u16, sentinels: u16) -> Self {
        Self::new_with_cluster_client_builder(nodes, replicas, sentinels)
    }

    pub fn new_with_server_type_and_protocol(
        nodes: u16,
        replicas: u16,
        sentinels: u16,
        server_type: redis_test::server::ServerType,
        protocol: redis::ProtocolVersion,
    ) -> Self {
        Self::new_with_server_type_protocol_and_certs_ip_alts(
            nodes,
            replicas,
            sentinels,
            server_type,
            protocol,
            true,
        )
    }

    /// Like [`TestSentinelContext::new_with_server_type_and_protocol`], with control over
    /// whether the generated TLS certificates include the `127.0.0.1` IP subject-alternative
    /// name. With it disabled, connections that verify certificate hostnames fail, which
    /// allows testing hostname-verification behavior.
    pub fn new_with_server_type_protocol_and_certs_ip_alts(
        nodes: u16,
        replicas: u16,
        sentinels: u16,
        server_type: redis_test::server::ServerType,
        protocol: redis::ProtocolVersion,
        certs_with_ip_alts: bool,
    ) -> Self {
        start_tls_crypto_provider();
        let cluster = RedisSentinelCluster::with_modules_server_type_and_certs_with_ip_alts(
            nodes,
            replicas,
            sentinels,
            &[],
            server_type,
            certs_with_ip_alts,
        );
        let initial_nodes: Vec<ConnectionInfo> = cluster
            .iter_sentinel_servers()
            .map(|s| s.connection_info_with_protocol(protocol))
            .collect();
        let sentinel = redis::sentinel::Sentinel::build(initial_nodes.clone()).unwrap();

        let mut context = Self {
            cluster,
            sentinel,
            sentinels_connection_info: initial_nodes,
            protocol,
            mtls_enabled: MTLS_NOT_ENABLED,
        };
        context.wait_for_cluster_up();
        context
    }

    pub fn new_with_cluster_client_builder(nodes: u16, replicas: u16, sentinels: u16) -> Self {
        start_tls_crypto_provider();
        let cluster = RedisSentinelCluster::new(nodes, replicas, sentinels);
        let initial_nodes: Vec<ConnectionInfo> = cluster
            .iter_sentinel_servers()
            .map(RedisServer::connection_info)
            .collect();
        let sentinel = redis::sentinel::Sentinel::build(initial_nodes.clone());
        let sentinel = sentinel.unwrap();

        let mut context = Self {
            cluster,
            sentinel,
            sentinels_connection_info: initial_nodes,
            protocol: use_protocol(),
            mtls_enabled: MTLS_NOT_ENABLED,
        };
        context.wait_for_cluster_up();
        context
    }

    pub fn sentinel(&self) -> &redis::sentinel::Sentinel {
        &self.sentinel
    }

    pub fn sentinel_mut(&mut self) -> &mut redis::sentinel::Sentinel {
        &mut self.sentinel
    }

    pub fn sentinels_connection_info(&self) -> &Vec<ConnectionInfo> {
        &self.sentinels_connection_info
    }

    pub fn sentinel_node_connection_info(&self) -> SentinelNodeConnectionInfo {
        if let Some(tls_mode) = self.tls_mode() {
            SentinelNodeConnectionInfo::default().set_tls_mode(tls_mode)
        } else {
            SentinelNodeConnectionInfo::default()
        }
    }

    pub fn tls_mode(&self) -> Option<TlsMode> {
        if let ConnectionAddr::TcpTls { insecure, .. } = self.cluster.servers[0].client_addr() {
            if *insecure {
                Some(TlsMode::Insecure)
            } else {
                Some(TlsMode::Secure)
            }
        } else {
            None
        }
    }

    pub fn wait_for_cluster_up(&mut self) {
        let node_conn_info = self.sentinel_node_connection_info();
        let con = self.sentinel_mut();

        let r = wait_for_master_server(|| con.master_for("master1", Some(&node_conn_info)), None);
        if r.is_err() {
            panic!("failed waiting for sentinel master1 to be ready");
        }

        let r = wait_for_replica(|| con.replica_for("master1", Some(&node_conn_info)), None);
        if r.is_err() {
            panic!("failed waiting for sentinel master1 replica to be ready");
        }
    }
}
