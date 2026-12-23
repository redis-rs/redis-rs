use redis::ConnectionAddr;
use redis::ConnectionInfo;
use redis::ProtocolVersion;
use redis::TlsMode;
use redis::sentinel::SentinelNodeConnectionInfo;
use redis_test::sentinel::{
    RedisSentinelCluster, RedisSentinelConfiguration, wait_for_master_server, wait_for_replica,
};
use redis_test::server::{ServerType, use_protocol};
use redis_test::utils::start_tls_crypto_provider;

pub struct TestSentinelContext {
    pub cluster: RedisSentinelCluster,
    pub sentinel: redis::sentinel::Sentinel,
    pub sentinels_connection_info: Vec<ConnectionInfo>,
    pub protocol: ProtocolVersion,
}

impl TestSentinelContext {
    pub fn new(nodes: u16, replicas: u16, sentinels: u16) -> Self {
        Self::new_with_server_type_and_protocol(
            nodes,
            replicas,
            sentinels,
            ServerType::get_intended(),
            use_protocol(),
        )
    }

    pub fn new_with_server_type_and_protocol(
        nodes: u16,
        replicas: u16,
        sentinels: u16,
        server_type: ServerType,
        protocol: redis::ProtocolVersion,
    ) -> Self {
        Self::new_with_config_and_protocol(
            RedisSentinelConfiguration::default()
                .masters(nodes)
                .replicas_per_master(replicas)
                .sentinels(sentinels)
                .server_type(server_type),
            protocol,
        )
    }

    pub fn new_with_config_and_protocol(
        sentinel_config: RedisSentinelConfiguration,
        protocol: redis::ProtocolVersion,
    ) -> Self {
        start_tls_crypto_provider();
        let cluster = RedisSentinelCluster::with_config(sentinel_config);
        let initial_nodes: Vec<ConnectionInfo> = cluster
            .iter_sentinel_servers()
            .map(|s| s.connection_info_with_protocol(protocol))
            .collect();

        // The readiness checks connect to both the Sentinel and the discovered nodes.
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        let sentinel = if let Some(server) = cluster.sentinel_servers.first().filter(|s| s.mtls) {
            let tls_paths = server
                .tls_paths
                .as_ref()
                .expect("mTLS server without TLS paths");
            redis::sentinel::Sentinel::build_with_tls(
                initial_nodes.clone(),
                redis_test::utils::load_certs_from_file(tls_paths),
            )
            .unwrap()
        } else {
            redis::sentinel::Sentinel::build(initial_nodes.clone()).unwrap()
        };
        #[cfg(not(any(feature = "tls-rustls", feature = "tls-native-tls")))]
        let sentinel = redis::sentinel::Sentinel::build(initial_nodes.clone()).unwrap();

        let mut context = Self {
            cluster,
            sentinel,
            sentinels_connection_info: initial_nodes,
            protocol,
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
