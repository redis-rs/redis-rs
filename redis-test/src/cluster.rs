use std::{env, process, thread::sleep, time::Duration};

use redis::ProtocolVersion;
use tempfile::TempDir;

use crate::server::RedisServerBuilder;
use crate::utils::CommandMultiArgs;
use crate::{
    server::{Module, RedisServer},
    utils::{TlsFilePaths, build_keys_and_certs_for_tls_with_hostname, get_available_cluster_port},
};

/// In cluster mode, valkey-search listens for gRPC on the node port plus this offset.
/// See <https://github.com/valkey-io/valkey-search/blob/1.2.1/docs/topics/search.md#cluster-mode>.
const SEARCH_GRPC_PORT_OFFSET: u16 = 20294;

/// Configuration for creating a Redis Cluster.
pub struct RedisClusterConfiguration {
    num_nodes: u16,
    num_replicas: u16,
    modules: Vec<Module>,
    require_secure_tls: bool,
    mtls_enabled: bool,
    ports: Vec<u16>,
    certs_with_ip_alts: bool,
    /// Number of logical databases each node should expose (`--cluster-databases`).
    ///
    /// `None` leaves the server default (`1`, i.e. only database `0`). Setting a
    /// value greater than `1` requires a server that supports numbered databases
    /// in cluster mode (Valkey 9.0+); older servers fail to start with this flag.
    cluster_databases: Option<u16>,
    /// Custom DNS hostname for TLS certificate SAN (used when `certs_with_ip_alts` is false).
    dns_hostname: Option<String>,
    cluster_type: Option<ClusterType>,
    protocol: Option<ProtocolVersion>,
}

impl RedisClusterConfiguration {
    pub fn single_replica_config() -> Self {
        Self {
            num_nodes: 6,
            num_replicas: 1,
            ..Default::default()
        }
    }

    /// Set the number of nodes in the cluster.
    pub fn num_nodes(mut self, num_nodes: u16) -> Self {
        self.num_nodes = num_nodes;
        self
    }

    /// Set the number of replicas per primary.
    pub fn num_replicas(mut self, num_replicas: u16) -> Self {
        self.num_replicas = num_replicas;
        self
    }

    /// Set the modules to load into each server.
    pub fn modules(mut self, modules: Vec<Module>) -> Self {
        self.modules = modules;
        self
    }

    /// Allow TLS connections to accept invalid certificates.
    pub fn insecure_tls(mut self) -> Self {
        self.require_secure_tls = false;
        self
    }

    /// Set the cluster to enable mutual TLS (client certificate authentication).
    pub fn mtls_enabled(mut self) -> Self {
        self.mtls_enabled = true;
        self
    }

    /// Set the explicit ports to use for the cluster nodes.
    pub fn ports(mut self, ports: Vec<u16>) -> Self {
        self.ports = ports;
        self
    }

    /// Set the generated certificates to not include IP subject-alternative names.
    pub fn certs_without_ip_alts(mut self) -> Self {
        self.certs_with_ip_alts = false;
        self
    }

    /// Set whether the generated certificates include IP subject-alternative names.
    pub fn cluster_databases(mut self, cluster_databases: u16) -> Self {
        self.cluster_databases = Some(cluster_databases);
        self
    }

    pub fn dns_hostname(mut self, hostname: &str) -> Self {
        self.dns_hostname = Some(hostname.to_string());
        self
    }

    pub fn get_require_secure_tls(&self) -> bool {
        self.require_secure_tls
    }

    /// Sets the protocol the cluster's servers report in their connection info. Defaults to the
    /// `PROTOCOL` environment variable (see [`crate::server::use_protocol`]).
    pub fn protocol(mut self, protocol: ProtocolVersion) -> Self {
        self.protocol = Some(protocol);
        self
    }

    pub fn get_mtls_enabled(&self) -> bool {
        self.mtls_enabled
    }

    pub fn cluster_type(mut self, cluster_type: ClusterType) -> Self {
        self.cluster_type = Some(cluster_type);
        self
    }
}

impl Default for RedisClusterConfiguration {
    fn default() -> Self {
        Self {
            num_nodes: 3,
            num_replicas: 0,
            modules: vec![],
            require_secure_tls: true,
            mtls_enabled: false,
            ports: vec![],
            certs_with_ip_alts: true,
            cluster_databases: None,
            dns_hostname: None,
            cluster_type: None,
            protocol: None,
        }
    }
}

/// Indicates the connection type for the cluster (TCP or TCP with TLS).
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum ClusterType {
    Tcp,
    TcpTls,
}

impl ClusterType {
    pub fn get_intended() -> Self {
        match env::var("REDISRS_SERVER_TYPE")
            .ok()
            .as_ref()
            .map(|x| &x[..])
        {
            Some("tcp+tls") => Self::TcpTls,
            Some("tcp") | None => Self::Tcp,
            Some(val) => {
                panic!("Unknown server type {val:?}");
            }
        }
    }

    fn build_addr(self, port: u16) -> redis::ConnectionAddr {
        match self {
            Self::Tcp => redis::ConnectionAddr::Tcp("127.0.0.1".into(), port),
            Self::TcpTls => redis::ConnectionAddr::TcpTls {
                host: "127.0.0.1".into(),
                port,
                insecure: true,
                tls_params: None,
            },
        }
    }
}

fn port_in_use(addr: &str) -> bool {
    let socket_addr: std::net::SocketAddr = addr.parse().expect("Invalid address");
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(socket_addr),
        socket2::Type::STREAM,
        None,
    )
    .expect("Failed to create socket");

    socket.connect(&socket_addr.into()).is_ok()
}

/// A mock Redis Cluster for testing.
///
/// `RedisCluster` spawns multiple `RedisServer` instances and configures them as a cluster.
/// It provides methods to start, stop, and interact with the servers.
///
/// # Example
/// ```rust,no_run
/// use redis_test::cluster::{RedisCluster, RedisClusterConfiguration};
///
/// let config = RedisClusterConfiguration::default();
/// let cluster = RedisCluster::new(config);
///
/// // Get the connection details of the nodes and connect
/// let addresses: Vec<_> = cluster.servers.iter().map(|s| s.connection_info()).collect();
/// let client = redis::cluster::ClusterClient::new(addresses).unwrap();
/// let mut connection = client.get_connection().unwrap();
/// ```
#[non_exhaustive]
pub struct RedisCluster {
    pub servers: Vec<RedisServer>,
    pub folders: Vec<TempDir>,
    pub tls_paths: Option<TlsFilePaths>,
}

impl RedisCluster {
    pub fn username() -> &'static str {
        "hello"
    }

    pub fn password() -> &'static str {
        "world"
    }

    pub fn new(configuration: RedisClusterConfiguration) -> Self {
        let RedisClusterConfiguration {
            num_nodes: nodes,
            num_replicas: replicas,
            modules,
            require_secure_tls,
            mtls_enabled,
            ports,
            certs_with_ip_alts,
            cluster_databases,
            dns_hostname,
            cluster_type,
            protocol,
        } = configuration;

        let optional_ports = if ports.is_empty() {
            vec![None; nodes as usize]
        } else {
            assert!(ports.len() == nodes as usize);
            ports.into_iter().map(Some).collect()
        };
        let mut chosen_ports = std::collections::HashSet::new();
        // Reserve the search gRPC port too. RediSearch does not use it, but reserving it does no harm.
        let loads_search = modules.iter().any(|m| matches!(m, Module::Search));
        let search_cluster_args = env::var("REDISRS_MODULE_SEARCH_CLUSTER_ARGS")
            .ok()
            .filter(|args| loads_search && !args.is_empty());
        // `RedisServerBuilder` cannot pass args to a module, so the refiner below loads Search instead.
        let modules: Vec<Module> = if search_cluster_args.is_some() {
            modules
                .into_iter()
                .filter(|m| !matches!(m, Module::Search))
                .collect()
        } else {
            modules
        };

        let mut folders = vec![];
        let mut addrs = vec![];
        let mut tls_paths = None;

        let cluster_type = cluster_type.unwrap_or_else(ClusterType::get_intended);
        let mut is_tls = false;

        if matches!(cluster_type, ClusterType::TcpTls) {
            // Create a shared set of keys in cluster mode
            let tempdir = tempfile::Builder::new()
                .prefix("redis")
                .tempdir()
                .expect("failed to create tempdir");
            let files = build_keys_and_certs_for_tls_with_hostname(
                &tempdir,
                certs_with_ip_alts,
                dns_hostname.as_deref(),
            );
            folders.push(tempdir);
            tls_paths = Some(files);
            is_tls = true;
        }

        let max_attempts = 5;

        let mut make_server = |port| {
            RedisServerBuilder::new()
                .address(cluster_type.build_addr(port))
                .protocol(protocol.unwrap_or_else(crate::server::use_protocol))
                .tls_paths_opt(tls_paths.clone())
                .mtls(mtls_enabled)
                .modules(&modules)
                .refine_and_build(|cmd| {
                    let tempdir = tempfile::Builder::new()
                        .prefix("redis")
                        .tempdir()
                        .expect("failed to create tempdir");
                    let acl_path = tempdir.path().join("users.acl");
                    let acl_content = format!(
                        "user {} on allcommands allkeys >{}",
                        Self::username(),
                        Self::password()
                    );
                    std::fs::write(&acl_path, acl_content).expect("failed to write acl file");
                    cmd.arg2("--cluster-enabled", "yes")
                        .arg2("--cluster-config-file", tempdir.path().join("nodes.conf"))
                        .arg2("--cluster-node-timeout", "5000")
                        .arg2("--aclfile", &acl_path);
                    if let Some(args) = &search_cluster_args {
                        cmd.load_module_with_args("REDISRS_MODULE_SEARCH_PATH", "Search", args);
                    }
                    if let Some(num_databases) = cluster_databases {
                        cmd.arg2("--cluster-databases", num_databases.to_string());
                    }
                    if is_tls {
                        cmd.arg2("--tls-cluster", "yes");
                        if replicas > 0 {
                            cmd.arg2("--tls-replication", "yes");
                        }
                    }
                    cmd.current_dir(tempdir.path());
                    folders.push(tempdir);
                })
        };

        let verify_server = |server: &mut RedisServer| {
            if server.is_alive() {
                // wait for 10 seconds for the server to be available.
                let max_attempts = 200;
                let mut cur_attempts = 0;
                loop {
                    if !server.is_alive() {
                        // E.g. it lost the port to another process. Whatever listens
                        // there now is not our node.
                        let process_info = server.stop_with_info();
                        break Err(format!("redis server exited\n{process_info}"));
                    } else if cur_attempts == max_attempts {
                        let process_info = server.stop_with_info();
                        break Err(format!(
                            "redis server creation failed: Address {} closed.\n{process_info}",
                            server.addr
                        ));
                    } else if port_in_use(&server.addr.to_string()) {
                        break Ok(());
                    }
                    eprintln!("Waiting for redis process to initialize");
                    sleep(Duration::from_millis(50));
                    cur_attempts += 1;
                }
            } else {
                let process_info = server.stop_with_info();
                Err(format!("redis server creation failed\n{process_info}"))
            }
        };

        let servers = optional_ports
            .into_iter()
            .map(|port_option| {
                for _ in 0..5 {
                    let port = match port_option {
                        Some(port) => port,
                        None if loads_search => loop {
                            let port = get_available_cluster_port(&[SEARCH_GRPC_PORT_OFFSET]);
                            let grpc_port = port + SEARCH_GRPC_PORT_OFFSET;
                            if chosen_ports.contains(&port) || chosen_ports.contains(&grpc_port) {
                                continue;
                            }
                            chosen_ports.insert(port);
                            chosen_ports.insert(grpc_port);
                            break port;
                        },
                        None => loop {
                            let port = get_available_cluster_port(&[]);
                            if chosen_ports.contains(&port) {
                                continue;
                            }
                            chosen_ports.insert(port);
                            break port;
                        },
                    };
                    let mut server = make_server(port);
                    sleep(Duration::from_millis(50));

                    match verify_server(&mut server) {
                        Ok(_) => {
                            let addr = format!("127.0.0.1:{port}");
                            addrs.push(addr);
                            return server;
                        }
                        Err(err) => eprintln!("{err}"),
                    }
                }
                panic!("Exhausted retries");
            })
            .collect();

        let mut cmd = process::Command::new("redis-cli");
        cmd.stdout(process::Stdio::piped())
            .arg("--cluster")
            .arg("create")
            .args(&addrs);
        if replicas > 0 {
            cmd.arg("--cluster-replicas").arg(replicas.to_string());
        }
        cmd.arg("--cluster-yes");

        if is_tls {
            if mtls_enabled {
                if let Some(TlsFilePaths {
                    redis_crt,
                    redis_key,
                    ca_crt,
                }) = &tls_paths
                {
                    cmd.arg("--cert");
                    cmd.arg(redis_crt);
                    cmd.arg("--key");
                    cmd.arg(redis_key);
                    cmd.arg("--cacert");
                    cmd.arg(ca_crt);
                    cmd.arg("--tls");
                }
            } else if !require_secure_tls && tls_paths.is_some() {
                let ca_crt = &tls_paths.as_ref().unwrap().ca_crt;
                cmd.arg("--tls").arg("--cacert").arg(ca_crt);
            } else {
                cmd.arg("--tls").arg("--insecure");
            }
        }

        let mut cur_attempts = 0;
        loop {
            let output = cmd.output().unwrap();
            if output.status.success() {
                break;
            } else {
                let err = format!("Cluster creation failed: {output:?}");
                if cur_attempts == max_attempts {
                    panic!("{err}");
                }
                eprintln!("Retrying: {err}");
                sleep(Duration::from_millis(50));
                cur_attempts += 1;
            }
        }

        let cluster = Self {
            servers,
            folders,
            tls_paths,
        };
        if replicas > 0 {
            cluster.wait_for_replicas(replicas);
        }

        wait_for_status_ok(&cluster);
        cluster
    }

    fn wait_for_replicas(&self, replicas: u16) {
        'server: for server in &self.servers {
            let conn_info = server.connection_info();
            eprintln!(
                "waiting until {:?} knows required number of replicas",
                conn_info.addr()
            );

            let client = redis::Client::open(server.connection_info()).unwrap();

            let mut con = client.get_connection().unwrap();

            // retry 500 times
            for _ in 1..500 {
                let value = redis::cmd("CLUSTER").arg("SLOTS").query(&mut con).unwrap();
                let slots: Vec<Vec<redis::Value>> = redis::from_redis_value(value).unwrap();

                // all slots should have following items:
                // [start slot range, end slot range, master's IP, replica1's IP, replica2's IP,... ]
                if slots.iter().all(|slot| slot.len() >= 3 + replicas as usize) {
                    continue 'server;
                }

                sleep(Duration::from_millis(100));
            }

            panic!("failed to create enough replicas");
        }
    }

    pub fn stop(&mut self) {
        for server in &mut self.servers {
            server.stop();
        }
    }

    pub fn iter_servers(&self) -> impl Iterator<Item = &RedisServer> {
        self.servers.iter()
    }
}

fn wait_for_status_ok(cluster: &RedisCluster) {
    'server: for server in &cluster.servers {
        for _ in 1..500 {
            let contents = server
                .log_file_contents()
                .expect("Should have been able to read the file");

            if contents.contains("Cluster state changed: ok") {
                continue 'server;
            }
            sleep(Duration::from_millis(20));
        }
        panic!("failed to reach state change: OK");
    }
}

impl Drop for RedisCluster {
    fn drop(&mut self) {
        self.stop();
    }
}
