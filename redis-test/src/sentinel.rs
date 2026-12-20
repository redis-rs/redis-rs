use std::{fs::File, io::Write, thread::sleep, time::Duration};

use redis::{Client, ConnectionAddr, FromRedisValue, RedisResult};
use tempfile::TempDir;

use crate::server::RedisServerBuilder;
use crate::utils::CommandMultiArgs;
use crate::{
    server::{Module, RedisServer},
    utils::{TlsFilePaths, build_keys_and_certs_for_tls, get_random_available_port},
};

/// A mock Redis Sentinel cluster for testing.
///
/// `RedisSentinelCluster` spawns multiple Redis instances configured as masters
/// and replicas, along with Sentinel instances to monitor them.
///
/// # Example
/// ```rust,no_run
/// use redis_test::sentinel::RedisSentinelCluster;
///
/// let cluster = RedisSentinelCluster::new(1, 1, 3);
///
/// // Get the connection addresses of the sentinels and connect to the primary node
/// let sentinel_addresses: Vec<_> = cluster.sentinel_servers.iter().map(|s| s.connection_info()).collect();
/// let mut sentinel_client = redis::sentinel::SentinelClient::build(sentinel_addresses, String::from("master0"), None, redis::sentinel::SentinelServerType::Master).unwrap();
/// let mut connection = sentinel_client.get_connection().unwrap();
/// ```
#[non_exhaustive]
pub struct RedisSentinelCluster {
    pub servers: Vec<RedisServer>,
    pub sentinel_servers: Vec<RedisServer>,
    pub folders: Vec<TempDir>,
}

impl RedisSentinelCluster {
    pub fn log_sentinel_state_via_cli(&self, master_name: &str) {
        use std::process::Command;

        if let Some(sentinel) = self.sentinel_servers.first()
            && let Some((_, port)) = sentinel.host_and_port()
        {
            println!("\n=== Querying sentinel state via redis-cli ===");

            let output = Command::new("redis-cli")
                .args(["-p", &port.to_string(), "SENTINEL", "MASTERS"])
                .output();

            match output {
                Ok(result) => {
                    println!("SENTINEL MASTERS output:");
                    println!("{}", String::from_utf8_lossy(&result.stdout));
                    if !result.stderr.is_empty() {
                        println!("stderr: {}", String::from_utf8_lossy(&result.stderr));
                    }
                }
                Err(e) => println!("Failed to execute redis-cli SENTINEL MASTERS: {e}"),
            }

            let output = Command::new("redis-cli")
                .args(["-p", &port.to_string(), "SENTINEL", "SLAVES", master_name])
                .output();

            match output {
                Ok(result) => {
                    println!("\nSENTINEL SLAVES {master_name} output:");
                    println!("{}", String::from_utf8_lossy(&result.stdout));
                    if !result.stderr.is_empty() {
                        println!("stderr: {}", String::from_utf8_lossy(&result.stderr));
                    }
                }
                Err(e) => println!("Failed to execute redis-cli SENTINEL SLAVES: {e}"),
            }

            let output = Command::new("redis-cli")
                .args([
                    "-p",
                    &port.to_string(),
                    "SENTINEL",
                    "GET-MASTER-ADDR-BY-NAME",
                    master_name,
                ])
                .output();

            match output {
                Ok(result) => {
                    println!("\nSENTINEL GET-MASTER-ADDR-BY-NAME {master_name} output:");
                    println!("{}", String::from_utf8_lossy(&result.stdout));
                    if !result.stderr.is_empty() {
                        println!("stderr: {}", String::from_utf8_lossy(&result.stderr));
                    }
                }
                Err(e) => {
                    println!("Failed to execute redis-cli SENTINEL GET-MASTER-ADDR-BY-NAME: {e}");
                }
            }

            println!("=== End sentinel state ===\n");
        }
    }

    pub fn log_redis_state_via_cli(&self, port: u16) {
        use std::process::Command;

        let output = Command::new("redis-cli")
            .args(["-p", &port.to_string(), "ROLE"])
            .output();

        match output {
            Ok(result) => {
                println!(
                    "Redis 127.0.0.1:{port} ROLE output: {}",
                    String::from_utf8_lossy(&result.stdout)
                );
                if !result.stderr.is_empty() {
                    println!("stderr: {}", String::from_utf8_lossy(&result.stderr));
                }
            }
            Err(e) => println!("Failed to execute redis-cli ROLE on port {port}: {e}"),
        }
    }
}

fn get_addr_for_type(port: u16, server_type: crate::server::ServerType) -> ConnectionAddr {
    let addr = RedisServer::get_addr_for_type(port, server_type);
    if let ConnectionAddr::Unix(_) = addr {
        panic!("Sentinels are not supported on unix sockets");
    }
    addr
}

fn spawn_master_server(
    port: u16,
    dir: &TempDir,
    tlspaths: &Option<TlsFilePaths>,
    modules: &[Module],
    server_type: crate::server::ServerType,
) -> RedisServer {
    RedisServerBuilder::new()
        .address(get_addr_for_type(port, server_type))
        .tls_paths_opt(tlspaths.clone())
        .modules(modules)
        .refine_and_build(|cmd| {
            // Minimize startup delay
            cmd.arg2("--repl-diskless-sync-delay", "0");
            if tlspaths.is_some() {
                cmd.arg2("--tls-replication", "yes");
            }
            cmd.current_dir(dir.path());
        })
}

fn spawn_replica_server(
    port: u16,
    master_port: u16,
    dir: &TempDir,
    tlspaths: &Option<TlsFilePaths>,
    modules: &[Module],
    server_type: crate::server::ServerType,
) -> RedisServer {
    let config_file_path = dir.path().join("redis_config.conf");
    File::create(&config_file_path).unwrap();

    RedisServerBuilder::new()
        .address(get_addr_for_type(port, server_type))
        .config(config_file_path)
        .tls_paths_opt(tlspaths.clone())
        .modules(modules)
        .refine_and_build(|cmd| {
            cmd.arg3("--replicaof", "127.0.0.1", master_port.to_string());
            if tlspaths.is_some() {
                cmd.arg2("--tls-replication", "yes");
            }
            cmd.current_dir(dir.path());
        })
}

fn spawn_sentinel_server(
    port: u16,
    master_ports: &[u16],
    dir: &TempDir,
    tlspaths: &Option<TlsFilePaths>,
    modules: &[Module],
    server_type: crate::server::ServerType,
) -> RedisServer {
    let config_file_path = dir.path().join("redis_config.conf");
    let mut file = File::create(&config_file_path).unwrap();
    for (i, master_port) in master_ports.iter().enumerate() {
        file.write_all(
            format!("sentinel monitor master{i} 127.0.0.1 {master_port} 1\n",).as_bytes(),
        )
        .unwrap();
    }
    file.flush().unwrap();

    RedisServerBuilder::new()
        .address(get_addr_for_type(port, server_type))
        .config(config_file_path)
        .tls_paths_opt(tlspaths.clone())
        .modules(modules)
        .refine_and_build(|cmd| {
            cmd.arg("--sentinel");
            if tlspaths.is_some() {
                cmd.arg2("--tls-replication", "yes");
            }
            cmd.current_dir(dir.path());
        })
}

/// How often (in ms) the test sentinels poll `INFO` from the instances they monitor.
///
/// Sentinels discover replicas only through the master's `INFO` reply, which they poll
/// every 10 seconds by default. If a sentinel's first poll happens before all replicas
/// have connected to the master, it doesn't know about the missing replicas until the
/// next poll, so tests could start with an incomplete view of the replicas.
const SENTINEL_INFO_PERIOD_MS: u64 = 500;

/// Lowers each sentinel's `INFO` polling period to [`SENTINEL_INFO_PERIOD_MS`].
///
/// `SENTINEL DEBUG` is only available from Redis 7.0, so on older servers this logs the
/// error and keeps the default period.
fn reduce_sentinel_info_period(sentinels: &mut [RedisServer]) {
    for sentinel in sentinels {
        let mut conn = connect_with_retries(sentinel)
            .unwrap_or_else(|err| panic!("failed to connect to sentinel {}: {err}", sentinel.addr));
        let result: RedisResult<()> = redis::cmd("SENTINEL")
            .arg("DEBUG")
            .arg("info-period")
            .arg(SENTINEL_INFO_PERIOD_MS)
            .query(&mut conn);
        if let Err(err) = result {
            println!("failed to reduce sentinel INFO period, keeping the default: {err:?}");
        }
    }
}

/// Connects to `server`, retrying while the process is still starting.
fn connect_with_retries(server: &mut RedisServer) -> Result<redis::Connection, String> {
    let client = Client::open(server.connection_info()).unwrap();
    server.wait_for_connection(
        &client,
        Duration::from_secs(5),
        Duration::from_millis(25),
        |_| true,
    )
}

#[non_exhaustive]
pub struct SentinelError;

pub fn wait_for_master_server(
    mut get_client_fn: impl FnMut() -> RedisResult<Client>,
    cluster: Option<&RedisSentinelCluster>,
) -> Result<(), SentinelError> {
    let rolecmd = redis::cmd("ROLE");
    for _ in 0..100 {
        let master_client = get_client_fn();
        match &master_client {
            Ok(client) => match client.get_connection() {
                Ok(mut conn) => {
                    let r: Vec<redis::Value> = rolecmd.query(&mut conn).unwrap();
                    let role = String::from_redis_value_ref(r.first().unwrap()).unwrap();
                    if role.starts_with("master") {
                        println!("found master");
                        return Ok(());
                    } else {
                        println!("failed check for master role - current role: {r:?}");
                    }
                }
                Err(err) => {
                    println!("failed to get master connection: {err:?}");
                    if let Some(cluster) = cluster
                        && let ConnectionAddr::Tcp(_, port) = client.get_connection_info().addr()
                    {
                        cluster.log_redis_state_via_cli(*port);
                    }
                }
            },
            Err(err) => {
                println!("failed to get master client: {err:?}",);
            }
        }

        sleep(Duration::from_millis(25));
    }

    Err(SentinelError)
}

pub fn wait_for_replica(
    mut get_client_fn: impl FnMut() -> RedisResult<Client>,
    cluster: Option<&RedisSentinelCluster>,
) -> Result<(), SentinelError> {
    let rolecmd = redis::cmd("ROLE");
    for i in 0..300 {
        let replica_client = get_client_fn();
        match &replica_client {
            Ok(client) => match client.get_connection() {
                Ok(mut conn) => {
                    let r: Vec<redis::Value> = rolecmd.query(&mut conn).unwrap();
                    let role = String::from_redis_value_ref(r.first().unwrap()).unwrap();
                    let state = String::from_redis_value_ref(r.get(3).unwrap()).unwrap();
                    if role.starts_with("slave") && state == "connected" {
                        println!("found replica");
                        return Ok(());
                    } else {
                        println!("failed check for replica role - current role: {r:?}");
                    }
                }
                Err(err) => {
                    println!("failed to get replica connection: {err:?}");
                    if let Some(cluster) = cluster
                        && let ConnectionAddr::Tcp(_, port) = client.get_connection_info().addr()
                    {
                        cluster.log_redis_state_via_cli(*port);
                    }
                }
            },
            Err(err) => {
                println!("failed to get replica client: {err:?}");
            }
        }

        let delay = if i < 100 { 25 } else { 50 };
        sleep(Duration::from_millis(delay));
    }

    Err(SentinelError)
}

fn wait_for_replicas_to_sync(cluster: &RedisSentinelCluster, masters: u16) {
    let servers = &cluster.servers;
    let cluster_size = servers.len() / (masters as usize);
    let clusters = servers.len() / cluster_size;
    let replicas = cluster_size - 1;

    for cluster_index in 0..clusters {
        let master_addr = servers[cluster_index * cluster_size].connection_info();
        let r = wait_for_master_server(|| redis::Client::open(master_addr.clone()), Some(cluster));
        if r.is_err() {
            cluster.log_sentinel_state_via_cli(&format!("master{cluster_index}"));
            panic!("failed waiting for master to be ready");
        }

        for replica_index in 0..replicas {
            let replica_addr =
                servers[(cluster_index * cluster_size) + 1 + replica_index].connection_info();
            let r = wait_for_replica(|| redis::Client::open(replica_addr.clone()), Some(cluster));
            if r.is_err() {
                cluster.log_sentinel_state_via_cli(&format!("master{cluster_index}"));
                panic!("failed waiting for replica to be ready and in sync");
            }
        }
    }
}

/// Waits until every sentinel reports all `replicas_per_master` replicas of every master,
/// none of them flagged as down or disconnected.
///
/// Replicas being in sync with their master isn't enough: sentinels learn about replicas
/// only from the master's periodic `INFO` reply, so a test could otherwise start while a
/// sentinel knows only some of the replicas.
fn wait_for_sentinels_to_discover_replicas(
    cluster: &mut RedisSentinelCluster,
    masters: u16,
    replicas_per_master: u16,
) {
    // Covers at least one full default `INFO` period (10s), for servers where
    // `reduce_sentinel_info_period` has no effect.
    const TIMEOUT: Duration = Duration::from_secs(15);

    for index in 0..cluster.sentinel_servers.len() {
        let sentinel = &mut cluster.sentinel_servers[index];
        let mut conn = connect_with_retries(sentinel)
            .unwrap_or_else(|err| panic!("failed to connect to sentinel {}: {err}", sentinel.addr));
        let sentinel_addr = &cluster.sentinel_servers[index].addr;

        for master_index in 0..masters {
            let master_name = format!("master{master_index}");
            let start = std::time::Instant::now();
            loop {
                let result: RedisResult<Vec<std::collections::HashMap<String, String>>> =
                    redis::cmd("SENTINEL")
                        .arg("REPLICAS")
                        .arg(&master_name)
                        .query(&mut conn);
                let healthy_replicas = match &result {
                    Ok(replicas) => replicas
                        .iter()
                        .filter(|replica| {
                            replica.get("flags").is_some_and(|flags| {
                                !flags.contains("s_down")
                                    && !flags.contains("o_down")
                                    && !flags.contains("disconnected")
                            })
                        })
                        .count(),
                    Err(_) => 0,
                };
                if healthy_replicas == replicas_per_master as usize {
                    break;
                }
                // Extra replicas never go away, so fail fast. This usually means another
                // test's master took this cluster's master port, so both tests' replicas
                // replicate from the same master.
                if healthy_replicas > replicas_per_master as usize || start.elapsed() > TIMEOUT {
                    cluster.log_sentinel_state_via_cli(&master_name);
                    panic!(
                        "sentinel {sentinel_addr} didn't discover exactly {replicas_per_master} healthy \
                         replicas of {master_name} (found {healthy_replicas}), last reply: \
                         {result:?}"
                    );
                }
                sleep(Duration::from_millis(25));
            }
        }
    }
}

impl RedisSentinelCluster {
    pub fn new(masters: u16, replicas_per_master: u16, sentinels: u16) -> Self {
        Self::with_modules_and_server_type(
            masters,
            replicas_per_master,
            sentinels,
            &[],
            crate::server::ServerType::get_intended(),
        )
    }

    pub fn new_with_server_type(
        masters: u16,
        replicas_per_master: u16,
        sentinels: u16,
        server_type: crate::server::ServerType,
    ) -> Self {
        Self::with_modules_and_server_type(
            masters,
            replicas_per_master,
            sentinels,
            &[],
            server_type,
        )
    }

    pub fn with_modules(
        masters: u16,
        replicas_per_master: u16,
        sentinels: u16,
        modules: &[Module],
    ) -> Self {
        Self::with_modules_and_server_type(
            masters,
            replicas_per_master,
            sentinels,
            modules,
            crate::server::ServerType::get_intended(),
        )
    }

    pub fn with_modules_and_server_type(
        masters: u16,
        replicas_per_master: u16,
        sentinels: u16,
        modules: &[Module],
        server_type: crate::server::ServerType,
    ) -> Self {
        let mut servers = vec![];
        let mut folders = vec![];
        let mut master_ports = vec![];

        let required_number_of_sockets = masters * (replicas_per_master + 1) + sentinels;
        let mut available_ports = std::collections::HashSet::new();
        while available_ports.len() < required_number_of_sockets as usize {
            available_ports.insert(get_random_available_port());
        }
        let mut available_ports: Vec<_> = available_ports.into_iter().collect();

        let tlspaths = matches!(
            RedisServer::get_addr_for_type(available_ports[0], server_type),
            ConnectionAddr::TcpTls { .. }
        )
        .then(|| {
            let tempdir = tempfile::Builder::new()
                .prefix("redistls")
                .tempdir()
                .expect("failed to create tempdir");
            let tlspaths = build_keys_and_certs_for_tls(&tempdir);
            folders.push(tempdir);
            tlspaths
        });

        for _ in 0..masters {
            let port = available_ports.pop().unwrap();
            let tempdir = tempfile::Builder::new()
                .prefix("redis")
                .tempdir()
                .expect("failed to create tempdir");
            servers.push(spawn_master_server(
                port,
                &tempdir,
                &tlspaths,
                modules,
                server_type,
            ));
            folders.push(tempdir);
            master_ports.push(port);

            for _ in 0..replicas_per_master {
                let replica_port = available_ports.pop().unwrap();
                let tempdir = tempfile::Builder::new()
                    .prefix("redis")
                    .tempdir()
                    .expect("failed to create tempdir");
                servers.push(spawn_replica_server(
                    replica_port,
                    port,
                    &tempdir,
                    &tlspaths,
                    modules,
                    server_type,
                ));
                folders.push(tempdir);
            }
        }

        let mut sentinel_servers = vec![];
        for _ in 0..sentinels {
            let port = available_ports.pop().unwrap();
            let tempdir = tempfile::Builder::new()
                .prefix("redis")
                .tempdir()
                .expect("failed to create tempdir");

            sentinel_servers.push(spawn_sentinel_server(
                port,
                &master_ports,
                &tempdir,
                &tlspaths,
                modules,
                server_type,
            ));
            folders.push(tempdir);
        }

        reduce_sentinel_info_period(&mut sentinel_servers);

        let mut cluster = Self {
            servers,
            sentinel_servers,
            folders,
        };

        // Wait for replicas to sync so that the sentinels discover them on the first try
        wait_for_replicas_to_sync(&cluster, masters);
        wait_for_sentinels_to_discover_replicas(&mut cluster, masters, replicas_per_master);

        cluster
    }

    pub fn stop(&mut self) {
        for server in &mut self.servers {
            server.stop();
        }
        for server in &mut self.sentinel_servers {
            server.stop();
        }
    }

    pub fn iter_sentinel_servers(&self) -> impl Iterator<Item = &RedisServer> {
        self.sentinel_servers.iter()
    }
}

impl Drop for RedisSentinelCluster {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;

    #[test]
    #[should_panic(expected = "redis-rs-invalid-startup-test-directive")]
    fn sentinel_startup_reports_an_exited_child() {
        let config = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(config.path(), "redis-rs-invalid-startup-test-directive\n").unwrap();
        let mut sentinel = RedisServerBuilder::new()
            .server_type(crate::server::ServerType::Tcp)
            .config(config.path().to_owned())
            .refine_and_build(|cmd| {
                cmd.arg("--sentinel");
            });

        // Observe the actual exit before exercising Sentinel startup. No sleep or
        // assertion about how quickly this particular machine starts Redis.
        let status = sentinel.process.as_mut().unwrap().wait().unwrap();
        assert!(!status.success());

        reduce_sentinel_info_period(&mut [sentinel]);
    }

    #[test]
    fn sentinel_startup_still_discovers_its_replica() {
        // Construction verifies that the replica is connected and Sentinel
        // discovered it, beyond merely opening the process's port.
        let _cluster =
            RedisSentinelCluster::new_with_server_type(1, 1, 1, crate::server::ServerType::Tcp);
    }
}
