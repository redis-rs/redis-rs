#![cfg(feature = "cluster-async")]
#[macro_use]
mod support;

#[cfg(test)]
mod cluster_async {
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    use redis_test::cluster::ClusterType;
    #[cfg(feature = "tls-rustls")]
    use redis_test::utils::load_certs_from_file;
    use std::{
        collections::{BTreeSet, HashMap},
        num::NonZeroUsize,
        sync::{
            Arc, LazyLock,
            atomic::{self, AtomicBool, AtomicI32, AtomicU16, AtomicU32, Ordering},
        },
        time::Duration,
    };

    use futures::prelude::*;
    use futures_time::{future::FutureExt, task::sleep};

    use redis::{
        AsyncCommands, Cmd, ErrorKind, InfoDict, IntoConnectionInfo, RedisError, RedisFuture,
        RedisResult, Script, ServerErrorKind, Value,
        aio::{ConnectionLike, MultiplexedConnection},
        cluster::ClusterClient,
        cluster_async::Connect,
        cluster_read_routing::{RandomReplicaStrategy, RoundRobinReplicaStrategy},
        cluster_routing::{
            MultiSlotArgPattern, MultipleNodeRoutingInfo, ResponsePolicy, Route, RoutingInfo,
            SingleNodeRoutingInfo, Slot, SlotAddr,
        },
        cmd, from_redis_value, from_redis_value_ref, parse_redis_value, pipe,
    };
    use redis::{PushInfo, PushKind, cluster_async::ClusterConnection};
    use redis_test::cluster::{RedisCluster, RedisClusterConfiguration};
    use redis_test::server::use_protocol;
    use redis_test::utils::build_single_client;
    use redis_test::{
        REDIS_CE_7_0, TestContextVersioning, VALKEY_9_0, redis_value,
        run_test_if_version_supported, skip_if_context_does_not_support,
    };
    use std::assert_matches;

    use rstest::rstest;
    use test_macros::async_test;
    use tokio::{
        join,
        sync::{Notify, mpsc::UnboundedReceiver, watch},
    };

    use crate::support::*;

    async fn smoke_test_connection(mut connection: impl redis::aio::ConnectionLike) {
        cmd("SET")
            .arg("test")
            .arg("test_data")
            .exec_async(&mut connection)
            .await
            .expect("SET command should succeed");
        let res: String = cmd("GET")
            .arg("test")
            .clone()
            .query_async(&mut connection)
            .await
            .expect("GET command should succeed");
        assert_eq!(res, "test_data");
    }

    #[async_test]
    async fn test_async_cluster_basic_cmd() {
        let cluster = TestClusterContext::new();

        let connection = cluster.async_connection().await;
        smoke_test_connection(connection).await;
    }

    #[async_test]
    async fn test_async_cluster_numbered_database() {
        run_test_if_version_supported!(VALKEY_9_0);

        let cluster = TestClusterContext::new_with_config_and_builder(
            RedisClusterConfiguration::default()
                .cluster_databases(16)
                .insecure_tls(),
            |builder| builder.database_id(4),
        );

        let mut con = cluster.async_connection().await;

        assert_all_nodes_on_db(&mut con, 4).await;

        // Terminate the connections, verify that on reconnect we are still on db4.
        con.route_command(
            redis::cmd("QUIT"),
            RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
        )
        .await
        .unwrap();
        assert_all_nodes_on_db(&mut con, 4).await;
    }

    async fn assert_all_nodes_on_db(con: &mut ClusterConnection, expected_db: u32) {
        let value = con
            .route_command(
                cmd("CLIENT").arg("INFO").take(),
                RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
            )
            .await
            .unwrap();
        let client_info_results: HashMap<String, String> = from_redis_value(value).unwrap();
        assert!(
            !client_info_results.is_empty(),
            "expected CLIENT INFO from at least one node"
        );
        for (node, info) in &client_info_results {
            let db = info
                .split(' ')
                .find_map(|kv| kv.strip_prefix("db="))
                .unwrap_or_else(|| panic!("CLIENT INFO from {node} missing db field: {info}"));
            assert_eq!(
                db,
                expected_db.to_string(),
                "node {node} should be on db{expected_db}, got: {info}"
            );
        }
    }

    #[async_test]
    async fn test_no_response_skips_response_even_on_error() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;
        redis::cmd("SET")
            .arg("key")
            .arg(b"foo")
            .set_no_response(true)
            .exec_async(&mut connection)
            .await
            .unwrap();

        // this should error, since we hset a string value, but we shouldn't receive the error, because we ignore the response
        redis::cmd("HSET")
            .arg("key")
            .arg(b"foo")
            .arg("bar")
            .set_no_response(true)
            .exec_async(&mut connection)
            .await
            .unwrap();

        let result = redis::cmd("GET")
            .arg("key")
            .query_async(&mut connection)
            .await;
        assert_eq!(result, Ok("foo".to_string()));
    }

    #[async_test]
    async fn test_reconnect_only_the_disconnected_node_leave_other_connections_intact() {
        // we remove retries in order to know that a request will fail immediately when discovering that a connection disconnected, instead of reconnecting and succeeding
        let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| builder.retries(0));

        let first_node = ctx.cluster.servers[0]
            .host_and_port()
            .map(|(host, port)| {
                RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                    host: host.into(),
                    port,
                })
            })
            .unwrap();
        let second_node = ctx.cluster.servers[1]
            .host_and_port()
            .map(|(host, port)| {
                RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                    host: host.into(),
                    port,
                })
            })
            .unwrap();

        let mut connection = ctx.async_connection().await;
        connection
            .route_command(redis::cmd("quit"), first_node.clone())
            .await
            .unwrap();

        // expect the second node to work ok
        connection
            .route_command(redis::cmd("ping"), second_node.clone())
            .await
            .unwrap();

        // expect the first node to be disconnected
        let result = connection
            .route_command(redis::cmd("ping"), first_node)
            .await;

        // expect the second node to still work ok
        connection
            .route_command(redis::cmd("ping"), second_node)
            .await
            .unwrap();
        assert_matches!(result, Err(err) if err.is_unrecoverable_error());
    }

    #[async_test]
    async fn test_async_cluster_basic_eval() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;
        let res: String = cmd("EVAL")
            .arg(r#"redis.call("SET", KEYS[1], ARGV[1]); return redis.call("GET", KEYS[1])"#)
            .arg(1)
            .arg("key")
            .arg("test")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(res, "test");
    }

    #[async_test]
    async fn test_async_cluster_basic_script() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;
        let res: String = Script::new(
            r#"redis.call("SET", KEYS[1], ARGV[1]); return redis.call("GET", KEYS[1])"#,
        )
        .key("key")
        .arg("test")
        .invoke_async(&mut connection)
        .await
        .unwrap();
        assert_eq!(res, "test");
    }

    #[async_test]
    async fn test_async_cluster_route_flush_to_specific_node() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;
        let _: () = connection.set("foo", "bar").await.unwrap();
        let _: () = connection.set("bar", "foo").await.unwrap();

        let res: String = connection.get("foo").await.unwrap();
        assert_eq!(res, "bar".to_string());
        let res2: Option<String> = connection.get("bar").await.unwrap();
        assert_eq!(res2, Some("foo".to_string()));

        let route = Route::with_slot(Slot::new(1).unwrap(), SlotAddr::Master);
        let single_node_route = SingleNodeRoutingInfo::SpecificNode(route);
        let routing = RoutingInfo::SingleNode(single_node_route);
        assert_eq!(
            connection
                .route_command(redis::cmd("FLUSHALL"), routing)
                .await
                .unwrap(),
            Value::Okay
        );
        let res: String = connection.get("foo").await.unwrap();
        assert_eq!(res, "bar".to_string());
        let res2: Option<String> = connection.get("bar").await.unwrap();
        assert_eq!(res2, None);
    }

    #[async_test]
    async fn test_async_cluster_route_flush_to_node_by_address() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;
        let mut cmd = redis::cmd("INFO");
        // The other sections change with time.
        // TODO - after we remove support of redis 6, we can add more than a single section - .arg("Persistence").arg("Memory").arg("Replication")
        cmd.arg("Clients");
        let value = connection
            .route_command(
                cmd.clone(),
                RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
            )
            .await
            .unwrap();

        let info_by_address = from_redis_value::<HashMap<String, String>>(value).unwrap();
        // find the info of the first returned node
        let (address, info) = info_by_address.into_iter().next().unwrap();
        let mut split_address = address.split(':');
        let host = split_address.next().unwrap().to_string();
        let port = split_address.next().unwrap().parse().unwrap();

        let value = connection
            .route_command(
                cmd.clone(),
                RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress { host, port }),
            )
            .await
            .unwrap();
        let new_info = from_redis_value::<String>(value).unwrap();

        assert_eq!(new_info, info);
    }

    #[async_test]
    async fn test_async_cluster_route_info_to_nodes() {
        let cluster = TestClusterContext::new_with_config(
            RedisClusterConfiguration::default()
                .num_nodes(6)
                .num_replicas(1),
        );

        let split_to_addresses_and_info = |res| -> (Vec<String>, Vec<String>) {
            if let Value::Map(values) = res {
                let mut pairs: Vec<_> = values
                    .into_iter()
                    .map(|(key, value)| {
                        (
                            redis::from_redis_value_ref::<String>(&key).unwrap(),
                            redis::from_redis_value_ref::<String>(&value).unwrap(),
                        )
                    })
                    .collect();
                pairs.sort_by(|(address1, _), (address2, _)| address1.cmp(address2));
                pairs.into_iter().unzip()
            } else {
                unreachable!("{res:?}");
            }
        };

        let cluster_addresses: Vec<_> = cluster
            .cluster
            .servers
            .iter()
            .map(|server| server.connection_info())
            .collect();
        let client = ClusterClient::builder(cluster_addresses.clone())
            .read_routing_strategy(RandomReplicaStrategy::new())
            .build()
            .unwrap();
        let mut connection = client.get_async_connection().await.unwrap();

        let route_to_all_nodes = MultipleNodeRoutingInfo::AllNodes;
        let routing = RoutingInfo::MultiNode((route_to_all_nodes, None));
        let res = connection
            .route_command(redis::cmd("INFO"), routing)
            .await
            .unwrap();
        let (addresses, info) = split_to_addresses_and_info(res);

        let mut cluster_addresses: Vec<_> = cluster_addresses
            .into_iter()
            .map(|info| info.addr().to_string())
            .collect();
        cluster_addresses.sort();

        assert_eq!(addresses.len(), 6);
        assert_eq!(addresses, cluster_addresses);
        assert_eq!(info.len(), 6);
        for i in 0..6 {
            let split: Vec<_> = addresses[i].split(':').collect();
            assert!(info[i].contains(&format!("tcp_port:{}", split[1])));
        }

        let route_to_all_primaries = MultipleNodeRoutingInfo::AllMasters;
        let routing = RoutingInfo::MultiNode((route_to_all_primaries, None));
        let res = connection
            .route_command(redis::cmd("INFO"), routing)
            .await
            .unwrap();
        let (addresses, info) = split_to_addresses_and_info(res);
        assert_eq!(addresses.len(), 3);
        assert_eq!(info.len(), 3);
        // verify that all primaries have the correct port & host, and are marked as primaries.
        for i in 0..3 {
            assert!(cluster_addresses.contains(&addresses[i]));
            let split: Vec<_> = addresses[i].split(':').collect();
            assert!(info[i].contains(&format!("tcp_port:{}", split[1])));
            assert!(info[i].contains("role:primary") || info[i].contains("role:master"));
        }
    }

    #[async_test]
    async fn test_cluster_resp3() {
        if !use_protocol().supports_resp3() {
            return;
        }

        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;

        let _: () = connection.hset("hash", "foo", "baz").await.unwrap();
        let _: () = connection.hset("hash", "bar", "foobar").await.unwrap();
        let result: Value = connection.hgetall("hash").await.unwrap();

        assert_eq!(result, redis_value!({"foo": "baz", "bar": "foobar"}));
    }

    #[async_test]
    async fn test_async_cluster_basic_pipe() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;
        let mut pipe = redis::pipe();
        pipe.add_command(cmd("SET").arg("test").arg("test_data").clone());
        pipe.add_command(cmd("SET").arg("{test}3").arg("test_data3").clone());
        pipe.exec_async(&mut connection).await.unwrap();
        let res: String = connection.get("test").await.unwrap();
        assert_eq!(res, "test_data");
        let res: String = connection.get("{test}3").await.unwrap();
        assert_eq!(res, "test_data3");
    }

    #[test]
    fn test_pipeline_returns_server_errors() {
        let name = "test_pipeline_returns_server_errors";

        let MockEnv {
            runtime,
            async_connection: mut connection,
            ..
        } = MockEnv::new(name, move |cmd, _| {
            respond_startup(name, cmd)?;
            if cmd
                == redis::cmd("SET")
                    .arg("{tag}x")
                    .arg("another-x-value")
                    .get_packed_command()
            {
                Err(Ok(parse_redis_value(b"-CROSSSLOT foobar\r\n").unwrap()))
            } else if cmd == redis::cmd("GET").arg("{tag}y").get_packed_command() {
                Err(Ok(Value::Okay))
            } else {
                panic!(
                    "unexpected cmd: {}",
                    String::from_utf8(cmd.to_vec()).unwrap()
                );
            }
        });

        let res = runtime.block_on(
            redis::pipe()
                .set("{tag}x", "another-x-value")
                .ignore()
                .get("{tag}y")
                .exec_async(&mut connection),
        );
        assert_eq!(res.unwrap_err().kind(), ServerErrorKind::CrossSlot.into());
    }

    #[async_test]
    async fn test_async_cluster_multi_shard_commands() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;

        let res: String = connection
            .mset(&[("foo", "bar"), ("bar", "foo"), ("baz", "bazz")])
            .await
            .unwrap();
        assert_eq!(res, "OK");
        let res: Vec<String> = connection.mget(&["baz", "foo", "bar"]).await.unwrap();
        assert_eq!(res, vec!["bazz", "bar", "foo"]);
    }

    #[async_test]
    async fn test_async_cluster_can_run_a_transaction() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.async_connection().await;

        let result: Vec<Value> = redis::pipe()
            .atomic()
            .set("foo", b"bar")
            .expire("foo", 10)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert_eq!(result, vec![Value::Okay, redis_value!(1)]);
    }

    #[async_test]
    async fn test_async_cluster_transaction_follows_moved_slot() {
        let cluster = TestClusterContext::new();
        let mut connection = cluster.async_connection().await;
        cluster.move_key_slot("foo");

        let result: Vec<Value> = redis::pipe()
            .atomic()
            .set("foo", b"bar")
            .expire("foo", 10)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert_eq!(result, vec![Value::Okay, redis_value!(1)]);
    }

    #[async_test]
    async fn test_async_cluster_transaction_follows_ask_redirect() {
        let cluster = TestClusterContext::new();
        let mut connection = cluster.async_connection().await;
        cluster.start_key_slot_migration("foo");

        let result: Vec<Value> = redis::pipe()
            .atomic()
            .set("foo", b"bar")
            .expire("foo", 10)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert_eq!(result, vec![Value::Okay, redis_value!(1)]);
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    #[async_test]
    async fn test_async_cluster_default_reject_invalid_hostnames() {
        if ClusterType::get_intended() != ClusterType::TcpTls {
            // Only TLS causes invalid certificates to be rejected as desired.
            return;
        }

        let cluster = TestClusterContext::new_with_config(
            RedisClusterConfiguration::default()
                .insecure_tls()
                .certs_without_ip_alts(),
        );

        assert!(cluster.client.get_async_connection().await.is_err());
    }

    #[cfg(any(feature = "tls-rustls-insecure", feature = "tls-native-tls"))]
    #[async_test]
    async fn test_async_cluster_danger_accept_invalid_hostnames() {
        if ClusterType::get_intended() != ClusterType::TcpTls {
            // No point testing this TLS-specific mode in non-TLS configurations.
            return;
        }

        let cluster = TestClusterContext::new_with_config_and_builder(
            RedisClusterConfiguration::default()
                .insecure_tls()
                .certs_without_ip_alts(),
            |builder| builder.danger_accept_invalid_hostnames(true),
        );

        let connection = cluster.async_connection().await;
        smoke_test_connection(connection).await;
    }

    #[cfg(feature = "tls-rustls")]
    #[async_test]
    async fn async_cluster_node_address_map_fixes_tls_hostname_mismatch() {
        if ClusterType::get_intended() != ClusterType::TcpTls {
            return;
        }

        // Certs issued for "localhost" only (no IP SAN), so connecting via
        // 127.0.0.1 will fail TLS verification without node_address_map.
        let cluster = TestClusterContext::new_with_config(
            RedisClusterConfiguration::default()
                .insecure_tls()
                .certs_without_ip_alts()
                .dns_hostname("localhost"),
        );

        let err = match cluster.client.get_async_connection().await {
            Ok(_) => panic!("connecting via IP address should fail TLS hostname verification"),
            Err(err) => err,
        };
        assert!(
            err.is_io_error(),
            "expected a TLS/IO error from hostname verification failure, got: {err:?}"
        );
        let err_string = err.to_string();
        assert!(
            err_string.contains("certificate") || err_string.contains("NotValidForName"),
            "expected a certificate hostname verification error, got: {err_string}"
        );

        let mut address_map = HashMap::new();
        for server in cluster.cluster.iter_servers() {
            if let Some((host, port)) = server.host_and_port() {
                address_map.insert(
                    redis::cluster::NodeAddress::new(host, port),
                    redis::cluster::NodeAddress::new("localhost", port),
                );
            }
        }

        let initial_nodes: Vec<redis::ConnectionInfo> = cluster
            .cluster
            .iter_servers()
            .map(|s| s.connection_info())
            .collect();

        let mut builder = ClusterClient::builder(initial_nodes)
            .use_protocol(use_protocol())
            .node_address_map(address_map);

        if let Some(tls_file_paths) = &cluster.cluster.tls_paths {
            builder = builder.certs(load_certs_from_file(tls_file_paths));
        }

        let client = builder.build().unwrap();
        let connection = client.get_async_connection().await.unwrap();
        smoke_test_connection(connection).await;
    }

    #[async_test(multi_thread)]
    async fn test_async_cluster_basic_failover() {
        test_failover(
                &TestClusterContext::new_with_config(
                    RedisClusterConfiguration::single_replica_config(),
                ),
                10,
                123,
                false,
            )
            .await;
    }

    async fn do_failover(
        redis: &mut redis::aio::MultiplexedConnection,
    ) -> Result<(), anyhow::Error> {
        Ok(cmd("CLUSTER").arg("FAILOVER").exec_async(redis).await?)
    }

    // parameter `_mtls_enabled` can only be used if `feature = tls-rustls` is active
    async fn test_failover(
        env: &TestClusterContext,
        requests: i32,
        value: i32,
        _mtls_enabled: bool,
    ) {
        let completed = Arc::new(AtomicI32::new(0));

        let connection = env.async_connection().await;
        let mut node_conns: Vec<MultiplexedConnection> = Vec::new();

        'outer: loop {
            node_conns.clear();
            let cleared_nodes = async {
                for server in env.cluster.iter_servers() {
                    let addr = server.client_addr();

                    let client = build_single_client(
                        server.connection_info(),
                        &server.tls_paths,
                        _mtls_enabled,
                    )
                    .unwrap_or_else(|e| panic!("Failed to connect to '{addr}': {e}"));

                    let mut conn = client
                        .get_multiplexed_async_connection()
                        .await
                        .unwrap_or_else(|e| panic!("Failed to get connection: {e}"));

                    let info: InfoDict = redis::Cmd::new()
                        .arg("INFO")
                        .query_async(&mut conn)
                        .await
                        .expect("INFO");
                    let role: String = info.get("role").expect("cluster role");

                    if role == "master" {
                        async { Ok(conn.flushall::<()>().await?) }
                            .timeout(futures_time::time::Duration::from_secs(3))
                            .await
                            .unwrap_or_else(|err| Err(anyhow::Error::from(err)))
                            .unwrap();
                    }

                    node_conns.push(conn);
                }
                Ok::<(), anyhow::Error>(())
            }
            .await;
            match cleared_nodes {
                Ok(()) => break 'outer,
                Err(err) => {
                    // Failed to clear the databases, retry
                    log::warn!("{err}");
                }
            }
        }

        let _: () = (0..requests + 1)
            .map(|i| {
                let mut connection = connection.clone();
                let mut node_conns = node_conns.clone();
                let completed = completed.clone();
                async move {
                    if i == requests / 2 {
                        // Failover all the nodes, error only if all the failover requests error
                        let mut results = future::join_all(
                            node_conns
                                .iter_mut()
                                .map(|conn| Box::pin(do_failover(conn))),
                        )
                        .await;
                        if results.iter().all(|res| res.is_err()) {
                            results.pop().unwrap()
                        } else {
                            Ok::<_, anyhow::Error>(())
                        }
                    } else {
                        let key = format!("test-{value}-{i}");
                        let res: Vec<i32> = pipe()
                            .set(key.clone(), i)
                            .ignore()
                            .get(key)
                            .query_async(&mut connection)
                            .await
                            .unwrap();
                        assert_eq!(res, &[i]);
                        completed.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, anyhow::Error>(())
                    }
                }
            })
            .collect::<stream::FuturesUnordered<_>>()
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{e}"));

        assert_eq!(
            completed.load(Ordering::SeqCst),
            requests,
            "Some requests never completed!"
        );
    }

    static ERROR: LazyLock<AtomicBool> = LazyLock::new(Default::default);

    #[derive(Clone)]
    struct ErrorConnection {
        inner: MultiplexedConnection,
    }

    impl Connect for ErrorConnection {
        fn connect_with_config<'a, T>(
            info: T,
            config: redis::AsyncConnectionConfig,
        ) -> RedisFuture<'a, Self>
        where
            T: IntoConnectionInfo + Send + 'a,
        {
            Box::pin(async move {
                let inner = MultiplexedConnection::connect_with_config(info, config)
                    .await
                    .unwrap();
                Ok(Self { inner })
            })
        }
    }

    impl ConnectionLike for ErrorConnection {
        fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
            if ERROR.load(Ordering::SeqCst) {
                Box::pin(async move {
                    Err(RedisError::from((
                        redis::ServerErrorKind::Moved.into(),
                        "ERROR",
                    )))
                })
            } else {
                self.inner.req_packed_command(cmd)
            }
        }

        fn req_packed_commands<'a>(
            &'a mut self,
            pipeline: &'a redis::Pipeline,
            offset: usize,
            count: usize,
        ) -> RedisFuture<'a, Vec<Value>> {
            self.inner.req_packed_commands(pipeline, offset, count)
        }

        fn get_db(&self) -> i64 {
            self.inner.get_db()
        }
    }

    #[async_test]
    async fn test_async_cluster_error_in_inner_connection() {
        let cluster = TestClusterContext::new();

        let mut con = cluster.async_generic_connection::<ErrorConnection>().await;

        ERROR.store(false, Ordering::SeqCst);
        let r: Option<i32> = con.get("test").await.unwrap();
        assert_eq!(r, None::<i32>);

        ERROR.store(true, Ordering::SeqCst);

        let result: RedisResult<()> = con.get("test").await;
        assert_eq!(
            result,
            Err(RedisError::from((
                redis::ServerErrorKind::Moved.into(),
                "ERROR"
            )))
        );
    }

    #[test]
    fn test_cluster_async_can_connect_to_server_that_sends_cluster_slots_with_null_host_name() {
        let name =
            "test_cluster_async_can_connect_to_server_that_sends_cluster_slots_with_null_host_name";

        let MockEnv {
            runtime,
            async_connection: mut connection,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], _| {
            if is_connection_check(cmd) {
                Err(Ok(redis_value!(simple:"OK")))
            } else if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                Err(Ok(redis_value!([[0, 16383, [nil, 6379]]])))
            } else {
                Err(Ok(Value::Nil))
            }
        });

        let value = runtime.block_on(cmd("GET").arg("test").query_async::<Value>(&mut connection));

        assert_eq!(value, Ok(Value::Nil));
    }

    #[test]
    fn test_cluster_async_can_connect_to_server_that_sends_cluster_slots_with_partial_nodes_with_unknown_host_name()
     {
        let name = "test_cluster_async_can_connect_to_server_that_sends_cluster_slots_with_partial_nodes_with_unknown_host_name";

        let MockEnv {
            runtime,
            async_connection: mut connection,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], _| {
            if is_connection_check(cmd) {
                Err(Ok(redis_value!(simple:"OK")))
            } else if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                Err(Ok(redis_value!([
                    [0, 7000, [name, 6379]],
                    [7001, 16383, ["?", 6380]]
                ])))
            } else {
                Err(Ok(Value::Nil))
            }
        });

        let value = runtime.block_on(cmd("GET").arg("test").query_async::<Value>(&mut connection));

        assert_eq!(value, Ok(Value::Nil));
    }

    // Without a read-routing policy we must never send READONLY, since
    // some Redis providers (e.g. Azure Managed Redis) reject it.
    #[test]
    fn test_async_cluster_without_read_routing_does_not_send_readonly() {
        let name = "test_async_cluster_without_read_routing_does_not_send_readonly";

        let ping_sent = Arc::new(AtomicBool::new(false));
        {
            let ping_sent_clone = ping_sent.clone();
            let MockEnv {
                runtime,
                async_connection: mut connection,
                ..
            } = MockEnv::new(name, move |cmd: &[u8], _| {
                assert!(!contains_slice(cmd, b"READONLY"));

                if contains_slice(cmd, b"PING") {
                    ping_sent_clone.store(true, Ordering::SeqCst);
                }
                respond_startup(name, cmd)?;
                Err(Ok(Value::Nil))
            });

            let value =
                runtime.block_on(cmd("GET").arg("test").query_async::<Value>(&mut connection));
            assert_eq!(value, Ok(Value::Nil));
        }

        assert!(ping_sent.load(Ordering::SeqCst));
    }

    #[test]
    fn test_async_cluster_with_read_routing_sends_readonly() {
        let name = "test_async_cluster_with_read_routing_sends_readonly";

        let readonly_sent = Arc::new(AtomicBool::new(false));
        {
            let readonly_sent_clone = readonly_sent.clone();
            let MockEnv {
                runtime,
                async_connection: mut connection,
                handler: _handler,
                ..
            } = MockEnv::with_client_builder(
                ClusterClient::builder(vec![&*format!("redis://{name}")])
                    .retries(0)
                    .read_routing_strategy(RandomReplicaStrategy::new()),
                name,
                move |cmd: &[u8], _| {
                    if contains_slice(cmd, b"READONLY") {
                        readonly_sent_clone.store(true, Ordering::SeqCst);
                    }
                    respond_startup(name, cmd)?;
                    Err(Ok(Value::Nil))
                },
            );

            let value =
                runtime.block_on(cmd("GET").arg("test").query_async::<Value>(&mut connection));
            assert_eq!(value, Ok(Value::Nil));
        }

        assert!(
            readonly_sent.load(Ordering::SeqCst),
            "READONLY should be sent when read routing is enabled"
        );
    }

    #[test]
    fn test_async_cluster_retries() {
        let name = "tryagain";

        let requests = atomic::AtomicUsize::new(0);
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(5),
            name,
            move |cmd: &[u8], _| {
                respond_startup(name, cmd)?;

                match requests.fetch_add(1, atomic::Ordering::SeqCst) {
                    0..=4 => Err(parse_redis_value(b"-TRYAGAIN mock\r\n")),
                    _ => Err(Ok(redis_value!("123"))),
                }
            },
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_readonly_error_refreshes_slots_and_retries() {
        // Simulates a failover: a write lands on a node that has been demoted to a replica,
        // which returns READONLY. The client should refresh its (stale) slot map and retry
        // against the slot's new owner, rather than surfacing the error.
        let name = "readonly_refreshes_slots";

        let requests = atomic::AtomicUsize::new(0);
        let started = atomic::AtomicBool::new(false);
        let refreshed = Arc::new(atomic::AtomicBool::new(false));
        let refreshed_clone = refreshed.clone();

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], port| {
            if !started.load(atomic::Ordering::SeqCst) {
                respond_startup(name, cmd)?;
            }
            started.store(true, atomic::Ordering::SeqCst);

            if is_connection_check(cmd) {
                return Err(Ok(redis_value!(simple:"OK")));
            }

            let i = requests.fetch_add(1, atomic::Ordering::SeqCst);

            match i {
                // The write hits the demoted (now read-only) node.
                0 => Err(parse_redis_value(
                    b"-READONLY You can't write against a read only replica.\r\n",
                )),
                _ => {
                    if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                        // The READONLY error should trigger exactly one slot refresh.
                        assert!(!refreshed.swap(true, Ordering::SeqCst));
                        Err(Ok(redis_value!([
                            [0, 1, [name, 6379]],
                            [2, 16383, [name, 6380]]
                        ])))
                    } else {
                        // After refreshing, the slot's owner is the newly promoted primary.
                        assert_eq!(port, 6380);
                        assert!(
                            contains_slice(cmd, b"SET"),
                            "{:?}",
                            std::str::from_utf8(cmd)
                        );
                        Err(Ok(Value::Okay))
                    }
                }
            }
        });

        let value = runtime.block_on(
            cmd("SET")
                .arg("test")
                .arg("value")
                .query_async::<Value>(&mut connection),
        );

        assert_eq!(value, Ok(Value::Okay));
        assert!(
            refreshed_clone.load(Ordering::SeqCst),
            "slots should be refreshed"
        );
    }

    #[test]
    fn test_async_cluster_tryagain_exhaust_retries() {
        let name = "tryagain_exhaust_retries";

        let requests = Arc::new(atomic::AtomicUsize::new(0));

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(2),
            name,
            {
                let requests = requests.clone();
                move |cmd: &[u8], _| {
                    respond_startup(name, cmd)?;
                    requests.fetch_add(1, atomic::Ordering::SeqCst);
                    Err(parse_redis_value(b"-TRYAGAIN mock\r\n"))
                }
            },
        );

        let result = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_matches!(&result, Err(err) if err.kind() == ServerErrorKind::TryAgain.into(), "{result:?}");
        assert_eq!(requests.load(atomic::Ordering::SeqCst), 3);
    }

    #[test]
    fn test_async_cluster_move_error_when_new_node_is_added() {
        let name = "rebuild_with_extra_nodes";

        let requests = atomic::AtomicUsize::new(0);
        let started = atomic::AtomicBool::new(false);
        let refreshed = atomic::AtomicBool::new(false);

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], port| {
            if !started.load(atomic::Ordering::SeqCst) {
                respond_startup(name, cmd)?;
            }
            started.store(true, atomic::Ordering::SeqCst);

            if is_connection_check(cmd) {
                return Err(Ok(redis_value!(simple:"OK")));
            }

            let i = requests.fetch_add(1, atomic::Ordering::SeqCst);

            let is_get_cmd = contains_slice(cmd, b"GET");
            let get_response = Err(Ok(redis_value!("123")));
            match i {
                // Respond that the key exists on a node that does not yet have a connection:
                0 => Err(parse_redis_value(
                    format!("-MOVED 123 {name}:6380\r\n").as_bytes(),
                )),
                _ => {
                    if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                        // Should not attempt to refresh slots more than once:
                        assert!(!refreshed.swap(true, Ordering::SeqCst));
                        Err(Ok(redis_value!([
                            [0, 1, [name, 6379]],
                            [2, 16383, [name, 6380]]
                        ])))
                    } else {
                        assert_eq!(port, 6380);
                        assert!(is_get_cmd, "{:?}", std::str::from_utf8(cmd));
                        get_response
                    }
                }
            }
        });

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_refresh_topology_even_with_zero_retries() {
        let name = "test_async_cluster_refresh_topology_even_with_zero_retries";

        let should_refresh = atomic::AtomicBool::new(false);

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |cmd: &[u8], port| {
                if !should_refresh.load(atomic::Ordering::SeqCst) {
                    respond_startup(name, cmd)?;
                }

                if is_connection_check(cmd) {
                    return Err(Ok(redis_value!(simple:"OK")));
                }

                if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                    return Err(Ok(redis_value!([
                        [0, 1, [name, 6379]],
                        [2, 16383, [name, 6380]]
                    ])));
                }

                if contains_slice(cmd, b"GET") {
                    let get_response = Err(Ok(redis_value!("123")));
                    match port {
                        6380 => get_response,
                        // Respond that the key exists on a node that does not yet have a connection:
                        _ => {
                            // Should not attempt to refresh slots more than once:
                            assert!(!should_refresh.swap(true, Ordering::SeqCst));
                            Err(parse_redis_value(
                                format!("-MOVED 123 {name}:6380\r\n").as_bytes(),
                            ))
                        }
                    }
                } else {
                    panic!("unexpected command {cmd:?}")
                }
            },
        );

        let value = runtime.block_on(cmd("GET").arg("test").query_async::<Value>(&mut connection));

        // The user should receive an initial error, because there are no retries and the first request failed.
        assert_eq!(
            value,
            parse_redis_value(
                b"-MOVED 123 test_async_cluster_refresh_topology_even_with_zero_retries:6380\r\n"
            )
            .unwrap()
            .extract_error()
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_reconnect_even_with_zero_retries() {
        let name = "test_async_cluster_reconnect_even_with_zero_retries";

        let should_reconnect = atomic::AtomicBool::new(true);
        let connection_count = Arc::new(atomic::AtomicU16::new(0));
        let connection_count_clone = connection_count.clone();

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |cmd: &[u8], port| {
                match respond_startup(name, cmd) {
                    Ok(_) => {}
                    Err(err) => {
                        connection_count.fetch_add(1, Ordering::Relaxed);
                        return Err(err);
                    }
                }

                if contains_slice(cmd, b"ECHO") && port == 6379 {
                    // Should not attempt to refresh slots more than once:
                    if should_reconnect.swap(false, Ordering::SeqCst) {
                        Err(Err(broken_pipe_error()))
                    } else {
                        Err(Ok(redis_value!("PONG")))
                    }
                } else {
                    panic!("unexpected command {cmd:?}")
                }
            },
        );

        // 5 - MockEnv creates sync & async connections. Each calls CLUSTER SLOTS once and
        // READONLY per node during connect. The sync connection sends an additional READONLY
        // in its connect() method.
        assert_eq!(connection_count_clone.load(Ordering::Relaxed), 5);

        let value = runtime.block_on(connection.route_command(
            cmd("ECHO"),
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                host: name.to_string(),
                port: 6379,
            }),
        ));

        // The user should receive an initial error, because there are no retries and the first request failed.
        assert_eq!(
            value.unwrap_err().to_string(),
            broken_pipe_error().to_string()
        );

        let value = runtime.block_on(connection.route_command(
            cmd("ECHO"),
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                host: name.to_string(),
                port: 6379,
            }),
        ));

        assert_eq!(value, Ok(redis_value!("PONG")));
        // 6 - because of the 5 above, and then another READONLY for the new connection.
        assert_eq!(connection_count_clone.load(Ordering::Relaxed), 6);
    }

    #[rstest]
    #[case::command("by_address_command_miss", false)]
    #[case::pipeline("by_address_pipeline_miss", true)]
    fn test_async_cluster_by_address_miss_skips_seed_recovery(
        #[case] name: &'static str,
        #[case] pipeline: bool,
    ) {
        let seed_down = Arc::new(AtomicBool::new(false));
        let seed_pings = Arc::new(AtomicU32::new(0));
        let slot_queries = Arc::new(AtomicU32::new(0));
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}:6379")]).retries(0),
            name,
            {
                let seed_down = seed_down.clone();
                let seed_pings = seed_pings.clone();
                let slot_queries = slot_queries.clone();
                move |command, port| {
                    if seed_down.load(Ordering::SeqCst) {
                        if port == 6379 && contains_slice(command, b"PING") {
                            seed_pings.fetch_add(1, Ordering::SeqCst);
                            return Err(Err(broken_pipe_error()));
                        }
                        if contains_slice(command, b"CLUSTER") && contains_slice(command, b"SLOTS")
                        {
                            slot_queries.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    respond_startup_two_nodes(name, command)?;
                    assert_eq!(port, 6380);
                    assert!(contains_slice(command, b"GET"));
                    Err(Ok(Value::Int(123)))
                }
            },
        );
        seed_down.store(true, Ordering::SeqCst);

        let route = |port| SingleNodeRoutingInfo::ByAddress {
            host: name.into(),
            port,
        };
        let mut get = cmd("GET");
        get.arg("test");
        let (error, healthy_reply) = runtime.block_on(async {
            let error = if pipeline {
                let mut payload = pipe();
                payload.add_command(get.clone());
                connection
                    .route_pipeline(payload, 0, 1, route(6381))
                    .await
                    .unwrap_err()
            } else {
                connection
                    .route_command(get.clone(), RoutingInfo::SingleNode(route(6381)))
                    .await
                    .unwrap_err()
            };
            let reply = connection
                .route_command(get, RoutingInfo::SingleNode(route(6380)))
                .await;
            (error, reply)
        });

        assert_eq!(error.kind(), ErrorKind::ClusterConnectionNotFound);
        assert_eq!(error.detail(), Some(format!("{name}:6381").as_str()));
        assert_eq!(seed_pings.load(Ordering::SeqCst), 0);
        assert_eq!(slot_queries.load(Ordering::SeqCst), 0);
        assert_eq!(healthy_reply, Ok(Value::Int(123)));
    }

    #[test]
    fn test_async_cluster_by_address_recovers_node_in_slot_map() {
        let name = "by_address_node_in_slot_map";
        let node_available = Arc::new(AtomicBool::new(false));
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}:6379")]).retries(1),
            name,
            {
                let node_available = node_available.clone();
                move |command, port| {
                    if port == 6380 && !node_available.load(Ordering::SeqCst) {
                        return Err(Err(broken_pipe_error()));
                    }
                    respond_startup_two_nodes(name, command)?;
                    assert_eq!(port, 6380);
                    assert!(contains_slice(command, b"GET"));
                    Err(Ok(Value::Int(123)))
                }
            },
        );
        // The slot map includes 6380, but its connection failed during startup.
        node_available.store(true, Ordering::SeqCst);

        let mut get = cmd("GET");
        get.arg("foo");
        let reply = runtime.block_on(connection.route_command(
            get,
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                host: name.into(),
                port: 6380,
            }),
        ));
        assert_eq!(reply, Ok(Value::Int(123)));
    }

    #[test]
    fn test_async_cluster_ask_redirect() {
        let name = "test_async_cluster_ask_redirect";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]),
            name,
            {
                move |cmd: &[u8], port| {
                    respond_startup_two_nodes(name, cmd)?;
                    // Error twice with io-error, ensure connection is reestablished w/out calling
                    // other node (i.e., not doing a full slot rebuild)
                    let count = completed.fetch_add(1, Ordering::SeqCst);
                    match port {
                        6379 => match count {
                            0 => Err(parse_redis_value(
                                b"-ASK 14000 test_async_cluster_ask_redirect:6380\r\n",
                            )),
                            _ => panic!("Node should not be called now"),
                        },
                        6380 => match count {
                            1 => {
                                assert!(contains_slice(cmd, b"ASKING"));
                                Err(Ok(Value::Okay))
                            }
                            2 => {
                                assert!(contains_slice(cmd, b"GET"));
                                Err(Ok(redis_value!("123")))
                            }
                            _ => panic!("Node should not be called now"),
                        },
                        _ => panic!("Wrong node"),
                    }
                }
            },
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_redirect_without_host() {
        for redirect in ["ASK", "MOVED"] {
            let name = "test_async_cluster_redirect_without_host";
            let requests_to_origin = Arc::new(AtomicI32::new(0));
            let asking = Arc::new(AtomicI32::new(0));
            let MockEnv {
                async_connection: mut connection,
                handler: _handler,
                runtime,
                ..
            } = MockEnv::with_client_builder(
                ClusterClient::builder(vec![&*format!("redis://{name}")]),
                name,
                {
                    let requests_to_origin = requests_to_origin.clone();
                    let asking = asking.clone();
                    move |cmd: &[u8], port| {
                        respond_startup_two_nodes(name, cmd)?;
                        match port {
                            // With `cluster-preferred-endpoint-type unknown-endpoint`, the
                            // redirect has no host, and the client keeps the host of this node.
                            6379 => {
                                requests_to_origin.fetch_add(1, Ordering::SeqCst);
                                Err(parse_redis_value(
                                    format!("-{redirect} 14000 :6380\r\n").as_bytes(),
                                ))
                            }
                            6380 if contains_slice(cmd, b"ASKING") => {
                                asking.fetch_add(1, Ordering::SeqCst);
                                Err(Ok(Value::Okay))
                            }
                            6380 => Err(Ok(redis_value!("123"))),
                            _ => panic!("Wrong node"),
                        }
                    }
                },
            );

            let value = runtime.block_on(
                cmd("GET")
                    .arg("test")
                    .query_async::<Option<i32>>(&mut connection),
            );

            assert_eq!(value, Ok(Some(123)), "{redirect}");
            assert_eq!(requests_to_origin.load(Ordering::SeqCst), 1, "{redirect}");
            assert_eq!(
                asking.load(Ordering::SeqCst),
                i32::from(redirect == "ASK"),
                "{redirect}"
            );
        }
    }

    #[test]
    fn async_ask_redirect_propagates_asking_failure() {
        let name = "async_ask_redirect_propagates_asking_failure";
        let redirected_command_sent = Arc::new(AtomicBool::new(false));
        let redirected_command_sent_in_handler = Arc::clone(&redirected_command_sent);

        let MockEnv {
            runtime,
            async_connection: mut connection,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |cmd, port| {
                respond_startup(name, cmd)?;

                match port {
                    6379 if contains_slice(cmd, b"GET") => Err(Ok(parse_redis_value(
                        format!("-ASK 123 {name}:6380\r\n").as_bytes(),
                    )
                    .unwrap())),
                    6380 if contains_slice(cmd, b"ASKING") => {
                        Err(Ok(parse_redis_value(b"-ERR ASKING failed\r\n").unwrap()))
                    }
                    6380 if contains_slice(cmd, b"GET") => {
                        redirected_command_sent_in_handler.store(true, Ordering::SeqCst);
                        Err(Ok(Value::BulkString(b"unexpected-success".to_vec())))
                    }
                    _ => panic!(
                        "unexpected command on port {port}: {}",
                        String::from_utf8_lossy(cmd)
                    ),
                }
            },
        );

        // An ASKING failure must abort the redirect before the original command is sent.
        let result = runtime.block_on(
            redis::cmd("GET")
                .arg("key")
                .query_async::<String>(&mut connection),
        );

        assert!(result.is_err(), "ASKING failure must be propagated");
        assert!(
            !redirected_command_sent.load(Ordering::SeqCst),
            "the redirected command must not be sent when ASKING fails"
        );
    }

    #[test]
    fn test_async_cluster_ask_save_new_connection() {
        let name = "test_async_cluster_ask_save_new_connection";
        let ping_attempts = Arc::new(AtomicI32::new(0));
        let ping_attempts_clone = ping_attempts.clone();
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]),
            name,
            {
                move |cmd: &[u8], port| {
                    if port != 6391 {
                        respond_startup_two_nodes(name, cmd)?;
                        return Err(parse_redis_value(
                            b"-ASK 14000 test_async_cluster_ask_save_new_connection:6391\r\n",
                        ));
                    }

                    if is_connection_check(cmd) {
                        ping_attempts_clone.fetch_add(1, Ordering::Relaxed);
                    }
                    respond_startup_two_nodes(name, cmd)?;
                    Err(Ok(Value::Okay))
                }
            },
        );

        for _ in 0..4 {
            runtime
                .block_on(cmd("GET").arg("test").query_async::<Value>(&mut connection))
                .unwrap();
        }

        assert_eq!(ping_attempts.load(Ordering::Relaxed), 1);
    }

    // This is a test to prevent a regression from a deadlock seen from https://github.com/redis-rs/redis-rs/issues/2418.
    // The test does a number of GET commands with random start times where some run into MOVED and some run into a connection error.
    // Random delays are added to each command's response so that we get a mix of MOVED/connection_errors interleaved together.
    #[test]
    fn test_async_cluster_requests_complete_while_refreshes_and_reconnects_overlap() {
        use rand::{RngExt, SeedableRng, rngs::StdRng};

        const REQUESTS: usize = 100;
        // Each seed is a different interleaving; not every one hits the deadlock, so run several.
        const SEEDS: u64 = 10;
        let name = "test_async_cluster_requests_complete_while_refreshes_and_reconnects_overlap";
        for seed in 0..SEEDS {
            let rng = Arc::new(std::sync::Mutex::new(StdRng::seed_from_u64(seed)));
            let MockEnv {
                async_connection: connection,
                handler: _handler,
                runtime,
                ..
            } = MockEnv::with_client_builder(
                ClusterClient::builder(vec![&*format!("redis://{name}")]),
                name,
                {
                    let rng = rng.clone();
                    move |cmd: &[u8], port| {
                        respond_startup_two_nodes(name, cmd)?;
                        // 5061 -> slot of {bar} (owned by 6379)
                        // 12182 -> slot of {foo} (owned by 6380)
                        let (slot, owner) = if contains_slice(cmd, b"{foo}") {
                            (12182, 6380)
                        } else {
                            (5061, 6379)
                        };
                        let moved = || {
                            parse_redis_value(
                                format!("-MOVED {slot} {name}:{owner}\r\n").as_bytes(),
                            )
                        };

                        if port != owner {
                            return Err(moved());
                        }

                        match rng.lock().unwrap().random_range(0..10) {
                            // A MOVED to the node that already owns the slot: only starts a refresh.
                            0 => Err(moved()),
                            1 => Err(Err(broken_pipe_error())),
                            _ => Err(Ok(Value::BulkString(b"value".to_vec()))),
                        }
                    }
                },
            );

            add_mock_delay(name, {
                let rng = rng.clone();
                move |_, _| Duration::from_millis(rng.lock().unwrap().random_range(0..50))
            });

            let completed = runtime.block_on(async move {
                tokio::time::pause();
                let tasks: Vec<_> = (0..REQUESTS)
                    .map(|i| {
                        let start = Duration::from_millis(rng.lock().unwrap().random_range(0..500));
                        // {foo} hashes to node 6380, {bar} to node 6379.
                        let key = if i % 2 == 0 {
                            format!("{{foo}}{i}")
                        } else {
                            format!("{{bar}}{i}")
                        };
                        let mut connection = connection.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(start).await;
                            cmd("GET")
                                .arg(key)
                                .query_async::<Value>(&mut connection)
                                .await
                        })
                    })
                    .collect();
                tokio::time::timeout(Duration::from_mins(10), futures::future::join_all(tasks))
                    .await
            });
            assert!(
                completed.is_ok(),
                "seed {seed}: some requests never completed; the cluster connection is stuck"
            );
        }
    }

    // A retry that is moved back to the pending queue without requesting any recovery action must
    // wake the connection task, even if nothing else is in flight.
    #[test]
    fn test_async_cluster_retry_completes_when_no_other_request_is_in_flight() {
        let name = "test_async_cluster_retry_completes_when_no_other_request_is_in_flight";
        let attempts = AtomicU32::new(0);
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], _| {
            respond_startup(name, cmd)?;
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(Err(
                    std::io::Error::from(std::io::ErrorKind::Interrupted).into()
                ))
            } else {
                Err(Ok(Value::Okay))
            }
        });

        let result = runtime.block_on(async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                cmd("GET").arg("test").query_async::<Value>(&mut connection),
            )
            .await
        });
        assert_eq!(result.unwrap(), Ok(Value::Okay));
    }

    // The sub-requests of a fan-out are queued while the in-flight requests are being polled, so
    // they must wake the connection task instead of waiting for an unrelated request to finish.
    #[test]
    fn test_async_cluster_fan_out_completes_beside_a_slow_request() {
        let name = "test_async_cluster_fan_out_completes_beside_a_slow_request";
        let MockEnv {
            async_connection: connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], _| {
            respond_startup(name, cmd)?;
            Err(Ok(Value::Okay))
        });
        add_mock_delay(name, |cmd, _| {
            if contains_slice(cmd, b"BLPOP") {
                Duration::from_hours(1)
            } else {
                Duration::ZERO
            }
        });

        let result = runtime.block_on(async move {
            let mut slow_connection = connection.clone();
            let mut fan_out_connection = connection;
            let _slow_request = tokio::spawn(async move {
                cmd("BLPOP")
                    .arg("test")
                    .arg(0)
                    .query_async::<Value>(&mut slow_connection)
                    .await
            });
            tokio::time::sleep(Duration::from_millis(1)).await;

            tokio::time::timeout(
                Duration::from_secs(5),
                fan_out_connection.route_command(
                    cmd("FLUSHALL"),
                    RoutingInfo::MultiNode((
                        MultipleNodeRoutingInfo::AllNodes,
                        Some(ResponsePolicy::AllSucceeded),
                    )),
                ),
            )
            .await
        });
        assert_eq!(result.unwrap(), Ok(Value::Okay));
    }

    #[test]
    fn test_async_cluster_reset_routing_if_redirect_fails() {
        let name = "test_async_cluster_reset_routing_if_redirect_fails";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], port| {
            if port != 6379 && port != 6380 {
                return Err(Err(broken_pipe_error()));
            }
            respond_startup_two_nodes(name, cmd)?;
            let count = completed.fetch_add(1, Ordering::SeqCst);
            match (port, count) {
                // redirect once to non-existing node
                (6379, 0) => Err(parse_redis_value(
                    format!("-ASK 14000 {name}:9999\r\n").as_bytes(),
                )),
                // accept the next request
                (6379, 1) => {
                    assert!(contains_slice(cmd, b"GET"));
                    Err(Ok(redis_value!("123")))
                }
                _ => panic!("Wrong node. port: {port}, received count: {count}"),
            }
        });

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_ask_redirect_even_if_original_call_had_no_route() {
        let name = "test_async_cluster_ask_redirect_even_if_original_call_had_no_route";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]),
            name,
            {
                move |cmd: &[u8], port| {
                    respond_startup_two_nodes(name, cmd)?;
                    // Error twice with io-error, ensure connection is reestablished w/out calling
                    // other node (i.e., not doing a full slot rebuild)
                    let count = completed.fetch_add(1, Ordering::SeqCst);
                    if count == 0 {
                        return Err(parse_redis_value(b"-ASK 14000 test_async_cluster_ask_redirect_even_if_original_call_had_no_route:6380\r\n"));
                    }
                    match port {
                        6380 => match count {
                            1 => {
                                assert!(
                                    contains_slice(cmd, b"ASKING"),
                                    "{:?}",
                                    std::str::from_utf8(cmd)
                                );
                                Err(Ok(Value::Okay))
                            }
                            2 => {
                                assert!(contains_slice(cmd, b"EVAL"));
                                Err(Ok(Value::Okay))
                            }
                            _ => panic!("Node should not be called now"),
                        },
                        _ => panic!("Wrong node"),
                    }
                }
            },
        );

        let value = runtime.block_on(
            cmd("EVAL") // Eval command has no directed, and so is redirected randomly
                .query_async::<Value>(&mut connection),
        );

        assert_eq!(value, Ok(Value::Okay));
    }

    #[test]
    fn test_async_cluster_ask_error_when_new_node_is_added() {
        let name = "ask_with_extra_nodes";

        let requests = atomic::AtomicUsize::new(0);
        let started = atomic::AtomicBool::new(false);

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], port| {
            if !started.load(atomic::Ordering::SeqCst) {
                respond_startup(name, cmd)?;
            }
            started.store(true, atomic::Ordering::SeqCst);

            if is_connection_check(cmd) {
                return Err(Ok(redis_value!(simple:"OK")));
            }

            let i = requests.fetch_add(1, atomic::Ordering::SeqCst);

            match i {
                // Respond that the key exists on a node that does not yet have a connection:
                0 => Err(parse_redis_value(
                    format!("-ASK 123 {name}:6380\r\n").as_bytes(),
                )),
                1 => {
                    assert_eq!(port, 6380);
                    assert!(contains_slice(cmd, b"ASKING"));
                    Err(Ok(Value::Okay))
                }
                2 => {
                    assert_eq!(port, 6380);
                    assert!(contains_slice(cmd, b"GET"));
                    Err(Ok(redis_value!("123")))
                }
                _ => {
                    panic!("Unexpected request: {cmd:?}");
                }
            }
        });

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_random_replica_read() {
        let name = "test_async_cluster_random_replica_read";

        // requests should route to replica
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |cmd: &[u8], port| {
                respond_startup_with_replica(name, cmd)?;
                match port {
                    6380 => Err(Ok(redis_value!("123"))),
                    _ => panic!("Wrong node"),
                }
            },
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );
        assert_eq!(value, Ok(Some(123)));

        // requests should route to primary
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |cmd: &[u8], port| {
                respond_startup_with_replica(name, cmd)?;
                match port {
                    6379 => Err(Ok(redis_value!(simple:"OK"))),
                    _ => panic!("Wrong node"),
                }
            },
        );

        let value = runtime.block_on(
            cmd("SET")
                .arg("test")
                .arg("123")
                .query_async::<Option<Value>>(&mut connection),
        );
        assert_eq!(value, Ok(Some(redis_value!(simple:"OK"))));
    }

    #[test]
    fn test_async_cluster_round_robin_read() {
        let name = "test_async_cluster_round_robin_read";
        let ports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let ports_clone = ports.clone();

        // Two shards, each with two replicas.
        // Shard 1 (slots 0..8192):    primary 6379, replicas 6380, 6381
        // Shard 2 (slots 8192..16384): primary 6382, replicas 6383, 6384
        let slots_config = vec![
            MockSlotRange {
                primary_port: 6379,
                replica_ports: vec![6380, 6381],
                slot_range: 0..8192,
            },
            MockSlotRange {
                primary_port: 6382,
                replica_ports: vec![6383, 6384],
                slot_range: 8192..16384,
            },
        ];

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RoundRobinReplicaStrategy::new()),
            name,
            move |cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, cmd, Some(slots_config.clone()))?;
                if contains_slice(cmd, b"GET") {
                    ports_clone.lock().unwrap().push(port);
                    return Err(Ok(redis_value!("123")));
                }
                Ok(())
            },
        );

        // "test" hashes to slot 6918 → shard 1 (replicas 6380, 6381).
        // "{foo}test" hashes to slot 12182 → shard 2 (replicas 6383, 6384).
        // Interleave reads across both shards and verify each shard
        // round-robins independently.
        for key in [
            "test",
            "{foo}test",
            "test",
            "{foo}test",
            "test",
            "{foo}test",
        ] {
            let _: Option<i32> = runtime
                .block_on(cmd("GET").arg(key).query_async(&mut connection))
                .unwrap();
        }

        let recorded = ports.lock().unwrap().clone();
        assert_eq!(recorded, vec![6380, 6383, 6381, 6384, 6380, 6383]);
    }

    // A slot refresh takes the connection lock for writing, and waits for every request that holds
    // it for reading. A request may hold the lock while it is suspended: since tokio 1.54, a lock
    // future acquires the lock before it checks the task's cooperative budget, and returns
    // `Pending` while holding the lock when the budget is exhausted. The requests must keep being
    // polled while the refresh runs, or neither side ever completes.
    //
    // The budget is exhausted by dispatching more requests in one poll than the budget allows
    // (128), and every one of them triggers a refresh with a MOVED. Before tokio 1.54, the budget
    // check came first and an exhausted request returned `Pending` without taking the lock, so
    // this test only reproduces the hang with tokio 1.54 or later.
    #[test]
    fn test_async_cluster_refresh_completes_while_requests_hold_the_connection_lock() {
        let name = "test_async_cluster_refresh_completes_while_requests_hold_the_connection_lock";
        let slot_refreshes = Arc::new(atomic::AtomicUsize::new(0));
        let slot_refreshes_clone = slot_refreshes.clone();
        let MockEnv {
            async_connection: connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(3),
            name,
            move |cmd: &[u8], port| {
                if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                    slot_refreshes_clone.fetch_add(1, Ordering::SeqCst);
                }
                respond_startup_two_nodes(name, cmd)?;
                if port == 6379 {
                    Err(parse_redis_value(
                        format!("-MOVED 123 {name}:6380\r\n").as_bytes(),
                    ))
                } else {
                    Err(Ok(Value::Okay))
                }
            },
        );
        // A real CLUSTER SLOTS takes a round trip, during which the in-flight requests get their
        // replies. Delay the mock to simulate the round trip.
        add_mock_delay(name, |cmd, _| {
            if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                Duration::from_millis(10)
            } else {
                Duration::ZERO
            }
        });
        let startup_refreshes = slot_refreshes.load(Ordering::SeqCst);

        let results = runtime.block_on(async move {
            let requests = (0..300).map(|i| {
                let mut connection = connection.clone();
                async move {
                    cmd("GET")
                        .arg(format!("key{i}"))
                        .query_async::<Value>(&mut connection)
                        .await
                }
            });
            tokio::time::timeout(Duration::from_secs(10), future::join_all(requests)).await
        });

        let results = results.expect("the requests never completed");
        assert_eq!(results.len(), 300);
        for result in results {
            assert_eq!(result, Ok(Value::Okay));
        }
        // The first MOVED reply starts a refresh, and the replies that are processed while it
        // runs must not start another one.
        assert_eq!(slot_refreshes.load(Ordering::SeqCst) - startup_refreshes, 1);
    }

    // A reconnect to the initial nodes installs the initial connections with an empty slot map,
    // releases the connection lock, and takes it again to refresh the slots. The requests polled
    // while it runs must not route against that empty slot map.
    #[rstest]
    // The cases run in parallel, so each needs its own mock.
    #[case::current_thread(
        current_thread_runtime(),
        "test_async_cluster_requests_wait_for_the_reconnect_to_initial_nodes_current_thread"
    )]
    #[case::multi_thread(
        multi_thread_runtime(),
        "test_async_cluster_requests_wait_for_the_reconnect_to_initial_nodes_multi_thread"
    )]
    fn test_async_cluster_requests_wait_for_the_reconnect_to_initial_nodes(
        #[case] runtime: tokio::runtime::Runtime,
        #[case] name: &'static str,
    ) {
        // Set once 6380 reports that it lost the slot: the next CLUSTER SLOTS reply moves every
        // slot to nodes that can't be reached, which leaves the client without connections, and
        // makes the next request reconnect to the initial nodes.
        let serve_unreachable_topology = atomic::AtomicBool::new(false);
        // Set once the unreachable topology was served. From then on, the requests route by the
        // slot map of the reconnect to the initial nodes, and must reach 6380.
        let topology_lost = Arc::new(atomic::AtomicBool::new(false));
        let misrouted = Arc::new(atomic::AtomicUsize::new(0));
        let topology_lost_clone = topology_lost.clone();
        let misrouted_clone = misrouted.clone();
        let MockEnv {
            client,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(5)
                .min_retry_wait(1)
                .max_retry_wait(2),
            name,
            move |cmd: &[u8], port| {
                // The nodes of the unreachable topology.
                if port == 6381 || port == 6382 {
                    return Err(Err(broken_pipe_error()));
                }
                if contains_slice(cmd, b"CLUSTER")
                    && contains_slice(cmd, b"SLOTS")
                    && serve_unreachable_topology.swap(false, Ordering::SeqCst)
                {
                    topology_lost_clone.store(true, Ordering::SeqCst);
                    return respond_startup_with_replica_using_config(
                        name,
                        cmd,
                        Some(vec![
                            MockSlotRange {
                                primary_port: 6381,
                                replica_ports: vec![],
                                slot_range: (0..8191),
                            },
                            MockSlotRange {
                                primary_port: 6382,
                                replica_ports: vec![],
                                slot_range: (8192..16383),
                            },
                        ]),
                    );
                }
                respond_startup_two_nodes(name, cmd)?;
                // The keys hash to slot 12182, owned by 6380.
                if port == 6379 {
                    if topology_lost_clone.load(Ordering::SeqCst) {
                        misrouted_clone.fetch_add(1, Ordering::SeqCst);
                    }
                    return Err(parse_redis_value(
                        format!("-MOVED 12182 {name}:6380\r\n").as_bytes(),
                    ));
                }
                if topology_lost_clone.load(Ordering::SeqCst) {
                    Err(Ok(Value::Okay))
                } else {
                    // 6380 lost the slot to a node that can't be reached.
                    serve_unreachable_topology.store(true, Ordering::SeqCst);
                    Err(parse_redis_value(
                        format!("-MOVED 12182 {name}:6381\r\n").as_bytes(),
                    ))
                }
            },
        );
        let connection = runtime
            .block_on(client.get_async_generic_connection::<MockConnection>())
            .unwrap();

        let results = runtime.block_on(async move {
            let requests = (0..1000).map(|i| {
                let mut connection = connection.clone();
                async move {
                    cmd("GET")
                        .arg(format!("{{foo}}{i}"))
                        .query_async::<Value>(&mut connection)
                        .await
                }
            });
            tokio::time::timeout(Duration::from_secs(10), future::join_all(requests)).await
        });

        let results = results.expect("the requests never completed");
        assert_eq!(results.len(), 1000);
        for result in results {
            assert_eq!(result, Ok(Value::Okay));
        }
        assert!(topology_lost.load(Ordering::SeqCst));
        assert_eq!(misrouted.load(Ordering::SeqCst), 0);
    }

    // A slot refresh that moves every slot to an unreachable node leaves the client without
    // connections. A MOVED reply that arrives after that starts a slot refresh with nothing to
    // query, so the client must rediscover the topology through the initial nodes instead of
    // retrying that refresh forever.
    #[test]
    fn test_async_cluster_slot_refresh_without_connections_reconnects_to_initial_nodes() {
        let name =
            "test_async_cluster_slot_refresh_without_connections_reconnects_to_initial_nodes";

        // 0: healthy, 1: every slot moved to the unreachable 6380, 2: healed.
        let phase = Arc::new(atomic::AtomicU8::new(0));
        let phase_clone = phase.clone();
        // The second GET replies late, after the first one's refresh removed every connection.
        let gets = atomic::AtomicUsize::new(0);
        add_mock_delay(name, move |cmd, _| {
            if contains_slice(cmd, b"GET") && gets.fetch_add(1, Ordering::SeqCst) == 1 {
                Duration::from_millis(100)
            } else {
                Duration::ZERO
            }
        });

        let MockEnv {
            runtime,
            async_connection: connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(2)
                .min_retry_wait(1)
                .max_retry_wait(2),
            name,
            move |cmd: &[u8], port| {
                if port == 6380 {
                    return Err(Err(broken_pipe_error()));
                }
                let phase = phase_clone.load(Ordering::SeqCst);
                if phase == 1 && contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                    return Err(Ok(redis_value!([[0, 16383, [name, 6380]]])));
                }
                respond_startup(name, cmd)?;
                if phase < 2 {
                    phase_clone.store(1, Ordering::SeqCst);
                    return Err(parse_redis_value(
                        format!("-MOVED 123 {name}:6380\r\n").as_bytes(),
                    ));
                }
                Err(Ok(redis_value!("123")))
            },
        );

        let recovered = runtime.block_on(async move {
            let get = |mut connection: ClusterConnection<MockConnection>| async move {
                cmd("GET")
                    .arg("test")
                    .query_async::<Option<i32>>(&mut connection)
                    .await
            };
            let (first, second) =
                future::join(get(connection.clone()), get(connection.clone())).await;
            assert!(first.is_err() && second.is_err());

            phase.store(2, Ordering::SeqCst);
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok(value) = get(connection.clone()).await {
                        return value;
                    }
                }
            })
            .await
        });
        assert_eq!(recovered, Ok(Some(123)));
    }

    // The only node the client knows redirects a request and goes away, and the cluster comes back
    // at an address that only the initial node can name. The slot refresh that the redirect starts
    // can't reach any node, so the client must rediscover the topology through the initial nodes
    // instead of retrying that refresh forever.
    #[test]
    fn test_async_cluster_slot_refresh_that_reaches_no_node_reconnects_to_initial_nodes() {
        let name =
            "test_async_cluster_slot_refresh_that_reaches_no_node_reconnects_to_initial_nodes";

        // 0: 6380 holds every slot, 1: 6380 is gone and 6381 isn't up, 2: 6381 holds every slot.
        let phase = Arc::new(atomic::AtomicU8::new(0));
        let phase_clone = phase.clone();

        let MockEnv {
            runtime,
            async_connection: connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(2)
                .min_retry_wait(1)
                .max_retry_wait(2),
            name,
            move |cmd: &[u8], port| {
                let phase = phase_clone.load(Ordering::SeqCst);
                let is_up = match port {
                    // The initial node names the cluster's nodes, and is never one of them.
                    6379 => true,
                    6380 => phase == 0,
                    6381 => phase == 2,
                    _ => panic!("unexpected port {port}"),
                };
                if !is_up {
                    return Err(Err(broken_pipe_error()));
                }
                respond_startup_with_replica_using_config(
                    name,
                    cmd,
                    Some(vec![MockSlotRange {
                        primary_port: if phase == 2 { 6381 } else { 6380 },
                        replica_ports: vec![],
                        slot_range: (0..16383),
                    }]),
                )?;
                match port {
                    6380 => {
                        // The last reply of 6380.
                        phase_clone.store(1, Ordering::SeqCst);
                        Err(parse_redis_value(
                            format!("-MOVED 123 {name}:6381\r\n").as_bytes(),
                        ))
                    }
                    6381 => Err(Ok(redis_value!("123"))),
                    _ => panic!("the initial node got a command that isn't part of connecting"),
                }
            },
        );

        let recovered = runtime.block_on(async move {
            let get = |mut connection: ClusterConnection<MockConnection>| async move {
                cmd("GET")
                    .arg("test")
                    .query_async::<Option<i32>>(&mut connection)
                    .await
            };
            get(connection.clone()).await.unwrap_err();

            phase.store(2, Ordering::SeqCst);
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok(value) = get(connection.clone()).await {
                        return value;
                    }
                }
            })
            .await
        });
        assert_eq!(recovered, Ok(Some(123)));
    }

    // 6380, the only node the client knows, answers the slot refresh with errors for a while. It can be
    // reached, so the client must keep asking it instead of going to the initial node. `current` is
    // what the client's connection to 6380 gets meanwhile, and `redialed` is what a new one gets.
    #[rstest]
    #[case::before_its_connection_fails(
        "node_answers_before_its_connection_fails",
        || parse_redis_value(b"-CLUSTERDOWN The cluster is down\r\n"),
        || Err(broken_pipe_error()),
    )]
    #[case::after_a_redial(
        "node_answers_after_a_redial",
        || Err(broken_pipe_error()),
        || parse_redis_value(b"-LOADING Redis is loading the dataset in memory\r\n"),
    )]
    #[case::by_refusing_the_login(
        "node_answers_by_refusing_the_login",
        || Err(broken_pipe_error()),
        || Err((ErrorKind::AuthenticationFailed, "WRONGPASS").into()),
    )]
    fn test_async_cluster_slot_refresh_keeps_asking_a_node_that_answers(
        #[case] name: &'static str,
        #[case] current: fn() -> RedisResult<Value>,
        #[case] redialed: fn() -> RedisResult<Value>,
    ) {
        // 0: healthy, 1: 6380 replies with errors, 2: healthy again.
        let phase = atomic::AtomicU8::new(0);
        let connection_at_fault = atomic::AtomicUsize::new(0);
        let failed_commands = atomic::AtomicUsize::new(0);
        let initial_node_asked = Arc::new(AtomicBool::new(false));
        let initial_node_asked_clone = initial_node_asked.clone();
        // Notified when 6380 serves CLUSTER SLOTS again, or when the initial node is asked.
        let refresh_settled = Arc::new(Notify::new());
        let refresh_settled_clone = refresh_settled.clone();

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |cmd: &[u8], port| {
                if phase.load(Ordering::SeqCst) != 0 && port == 6379 {
                    initial_node_asked_clone.store(true, Ordering::SeqCst);
                    refresh_settled_clone.notify_one();
                }
                if phase.load(Ordering::SeqCst) == 1 && port == 6380 {
                    // Enough errors to fail a few refreshes.
                    if failed_commands.fetch_add(1, Ordering::SeqCst) < 12 {
                        let is_current = current_mock_connection_id()
                            == connection_at_fault.load(Ordering::SeqCst);
                        return Err(if is_current { current() } else { redialed() });
                    }
                    phase.store(2, Ordering::SeqCst);
                }
                if phase.load(Ordering::SeqCst) == 2 && contains_slice(cmd, b"SLOTS") {
                    refresh_settled_clone.notify_one();
                }
                respond_startup_with_replica_using_config(
                    name,
                    cmd,
                    Some(vec![MockSlotRange {
                        primary_port: 6380,
                        replica_ports: vec![],
                        slot_range: (0..16383),
                    }]),
                )?;
                connection_at_fault.store(current_mock_connection_id(), Ordering::SeqCst);
                phase.store(1, Ordering::SeqCst);
                Err(parse_redis_value(
                    format!("-MOVED 123 {name}:6380\r\n").as_bytes(),
                ))
            },
        );

        runtime.block_on(async move {
            // The redirect starts a slot refresh, and the request itself isn't retried.
            cmd("GET")
                .arg("test")
                .query_async::<Value>(&mut connection)
                .await
                .unwrap_err();
            tokio::time::timeout(Duration::from_secs(5), refresh_settled.notified())
                .await
                .unwrap();
        });
        assert!(!initial_node_asked.load(Ordering::SeqCst));
    }

    // The only node is also the initial node, and CLUSTER SLOTS fails on it for a while. The node
    // answered PING throughout, so the client should keep its connection to it.
    #[test]
    fn test_async_cluster_reconnect_to_initial_nodes_keeps_seed_connection() {
        let name = "test_async_cluster_reconnect_to_initial_nodes_keeps_seed_connection";

        // 0: healthy, 1: CLUSTER SLOTS fails, 2: CLUSTER SLOTS works again.
        let phase = atomic::AtomicU8::new(0);
        // The connection the fault started on; any connection with a greater id is new.
        let connection_at_fault = Arc::new(atomic::AtomicUsize::new(0));
        let connection_at_fault_clone = connection_at_fault.clone();
        let failed_slot_queries = atomic::AtomicUsize::new(0);
        let get_served_by = Arc::new(atomic::AtomicUsize::new(0));
        let get_served_by_clone = get_served_by.clone();
        let recovered = Arc::new(tokio::sync::Notify::new());
        let recovered_clone = recovered.clone();

        let MockEnv {
            runtime,
            async_connection: connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(2)
                .min_retry_wait(1)
                .max_retry_wait(2),
            name,
            move |cmd: &[u8], _port| {
                let connection_id = current_mock_connection_id();
                let is_slots = contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS");
                if is_slots && phase.load(Ordering::SeqCst) == 1 {
                    // The fault clears once the client opens a new connection, which only the
                    // fallback to the initial nodes does, or after enough failures for a client
                    // that keeps retrying the refresh.
                    let new_connection =
                        connection_id > connection_at_fault_clone.load(Ordering::SeqCst);
                    if !new_connection && failed_slot_queries.fetch_add(1, Ordering::SeqCst) < 50 {
                        return Err(parse_redis_value(b"-ERR CLUSTER SLOTS unavailable\r\n"));
                    }
                    phase.store(2, Ordering::SeqCst);
                    recovered_clone.notify_one();
                }
                respond_startup(name, cmd)?;
                get_served_by_clone.store(connection_id, Ordering::SeqCst);
                if phase.load(Ordering::SeqCst) == 0 {
                    connection_at_fault_clone.store(connection_id, Ordering::SeqCst);
                    phase.store(1, Ordering::SeqCst);
                    // Starts a slot refresh, and the retry is served by the same node.
                    return Err(parse_redis_value(
                        format!("-MOVED 123 {name}:6379\r\n").as_bytes(),
                    ));
                }
                Err(Ok(redis_value!("123")))
            },
        );

        runtime.block_on(async move {
            let get = || {
                let mut connection = connection.clone();
                async move {
                    cmd("GET")
                        .arg("test")
                        .query_async::<Option<i32>>(&mut connection)
                        .await
                }
            };
            assert_eq!(get().await, Ok(Some(123)));
            tokio::time::timeout(Duration::from_secs(5), recovered.notified())
                .await
                .unwrap();
            // Waits for the recovery to complete before it's sent.
            assert_eq!(get().await, Ok(Some(123)));
        });
        assert_eq!(
            get_served_by.load(Ordering::SeqCst),
            connection_at_fault.load(Ordering::SeqCst),
            "the working connection to the seed was replaced"
        );
    }

    // A request for 6380, which was down at startup, makes the client reconnect to the initial nodes
    // while 6379, the initial node, and 6381 still work. The client must keep both connections.
    #[test]
    fn test_async_cluster_reconnect_to_initial_nodes_keeps_working_connections() {
        let name = "test_async_cluster_reconnect_to_initial_nodes_keeps_working_connections";
        let node_up = Arc::new(AtomicBool::new(false));
        // The connection that served the last GET on each node.
        let served_by = Arc::new(std::sync::Mutex::new(HashMap::new()));

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}:6379")]).retries(1),
            name,
            {
                let node_up = node_up.clone();
                let served_by = served_by.clone();
                move |cmd: &[u8], port| {
                    if port == 6380 && !node_up.load(Ordering::SeqCst) {
                        return Err(Err(broken_pipe_error()));
                    }
                    let slots = [(6379, 0..5460), (6380, 5461..10922), (6381, 10923..16383)];
                    respond_startup_with_replica_using_config(
                        name,
                        cmd,
                        Some(
                            slots
                                .map(|(primary_port, slot_range)| MockSlotRange {
                                    primary_port,
                                    replica_ports: vec![],
                                    slot_range,
                                })
                                .into(),
                        ),
                    )?;
                    let id = current_mock_connection_id();
                    served_by.lock().unwrap().insert(port, id);
                    Err(Ok(Value::Okay))
                }
            },
        );

        let (before, after) = runtime.block_on(async {
            let mut get_from = async |port| {
                let route = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                    host: name.into(),
                    port,
                });
                let mut get = cmd("GET");
                get.arg("test");
                connection.route_command(get, route).await.unwrap();
            };
            get_from(6379).await;
            get_from(6381).await;
            let before = served_by.lock().unwrap().clone();
            node_up.store(true, Ordering::SeqCst);
            get_from(6380).await;
            get_from(6379).await;
            get_from(6381).await;
            (before, served_by.lock().unwrap().clone())
        });
        assert_eq!(after[&6379], before[&6379]);
        assert_eq!(after[&6381], before[&6381]);
    }

    fn test_async_cluster_fan_out(
        name: &'static str,
        command: &'static str,
        expected_ports: Vec<u16>,
        slots_config: Option<Vec<MockSlotRange>>,
    ) {
        let found_ports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let ports_clone = found_ports.clone();
        let mut cmd = Cmd::new();
        for arg in command.split_whitespace() {
            cmd.arg(arg);
        }
        let packed_cmd = cmd.get_packed_command();
        // requests should route to replica
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(
                    name,
                    received_cmd,
                    slots_config.clone(),
                )?;
                if received_cmd == packed_cmd {
                    ports_clone.lock().unwrap().push(port);
                    return Err(Ok(redis_value!(simple:"OK")));
                }
                Ok(())
            },
        );

        let _ = runtime.block_on(cmd.query_async::<Option<()>>(&mut connection));
        found_ports.lock().unwrap().sort();
        // MockEnv creates 2 mock connections.
        assert_eq!(*found_ports.lock().unwrap(), expected_ports);
    }

    #[test]
    fn test_async_cluster_fan_out_to_all_primaries() {
        test_async_cluster_fan_out(
            "test_async_cluster_fan_out_to_all_primaries",
            "FLUSHALL",
            vec![6379, 6381],
            None,
        );
    }

    #[test]
    fn test_async_cluster_fan_out_to_all_nodes() {
        test_async_cluster_fan_out(
            "test_async_cluster_fan_out_to_all_nodes",
            "CONFIG SET",
            vec![6379, 6380, 6381, 6382],
            None,
        );
    }

    #[test]
    fn test_async_cluster_fan_out_once_to_each_primary_when_no_replicas_are_available() {
        test_async_cluster_fan_out(
            "test_async_cluster_fan_out_once_to_each_primary_when_no_replicas_are_available",
            "CONFIG SET",
            vec![6379, 6381],
            Some(vec![
                MockSlotRange {
                    primary_port: 6379,
                    replica_ports: Vec::new(),
                    slot_range: (0..8191),
                },
                MockSlotRange {
                    primary_port: 6381,
                    replica_ports: Vec::new(),
                    slot_range: (8192..16383),
                },
            ]),
        );
    }

    #[test]
    fn test_async_cluster_fan_out_once_even_if_primary_has_multiple_slot_ranges() {
        test_async_cluster_fan_out(
            "test_async_cluster_fan_out_once_even_if_primary_has_multiple_slot_ranges",
            "CONFIG SET",
            vec![6379, 6380, 6381, 6382],
            Some(vec![
                MockSlotRange {
                    primary_port: 6379,
                    replica_ports: vec![6380],
                    slot_range: (0..4000),
                },
                MockSlotRange {
                    primary_port: 6381,
                    replica_ports: vec![6382],
                    slot_range: (4001..8191),
                },
                MockSlotRange {
                    primary_port: 6379,
                    replica_ports: vec![6380],
                    slot_range: (8192..8200),
                },
                MockSlotRange {
                    primary_port: 6381,
                    replica_ports: vec![6382],
                    slot_range: (8201..16383),
                },
            ]),
        );
    }

    #[test]
    fn test_async_cluster_route_according_to_passed_argument() {
        let name = "test_async_cluster_route_according_to_passed_argument";

        let touched_ports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cloned_ports = touched_ports.clone();

        // requests should route to replica
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |cmd: &[u8], port| {
                respond_startup_with_replica(name, cmd)?;
                cloned_ports.lock().unwrap().push(port);
                Err(Ok(Value::Nil))
            },
        );

        let mut cmd = cmd("GET");
        cmd.arg("test");
        let _ = runtime.block_on(connection.route_command(
            cmd.clone(),
            RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None)),
        ));
        {
            let mut touched_ports = touched_ports.lock().unwrap();
            touched_ports.sort();
            assert_eq!(*touched_ports, vec![6379, 6381]);
            touched_ports.clear();
        }

        let _ = runtime.block_on(connection.route_command(
            cmd.clone(),
            RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
        ));
        {
            let mut touched_ports = touched_ports.lock().unwrap();
            touched_ports.sort();
            assert_eq!(*touched_ports, vec![6379, 6380, 6381, 6382]);
            touched_ports.clear();
        }

        let _ = runtime.block_on(connection.route_command(
            cmd,
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                host: name.to_string(),
                port: 6382,
            }),
        ));
        {
            let mut touched_ports = touched_ports.lock().unwrap();
            touched_ports.sort();
            assert_eq!(*touched_ports, vec![6382]);
            touched_ports.clear();
        }
    }

    #[test]
    fn test_async_cluster_fan_out_and_aggregate_numeric_response_with_min() {
        let name = "test_async_cluster_fan_out_and_aggregate_numeric_response";
        let mut cmd = Cmd::new();
        cmd.arg("SLOWLOG").arg("LEN");

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;

                let res = 6383 - port as i64;
                Err(Ok(redis_value!(res))) // this results in 1,2,3,4
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<i64>(&mut connection))
            .unwrap();
        assert_eq!(result, 10, "{result}");
    }

    #[test]
    fn test_async_cluster_fan_out_and_aggregate_logical_array_response() {
        let name = "test_async_cluster_fan_out_and_aggregate_logical_array_response";
        let mut cmd = Cmd::new();
        cmd.arg("SCRIPT")
            .arg("EXISTS")
            .arg("foo")
            .arg("bar")
            .arg("baz")
            .arg("barvaz");

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;

                if port == 6381 {
                    return Err(Ok(redis_value!([0, 0, 1, 1])));
                } else if port == 6379 {
                    return Err(Ok(redis_value!([0, 1, 0, 1])));
                }

                panic!("unexpected port {port}");
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Vec<i64>>(&mut connection))
            .unwrap();
        assert_eq!(result, vec![0, 0, 0, 1], "{result:?}");
    }

    #[test]
    fn test_async_cluster_fan_out_and_return_one_succeeded_response() {
        let name = "test_async_cluster_fan_out_and_return_one_succeeded_response";
        let mut cmd = Cmd::new();
        cmd.arg("RANDOMKEY");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if port == 6381 {
                    Err(Ok(Value::Okay))
                } else {
                    Err(Err(RedisError::from(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "mock-io-error",
                    ))))
                }
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap();
        assert_eq!(result, Value::Okay);
    }

    #[test]
    fn test_async_cluster_fan_out_and_return_nil_if_no_other_value_was_received() {
        let name = "test_async_cluster_fan_out_and_return_nil_if_no_other_value_was_received";
        let mut cmd = Cmd::new();
        cmd.arg("RANDOMKEY");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], _| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                Err(Ok(Value::Nil))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap();
        assert_eq!(result, Value::Nil);
    }

    #[test]
    fn test_async_cluster_fan_out_and_fail_one_succeeded_if_there_are_no_successes() {
        let name = "test_async_cluster_fan_out_and_fail_one_succeeded_if_there_are_no_successes";
        let mut cmd = Cmd::new();
        cmd.arg("SCRIPT").arg("KILL");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], _port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;

                Err(Err((
                    ServerErrorKind::NotBusy.into(),
                    "No scripts in execution right now",
                )
                    .into()))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap_err();
        assert_eq!(result.kind(), ServerErrorKind::NotBusy.into());
    }

    #[test]
    fn test_async_cluster_fan_out_and_return_one_succeeded_ignoring_error_replies() {
        let name = "test_async_cluster_fan_out_and_return_one_succeeded_ignoring_error_replies";
        let mut cmd = Cmd::new();
        cmd.arg("SCRIPT").arg("KILL");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if port == 6381 {
                    Err(Ok(Value::Okay))
                } else {
                    Err(parse_redis_value(
                        b"-NOTBUSY No scripts in execution right now.\r\n",
                    ))
                }
            },
        );
        // Only 6381 runs a script, and like a busy server, it replies after the other nodes.
        add_mock_delay(name, |_, port| {
            if port == 6381 {
                Duration::from_millis(100)
            } else {
                Duration::ZERO
            }
        });

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap();
        assert_eq!(result, Value::Okay);
    }

    #[test]
    fn test_async_cluster_fan_out_and_return_all_succeeded_response() {
        let name = "test_async_cluster_fan_out_and_return_all_succeeded_response";
        let cmd = cmd("FLUSHALL");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], _port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                Err(Ok(Value::Okay))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap();
        assert_eq!(result, Value::Okay, "{result:?}");
    }

    #[test]
    fn test_async_cluster_fan_out_and_fail_all_succeeded_if_there_is_a_single_failure() {
        let name = "test_async_cluster_fan_out_and_fail_all_succeeded_if_there_is_a_single_failure";
        let cmd = cmd("FLUSHALL");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if port == 6381 {
                    return Err(Err((
                        ServerErrorKind::NotBusy.into(),
                        "No scripts in execution right now",
                    )
                        .into()));
                }
                Err(Ok(Value::Okay))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap_err();
        assert_eq!(result.kind(), ServerErrorKind::NotBusy.into());
    }

    #[test]
    fn test_async_cluster_split_multi_shard_command_and_fail_if_a_shard_replies_with_an_error() {
        let name = "test_async_cluster_split_multi_shard_command_and_fail_if_a_shard_replies_with_an_error";
        let mut cmd = cmd("MSET");
        // foo is on 6381, and bar is on 6379.
        cmd.arg("foo").arg("1").arg("bar").arg("2");
        // The shard that gets its part of the command first is out of memory, so its reply isn't
        // the last one.
        let out_of_memory = Arc::new(AtomicBool::new(true));
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |received_cmd: &[u8], _port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if out_of_memory.swap(false, Ordering::Relaxed) {
                    Err(parse_redis_value(
                        b"-OOM command not allowed when used memory > 'maxmemory'.\r\n",
                    ))
                } else {
                    Err(Ok(Value::Okay))
                }
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap_err();
        assert_eq!(result.code(), Some("OOM"));
    }

    #[test]
    fn test_async_cluster_split_multi_shard_command_and_retry_the_other_shards_if_one_replies_with_an_error()
     {
        let name = "test_async_cluster_split_multi_shard_command_and_retry_the_other_shards_if_one_replies_with_an_error";
        let mut cmd = cmd("MSET");
        // foo is on 6381, and bar is on 6379.
        cmd.arg("foo").arg("1").arg("bar").arg("2");
        let bar_attempts = Arc::new(AtomicU32::new(0));
        let bar_attempts_clone = bar_attempts.clone();
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(1)
                .min_retry_wait(50)
                .max_retry_wait(100),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if port == 6381 {
                    Err(parse_redis_value(
                        b"-OOM command not allowed when used memory > 'maxmemory'.\r\n",
                    ))
                } else if bar_attempts_clone.fetch_add(1, Ordering::Relaxed) == 0 {
                    Err(parse_redis_value(
                        b"-TRYAGAIN Multiple keys request during rehashing of slot\r\n",
                    ))
                } else {
                    Err(Ok(Value::Okay))
                }
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Value>(&mut connection))
            .unwrap_err();
        assert_eq!(result.code(), Some("OOM"));
        // bar's part of the command was retried, although foo's part had already failed.
        assert_eq!(bar_attempts.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_async_cluster_route_multi_slot_command_without_response_policy_and_return_each_reply() {
        let name = "test_async_cluster_route_multi_slot_command_without_response_policy_and_return_each_reply";
        let mut cmd = cmd("MSET");
        cmd.arg("foo").arg("1").arg("bar").arg("2");
        let routing = RoutingInfo::MultiNode((
            MultipleNodeRoutingInfo::MultiSlot((
                vec![
                    // foo's slot, on 6381
                    (Route::new(12182, SlotAddr::Master), vec![0, 1]),
                    // bar's slot, on 6379
                    (Route::new(5061, SlotAddr::Master), vec![2, 3]),
                ],
                MultiSlotArgPattern::KeyValuePairs,
            )),
            None,
        ));
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if port == 6381 {
                    Err(parse_redis_value(
                        b"-OOM command not allowed when used memory > 'maxmemory'.\r\n",
                    ))
                } else {
                    Err(Ok(Value::Okay))
                }
            },
        );

        let result = runtime
            .block_on(connection.route_command(cmd, routing))
            .unwrap();
        assert_eq!(
            result,
            Value::Map(vec![
                (
                    Value::BulkString(format!("{name}:6381").into_bytes()),
                    parse_redis_value(
                        b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
                    )
                    .unwrap()
                ),
                (
                    Value::BulkString(format!("{name}:6379").into_bytes()),
                    Value::Okay
                ),
            ])
        );
    }

    #[test]
    fn test_async_cluster_fan_out_and_return_one_succeeded_ignoring_empty_values() {
        let name = "test_async_cluster_fan_out_and_return_one_succeeded_ignoring_empty_values";
        let cmd = cmd("RANDOMKEY");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                if port == 6381 {
                    return Err(Ok(redis_value!("foo")));
                }
                Err(Ok(Value::Nil))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<String>(&mut connection))
            .unwrap();
        assert_eq!(result, "foo", "{result:?}");
    }

    #[test]
    fn test_async_cluster_fan_out_and_return_map_of_results_for_special_response_policy() {
        let name =
            "test_async_cluster_fan_out_and_return_map_of_results_for_special_response_policy";
        let mut cmd = Cmd::new();
        cmd.arg("LATENCY").arg("LATEST");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new())
                .use_protocol(redis::ProtocolVersion::RESP3),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                Err(Ok(redis_value!(format!("latency: {port}"))))
            },
        );

        let result = runtime
            .block_on(connection.route_command(
                cmd,
                RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::AllNodes,
                    Some(ResponsePolicy::Special),
                )),
            ))
            .unwrap();
        let Value::Map(mut map) = result else {
            panic!("Expected a map, got: {result:?}");
        };
        map.sort_by_key(|pair| from_redis_value_ref::<String>(&pair.0).unwrap());

        assert_eq!(
            map,
            vec![
                (
                    Value::BulkString(b"test_async_cluster_fan_out_and_return_map_of_results_for_special_response_policy:6379".to_vec()),
                    Value::BulkString(b"latency: 6379".to_vec())
                ),
                (
                    Value::BulkString(b"test_async_cluster_fan_out_and_return_map_of_results_for_special_response_policy:6380".to_vec()),
                    Value::BulkString(b"latency: 6380".to_vec())
                ),
                (
                    Value::BulkString(b"test_async_cluster_fan_out_and_return_map_of_results_for_special_response_policy:6381".to_vec()),
                    Value::BulkString(b"latency: 6381".to_vec())
                ),
                (
                    Value::BulkString(b"test_async_cluster_fan_out_and_return_map_of_results_for_special_response_policy:6382".to_vec()),
                    Value::BulkString(b"latency: 6382".to_vec())
                )
            ],
        );
    }

    #[test]
    fn test_async_cluster_fan_out_and_combine_arrays_of_values() {
        let name = "foo";
        let cmd = cmd("KEYS");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                Err(Ok(redis_value!([(format!("key:{port}"))])))
            },
        );

        let mut result = runtime
            .block_on(cmd.query_async::<Vec<String>>(&mut connection))
            .unwrap();
        result.sort();
        assert_eq!(
            result,
            vec!["key:6379".to_string(), "key:6381".to_string(),],
            "{result:?}"
        );
    }

    #[test]
    fn test_async_cluster_split_multi_shard_command_and_combine_arrays_of_values() {
        let name = "test_async_cluster_split_multi_shard_command_and_combine_arrays_of_values";
        let mut cmd = cmd("MGET");
        cmd.arg("foo").arg("bar").arg("baz");
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                let cmd_str = std::str::from_utf8(received_cmd).unwrap();
                let results = ["foo", "bar", "baz"]
                    .iter()
                    .filter(|&expected_key| cmd_str.contains(expected_key))
                    .map(|expected_key| redis_value!(format!("{expected_key}-{port}").into_bytes()))
                    .collect();
                Err(Ok(Value::Array(results)))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Vec<String>>(&mut connection))
            .unwrap();
        assert_eq!(result, vec!["foo-6382", "bar-6380", "baz-6380"]);
    }

    #[test]
    fn test_async_cluster_handle_asking_error_in_split_multi_shard_command() {
        let name = "test_async_cluster_handle_asking_error_in_split_multi_shard_command";
        let mut cmd = cmd("MGET");
        cmd.arg("foo").arg("bar").arg("baz");
        let asking_called = Arc::new(AtomicU16::new(0));
        let asking_called_cloned = asking_called.clone();
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], port| {
                respond_startup_with_replica_using_config(name, received_cmd, None)?;
                let cmd_str = std::str::from_utf8(received_cmd).unwrap();
                if cmd_str.contains("ASKING") && port == 6382 {
                    asking_called_cloned.fetch_add(1, Ordering::Relaxed);
                }
                if port == 6380 && cmd_str.contains("baz") {
                    return Err(parse_redis_value(
                        format!("-ASK 14000 {name}:6382\r\n").as_bytes(),
                    ));
                }
                let results = ["foo", "bar", "baz"]
                    .iter()
                    .filter(|&expected_key| cmd_str.contains(expected_key))
                    .map(|expected_key| redis_value!(format!("{expected_key}-{port}")))
                    .collect();
                Err(Ok(Value::Array(results)))
            },
        );

        let result = runtime
            .block_on(cmd.query_async::<Vec<String>>(&mut connection))
            .unwrap();
        assert_eq!(result, vec!["foo-6382", "bar-6380", "baz-6382"]);
        assert_eq!(asking_called.load(Ordering::Relaxed), 1);
    }

    #[async_test]
    async fn test_async_cluster_with_username_and_password() {
        let cluster = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
            builder
                .username(RedisCluster::username())
                .password(RedisCluster::password())
        });
        cluster.disable_default_user();

        let mut connection = cluster.async_connection().await;
        cmd("SET")
            .arg("test")
            .arg("test_data")
            .exec_async(&mut connection)
            .await
            .unwrap();
        let res: String = cmd("GET")
            .arg("test")
            .clone()
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(res, "test_data");
    }

    #[test]
    fn test_async_cluster_io_error() {
        let name = "test_async_cluster_io_error";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(2),
            name,
            move |cmd: &[u8], port| {
                respond_startup_two_nodes(name, cmd)?;
                // Error twice with io-error, ensure connection is reestablished w/out calling
                // other node (i.e., not doing a full slot rebuild)
                match port {
                    6380 => panic!("Node should not be called"),
                    _ => match completed.fetch_add(1, Ordering::SeqCst) {
                        0..=1 => Err(Err(RedisError::from(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "mock-io-error",
                        )))),
                        _ => Err(Ok(redis_value!("123"))),
                    },
                }
            },
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_io_error_without_fallback_redirects() {
        let name = "test_async_cluster_io_error_without_fallback_redirects";
        let moved_served = Arc::new(AtomicBool::new(false));
        let moved_served_clone = moved_served.clone();
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(2),
            name,
            {
                let dead = Arc::new(AtomicBool::new(false));
                move |cmd: &[u8], port| match port {
                    6379 => {
                        if dead.load(Ordering::SeqCst) {
                            return Err(Err(broken_pipe_error()));
                        }
                        respond_startup_two_nodes(name, cmd)?;
                        dead.store(true, Ordering::SeqCst);
                        Err(Err(broken_pipe_error()))
                    }
                    6380 => {
                        respond_startup_two_nodes(name, cmd)?;
                        moved_served_clone.store(true, Ordering::SeqCst);
                        Err(parse_redis_value(
                            format!("-MOVED 123 {name}:6379\r\n").as_bytes(),
                        ))
                    }
                    _ => panic!("unexpected port {port}"),
                }
            },
        );

        let result = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert!(
            moved_served.load(Ordering::SeqCst),
            "with no in-shard fallback the request should fall through to another shard's connection and receive a MOVED",
        );
        assert_eq!(
            result.unwrap_err().kind(),
            ErrorKind::Io,
            "following the MOVED back to the dead shard owner should surface its io error",
        );
    }

    #[test]
    fn test_async_cluster_io_error_recovers_via_repair() {
        let name = "test_async_cluster_io_error_recovers_via_repair";
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            {
                let completed = Arc::new(AtomicI32::new(0));
                move |cmd: &[u8], port| {
                    respond_startup_two_nodes(name, cmd)?;
                    // 6379 and 6380 are the two primaries.
                    // 6379 fails the first data command, then recovers.
                    match port {
                        6379 => match completed.fetch_add(1, Ordering::SeqCst) {
                            0 => Err(Err(broken_pipe_error())),
                            _ => Err(Ok(redis_value!("123"))),
                        },
                        6380 => panic!("Node should not be called"),
                        _ => panic!("unexpected port {port}"),
                    }
                }
            },
        );

        let first = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );
        assert_eq!(
            first.unwrap_err().kind(),
            ErrorKind::Io,
            "first call should surface the underlying connection reset",
        );

        let second = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );
        assert_eq!(second, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_reconnect_does_not_stall_healthy_shard() {
        let name = "test_async_cluster_reconnect_does_not_stall_healthy_shard";
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(0),
            name,
            move |cmd: &[u8], port| {
                respond_startup_two_nodes(name, cmd)?;
                // 6379 and 6380 are the two primaries.
                // "test" key goes to 6379, which is permanently down after the handshake.
                // "foo" key goes to 6380.
                match port {
                    6379 => Err(Err(broken_pipe_error())),
                    6380 => Err(Ok(redis_value!("123"))),
                    _ => panic!("unexpected port {port}"),
                }
            },
        );

        let downed = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );
        assert_eq!(downed.unwrap_err().kind(), ErrorKind::Io);

        let healthy = runtime.block_on(
            cmd("GET")
                .arg("foo")
                .query_async::<Option<i32>>(&mut connection)
                .timeout(futures_time::time::Duration::from_secs(5)),
        );
        assert_eq!(
            healthy.expect("healthy shard stalled behind the dead shard's reconnect"),
            Ok(Some(123)),
        );
    }

    #[test]
    fn test_async_cluster_read_routes_around_dead_replica() {
        let name = "test_async_cluster_read_routes_around_dead_replica";
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(1)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            {
                // There are two shards: [6379, 6380] and [6381, 6382].
                // The primary (6379) is always healthy.
                // The replica (6380) is dead after the initial handshake.
                let dead = Arc::new(AtomicBool::new(false));
                move |cmd: &[u8], port| match port {
                    6379 => {
                        respond_startup_with_replica(name, cmd)?;
                        Err(Ok(redis_value!("123")))
                    }
                    6380 => {
                        if dead.load(Ordering::SeqCst) {
                            return Err(Err(broken_pipe_error()));
                        }
                        respond_startup_with_replica(name, cmd)?;
                        dead.store(true, Ordering::SeqCst);
                        Err(Err(broken_pipe_error()))
                    }
                    // No data commands should be routed to the second shard.
                    // Initial handshake is okay.
                    _ => {
                        respond_startup_with_replica(name, cmd)?;
                        panic!("Node {port} should not be called");
                    }
                }
            },
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );
        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_async_cluster_non_retryable_error_should_not_retry() {
        let name = "node";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::new(name, {
            let completed = completed.clone();
            move |cmd: &[u8], _| {
                respond_startup_two_nodes(name, cmd)?;
                // A genuinely non-retryable server error should be surfaced immediately,
                // without any retry or slot rebuild.
                completed.fetch_add(1, Ordering::SeqCst);
                Err(Err((ServerErrorKind::ResponseError.into(), "").into()))
            }
        });

        let result = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_matches!(&result, Err(err) if err.kind() == ServerErrorKind::ResponseError.into());
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_async_cluster_can_be_created_with_partial_slot_coverage() {
        let name = "test_async_cluster_can_be_created_with_partial_slot_coverage";
        let slots_config = Some(vec![
            MockSlotRange {
                primary_port: 6379,
                replica_ports: vec![],
                slot_range: (0..8000),
            },
            MockSlotRange {
                primary_port: 6381,
                replica_ports: vec![],
                slot_range: (8201..16380),
            },
        ]);

        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            move |received_cmd: &[u8], _| {
                respond_startup_with_replica_using_config(
                    name,
                    received_cmd,
                    slots_config.clone(),
                )?;
                Err(Ok(redis_value!(simple:"PONG")))
            },
        );

        let res = runtime.block_on(connection.req_packed_command(&redis::cmd("PING")));
        assert_matches!(res, Ok(_));
    }

    #[async_test]
    async fn test_async_cluster_handle_complete_server_disconnect_without_panicking() {
        let cluster =
            TestClusterContext::new_with_cluster_client_builder(|builder| builder.retries(2));

        let mut connection = cluster.async_connection().await;
        drop(cluster);
        for _ in 0..5 {
            let cmd = cmd("PING");
            let result = connection
                .route_command(
                    cmd.clone(),
                    RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random),
                )
                .await;
            // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
            assert_matches!(result, Err(_));
            // This will route to all nodes - different path through the code.
            let result = connection.req_packed_command(&cmd).await;
            // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
            assert_matches!(result, Err(_));
        }
    }

    #[async_test]
    async fn test_async_cluster_reconnect_after_complete_server_disconnect() {
        let cluster = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
            builder.retries(2)
        });

        let ports: Vec<_> = cluster.get_ports();

        let mut connection = cluster.async_connection().await;
        drop(cluster);

        let cmd = cmd("PING");

        let result = connection
            .route_command(
                cmd.clone(),
                RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random),
            )
            .await;
        // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
        assert_matches!(result, Err(_));

        // This will route to all nodes - different path through the code.
        let result = connection.req_packed_command(&cmd).await;
        // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
        assert_matches!(result, Err(_));

        let _cluster = RedisCluster::new(RedisClusterConfiguration::default().ports(ports.clone()));

        let result = connection.req_packed_command(&cmd).await.unwrap();
        assert_eq!(result, redis_value!(simple:"PONG"));
    }

    #[async_test(multi_thread)]
    async fn test_async_cluster_reconnect_after_complete_server_disconnect_route_to_many() {
        let cluster = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
            builder.retries(3)
        });

        let ports: Vec<_> = cluster.get_ports();

        let mut connection = cluster.async_connection().await;
        drop(cluster);

        // recreate cluster
        let _cluster = RedisCluster::new(RedisClusterConfiguration::default().ports(ports.clone()));

        // explicitly route to all primaries and request all succeeded
        let result = connection
            .route_command(
                cmd("PING"),
                RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::AllMasters,
                    Some(ResponsePolicy::AllSucceeded),
                )),
            )
            .await
            .unwrap();
        assert_eq!(result, redis_value!(simple:"PONG"));
    }

    #[test]
    fn test_async_cluster_saves_reconnected_connection() {
        let name = "test_async_cluster_saves_reconnected_connection";
        let ping_attempts = Arc::new(AtomicI32::new(0));
        let ping_attempts_clone = ping_attempts.clone();
        let get_attempts = AtomicI32::new(0);

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(1),
            name,
            move |cmd: &[u8], port| {
                if port == 6380 {
                    respond_startup_two_nodes(name, cmd)?;
                    return Err(parse_redis_value(
                        format!("-MOVED 123 {name}:6379\r\n").as_bytes(),
                    ));
                }

                if is_connection_check(cmd) {
                    let connect_attempt = ping_attempts_clone.fetch_add(1, Ordering::Relaxed);
                    let past_get_attempts = get_attempts.load(Ordering::Relaxed);
                    // We want connection checks to fail after the first GET attempt, until it retries. Hence, we wait for 5 PINGs -
                    // 1. initial connection,
                    // 2. refresh slots on client creation,
                    // 3. refresh_connections `check_connection` after first GET failed,
                    // 4. refresh_connections `connect_and_check` after first GET failed,
                    // 5. reconnect on 2nd GET attempt.
                    // more than 5 attempts mean that the server reconnects more than once, which is the behavior we're testing against.
                    if past_get_attempts != 1 || connect_attempt > 3 {
                        respond_startup_two_nodes(name, cmd)?;
                    }
                    if connect_attempt > 5 {
                        panic!("Too many pings!");
                    }
                    Err(Err(broken_pipe_error()))
                } else {
                    respond_startup_two_nodes(name, cmd)?;
                    let past_get_attempts = get_attempts.fetch_add(1, Ordering::Relaxed);
                    // we fail the initial GET request, and after that we'll fail the first reconnect attempt, in the `refresh_connections` attempt.
                    if past_get_attempts == 0 {
                        // Error once with io-error, ensure connection is reestablished w/out calling
                        // other node (i.e., not doing a full slot rebuild)
                        Err(Err(broken_pipe_error()))
                    } else {
                        Err(Ok(redis_value!("123")))
                    }
                }
            },
        );

        for _ in 0..4 {
            let value = runtime.block_on(
                cmd("GET")
                    .arg("test")
                    .query_async::<Option<i32>>(&mut connection),
            );

            assert_eq!(value, Ok(Some(123)));
        }
        // If you need to change the number here due to a change in the cluster, you probably also need to adjust the test.
        // See the PING counts above to explain why 5 is the target number.
        assert_eq!(ping_attempts.load(Ordering::Acquire), 5);
    }

    #[test]
    fn test_async_cluster_limit_reconnection_attempts() {
        let name = "test_async_cluster_limit_reconnection_attempts";
        let reconnects_attempts = Arc::new(AtomicI32::new(0));
        let reconnects_attempts_clone = reconnects_attempts.clone();

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(0)
                .max_connection_attempts(NonZeroUsize::new(1).unwrap()),
            name,
            move |cmd: &[u8], port| {
                if port == 6380 {
                    respond_startup_two_nodes(name, cmd)?;
                    return Err(parse_redis_value(
                        format!("-ASK 123 {name}:6379\r\n").as_bytes(),
                    ));
                }
                if port != 6379 {
                    panic!("Unexpected port {port}");
                }

                if is_connection_check(cmd) {
                    let past_attempts = reconnects_attempts_clone.fetch_add(1, Ordering::Relaxed);

                    if past_attempts < 3 {
                        respond_startup_two_nodes(name, cmd)?;
                    }
                    if past_attempts > 4 {
                        panic!("Too many attempts!");
                    }
                    Err(Err(broken_pipe_error()))
                } else {
                    respond_startup_two_nodes(name, cmd)?;
                    Err(Err(broken_pipe_error()))
                }
            },
        );

        let value = runtime.block_on(
            cmd("GET")
                .arg("test")
                .query_async::<Option<i32>>(&mut connection),
        );

        assert_matches!(value, Err(err) if err.is_connection_dropped());
        runtime.block_on(sleep(Duration::from_millis(1000).into()));

        assert_eq!(reconnects_attempts.load(Ordering::Acquire), 5);
    }

    #[async_test]
    async fn test_kill_connection_on_drop_even_when_blocking() {
        let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| builder.retries(3));

        async fn count_ids(conn: &mut impl redis::aio::ConnectionLike) -> RedisResult<usize> {
            // we use a pipeline with a fake command in order to ensure that the CLIENT LIST command gets routed to the correct node.
            // we use LIST as the key, in order to ensure that adding CLIENT LIST doesn't trigger a CROSSSLOTS error.
            let initial_connections: String = pipe()
                .cmd("GET")
                .arg("LIST")
                .cmd("CLIENT")
                .arg("LIST")
                .query_async::<Vec<Option<String>>>(conn)
                .await
                .unwrap()
                .pop()
                .unwrap()
                .unwrap();

            Ok(initial_connections
                .as_bytes()
                .windows(3)
                .filter(|substr| substr == b"id=")
                .count())
        }

        let mut conn = ctx.async_connection().await;
        let mut connection_to_dispose_of = ctx.async_connection().await;

        assert_eq!(count_ids(&mut conn).await.unwrap(), 2);

        let mut cmd = cmd("BLPOP");
        let command_that_blocks = Box::pin(async move {
            () = cmd
                .arg("LIST")
                .arg(0)
                .exec_async(&mut connection_to_dispose_of)
                .await
                .unwrap();
            unreachable!("This shouldn't happen");
        })
        .fuse();
        let timeout =
            futures_time::task::sleep(futures_time::time::Duration::from_millis(1)).fuse();

        let others = futures::future::select(command_that_blocks, timeout).await;
        drop(others);

        futures_time::task::sleep(futures_time::time::Duration::from_millis(100)).await;

        assert_eq!(count_ids(&mut conn).await.unwrap(), 1);
    }

    #[test]
    fn test_async_cluster_do_not_retry_when_receiver_was_dropped() {
        let name = "test_async_cluster_do_not_retry_when_receiver_was_dropped";
        let cmd = cmd("FAKE_COMMAND");
        let packed_cmd = cmd.get_packed_command();
        let request_counter = Arc::new(AtomicU32::new(0));
        let cloned_req_counter = request_counter.clone();
        let MockEnv {
            runtime,
            async_connection: mut connection,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(5)
                // Backoff must exceed the outer timeout; 1 ms was too tight (timeout could win
                // before the first mock request on slow CI).
                .max_retry_wait(64)
                .min_retry_wait(64),
            name,
            move |received_cmd: &[u8], _| {
                respond_startup(name, received_cmd)?;

                if received_cmd == packed_cmd {
                    cloned_req_counter.fetch_add(1, Ordering::Relaxed);
                    return Err(Err((
                        ServerErrorKind::TryAgain.into(),
                        "seriously, try again",
                    )
                        .into()));
                }

                Err(Ok(Value::Okay))
            },
        );

        runtime.block_on(async move {
            let err = cmd
                .exec_async(&mut connection)
                // Fires after the first TRYAGAIN returns but before min_retry_wait elapses.
                .timeout(futures_time::time::Duration::from_millis(32))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);

            // Give the driver a chance to run a spurious retry if the drop path regressed.
            sleep(Duration::from_millis(10).into()).await;
        });

        assert_eq!(request_counter.load(Ordering::Relaxed), 1);
    }

    #[async_test]
    async fn test_async_cluster_connect_lazily() {
        let cluster = TestClusterContext::new();

        let connection = cluster
            .client
            .get_pending_async_connection_with_config(Default::default());
        smoke_test_connection(connection).await;
    }

    #[async_test]
    async fn test_fail_on_empty_command() {
        let cluster = TestClusterContext::new();
        let mut connection = cluster.async_connection().await;

        let error: RedisError = redis::Pipeline::new()
            .query_async::<String>(&mut connection)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Client);
        assert_eq!(error.to_string(), "empty command - Client");

        let error: RedisError = redis::Cmd::new()
            .query_async::<String>(&mut connection)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Client);
        assert_eq!(error.to_string(), "empty command - Client");
    }

    mod pubsub {
        use super::*;

        async fn subscribe_to_channels(
            pubsub_conn: &mut ClusterConnection,
            rx: &mut UnboundedReceiver<PushInfo>,
            supports_redis_7: bool,
        ) {
            let _: () = pubsub_conn.subscribe("regular-phonewave").await.unwrap();
            let push: PushInfo = get_push(rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::Subscribe)
                    .data(vec![redis_value!("regular-phonewave"), redis_value!(1)])
            );

            let _: () = pubsub_conn.psubscribe("phonewave*").await.unwrap();
            let push = get_push(rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::PSubscribe)
                    .data(vec![redis_value!("phonewave*"), redis_value!(2)])
            );

            if supports_redis_7 {
                let _: () = pubsub_conn.ssubscribe("sphonewave").await.unwrap();
                let push = get_push(rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::SSubscribe)
                        .data(vec![redis_value!("sphonewave"), redis_value!(1)])
                );
            }
        }

        async fn check_publishing(
            publish_conn: &mut ClusterConnection,
            rx: &mut UnboundedReceiver<PushInfo>,
            supports_redis_7: bool,
        ) {
            let _: () = publish_conn
                .publish("regular-phonewave", "banana")
                .await
                .unwrap();
            let push = get_push(rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::Message).data(vec![
                    redis_value!("regular-phonewave"),
                    redis_value!("banana"),
                ])
            );

            let _: () = publish_conn
                .publish("phonewave-pattern", "banana")
                .await
                .unwrap();
            let push = get_push(rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::PMessage).data(vec![
                    redis_value!("phonewave*"),
                    redis_value!("phonewave-pattern"),
                    redis_value!("banana"),
                ])
            );

            if supports_redis_7 {
                let _: () = publish_conn.spublish("sphonewave", "banana").await.unwrap();
                let push = get_push(rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::SMessage)
                        .data(vec![redis_value!("sphonewave"), redis_value!("banana"),])
                );
            }
        }

        #[async_test]
        async fn test_pub_sub_subscription() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });

            let (mut publish_conn, mut pubsub_conn) =
                join!(ctx.async_connection(), ctx.async_connection());
            let supports_redis_7 = ctx.supports(REDIS_CE_7_0);

            subscribe_to_channels(&mut pubsub_conn, &mut rx, supports_redis_7).await;

            check_publishing(&mut publish_conn, &mut rx, supports_redis_7).await;
        }

        #[async_test]
        async fn test_pub_sub_subscription_with_config() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new();
            let config = redis::cluster::ClusterConfig::new().set_push_sender(tx.clone());

            let (mut publish_conn, mut pubsub_conn) = join!(
                ctx.async_connection_with_config(config.clone()),
                ctx.async_connection_with_config(config)
            );
            let supports_redis_7 = ctx.supports(REDIS_CE_7_0);

            subscribe_to_channels(&mut pubsub_conn, &mut rx, supports_redis_7).await;

            check_publishing(&mut publish_conn, &mut rx, supports_redis_7).await;
        }

        #[async_test]
        async fn test_pub_sub_shardnumsub() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let ctx = TestClusterContext::new();
            skip_if_context_does_not_support!(ctx, REDIS_CE_7_0);

            let mut pubsub_conn = ctx.async_connection().await;
            let _: () = pubsub_conn.ssubscribe("foo").await.unwrap();

            let res = cmd("pubsub")
                .arg("SHARDNUMSUB")
                .arg("foo")
                .query_async::<(String, usize)>(&mut pubsub_conn)
                .await
                .unwrap();
            assert_eq!(res, ("foo".to_string(), 1));
        }

        #[async_test]
        async fn test_pub_sub_unsubscription() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });

            let (mut publish_conn, mut pubsub_conn) =
                join!(ctx.async_connection(), ctx.async_connection());
            let supports_redis_7 = ctx.supports(REDIS_CE_7_0);

            let _: () = pubsub_conn.subscribe("regular-phonewave").await.unwrap();
            let push = get_push(&mut rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::Subscribe)
                    .data(vec![redis_value!("regular-phonewave"), redis_value!(1)])
            );
            let _: () = pubsub_conn.unsubscribe("regular-phonewave").await.unwrap();
            let push = get_push(&mut rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::Unsubscribe)
                    .data(vec![redis_value!("regular-phonewave"), redis_value!(0)])
            );

            let _: () = pubsub_conn.psubscribe("phonewave*").await.unwrap();
            let push = get_push(&mut rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::PSubscribe)
                    .data(vec![redis_value!("phonewave*"), redis_value!(1)])
            );
            let _: () = pubsub_conn.punsubscribe("phonewave*").await.unwrap();
            let push = get_push(&mut rx).await.unwrap();
            assert_eq!(
                push,
                PushInfo::new(PushKind::PUnsubscribe)
                    .data(vec![redis_value!("phonewave*"), redis_value!(0)])
            );

            if supports_redis_7 {
                let _: () = pubsub_conn.ssubscribe("sphonewave").await.unwrap();
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::SSubscribe)
                        .data(vec![redis_value!("sphonewave"), redis_value!(1)])
                );
                let _: () = pubsub_conn.sunsubscribe("sphonewave").await.unwrap();
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::SUnsubscribe)
                        .data(vec![redis_value!("sphonewave"), redis_value!(0)])
                );
            }

            let _: () = publish_conn
                .publish("regular-phonewave", "banana")
                .await
                .unwrap();
            let _: () = publish_conn
                .publish("phonewave-pattern", "banana")
                .await
                .unwrap();
            if supports_redis_7 {
                let _: () = publish_conn.spublish("sphonewave", "banana").await.unwrap();
            }

            assert_eq!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            );
        }

        #[async_test]
        async fn test_connection_is_still_usable_if_pubsub_receiver_is_dropped() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });

            let mut pubsub_conn = ctx.async_connection().await;
            let supports_redis_7 = ctx.supports(REDIS_CE_7_0);

            subscribe_to_channels(&mut pubsub_conn, &mut rx, supports_redis_7).await;

            drop(rx);

            assert_eq!(
                cmd("PING")
                    .query_async::<String>(&mut pubsub_conn)
                    .await
                    .unwrap(),
                "PONG".to_string()
            );
        }

        #[async_test]
        async fn test_multiple_subscribes_and_unsubscribes_work() {
            if !use_protocol().supports_resp3() {
                return;
            }

            // In this test we subscribe on all subscription variations to 3 channels in a single call, then unsubscribe from 2 channels.
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });

            let mut pubsub_conn = ctx.async_connection().await;
            let supports_redis_7 = ctx.supports(REDIS_CE_7_0);

            let _: () = pubsub_conn
                .subscribe(&[
                    "regular-phonewave1",
                    "regular-phonewave2",
                    "regular-phonewave3",
                ])
                .await
                .unwrap();
            for i in 1..4 {
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::Subscribe).data(vec![
                        redis_value!(format!("regular-phonewave{i}")),
                        redis_value!(i),
                    ])
                );
            }
            let _: () = pubsub_conn
                .unsubscribe(&["regular-phonewave1", "regular-phonewave2"])
                .await
                .unwrap();
            for i in 1..3 {
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::Unsubscribe).data(vec![
                        redis_value!(format!("regular-phonewave{i}")),
                        redis_value!(3 - i),
                    ])
                );
            }

            let _: () = pubsub_conn
                .psubscribe(&["phonewave*1", "phonewave*2", "phonewave*3"])
                .await
                .unwrap();
            for i in 1..4 {
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::PSubscribe).data(vec![
                        redis_value!(format!("phonewave*{i}")),
                        redis_value!(i)
                    ])
                );
            }

            let _: () = pubsub_conn
                .punsubscribe(&["phonewave*1", "phonewave*2"])
                .await
                .unwrap();
            for i in 1..3 {
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(
                    push,
                    PushInfo::new(PushKind::PUnsubscribe).data(vec![
                        redis_value!(format!("phonewave*{i}")),
                        redis_value!(3 - i)
                    ])
                );
            }
            if supports_redis_7 {
                // we use the curly braces in order to avoid cross slots errors.
                let _: () = pubsub_conn
                    .ssubscribe(&["{sphonewave}1", "{sphonewave}2", "{sphonewave}3"])
                    .await
                    .unwrap();
                for i in 1..4 {
                    let push = get_push(&mut rx).await.unwrap();
                    assert_eq!(
                        push,
                        PushInfo::new(PushKind::SSubscribe).data(vec![
                            redis_value!(format!("{{sphonewave}}{i}")),
                            redis_value!(i)
                        ])
                    );
                }

                let _: () = pubsub_conn
                    .sunsubscribe(&["{sphonewave}1", "{sphonewave}2"])
                    .await
                    .unwrap();
                for i in 1..3 {
                    let push = get_push(&mut rx).await.unwrap();
                    assert_eq!(
                        push,
                        PushInfo::new(PushKind::SUnsubscribe).data(vec![
                            redis_value!(format!("{{sphonewave}}{i}")),
                            redis_value!(3 - i),
                        ])
                    );
                }
            }

            assert_eq!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            );
        }

        #[async_test(multi_thread)]
        async fn test_pub_sub_reconnect_after_disconnect() {
            if !use_protocol().supports_resp3() {
                return;
            }

            // in this test we will subscribe to channels, then restart the server, and check that the connection
            // doesn't send disconnect message, but instead resubscribes automatically.

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });

            let ports: Vec<_> = ctx.get_ports();

            let (mut publish_conn, mut pubsub_conn) =
                join!(ctx.async_connection(), ctx.async_connection());
            let supports_redis_7 = ctx.supports(REDIS_CE_7_0);

            subscribe_to_channels(&mut pubsub_conn, &mut rx, supports_redis_7).await;

            println!("dropped");
            drop(ctx);

            // we expect 1 disconnect per connection to node. 2 connections * 3 node = 6 disconnects.
            for _ in 0..6 {
                let push = get_push(&mut rx).await.unwrap();
                assert_eq!(push, PushInfo::new(PushKind::Disconnection));
            }

            // recreate cluster
            let _cluster =
                RedisCluster::new(RedisClusterConfiguration::default().ports(ports.clone()));

            // verify that we didn't get any disconnect notices, and collect any early resubscriptions.
            let mut pushes = Vec::new();
            while let Ok(push) = rx.try_recv() {
                assert_ne!(push.kind, PushKind::Disconnection);
                pushes.push(push);
            }

            // the resubsriptions can be received in any order, so we assert without assuming order.
            let expected_pushes_count = if supports_redis_7 { 3 } else { 2 };
            while pushes.len() < expected_pushes_count {
                pushes.push(
                    get_push_with_timeout(&mut rx, Duration::from_secs(5))
                        .await
                        .unwrap(),
                );
            }
            // we expect only 3 resubscriptions.
            assert_matches!(rx.try_recv(), Err(_));
            assert!(
                pushes.contains(
                    &PushInfo::new(PushKind::Subscribe)
                        .data(vec![redis_value!("regular-phonewave"), redis_value!(1)])
                )
            );
            assert!(
                pushes.contains(
                    &PushInfo::new(PushKind::PSubscribe)
                        .data(vec![redis_value!("phonewave*"), redis_value!(2)])
                )
            );

            if supports_redis_7 {
                assert!(
                    pushes.contains(
                        &PushInfo::new(PushKind::SSubscribe)
                            .data(vec![redis_value!("sphonewave"), redis_value!(1)])
                    )
                );
            }

            check_publishing(&mut publish_conn, &mut rx, supports_redis_7).await;
        }

        // `SSUBSCRIBE` only accepts channels that share a slot, so a node that serves channels of
        // several slots must get a command for each of them when its connection is replaced.
        #[async_test]
        async fn test_pub_sub_resubscribe_shard_channels_in_different_slots_after_disconnect() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });
            skip_if_context_does_not_support!(ctx, REDIS_CE_7_0);

            let (mut publish_conn, mut pubsub_conn) =
                join!(ctx.async_connection(), ctx.async_connection());

            // The channels are in slots 8212, 4215, 86 and 12465. The cluster has three primaries, so
            // at least one of them serves channels of different slots.
            let channels = [
                "shard-channel-1",
                "shard-channel-2",
                "shard-channel-3",
                "shard-channel-4",
            ];
            for channel in channels {
                pubsub_conn.ssubscribe(channel).await.unwrap();
            }

            // The data of the next `count` pushes of `kind`, ignoring any others.
            async fn collect_pushes(
                rx: &mut tokio::sync::mpsc::UnboundedReceiver<PushInfo>,
                kind: PushKind,
                count: usize,
            ) -> Vec<Vec<Value>> {
                let mut pushes = Vec::new();
                while pushes.len() < count {
                    let push = get_push_with_timeout(rx, Duration::from_secs(5))
                        .await
                        .unwrap_or_else(|err| panic!("{err}, after {kind:?} pushes {pushes:?}"));
                    if push.kind == kind {
                        pushes.push(push.data);
                    }
                }
                pushes
            }
            collect_pushes(&mut rx, PushKind::SSubscribe, channels.len()).await;

            // Every node closes its connection to the subscriber.
            let _: Value = publish_conn
                .route_command(
                    cmd("CLIENT").arg("KILL").arg("TYPE").arg("pubsub").take(),
                    RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None)),
                )
                .await
                .unwrap();

            let resubscribed = collect_pushes(&mut rx, PushKind::SSubscribe, channels.len()).await;
            for channel in channels {
                assert!(
                    resubscribed
                        .iter()
                        .any(|data| data[0] == redis_value!(channel)),
                    "{channel} wasn't resubscribed: {resubscribed:?}"
                );
            }

            for channel in channels {
                let _: () = publish_conn.spublish(channel, "banana").await.unwrap();
            }
            let messages = collect_pushes(&mut rx, PushKind::SMessage, channels.len()).await;
            for channel in channels {
                assert!(
                    messages.contains(&vec![redis_value!(channel), redis_value!("banana")]),
                    "no message on {channel}: {messages:?}"
                );
            }
        }

        #[async_test]
        async fn test_pub_sub_should_not_reconnect_if_subscription_failed() {
            if !use_protocol().supports_resp3() {
                return;
            }

            // in this test we will try to subscribe to a disconnected cluster, fail, and check that once the connection reconnects it won't try and resubscribe.
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });

            let ports: Vec<_> = ctx.get_ports();

            let mut pubsub_conn = ctx.async_connection().await;

            drop(ctx);

            let err = pubsub_conn
                .subscribe("regular-phonewave")
                .await
                .unwrap_err();
            assert!(err.is_unrecoverable_error(), "{err:?}");

            // we expect 1 disconnect per connection to node.
            for _ in 0..3 {
                let push = rx
                    .recv()
                    .timeout(futures_time::time::Duration::from_millis(5))
                    .await
                    .unwrap();
                assert_eq!(push, Some(PushInfo::new(PushKind::Disconnection)));
            }

            // recreate cluster
            let _cluster =
                RedisCluster::new(RedisClusterConfiguration::default().ports(ports.clone()));

            // verify that we didn't get any disconnect notices.
            assert_eq!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            );

            // send request to trigger reconnection.
            let _ = pubsub_conn
                .route_command(
                    cmd("PING"),
                    RoutingInfo::MultiNode((
                        MultipleNodeRoutingInfo::AllMasters,
                        Some(ResponsePolicy::AllSucceeded),
                    )),
                )
                .await
                .unwrap();

            // verify that we didn't get any subscription notices.
            assert_eq!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            );
        }

        // The scenarios build all of their names, and their probe key, from this tag. A cluster
        // connection holds a separate connection per node, so the tag is a hash tag that maps all
        // of the scenario's subscriptions, and its probe key, to the same slot and node.
        const CLUSTER_TAG: &str = "{issue-2423-cluster}";

        // Runs a scenario on a fresh cluster connection that passes its pushes to the returned
        // channel. Subscriptions on a cluster connection require RESP3.
        async fn assert_scenario_on_cluster(kind: SubscriptionKind, scenario: Scenario) {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });
            let conn = ctx.async_connection().await;

            assert_scenario_on(CLUSTER_TAG, kind, scenario, conn, &mut rx).await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_subscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_cluster(SubscriptionKind::Channel, Scenario::Subscribe).await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_psubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_cluster(SubscriptionKind::Pattern, Scenario::Subscribe).await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_unsubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_cluster(SubscriptionKind::Channel, Scenario::Unsubscribe).await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_punsubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_cluster(SubscriptionKind::Pattern, Scenario::Unsubscribe).await;
        }

        // A zero-argument unsubscribe isn't routed by a key, so it is sent to a random node that
        // might not hold the tested subscriptions, and its confirmation count can't be derived.
        // Unsubscribing with explicit arguments is routed by the first argument's slot, so it is
        // served by the same connection as the subscription command.
        //
        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_partial_unsubscribe_leaves_connection_usable_issue_2423() {
            assert_scenario_on_cluster(SubscriptionKind::Channel, Scenario::PartialUnsubscribe)
                .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_partial_punsubscribe_leaves_connection_usable_issue_2423() {
            assert_scenario_on_cluster(SubscriptionKind::Pattern, Scenario::PartialUnsubscribe)
                .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[async_test]
        async fn test_pub_sub_multi_channel_ssubscribe_sunsubscribe_issue_2423() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });
            skip_if_context_does_not_support!(ctx, REDIS_CE_7_0);

            let mut connection = ctx.async_connection().await;
            let mut request_conn = connection.clone();

            // The sharded channels share a hash tag, so they map to the same slot and node.
            let channel = "{issue-2423-shard}a";
            let channels = [channel, "{issue-2423-shard}b"];
            let stay = "{issue-2423-shard}stay";
            set_probe_key(&mut request_conn, channel).await;

            let mut command_conn = connection.clone();
            assert_requests_uncorrupted_during(
                command_conn.ssubscribe(&channels),
                &connection,
                channel,
            )
            .await;

            assert_push(
                &mut rx,
                PushKind::SSubscribe,
                vec![redis_value!(channel), redis_value!(1)],
            )
            .await;
            assert_push(
                &mut rx,
                PushKind::SSubscribe,
                vec![redis_value!(channels[1]), redis_value!(2)],
            )
            .await;

            // A sharded channel stays subscribed while the others are unsubscribed, so messages
            // are still passed.
            connection.ssubscribe(stay).await.unwrap();
            assert_push(
                &mut rx,
                PushKind::SSubscribe,
                vec![redis_value!(stay), redis_value!(3)],
            )
            .await;

            let mut command_conn = connection.clone();
            assert_requests_uncorrupted_during(
                command_conn.sunsubscribe(&channels),
                &connection,
                channel,
            )
            .await;

            // Both unsubscribe confirmations were passed to the push sender as well, and their
            // count includes the channel that stayed subscribed.
            assert_push(
                &mut rx,
                PushKind::SUnsubscribe,
                vec![redis_value!(channel), redis_value!(2)],
            )
            .await;
            assert_push(
                &mut rx,
                PushKind::SUnsubscribe,
                vec![redis_value!(channels[1]), redis_value!(1)],
            )
            .await;

            // The staying sharded channel still receives messages.
            let _: () = request_conn.spublish(stay, "banana").await.unwrap();
            assert_push(
                &mut rx,
                PushKind::SMessage,
                vec![redis_value!(stay), redis_value!("banana")],
            )
            .await;

            // The connection isn't left with unattributed confirmations, so it still works.
            assert_connection_usable(&mut connection, channel).await;
        }

        // A node sends `sunsubscribe` on its own to the clients subscribed to a shard channel when
        // the channel's slot moves away from it. The push must not be taken as the reply of a
        // command that's in flight on the subscribed connection.
        #[async_test]
        async fn test_pub_sub_sunsubscribe_from_slot_migration_is_not_a_reply() {
            if !use_protocol().supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
                builder.push_sender(tx.clone())
            });
            skip_if_context_does_not_support!(ctx, REDIS_CE_7_0);

            // The slot is moved through a separate connection, so that the push arrives while a
            // command of the subscribed connection is in flight, and not after a reply.
            let (mut connection, mut admin) = join!(ctx.async_connection(), ctx.async_connection());
            let channel = "{migrated-shard}channel";

            async fn key_slot(conn: &mut ClusterConnection, key: &str) -> u16 {
                cmd("CLUSTER")
                    .arg("KEYSLOT")
                    .arg(key)
                    .query_async(conn)
                    .await
                    .unwrap()
            }
            let slot = key_slot(&mut admin, channel).await;
            let nodes: String = cmd("CLUSTER")
                .arg("NODES")
                .query_async(&mut admin)
                .await
                .unwrap();
            // (id, route, slot ranges) for every primary.
            let primaries: Vec<(String, RoutingInfo, Vec<std::ops::RangeInclusive<u16>>)> = nodes
                .lines()
                .filter(|line| line.contains("master"))
                .map(|line| {
                    let fields: Vec<&str> = line.split(' ').collect();
                    let (addr, _cport) = fields[1].split_once('@').unwrap();
                    let (host, port) = addr.rsplit_once(':').unwrap();
                    let ranges = fields[8..]
                        .iter()
                        .map(|range| {
                            let (start, end) = range.split_once('-').unwrap_or((range, range));
                            start.parse().unwrap()..=end.parse().unwrap()
                        })
                        .collect();
                    let route = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                        host: host.to_string(),
                        port: port.parse().unwrap(),
                    });
                    (fields[0].to_string(), route, ranges)
                })
                .collect();
            let owns = |ranges: &[std::ops::RangeInclusive<u16>], slot: u16| {
                ranges.iter().any(|range| range.contains(&slot))
            };
            let (source_id, source, source_ranges) =
                primaries.iter().find(|node| owns(&node.2, slot)).unwrap();
            let (target_id, target, _) =
                primaries.iter().find(|node| !owns(&node.2, slot)).unwrap();

            // A key in another slot of the source node, which the subscribed connection blocks on.
            let mut list_key = String::new();
            for i in 0.. {
                list_key = format!("{{list-{i}}}");
                let list_slot = key_slot(&mut admin, &list_key).await;
                if list_slot != slot && owns(source_ranges, list_slot) {
                    break;
                }
            }

            connection.ssubscribe(channel).await.unwrap();
            assert_push(
                &mut rx,
                PushKind::SSubscribe,
                vec![redis_value!(channel), redis_value!(1)],
            )
            .await;

            let setslot = |state: &str, node_id: &str| {
                cmd("CLUSTER")
                    .arg("SETSLOT")
                    .arg(slot)
                    .arg(state)
                    .arg(node_id)
                    .take()
            };
            let mut blocked_conn = connection.clone();
            let blpop = cmd("BLPOP").arg(&list_key).arg(0).take();
            let blocked = blpop.query_async::<Value>(&mut blocked_conn);
            let migrate = async {
                loop {
                    let info: String = admin
                        .route_command(cmd("INFO").arg("clients").take(), source.clone())
                        .await
                        .and_then(|value| redis::from_redis_value(value).map_err(Into::into))
                        .unwrap();
                    if info.contains("blocked_clients:1") {
                        break;
                    }
                    sleep(Duration::from_millis(10).into()).await;
                }

                for (command, route) in [
                    (setslot("IMPORTING", source_id), target),
                    (setslot("MIGRATING", target_id), source),
                    // The source node sends the push to the subscribed connection here.
                    (setslot("NODE", target_id), source),
                    (setslot("NODE", target_id), target),
                ] {
                    let result = admin.route_command(command, route.clone()).await.unwrap();
                    assert_eq!(result, Value::Okay);
                }

                let _: () = admin.lpush(&list_key, "value").await.unwrap();
            };
            let (popped, ()) = join!(blocked, migrate);
            assert_eq!(
                popped.unwrap(),
                Value::Array(vec![redis_value!(list_key.as_str()), redis_value!("value")])
            );
            let result = connection
                .route_command(cmd("PING"), source.clone())
                .await
                .unwrap();
            assert_eq!(result, Value::SimpleString("PONG".to_string()));

            assert_push(
                &mut rx,
                PushKind::SUnsubscribe,
                vec![redis_value!(channel), redis_value!(0)],
            )
            .await;
        }
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    mod mtls_test {
        use crate::support::mtls_test::create_cluster_client_from_cluster;

        use super::*;

        #[async_test]
        async fn test_async_cluster_basic_cmd_with_mtls() {
            let cluster = TestClusterContext::new_with_mtls();

            let client = create_cluster_client_from_cluster(&cluster, true).unwrap();
            let mut connection = client.get_async_connection().await.unwrap();
            cmd("SET")
                .arg("test")
                .arg("test_data")
                .exec_async(&mut connection)
                .await
                .unwrap();
            let res: String = cmd("GET")
                .arg("test")
                .clone()
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(res, "test_data");
        }

        #[async_test]
        async fn test_async_cluster_should_not_connect_without_mtls_enabled() {
            let cluster = TestClusterContext::new_with_mtls();

            let client = create_cluster_client_from_cluster(&cluster, false).unwrap();
            let connection = client.get_async_connection().await;
            match cluster
                .cluster
                .servers
                .first()
                .unwrap()
                .connection_info()
                .addr()
            {
                redis::ConnectionAddr::TcpTls { .. } => {
                    if connection.is_ok() {
                        panic!(
                            "Must NOT be able to connect without client credentials if server accepts TLS"
                        );
                    }
                }
                _ => {
                    if let Err(e) = connection {
                        panic!(
                            "Must be able to connect without client credentials if server does NOT accept TLS: {e:?}"
                        );
                    }
                }
            }
        }
    }

    mod transaction {
        use std::sync::atomic::AtomicUsize;

        use futures::future::join;
        use redis::FromRedisValue;

        use super::*;

        async fn check_unwatched(con: &mut ClusterConnection) {
            let result = con
                .route_command(
                    cmd("CLIENT").arg("INFO").take(),
                    RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
                )
                .await
                .unwrap();
            let result = HashMap::<String, String>::from_redis_value_ref(&result).unwrap();
            for (_, info) in result {
                assert!(
                    // Info only contains "watch" since Redis 7.4 or valkey 8.
                    info.contains("watch=0") || !info.contains("watch"),
                    "{info}"
                );
            }
        }

        #[async_test]
        async fn test_simple_case_success() {
            let cluster = TestClusterContext::new();
            let mut con = cluster.async_connection().await;

            let res: Vec<usize> = redis::aio::transaction_async(
                con.clone(),
                &["{test}x", "{test}y"],
                |mut con, mut pipe| async move {
                    pipe.set("{test}x", 42)
                        .ignore()
                        .set("{test}y", 21)
                        .ignore()
                        .get("{test}x")
                        .get("{test}y")
                        .query_async(&mut con)
                        .await
                },
            )
            .await
            .unwrap();

            assert_eq!(&res, &[42, 21]);
            check_unwatched(&mut con).await;
        }

        #[async_test]
        async fn test_transaction_should_retry_on_watch() {
            let cluster = TestClusterContext::new();
            let con1 = cluster.async_connection().await;
            let mut con2 = cluster.async_connection().await;

            let attempts = Arc::new(AtomicUsize::new(0));
            let transaction_started = Arc::new(tokio::sync::Notify::new());
            let transaction_started_clone = transaction_started.clone();
            let interfering_value_sent = Arc::new(tokio::sync::Notify::new());
            let interfering_value_sent_clone = interfering_value_sent.clone();

            let res: Vec<usize> = join(
                redis::aio::transaction_async(
                    con1.clone(),
                    &["{test}x", "{test}y"],
                    |mut con, mut pipe| {
                        let attempts = attempts.clone();
                        let transaction_started = transaction_started_clone.clone();
                        let interfering_value_sent = interfering_value_sent_clone.clone();
                        async move {
                            transaction_started.notify_one();
                            interfering_value_sent.notified().await;
                            let res = attempts.fetch_add(1, Ordering::Relaxed);

                            pipe.set("{test}x", res)
                                .ignore()
                                .get("{test}x")
                                .query_async(&mut con)
                                .await
                        }
                    },
                ),
                async move {
                    transaction_started.notified().await;
                    () = con2.set("{test}x", "interfering_value").await.unwrap();
                    interfering_value_sent.notify_one();
                    // we do this again, in order to let the next transaction pass
                    interfering_value_sent.notify_one();
                },
            )
            .await
            .0
            .unwrap();

            assert_eq!(&res, &[1]);
            check_unwatched(&mut con1.clone()).await;
        }

        #[async_test]
        async fn test_transaction_should_retry_on_none_from_closure() {
            let cluster = TestClusterContext::new();
            let con = cluster.async_connection().await;

            let attempts = Arc::new(AtomicUsize::new(0));

            let res: Vec<usize> = redis::aio::transaction_async(
                con.clone(),
                &["{test}x", "{test}y"],
                |_con, _pipe| {
                    let attempts = attempts.clone();
                    async move {
                        let res = attempts.fetch_add(1, Ordering::Relaxed);

                        if res > 1 {
                            return Ok(Some(vec![res]));
                        }

                        Ok(None)
                    }
                },
            )
            .await
            .unwrap();

            assert_eq!(&res, &[2]);
            check_unwatched(&mut con.clone()).await;
        }

        #[async_test]
        async fn test_transaction_abort_if_internal_function_returns_error() {
            let cluster = TestClusterContext::new();
            let con = cluster.async_connection().await;
            let attempts = Arc::new(AtomicUsize::new(0));

            let res = redis::aio::transaction_async::<_, _, (), _, _>(
                con.clone(),
                &["z"],
                |_con, _pipe| {
                    let attempts = attempts.clone();
                    async move {
                        let curr_attempts = attempts.fetch_add(1, Ordering::SeqCst);

                        if curr_attempts > 1 {
                            return Err(redis::RedisError::from((
                                redis::ErrorKind::Io,
                                "Internal error",
                            )));
                        }

                        // this triggers a retry of the transaction
                        Ok(None)
                    }
                },
            )
            .await
            .unwrap_err();

            assert_eq!(
                res,
                redis::RedisError::from((redis::ErrorKind::Io, "Internal error",))
            );
            assert_eq!(attempts.load(Ordering::SeqCst), 3);
            check_unwatched(&mut con.clone()).await;
        }
    }

    fn nested_redirect_cluster_slots(name: &str, primary_port: u16) -> Value {
        Value::Array(vec![Value::Array(vec![
            Value::Int(0),
            Value::Int(16383),
            Value::Array(vec![
                Value::BulkString(name.as_bytes().to_vec()),
                Value::Int(primary_port as i64),
            ]),
        ])])
    }

    #[test]
    fn nested_redirects_are_fully_reset_before_slot_refresh_retry() {
        let name = "nested_redirects_are_fully_reset_before_slot_refresh_retry";
        let refreshed = Arc::new(AtomicBool::new(false));
        let stale_route_used = Arc::new(AtomicBool::new(false));
        let refreshed_in_handler = Arc::clone(&refreshed);
        let stale_route_used_in_handler = Arc::clone(&stale_route_used);

        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(4),
            name,
            move |cmd, port| {
                if is_connection_check(cmd) {
                    return Err(Ok(Value::SimpleString("OK".into())));
                }

                if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                    let primary_port = if refreshed_in_handler.load(Ordering::SeqCst) {
                        6382
                    } else {
                        6379
                    };
                    return Err(Ok(nested_redirect_cluster_slots(name, primary_port)));
                }

                if refreshed_in_handler.load(Ordering::SeqCst) && port != 6382 {
                    stale_route_used_in_handler.store(true, Ordering::SeqCst);
                    return Err(Ok(parse_redis_value(
                        b"-ERR stale redirect reused after refresh\r\n",
                    )
                    .unwrap()));
                }

                match port {
                    6379 if contains_slice(cmd, b"GET") => Err(Ok(parse_redis_value(
                        format!("-ASK 123 {name}:6380\r\n").as_bytes(),
                    )
                    .unwrap())),
                    6380 | 6381 if contains_slice(cmd, b"ASKING") => {
                        Err(Ok(Value::SimpleString("OK".into())))
                    }
                    6380 if contains_slice(cmd, b"GET") => Err(Ok(parse_redis_value(
                        format!("-ASK 123 {name}:6381\r\n").as_bytes(),
                    )
                    .unwrap())),
                    6381 if contains_slice(cmd, b"GET") => {
                        refreshed_in_handler.store(true, Ordering::SeqCst);
                        Err(Ok(parse_redis_value(
                            b"-READONLY You can't write against a read only replica.\r\n",
                        )
                        .unwrap()))
                    }
                    6382 if contains_slice(cmd, b"GET") => {
                        Err(Ok(Value::BulkString(b"ok".to_vec())))
                    }
                    _ => panic!(
                        "unexpected command on port {port}: {}",
                        String::from_utf8_lossy(cmd)
                    ),
                }
            },
        );

        let value = runtime
            .block_on(
                redis::cmd("GET")
                    .arg("key")
                    .query_async::<String>(&mut connection),
            )
            .expect("request should be rerouted through the refreshed slot map");

        assert_eq!(value, "ok");
        assert!(
            !stale_route_used.load(Ordering::SeqCst),
            "a nested redirect survived reset_routing and bypassed the refreshed slot map"
        );
    }

    #[test]
    fn test_async_cluster_runtime_refresh_sends_nothing_to_replicas() {
        let name = "test_async_cluster_runtime_refresh_sends_nothing_to_replicas";
        let replica_commands = Arc::new(atomic::AtomicUsize::new(0));
        let refreshed = AtomicBool::new(false);
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::new(name, {
            let replica_commands = replica_commands.clone();
            move |cmd: &[u8], port| {
                if port != 6379 {
                    replica_commands.fetch_add(1, Ordering::SeqCst);
                }
                // Many replicas, so that a slot query that doesn't try the primary first likely
                // goes to a replica.
                respond_startup_with_replica_using_config(
                    name,
                    cmd,
                    Some(vec![MockSlotRange {
                        primary_port: 6379,
                        replica_ports: (6380..6400).collect(),
                        slot_range: (0..16383),
                    }]),
                )?;
                if !refreshed.swap(true, Ordering::SeqCst) {
                    return Err(parse_redis_value(
                        b"-READONLY You can't write against a read only replica.\r\n",
                    ));
                }
                Err(Ok(Value::Okay))
            }
        });
        let startup_replica_commands = replica_commands.load(Ordering::SeqCst);

        let set = runtime.block_on(
            cmd("SET")
                .arg("test")
                .arg("v")
                .query_async::<Value>(&mut connection),
        );
        assert_eq!(set, Ok(Value::Okay));
        assert_eq!(
            replica_commands.load(Ordering::SeqCst),
            startup_replica_commands
        );
    }

    #[test]
    fn test_async_cluster_refresh_hands_new_and_failed_nodes_to_reconnect_loop() {
        let name = "test_async_cluster_refresh_hands_new_and_failed_nodes_to_reconnect_loop";
        let started = Arc::new(AtomicBool::new(false));
        let dialed = Arc::new(std::sync::Mutex::new(BTreeSet::new()));
        let dialed_notify = Arc::new(Notify::new());
        let refreshed = AtomicBool::new(false);
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(1)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            {
                let started = started.clone();
                let dialed = dialed.clone();
                let dialed_notify = dialed_notify.clone();
                move |cmd: &[u8], port| {
                    let started = started.load(Ordering::SeqCst);
                    // With read routing, new connections send READONLY, and checks send PING.
                    if started && contains_slice(cmd, b"READONLY") {
                        dialed.lock().unwrap().insert(port);
                        dialed_notify.notify_one();
                    }
                    // After the failover, 6379 fails its slot query and every check, and 6381
                    // joins as a replica.
                    if started
                        && port == 6379
                        && (contains_slice(cmd, b"SLOTS") || contains_slice(cmd, b"PING"))
                    {
                        return Err(Err(broken_pipe_error()));
                    }
                    let (primary_port, replica_ports) = if started {
                        (6380, vec![6379, 6381])
                    } else {
                        (6379, vec![6380])
                    };
                    respond_startup_with_replica_using_config(
                        name,
                        cmd,
                        Some(vec![MockSlotRange {
                            primary_port,
                            replica_ports,
                            slot_range: (0..16383),
                        }]),
                    )?;
                    if !refreshed.swap(true, Ordering::SeqCst) {
                        return Err(parse_redis_value(
                            b"-READONLY You can't write against a read only replica.\r\n",
                        ));
                    }
                    Err(Ok(Value::BulkString(port.to_string().into_bytes())))
                }
            },
        );
        started.store(true, Ordering::SeqCst);

        let write = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                let write = cmd("SET")
                    .arg("test")
                    .arg("v")
                    .query_async::<String>(&mut connection)
                    .await;
                // Nothing is sent to 6379 or 6381 from here on, so only `reconnect_loop` can
                // dial them.
                while dialed.lock().unwrap().len() < 2 {
                    dialed_notify.notified().await;
                }
                write
            })
            .await
            .unwrap()
        });
        assert_eq!(write, Ok("6380".to_string()));
        assert_eq!(*dialed.lock().unwrap(), BTreeSet::from([6379, 6381]));
    }

    #[test]
    fn test_async_cluster_runtime_refresh_does_not_redial_a_dead_primary() {
        let name = "test_async_cluster_runtime_refresh_does_not_redial_a_dead_primary";
        // Never released, so a refresh that dials 6380 never finishes.
        let (_release_dial, dial_held) = watch::channel(false);
        let started = Arc::new(AtomicBool::new(false));
        let refreshed = AtomicBool::new(false);
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .retries(1)
                .read_routing_strategy(RandomReplicaStrategy::new()),
            name,
            {
                let started = started.clone();
                move |cmd: &[u8], port| {
                    let started = started.load(Ordering::SeqCst);
                    if started && port == 6380 {
                        return Err(Err(broken_pipe_error()));
                    }
                    respond_startup_two_nodes(name, cmd)?;
                    if started && !refreshed.swap(true, Ordering::SeqCst) {
                        return Err(parse_redis_value(
                            b"-READONLY You can't write against a read only replica.\r\n",
                        ));
                    }
                    Err(Ok(Value::Okay))
                }
            },
        );
        started.store(true, Ordering::SeqCst);
        // With read routing, new connections send READONLY, and checks send PING.
        add_mock_hold(name, move |cmd, port| {
            (port == 6380 && contains_slice(cmd, b"READONLY")).then(|| dial_held.clone())
        });

        // 6379 serves {bar}. Its READONLY reply starts a refresh, which the retry waits for.
        let set = runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(5),
                cmd("SET")
                    .arg("{bar}")
                    .arg("v")
                    .query_async::<Value>(&mut connection),
            )
            .await
            .unwrap()
        });
        assert_eq!(set, Ok(Value::Okay));
    }

    #[test]
    fn test_async_cluster_refresh_keeps_the_connection_reconnect_loop_installed() {
        let name = "test_async_cluster_refresh_keeps_the_connection_reconnect_loop_installed";
        // The replies to connection checks are held, so that the refresh starts while
        // `reconnect_loop` is repairing 6380, and finishes after the repaired connection is in.
        let (release_6380, held_6380) = watch::channel(false);
        let (release_6379, held_6379) = watch::channel(false);
        let started = Arc::new(AtomicBool::new(false));
        let checks_6380 = Arc::new(atomic::AtomicUsize::new(0));
        let broke_6380 = AtomicBool::new(false);
        let refreshed = AtomicBool::new(false);
        let MockEnv {
            runtime,
            async_connection: mut connection,
            handler: _handler,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(1),
            name,
            {
                let started = started.clone();
                let checks_6380 = checks_6380.clone();
                move |cmd: &[u8], port| {
                    if started.load(Ordering::SeqCst) {
                        match (is_connection_check(cmd), port) {
                            // The refresh has chosen the nodes it checks.
                            (true, 6379) => {
                                release_6380.send_replace(true);
                            }
                            (true, _) => {
                                if checks_6380.fetch_add(1, Ordering::SeqCst) == 0 {
                                    return Err(Err(broken_pipe_error()));
                                }
                                // `reconnect_loop` installs the connection in the same poll that
                                // gets this reply, so before the refresh is polled again.
                                release_6379.send_replace(true);
                            }
                            (false, 6380) if !broke_6380.swap(true, Ordering::SeqCst) => {
                                return Err(Err(broken_pipe_error()));
                            }
                            _ => {}
                        }
                    }
                    respond_startup_two_nodes(name, cmd)?;
                    if port == 6379
                        && contains_slice(cmd, b"SET")
                        && !refreshed.swap(true, Ordering::SeqCst)
                    {
                        return Err(parse_redis_value(
                            b"-READONLY You can't write against a read only replica.\r\n",
                        ));
                    }
                    Err(Ok(Value::BulkString(port.to_string().into_bytes())))
                }
            },
        );
        started.store(true, Ordering::SeqCst);
        add_mock_hold(name, move |cmd, port| {
            let held = if port == 6380 { &held_6380 } else { &held_6379 };
            is_connection_check(cmd).then(|| held.clone())
        });

        let (fallback, set, repaired) = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                // The IO error starts `reconnect_loop(6380)`, and the retry falls back to 6379.
                let fallback = cmd("GET")
                    .arg("{foo}")
                    .query_async::<String>(&mut connection)
                    .await;
                let set = cmd("SET")
                    .arg("{bar}")
                    .arg("v")
                    .query_async::<String>(&mut connection)
                    .await;
                let repaired = cmd("GET")
                    .arg("{foo}")
                    .query_async::<String>(&mut connection)
                    .await;
                (fallback, set, repaired)
            })
            .await
            .unwrap()
        });
        assert_eq!(fallback, Ok("6379".to_string()));
        assert_eq!(set, Ok("6379".to_string()));
        assert_eq!(repaired, Ok("6380".to_string()));
        assert_eq!(checks_6380.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_async_cluster_late_replies_from_before_a_refresh_do_not_refresh_again() {
        let name = "test_async_cluster_late_replies_from_before_a_refresh_do_not_refresh_again";
        let slot_refreshes = Arc::new(atomic::AtomicUsize::new(0));
        let slot_refreshes_handler = slot_refreshes.clone();
        let held_moved = Arc::new(AtomicBool::new(false));
        let held_readonly = Arc::new(AtomicBool::new(false));
        let refreshed = Arc::new(AtomicBool::new(false));
        let MockEnv {
            async_connection: connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(3),
            name,
            move |cmd: &[u8], _port| {
                if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                    slot_refreshes_handler.fetch_add(1, Ordering::SeqCst);
                }
                respond_startup_two_nodes(name, cmd)?;
                if contains_slice(cmd, b"{bar}moved") && !held_moved.swap(true, Ordering::SeqCst) {
                    return Err(parse_redis_value(
                        format!("-MOVED 5061 {name}:6379\r\n").as_bytes(),
                    ));
                }
                let readonly = || {
                    Err(parse_redis_value(
                        b"-READONLY You can't write against a read only replica.\r\n",
                    ))
                };
                if contains_slice(cmd, b"{bar}readonly")
                    && !held_readonly.swap(true, Ordering::SeqCst)
                {
                    return readonly();
                }
                if contains_slice(cmd, b"{bar}refresh") && !refreshed.swap(true, Ordering::SeqCst) {
                    return readonly();
                }
                Err(Ok(Value::Okay))
            },
        );
        // The first MOVED and READONLY replies arrive after the refresh started by `{bar}refresh`
        // has finished.
        let held = Arc::new(atomic::AtomicUsize::new(0));
        add_mock_delay(name, move |cmd, _| {
            if (contains_slice(cmd, b"{bar}moved") || contains_slice(cmd, b"{bar}readonly"))
                && held.fetch_add(1, Ordering::SeqCst) < 2
            {
                Duration::from_millis(100)
            } else {
                Duration::ZERO
            }
        });
        let startup_refreshes = slot_refreshes.load(Ordering::SeqCst);

        let mut moved_conn = connection.clone();
        let mut readonly_conn = connection.clone();
        let mut refresh_conn = connection.clone();
        let mut after_conn = connection;
        let (moved, readonly, refresh, after) = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                let (moved, readonly, refresh) = join!(
                    async {
                        cmd("GET")
                            .arg("{bar}moved")
                            .query_async::<Value>(&mut moved_conn)
                            .await
                    },
                    async {
                        cmd("GET")
                            .arg("{bar}readonly")
                            .query_async::<Value>(&mut readonly_conn)
                            .await
                    },
                    async {
                        cmd("SET")
                            .arg("{bar}refresh")
                            .arg("v")
                            .query_async::<Value>(&mut refresh_conn)
                            .await
                    },
                );
                // A refresh started by the late replies would hold this request until it finished.
                let after = cmd("GET")
                    .arg("{bar}after")
                    .query_async::<Value>(&mut after_conn)
                    .await;
                (moved, readonly, refresh, after)
            })
            .await
            .unwrap()
        });
        assert_eq!(moved, Ok(Value::Okay));
        assert_eq!(readonly, Ok(Value::Okay));
        assert_eq!(refresh, Ok(Value::Okay));
        assert_eq!(after, Ok(Value::Okay));
        assert_eq!(slot_refreshes.load(Ordering::SeqCst) - startup_refreshes, 1);
    }

    #[test]
    fn test_async_cluster_reconnect_does_not_restore_a_node_that_left_the_topology() {
        let name = "test_async_cluster_reconnect_does_not_restore_a_node_that_left_the_topology";
        let left_topology = Arc::new(AtomicBool::new(false));
        let left_topology_handler = left_topology.clone();
        let broke = AtomicBool::new(false);
        let moved = AtomicBool::new(false);
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::new(name, move |cmd: &[u8], port| {
            if left_topology_handler.load(Ordering::SeqCst) {
                respond_startup(name, cmd)?;
            }
            respond_startup_two_nodes(name, cmd)?;
            if port == 6380 && contains_slice(cmd, b"{foo}") && !broke.swap(true, Ordering::SeqCst)
            {
                return Err(Err(broken_pipe_error()));
            }
            if contains_slice(cmd, b"{bar}") && !moved.swap(true, Ordering::SeqCst) {
                return Err(parse_redis_value(
                    format!("-MOVED 5061 {name}:6379\r\n").as_bytes(),
                ));
            }
            Err(Ok(Value::Int(port.into())))
        });
        // The reconnect to 6380 is still checking its connection when the refresh drops 6380.
        let (release, held) = watch::channel(false);
        let check_held = Arc::new(Notify::new());
        let check_held_mock = check_held.clone();
        add_mock_hold(name, move |cmd, port| {
            (port == 6380 && is_connection_check(cmd)).then(|| {
                check_held_mock.notify_one();
                held.clone()
            })
        });

        let ports = runtime.block_on(async {
            cmd("GET")
                .arg("{foo}")
                .query_async::<Value>(&mut connection)
                .await
                .unwrap();
            check_held.notified().await;
            left_topology.store(true, Ordering::SeqCst);
            cmd("GET")
                .arg("{bar}")
                .query_async::<Value>(&mut connection)
                .await
                .unwrap();
            // New requests are dispatched only once the refresh has completed.
            cmd("GET")
                .arg("{bar}")
                .query_async::<Value>(&mut connection)
                .await
                .unwrap();
            // The connection polls the reconnect, which now finishes, before it routes these.
            release.send(true).unwrap();

            // Each of these picks a node at random, so a restored 6380 shows up in about half.
            let mut ports = Vec::new();
            for _ in 0..20 {
                ports.push(
                    connection
                        .route_command(
                            cmd("ECHO").arg("random").clone(),
                            RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random),
                        )
                        .await
                        .unwrap(),
                );
            }
            ports
        });
        assert_eq!(ports, vec![Value::Int(6379); 20]);
    }

    #[test]
    fn test_async_cluster_reconnect_out_of_attempts_keeps_a_connection_a_redirect_installed() {
        let name =
            "test_async_cluster_reconnect_out_of_attempts_keeps_a_connection_a_redirect_installed";
        let broke = AtomicBool::new(false);
        let failed_checks = AtomicU32::new(0);
        let asked = AtomicBool::new(false);
        let MockEnv {
            async_connection: mut connection,
            handler: _handler,
            runtime,
            ..
        } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")])
                .max_connection_attempts(NonZeroUsize::new(1).unwrap()),
            name,
            move |cmd: &[u8], port| {
                // The reconnect's only attempt fails: both the old and the new connection's checks.
                if port == 6380
                    && is_connection_check(cmd)
                    && broke.load(Ordering::SeqCst)
                    && failed_checks.fetch_add(1, Ordering::SeqCst) < 2
                {
                    return Err(Err(broken_pipe_error()));
                }
                respond_startup_two_nodes(name, cmd)?;
                if port == 6380
                    && contains_slice(cmd, b"{foo}")
                    && !broke.swap(true, Ordering::SeqCst)
                {
                    return Err(Err(broken_pipe_error()));
                }
                if port == 6379
                    && contains_slice(cmd, b"{bar}")
                    && !asked.swap(true, Ordering::SeqCst)
                {
                    return Err(parse_redis_value(
                        format!("-ASK 5061 {name}:6380\r\n").as_bytes(),
                    ));
                }
                Err(Ok(Value::Int(port.into())))
            },
        );
        // The ASK below connects to 6380 while the reconnect's new connection is being checked.
        let (release, held) = watch::channel(false);
        let check_held = Arc::new(Notify::new());
        let check_held_mock = check_held.clone();
        let checks = AtomicU32::new(0);
        add_mock_hold(name, move |cmd, port| {
            (port == 6380 && is_connection_check(cmd) && checks.fetch_add(1, Ordering::SeqCst) == 1)
                .then(|| {
                    check_held_mock.notify_one();
                    held.clone()
                })
        });

        let (asked, after) = runtime.block_on(async {
            cmd("GET")
                .arg("{foo}")
                .query_async::<Value>(&mut connection)
                .await
                .unwrap();
            check_held.notified().await;
            let asked = cmd("GET")
                .arg("{bar}")
                .query_async::<Value>(&mut connection)
                .await;
            release.send(true).unwrap();
            // The failed attempt is followed by a 50 ms backoff, and only then does the loop give up.
            tokio::time::sleep(Duration::from_millis(200)).await;
            let after = cmd("GET")
                .arg("{foo}")
                .query_async::<Value>(&mut connection)
                .await;
            (asked, after)
        });
        assert_eq!(asked, Ok(Value::Int(6380)));
        assert_eq!(after, Ok(Value::Int(6380)));
    }
}
