#![cfg(feature = "cluster")]
#[macro_use]
mod support;

#[cfg(test)]
mod cluster {
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    use redis_test::cluster::ClusterType;
    #[cfg(feature = "tls-rustls")]
    use redis_test::utils::load_certs_from_file;
    use std::collections::HashMap;
    use std::sync::{
        Arc,
        atomic::{self, AtomicI32, Ordering},
    };

    use crate::support::*;
    use redis::{
        Commands, ConnectionLike, ErrorKind, RedisError, ServerErrorKind, Value,
        cluster::{ClusterClient, ClusterConnection, cluster_pipe},
        cluster_read_routing::{RandomReplicaStrategy, RoundRobinReplicaStrategy},
        cluster_routing::{
            MultiSlotArgPattern, MultipleNodeRoutingInfo, Route, RoutingInfo,
            SingleNodeRoutingInfo, SlotAddr,
        },
        cmd, from_redis_value, parse_redis_value,
    };
    use redis_test::cluster::{RedisCluster, RedisClusterConfiguration};
    use redis_test::server::use_protocol;
    use redis_test::{VALKEY_9_0, redis_value, run_test_if_version_supported};
    use std::assert_matches;

    fn smoke_test_connection(mut con: ClusterConnection) {
        redis::cmd("SET")
            .arg("{x}key1")
            .arg(b"foo")
            .exec(&mut con)
            .unwrap();
        redis::cmd("SET")
            .arg(&["{x}key2", "bar"])
            .exec(&mut con)
            .unwrap();

        assert_eq!(
            redis::cmd("MGET")
                .arg(&["{x}key1", "{x}key2"])
                .query(&mut con),
            Ok(("foo".to_string(), b"bar".to_vec()))
        );
    }

    #[test]
    fn test_cluster_basics() {
        let cluster = TestClusterContext::new();
        smoke_test_connection(cluster.connection());
    }

    #[test]
    fn test_multi_slot_mget_follows_moved_slot() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();
        con.set::<_, _, ()>("bar", "present").unwrap();

        // Leave the client's slot map stale for foo, but not for bar.
        cluster.move_key_slot("foo");
        let values: Vec<Option<String>> = cmd("MGET")
            .arg(&["bar", "foo", "bar"])
            .query(&mut con)
            .unwrap();
        assert_eq!(
            values,
            [Some("present".into()), None, Some("present".into())]
        );

        // There are two requested slots, hence exactly two accepted MGETs.
        // Redis counts MOVED rejections separately from executed commands.
        let calls: usize = cluster
            .cluster
            .iter_servers()
            .map(|server| {
                let mut con = cluster.build_single_client_connection(server).unwrap();
                let info: redis::InfoDict =
                    cmd("INFO").arg("commandstats").query(&mut con).unwrap();
                info.get::<String>("cmdstat_mget").map_or(0, |stats| {
                    let (calls, _) = stats.split_once(',').unwrap();
                    calls
                        .strip_prefix("calls=")
                        .unwrap()
                        .parse::<usize>()
                        .unwrap()
                })
            })
            .sum();
        assert_eq!(calls, 2);
    }

    #[test]
    fn test_multi_slot_del_follows_ask() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();
        con.set::<_, _, ()>("bar", "present").unwrap();
        cluster.start_key_slot_migration("foo");

        let deleted: usize = cmd("DEL").arg(&["bar", "foo"]).query(&mut con).unwrap();
        assert_eq!(deleted, 1);
        assert!(!con.exists::<_, bool>("bar").unwrap());
    }

    #[test]
    fn test_multi_slot_del_does_not_retry_an_ambiguous_write() {
        let name = "multi_slot_del_ambiguous_write";
        let seen = Arc::new([AtomicI32::new(0), AtomicI32::new(0)]);
        let attempts = seen.clone();
        let MockEnv { mut connection, .. } = MockEnv::new(name, move |cmd, port| {
            respond_startup_two_nodes(name, cmd)?;
            assert!(contains_slice(cmd, b"DEL"));
            let index = usize::from(port != 6379);
            attempts[index].fetch_add(1, Ordering::SeqCst);
            if index == 0 {
                Err(Err(std::io::Error::from(
                    std::io::ErrorKind::ConnectionReset,
                )
                .into()))
            } else {
                Err(Ok(Value::Int(1)))
            }
        });
        let err = cmd("DEL")
            .arg(&["test", "{foo}test"])
            .query::<usize>(&mut connection)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Io);
        assert_eq!(seen.each_ref().map(|n| n.load(Ordering::SeqCst)), [1, 1]);
    }

    #[test]
    fn test_multi_slot_does_not_guess_an_unmapped_destination() {
        let name = "multi_slot_unmapped_destination";
        let MockEnv { mut connection, .. } = MockEnv::new(name, move |cmd, _| {
            respond_startup_with_replica_using_config(
                name,
                cmd,
                Some(vec![MockSlotRange {
                    primary_port: 6379,
                    replica_ports: vec![],
                    slot_range: 0..8191,
                }]),
            )?;
            assert!(!contains_slice(cmd, b"foo")); // slot 12182 is not covered
            Err(Ok(Value::Int(1)))
        });
        let err = cmd("DEL")
            .arg(&["test", "foo"])
            .query::<usize>(&mut connection)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Io);
    }

    #[test]
    fn test_multi_slot_exhausted_redirect_keeps_special_reply() {
        let name = "multi_slot_exhausted_redirect";
        let attempts = Arc::new(AtomicI32::new(0));
        let rejected = attempts.clone();
        let MockEnv { mut connection, .. } = MockEnv::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{name}")]).retries(1),
            name,
            move |cmd, port| {
                respond_startup_two_nodes(name, cmd)?;
                if contains_slice(cmd, b"ASKING") {
                    return Err(Ok(Value::Okay));
                }
                if contains_slice(cmd, b"DEL") && port == 6379 {
                    rejected.fetch_add(1, Ordering::SeqCst);
                    return Err(parse_redis_value(
                        format!("-ASK 6918 {name}:6379\r\n").as_bytes(),
                    ));
                }
                Err(Ok(Value::Int(1)))
            },
        );
        let mut command = cmd("DEL");
        command.arg(&["test", "{foo}test"]);
        let routes = MultipleNodeRoutingInfo::MultiSlot((
            vec![
                (Route::new(6918, SlotAddr::Master), vec![0]),
                (Route::new(12182, SlotAddr::Master), vec![1]),
            ],
            MultiSlotArgPattern::KeysOnly,
        ));
        let Value::Map(replies) = connection
            .route_command(&command, RoutingInfo::MultiNode((routes, None)))
            .unwrap()
        else {
            panic!("expected an address-keyed map")
        };
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(replies.len(), 2);
        let redirect = parse_redis_value(format!("-ASK 6918 {name}:6379\r\n").as_bytes()).unwrap();
        assert!(replies.contains(&(
            Value::BulkString(format!("{name}:6379").into_bytes()),
            redirect
        )));
        assert!(replies.contains(&(
            Value::BulkString(format!("{name}:6380").into_bytes()),
            Value::Int(1)
        )));
    }

    #[test]
    fn test_cluster_transaction_follows_moved_slot() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();
        cluster.move_key_slot("foo");

        let packed_transaction = redis::pipe()
            .atomic()
            .set("foo", b"bar")
            .expire("foo", 10)
            .get_packed_pipeline();

        let result = con.req_packed_commands(&packed_transaction, 3, 1).unwrap();

        assert_eq!(result, vec![Value::Array(vec![Value::Okay, Value::Int(1)])]);
    }

    #[test]
    fn test_cluster_transaction_follows_ask_redirect() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();
        cluster.start_key_slot_migration("foo");

        let packed_transaction = redis::pipe()
            .atomic()
            .set("foo", b"bar")
            .expire("foo", 10)
            .get_packed_pipeline();

        let result = con.req_packed_commands(&packed_transaction, 3, 1).unwrap();

        assert_eq!(result, vec![Value::Array(vec![Value::Okay, Value::Int(1)])]);
    }

    #[test]
    fn test_cluster_numbered_database() {
        run_test_if_version_supported!(VALKEY_9_0);

        let cluster = TestClusterContext::new_with_config_and_builder(
            RedisClusterConfiguration::default()
                .cluster_databases(16)
                .insecure_tls(),
            |builder| builder.database_id(4),
        );

        let mut con = cluster.connection();

        assert_all_nodes_on_db(&mut con, 4);

        // Terminate the connections, verify that on reconnect we are still on db4.
        con.route_command(
            &redis::cmd("QUIT"),
            RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
        )
        .unwrap();

        assert_all_nodes_on_db(&mut con, 4);
    }

    fn assert_all_nodes_on_db(con: &mut ClusterConnection, expected_db: u32) {
        let cmd = redis::cmd("CLIENT").arg("INFO").take();
        let value = con
            .route_command(
                &cmd,
                RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
            )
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

    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    #[test]
    fn test_default_reject_invalid_hostnames() {
        if ClusterType::get_intended() != ClusterType::TcpTls {
            // Only TLS causes invalid certificates to be rejected as desired.
            return;
        }

        let cluster = TestClusterContext::new_with_config(
            RedisClusterConfiguration::default()
                .insecure_tls()
                .certs_without_ip_alts(),
        );
        assert!(cluster.client.get_connection().is_err());
    }

    #[cfg(any(feature = "tls-rustls-insecure", feature = "tls-native-tls"))]
    #[test]
    fn test_danger_accept_invalid_hostnames() {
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

        smoke_test_connection(cluster.connection());
    }

    #[test]
    fn test_cluster_with_username_and_password() {
        let cluster = TestClusterContext::new_with_cluster_client_builder(|builder| {
            builder
                .username(RedisCluster::username())
                .password(RedisCluster::password())
        });
        cluster.disable_default_user();

        smoke_test_connection(cluster.connection());
    }

    #[test]
    fn test_cluster_with_bad_password() {
        let cluster = TestClusterContext::new_with_cluster_client_builder(|builder| {
            builder
                .username(RedisCluster::username())
                .password("not the right password")
        });
        assert!(cluster.client.get_connection().is_err());
    }

    #[test]
    fn test_cluster_read_from_replicas() {
        let cluster = TestClusterContext::new_with_config_and_builder(
            RedisClusterConfiguration::single_replica_config(),
            |builder| builder.read_routing_strategy(RandomReplicaStrategy::new()),
        );
        let mut con = cluster.connection();

        // Write commands would go to the primary nodes
        redis::cmd("SET")
            .arg("{x}key1")
            .arg(b"foo")
            .exec(&mut con)
            .unwrap();
        redis::cmd("SET")
            .arg(&["{x}key2", "bar"])
            .exec(&mut con)
            .unwrap();

        // Read commands would go to the replica nodes
        assert_eq!(
            redis::cmd("MGET")
                .arg(&["{x}key1", "{x}key2"])
                .query(&mut con),
            Ok(("foo".to_string(), b"bar".to_vec()))
        );
    }

    #[test]
    fn test_cluster_eval() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();

        let rv = redis::cmd("EVAL")
            .arg(
                r#"
            redis.call("SET", KEYS[1], "1");
            redis.call("SET", KEYS[2], "2");
            return redis.call("MGET", KEYS[1], KEYS[2]);
        "#,
            )
            .arg("2")
            .arg("{x}a")
            .arg("{x}b")
            .query(&mut con);

        assert_eq!(rv, Ok(("1".to_string(), "2".to_string())));
    }

    #[test]
    fn test_cluster_resp3() {
        if !use_protocol().supports_resp3() {
            return;
        }
        let cluster = TestClusterContext::new();

        let mut connection = cluster.connection();

        let _: () = connection.hset("hash", "foo", "baz").unwrap();
        let _: () = connection.hset("hash", "bar", "foobar").unwrap();
        let result: Value = connection.hgetall("hash").unwrap();

        assert_eq!(result, redis_value!({"foo": "baz", "bar": "foobar"}));
    }

    #[test]
    fn test_cluster_multi_shard_commands() {
        let cluster = TestClusterContext::new();

        let mut connection = cluster.connection();

        let res: String = connection
            .mset(&[("foo", "bar"), ("bar", "foo"), ("baz", "bazz")])
            .unwrap();
        assert_eq!(res, "OK");
        let res: Vec<String> = connection.mget(&["baz", "foo", "bar"]).unwrap();
        assert_eq!(res, vec!["bazz", "bar", "foo"]);
    }

    #[test]
    #[cfg(feature = "script")]
    fn test_cluster_script() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();

        let script = redis::Script::new(
            r#"
        redis.call("SET", KEYS[1], "1");
        redis.call("SET", KEYS[2], "2");
        return redis.call("MGET", KEYS[1], KEYS[2]);
    "#,
        );

        let rv = script.key("{x}a").key("{x}b").invoke(&mut con);
        assert_eq!(rv, Ok(("1".to_string(), "2".to_string())));
    }

    #[test]
    fn test_cluster_pipeline() {
        let cluster = TestClusterContext::new();
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();

        let resp = cluster_pipe()
            .cmd("SET")
            .arg("key_1")
            .arg(42)
            .query::<Vec<String>>(&mut con)
            .unwrap();

        assert_eq!(resp, vec!["OK".to_string()]);
    }

    #[test]
    fn test_cluster_pipeline_multiple_keys() {
        use redis::FromRedisValue;
        let cluster = TestClusterContext::new();
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();

        let resp = cluster_pipe()
            .cmd("HSET")
            .arg("hash_1")
            .arg("key_1")
            .arg("value_1")
            .cmd("ZADD")
            .arg("zset")
            .arg(1)
            .arg("zvalue_2")
            .query::<Vec<i64>>(&mut con)
            .unwrap();

        assert_eq!(resp, vec![1i64, 1i64]);

        let resp = cluster_pipe()
            .cmd("HGET")
            .arg("hash_1")
            .arg("key_1")
            .cmd("ZCARD")
            .arg("zset")
            .query::<Vec<redis::Value>>(&mut con)
            .unwrap();

        let resp_1: String = FromRedisValue::from_redis_value_ref(&resp[0]).unwrap();
        assert_eq!(resp_1, "value_1".to_string());

        let resp_2: usize = FromRedisValue::from_redis_value_ref(&resp[1]).unwrap();
        assert_eq!(resp_2, 1);
    }

    #[test]
    fn test_cluster_pipeline_invalid_command() {
        let cluster = TestClusterContext::new();
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();

        let err = cluster_pipe()
            .cmd("SET")
            .arg("foo")
            .arg(42)
            .ignore()
            .cmd("SCRIPT")
            .arg("kill")
            .exec(&mut con)
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            "This command cannot be safely routed in cluster mode - Client: Command 'SCRIPT KILL' can't be executed in a cluster pipeline."
        );

        let err = cluster_pipe().keys("*").exec(&mut con).unwrap_err();

        assert_eq!(
            err.to_string(),
            "This command cannot be safely routed in cluster mode - Client: Command 'KEYS' can't be executed in a cluster pipeline."
        );
    }

    #[test]
    fn test_cluster_pipeline_command_ordering() {
        let cluster = TestClusterContext::new();
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();
        let mut pipe = cluster_pipe();

        let mut queries = Vec::new();
        let mut expected = Vec::new();
        for i in 0..100 {
            queries.push(format!("foo{i}"));
            expected.push(format!("bar{i}"));
            pipe.set(&queries[i], &expected[i]).ignore();
        }
        pipe.exec(&mut con).unwrap();

        pipe.clear();
        for q in &queries {
            pipe.get(q);
        }

        let got = pipe.query::<Vec<String>>(&mut con).unwrap();
        assert_eq!(got, expected);
    }

    #[test]
    fn test_cluster_pipeline_does_not_read_replies_from_a_new_connection() {
        use redis::cluster_routing::{Route, SlotAddr};
        use std::time::{Duration, Instant};

        // Without a response timeout, reading from a new connection would block forever.
        let cluster = TestClusterContext::new_with_cluster_client_builder(|builder| {
            builder.response_timeout(Duration::from_secs(5))
        });
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();

        // Both keys are on the same node, so the pipeline reads two replies from its connection.
        let keys = ["{a}1", "{a}2"];
        for key in keys {
            con.set::<_, _, ()>(key, key).unwrap();
        }
        let slot: u16 = cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(keys[0])
            .query(&mut con)
            .unwrap();
        // The server closes the connection, so the pipeline's first read hits EOF.
        con.route_command(
            &cmd("QUIT"),
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route::new(
                slot,
                SlotAddr::Master,
            ))),
        )
        .unwrap();

        let mut pipe = cluster_pipe();
        for key in keys {
            pipe.get(key);
        }
        let start = Instant::now();
        let err = pipe.query::<Vec<String>>(&mut con).unwrap_err();
        assert!(!err.is_timeout(), "{err}");
        assert!(start.elapsed() < Duration::from_secs(5));

        // The connection is reopened on next use.
        for key in keys {
            let value: String = con.get(key).unwrap();
            assert_eq!(value, key);
        }
    }

    #[test]
    fn test_cluster_pipeline_failing_on_a_node_does_not_leave_replies_on_other_nodes() {
        let mut cluster = TestClusterContext::new();
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();

        // Find two hash tags that live on different nodes.
        let node_of = |cluster: &TestClusterContext, key: &str| {
            cluster
                .cluster
                .iter_servers()
                .position(|server| {
                    let mut node = cluster.build_single_client_connection(server).unwrap();
                    // The other nodes answer with MOVED.
                    node.exists::<_, bool>(key).unwrap_or(false)
                })
                .unwrap()
        };
        let mut tags: Vec<(String, usize)> = Vec::new();
        for tag in ["a", "b", "c", "d", "e", "f", "g", "h"] {
            for suffix in ["value", "pipeline"] {
                let key = format!("{{{tag}}}{suffix}");
                con.set::<_, _, ()>(&key, &key).unwrap();
            }
            let node = node_of(&cluster, &format!("{{{tag}}}value"));
            tags.push((tag.to_string(), node));
        }
        let (live_tag, live_node) = tags[0].clone();
        let (dead_tag, dead_node) = tags
            .iter()
            .find(|(_, node)| *node != live_node)
            .unwrap()
            .clone();
        let live_key = format!("{{{live_tag}}}value");
        let live_pipeline_key = format!("{{{live_tag}}}pipeline");
        let dead_key = format!("{{{dead_tag}}}value");

        let live_slot: u16 = cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(&live_key)
            .query(&mut con)
            .unwrap();
        let live_route = RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route::new(
            live_slot,
            SlotAddr::Master,
        )));
        let live_client_id = |con: &mut ClusterConnection| -> i64 {
            let value = con
                .route_command(cmd("CLIENT").arg("ID"), live_route.clone())
                .unwrap();
            from_redis_value(value).unwrap()
        };
        let client_id = live_client_id(&mut con);

        cluster.cluster.servers[dead_node].stop();

        // The pipeline writes to the nodes in no fixed order. Whenever the live node comes first,
        // its connection has been written to when the pipeline fails on the stopped node (its
        // write fails, or reconnecting to it does). The next command on the live node must not
        // read the pipeline's reply as its own.
        for _ in 0..20 {
            let mut pipe = cluster_pipe();
            pipe.get(&live_pipeline_key).get(&dead_key);
            pipe.query::<Vec<String>>(&mut con).unwrap_err();

            // The pipeline's replies were read from the live node, so its connection was left in
            // sync and kept, rather than dropped and reconnected on the next command.
            assert_eq!(live_client_id(&mut con), client_id);

            let value: String = con.get(&live_key).unwrap();
            assert_eq!(value, live_key);
        }
    }

    #[test]
    #[ignore] // Flaky
    fn test_cluster_pipeline_ordering_with_improper_command() {
        let cluster = TestClusterContext::new();
        cluster.wait_for_cluster_up();
        let mut con = cluster.connection();
        let mut pipe = cluster_pipe();

        let mut queries = Vec::new();
        let mut expected = Vec::new();
        for i in 0..10 {
            if i == 5 {
                pipe.cmd("hset").arg("foo").ignore();
            } else {
                let query = format!("foo{i}");
                let r = format!("bar{i}");
                pipe.set(&query, &r).ignore();
                queries.push(query);
                expected.push(r);
            }
        }
        let err = pipe.exec(&mut con).unwrap_err();
        assert_eq!(err.kind(), ServerErrorKind::ResponseError.into());
        assert_eq!(err.code(), Some("ERR"));

        std::thread::sleep(std::time::Duration::from_secs(5));

        pipe.clear();
        for q in &queries {
            pipe.get(q);
        }

        let got = pipe.query::<Vec<String>>(&mut con).unwrap();
        assert_eq!(got, expected);
    }

    #[test]
    fn test_cluster_can_connect_to_server_that_sends_cluster_slots_with_null_host_name() {
        let name =
            "test_cluster_can_connect_to_server_that_sends_cluster_slots_with_null_host_name";

        let MockEnv { mut connection, .. } = MockEnv::new(name, move |cmd: &[u8], _| {
            if is_connection_check(cmd) {
                Err(Ok(redis_value!(simple:"OK")))
            } else if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
                Err(Ok(redis_value!([[0, 16383, [nil, 6379]]])))
            } else {
                Err(Ok(Value::Nil))
            }
        });

        let value = cmd("GET").arg("test").query::<Value>(&mut connection);

        assert_eq!(value, Ok(Value::Nil));
    }

    #[test]
    fn test_cluster_can_connect_to_server_that_sends_cluster_slots_with_partial_nodes_with_unknown_host_name()
     {
        let name = "test_cluster_can_connect_to_server_that_sends_cluster_slots_with_partial_nodes_with_unknown_host_name";

        let MockEnv { mut connection, .. } = MockEnv::new(name, move |cmd: &[u8], _| {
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

        let value = cmd("GET").arg("test").query::<Value>(&mut connection);
        assert_eq!(value, Ok(Value::Nil));
    }

    // Without a read-routing policy we must never send READONLY, since
    // some Redis providers (e.g. Azure Managed Redis) reject it.
    #[test]
    fn test_cluster_without_read_routing_does_not_send_readonly() {
        let name = "test_cluster_without_read_routing_does_not_send_readonly";

        let ping_sent = Arc::new(atomic::AtomicBool::new(false));
        {
            let ping_sent_clone = ping_sent.clone();
            let MockEnv { mut connection, .. } = MockEnv::new(name, move |cmd: &[u8], _| {
                assert!(!contains_slice(cmd, b"READONLY"));
                if contains_slice(cmd, b"PING") {
                    ping_sent_clone.store(true, atomic::Ordering::SeqCst);
                }
                respond_startup(name, cmd)?;
                Err(Ok(Value::Nil))
            });

            let value = cmd("GET").arg("test").query::<Value>(&mut connection);
            assert_eq!(value, Ok(Value::Nil));
        }

        assert!(ping_sent.load(atomic::Ordering::SeqCst));
    }

    #[test]
    fn test_cluster_with_read_routing_sends_readonly() {
        let name = "test_cluster_with_read_routing_sends_readonly";

        let readonly_sent = Arc::new(atomic::AtomicBool::new(false));
        {
            let readonly_sent_clone = readonly_sent.clone();
            let MockEnv {
                mut connection,
                handler: _handler,
                ..
            } = MockEnv::with_client_builder(
                ClusterClient::builder(vec![&*format!("redis://{name}")])
                    .retries(0)
                    .read_routing_strategy(RandomReplicaStrategy::new()),
                name,
                move |cmd: &[u8], _| {
                    if contains_slice(cmd, b"READONLY") {
                        readonly_sent_clone.store(true, atomic::Ordering::SeqCst);
                    }
                    respond_startup(name, cmd)?;
                    Err(Ok(Value::Nil))
                },
            );

            let value = cmd("GET").arg("test").query::<Value>(&mut connection);
            assert_eq!(value, Ok(Value::Nil));
        }

        assert!(
            readonly_sent.load(atomic::Ordering::SeqCst),
            "READONLY should be sent when read routing is enabled"
        );
    }

    #[test]
    fn test_cluster_retries() {
        let name = "tryagain";

        let requests = atomic::AtomicUsize::new(0);
        let MockEnv {
            mut connection,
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

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_cluster_reconnects_to_a_connection_closed_by_a_failed_write() {
        let name = "closed_by_failed_write";

        let connects = Arc::new(atomic::AtomicUsize::new(0));
        let requests = Arc::new(atomic::AtomicUsize::new(0));
        let MockEnv {
            mut connection,
            handler: _handler,
            ..
        } = MockEnv::new(name, {
            let connects = connects.clone();
            move |cmd: &[u8], _| {
                if is_connection_check(cmd) {
                    connects.fetch_add(1, atomic::Ordering::SeqCst);
                }
                respond_startup(name, cmd)?;
                match requests.fetch_add(1, atomic::Ordering::SeqCst) {
                    0 => Err(Err(
                        std::io::Error::from(std::io::ErrorKind::TimedOut).into()
                    )),
                    _ => Err(Ok(redis_value!("123"))),
                }
            }
        });
        let connects_before = connects.load(atomic::Ordering::SeqCst);

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_eq!(value, Ok(Some(123)));
        // The retry used a new connection, rather than the closed one.
        assert_eq!(connects.load(atomic::Ordering::SeqCst), connects_before + 1);
    }

    #[test]
    fn test_cluster_exhaust_retries() {
        let name = "tryagain_exhaust_retries";

        let requests = Arc::new(atomic::AtomicUsize::new(0));

        let MockEnv {
            mut connection,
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

        let result = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_matches!(&result, Err(err) if err.kind() == ServerErrorKind::TryAgain.into(), "{result:?}");
        assert_eq!(requests.load(atomic::Ordering::SeqCst), 3);
    }

    #[test]
    fn test_cluster_move_error_when_new_node_is_added() {
        let name = "rebuild_with_extra_nodes";

        let requests = atomic::AtomicUsize::new(0);
        let started = atomic::AtomicBool::new(false);
        let MockEnv {
            mut connection,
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
                0 => Err(parse_redis_value(b"-MOVED 123\r\n")),
                // Respond with the new masters
                1 => Err(Ok(redis_value!([
                    [0, 1, [name, 6379]],
                    [2, 16383, [name, 6380]]
                ]))),
                _ => {
                    // Check that the correct node receives the request after rebuilding
                    assert_eq!(port, 6380);
                    Err(Ok(redis_value!("123")))
                }
            }
        });

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_cluster_ask_redirect() {
        let name = "test_cluster_ask_redirect";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            mut connection,
            handler: _handler,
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
                                b"-ASK 14000 test_cluster_ask_redirect:6380\r\n",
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

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_cluster_redirect_without_host() {
        for redirect in ["ASK", "MOVED"] {
            let name = "test_cluster_redirect_without_host";
            let requests_to_origin = Arc::new(AtomicI32::new(0));
            let asking = Arc::new(AtomicI32::new(0));
            let MockEnv {
                mut connection,
                handler: _handler,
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

            let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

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
    fn test_cluster_ask_error_when_new_node_is_added() {
        let name = "ask_with_extra_nodes";

        let requests = atomic::AtomicUsize::new(0);
        let started = atomic::AtomicBool::new(false);

        let MockEnv {
            mut connection,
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

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_cluster_random_replica_read() {
        let name = "test_cluster_random_replica_read";

        // requests should route to replica
        let MockEnv {
            mut connection,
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

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);
        assert_eq!(value, Ok(Some(123)));

        // requests should route to primary
        let MockEnv {
            mut connection,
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

        let value = cmd("SET")
            .arg("test")
            .arg("123")
            .query::<Option<Value>>(&mut connection);
        assert_eq!(value, Ok(Some(redis_value!(simple:"OK"))));
    }

    #[test]
    fn test_cluster_round_robin_read() {
        let name = "test_cluster_round_robin_read";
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
            mut connection,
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
            let _: Option<i32> = cmd("GET").arg(key).query(&mut connection).unwrap();
        }

        let recorded = ports.lock().unwrap().clone();
        assert_eq!(recorded, vec![6380, 6383, 6381, 6384, 6380, 6383]);
    }

    #[test]
    fn test_cluster_io_error() {
        let name = "test_cluster_io_error";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv {
            mut connection,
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

        let value = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_eq!(value, Ok(Some(123)));
    }

    #[test]
    fn test_cluster_non_retryable_error_should_not_retry() {
        let name = "test_cluster_non_retryable_error_should_not_retry";
        let completed = Arc::new(AtomicI32::new(0));
        let MockEnv { mut connection, .. } = MockEnv::new(name, {
            let completed = completed.clone();
            move |cmd: &[u8], _| {
                respond_startup_two_nodes(name, cmd)?;
                // A genuinely non-retryable server error should be surfaced immediately,
                // without any retry or slot rebuild.
                completed.fetch_add(1, Ordering::SeqCst);
                Err(Err((ServerErrorKind::ResponseError.into(), "").into()))
            }
        });

        let result = cmd("GET").arg("test").query::<Option<i32>>(&mut connection);

        assert_matches!(&result, Err(err) if err.kind() == ServerErrorKind::ResponseError.into(), "{result:?}");
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    fn test_cluster_fan_out(
        name: &'static str,
        command: &'static str,
        expected_ports: Vec<u16>,
        slots_config: Option<Vec<MockSlotRange>>,
    ) {
        let found_ports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let ports_clone = found_ports.clone();
        let mut cmd = redis::Cmd::new();
        for arg in command.split_whitespace() {
            cmd.arg(arg);
        }
        let packed_cmd = cmd.get_packed_command();
        // requests should route to replica
        let MockEnv {
            mut connection,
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

        let _ = cmd.query::<Option<()>>(&mut connection);
        found_ports.lock().unwrap().sort();
        // MockEnv creates 2 mock connections.
        assert_eq!(*found_ports.lock().unwrap(), expected_ports);
    }

    #[test]
    fn test_cluster_fan_out_to_all_primaries() {
        test_cluster_fan_out(
            "test_cluster_fan_out_to_all_primaries",
            "FLUSHALL",
            vec![6379, 6381],
            None,
        );
    }

    #[test]
    fn test_cluster_fan_out_to_all_nodes() {
        test_cluster_fan_out(
            "test_cluster_fan_out_to_all_nodes",
            "CONFIG SET",
            vec![6379, 6380, 6381, 6382],
            None,
        );
    }

    #[test]
    fn test_cluster_fan_out_out_once_to_each_primary_when_no_replicas_are_available() {
        test_cluster_fan_out(
            "test_cluster_fan_out_out_once_to_each_primary_when_no_replicas_are_available",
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
    fn test_cluster_fan_out_out_once_even_if_primary_has_multiple_slot_ranges() {
        test_cluster_fan_out(
            "test_cluster_fan_out_out_once_even_if_primary_has_multiple_slot_ranges",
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
    fn test_cluster_split_multi_shard_command_and_combine_arrays_of_values() {
        let name = "test_cluster_split_multi_shard_command_and_combine_arrays_of_values";
        let mut cmd = cmd("MGET");
        cmd.arg("foo").arg("bar").arg("baz");
        let MockEnv {
            mut connection,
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
                    .map(|expected_key| redis_value!(format!("{expected_key}-{port}")))
                    .collect();
                Err(Ok(Value::Array(results)))
            },
        );

        let result = cmd.query::<Vec<String>>(&mut connection).unwrap();
        assert_eq!(result, vec!["foo-6382", "bar-6380", "baz-6380"]);
    }

    #[test]
    fn test_cluster_split_multi_shard_command_and_fail_if_a_shard_replies_with_an_error() {
        let name =
            "test_cluster_split_multi_shard_command_and_fail_if_a_shard_replies_with_an_error";
        let mut cmd = cmd("MSET");
        // foo is on 6381, and bar is on 6379.
        cmd.arg("foo").arg("1").arg("bar").arg("2");
        // The shard that gets its part of the command first is out of memory, so its reply isn't
        // the last one.
        let out_of_memory = Arc::new(atomic::AtomicBool::new(true));
        let MockEnv {
            mut connection,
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

        let result = cmd.query::<Value>(&mut connection).unwrap_err();
        assert_eq!(result.code(), Some("OOM"));
    }

    #[test]
    fn test_cluster_route_multi_slot_command_without_response_policy_and_return_each_reply() {
        let name =
            "test_cluster_route_multi_slot_command_without_response_policy_and_return_each_reply";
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
            mut connection,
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

        let result = connection.route_command(&cmd, routing).unwrap();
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
    fn test_cluster_route_correctly_on_packed_transaction_with_single_node_requests() {
        let name = "test_cluster_route_correctly_on_packed_transaction_with_single_node_requests";
        let mut pipeline = redis::pipe();
        pipeline.atomic().set("foo", "bar").get("foo");
        let packed_pipeline = pipeline.get_packed_pipeline();

        let MockEnv {
            mut connection,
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
                    return Err(Ok(redis_value!(["OK", "QUEUED", "QUEUED", ["OK", "bar"]])));
                }
                Err(Err(RedisError::from(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    format!("wrong port: {port}"),
                ))))
            },
        );

        let result = connection
            .req_packed_commands(&packed_pipeline, 3, 1)
            .unwrap();
        assert_eq!(result, vec![redis_value!("OK"), redis_value!("bar"),]);
    }

    #[test]
    fn test_cluster_route_correctly_on_packed_transaction_with_single_node_requests2() {
        let name = "test_cluster_route_correctly_on_packed_transaction_with_single_node_requests2";
        let mut pipeline = redis::pipe();
        pipeline.atomic().set("foo", "bar").get("foo");
        let packed_pipeline = pipeline.get_packed_pipeline();
        let expected_result = redis_value!(["OK", "QUEUED", "QUEUED", ["OK", "bar"]]);
        let cloned_result = expected_result.clone();

        let MockEnv {
            mut connection,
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
                    return Err(Ok(cloned_result.clone()));
                }
                Err(Err(RedisError::from(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    format!("wrong port: {port}"),
                ))))
            },
        );

        let result = connection.req_packed_command(&packed_pipeline).unwrap();
        assert_eq!(result, expected_result);
    }

    #[test]
    fn test_cluster_can_be_created_with_partial_slot_coverage() {
        let name = "test_cluster_can_be_created_with_partial_slot_coverage";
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
            mut connection,
            handler: _handler,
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
                Err(Ok(Value::SimpleString("PONG".into())))
            },
        );

        let res = connection.req_command(&redis::cmd("PING"));
        assert_matches!(res, Ok(_));
    }

    #[test]
    fn test_cluster_handle_complete_server_disconnect_without_panicking() {
        let cluster =
            TestClusterContext::new_with_cluster_client_builder(|builder| builder.retries(2));

        let mut connection = cluster.connection();
        drop(cluster);
        for _ in 0..5 {
            let cmd = cmd("PING");
            let result = connection
                .route_command(&cmd, RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random));
            // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
            assert_matches!(result, Err(_));
            // This will route to all nodes - different path through the code.
            let result = connection.req_packed_command(&cmd.get_packed_command());
            // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
            assert_matches!(result, Err(_));
        }
    }

    #[test]
    fn test_cluster_reconnect_after_complete_server_disconnect() {
        let cluster = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
            builder.retries(3)
        });

        let ports: Vec<_> = cluster.get_ports();

        let mut connection = cluster.connection();
        drop(cluster);

        let cmd = cmd("PING");

        let result =
            connection.route_command(&cmd, RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random));
        // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
        assert_matches!(result, Err(_));

        // This will route to all nodes - different path through the code.
        let result = connection.req_packed_command(&cmd.get_packed_command());
        // TODO - this should be a NoConnectionError, but ATM we get the errors from the failing
        assert_matches!(result, Err(_));

        let _cluster = RedisCluster::new(RedisClusterConfiguration::default().ports(ports));

        let result = connection
            .route_command(&cmd, RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random))
            .unwrap();
        assert_eq!(result, redis_value!(simple:"PONG"));
    }

    #[test]
    fn test_cluster_reconnect_after_complete_server_disconnect_route_to_many() {
        let cluster = TestClusterContext::new_insecure_with_cluster_client_builder(|builder| {
            builder.retries(3)
        });

        let ports: Vec<_> = cluster.get_ports();

        let mut connection = cluster.connection();
        drop(cluster);

        // recreate cluster
        let _cluster = RedisCluster::new(RedisClusterConfiguration::default().ports(ports));

        let cmd = cmd("PING");
        // explicitly route to all primaries and request all succeeded
        let result = connection
            .route_command(
                &cmd,
                RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::AllMasters,
                    Some(redis::cluster_routing::ResponsePolicy::AllSucceeded),
                )),
            )
            .unwrap();
        assert_eq!(result, redis_value!(simple:"PONG"));
    }

    #[test]
    fn fail_on_empty_command() {
        let ctx = TestClusterContext::new();
        let mut connection = ctx.connection();

        let error: RedisError = cluster_pipe().query::<String>(&mut connection).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Client);
        assert_eq!(error.to_string(), "empty command - Client");

        let error: RedisError = redis::Cmd::new()
            .query::<String>(&mut connection)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Client);
        assert_eq!(error.to_string(), "empty command - Client");
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    mod mtls_test {
        use super::*;
        use crate::support::mtls_test::create_cluster_client_from_cluster;

        #[test]
        fn test_cluster_basics_with_mtls() {
            let cluster = TestClusterContext::new_with_mtls();

            let client = create_cluster_client_from_cluster(&cluster, true).unwrap();
            let mut con = client.get_connection().unwrap();

            redis::cmd("SET")
                .arg("{x}key1")
                .arg(b"foo")
                .exec(&mut con)
                .unwrap();
            redis::cmd("SET")
                .arg(&["{x}key2", "bar"])
                .exec(&mut con)
                .unwrap();

            assert_eq!(
                redis::cmd("MGET")
                    .arg(&["{x}key1", "{x}key2"])
                    .query(&mut con),
                Ok(("foo".to_string(), b"bar".to_vec()))
            );
        }

        #[test]
        fn test_cluster_should_not_connect_without_mtls() {
            let cluster = TestClusterContext::new_with_mtls();

            let client = create_cluster_client_from_cluster(&cluster, false).unwrap();
            let connection = client.get_connection();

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

    #[test]
    fn test_cluster_node_address_map_remaps_connections() {
        let cluster = TestClusterContext::new();

        let mut address_map = std::collections::HashMap::new();
        for server in cluster.cluster.iter_servers() {
            if let Some((host, port)) = server.host_and_port() {
                let original = redis::cluster::NodeAddress::new(host, port);
                let mapped = redis::cluster::NodeAddress::new("localhost", port);
                address_map.insert(original, mapped);
            }
        }

        let initial_nodes: Vec<redis::ConnectionInfo> = cluster
            .cluster
            .iter_servers()
            .map(|s| s.connection_info())
            .collect();

        let client = redis::cluster::ClusterClient::builder(initial_nodes)
            .use_protocol(use_protocol())
            .node_address_map(address_map)
            .build()
            .unwrap();

        let mut con = client.get_connection().unwrap();

        redis::cmd("SET")
            .arg("{x}key1")
            .arg(b"foo")
            .exec(&mut con)
            .unwrap();
        redis::cmd("SET")
            .arg(&["{x}key2", "bar"])
            .exec(&mut con)
            .unwrap();

        assert_eq!(
            redis::cmd("MGET")
                .arg(&["{x}key1", "{x}key2"])
                .query(&mut con),
            Ok(("foo".to_string(), b"bar".to_vec()))
        );
    }

    #[cfg(feature = "tls-rustls")]
    #[test]
    fn test_cluster_node_address_map_fixes_tls_hostname_mismatch() {
        use redis_test::cluster::ClusterType;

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

        let err = match cluster.client.get_connection() {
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

        let mut address_map = std::collections::HashMap::new();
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

        let mut builder = redis::cluster::ClusterClient::builder(initial_nodes)
            .use_protocol(use_protocol())
            .node_address_map(address_map);

        if let Some(tls_file_paths) = &cluster.cluster.tls_paths {
            builder = builder.certs(load_certs_from_file(tls_file_paths));
        }

        let client = builder.build().unwrap();
        smoke_test_connection(client.get_connection().unwrap());
    }
}

#[cfg(feature = "r2d2")]
pub mod pool_tests {
    use crate::support::*;
    use r2d2::ManageConnection;

    #[test]
    fn is_valid_accepts_a_healthy_cluster_connection() {
        let cluster = TestClusterContext::new();
        let mut con = cluster.connection();

        ManageConnection::is_valid(&cluster.client, &mut con).unwrap();
    }
}
