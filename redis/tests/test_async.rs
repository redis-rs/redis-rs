mod support;

#[cfg(test)]
mod basic_async {
    use std::{collections::HashMap, time::Duration};

    use super::*;
    use crate::support::*;
    use futures::{StreamExt, prelude::*};
    use futures_time::{future::FutureExt, task::sleep};
    use redis::{
        AsyncCommands, ErrorKind, IntoConnectionInfo, ParsingError, ProtocolVersion, PushKind,
        RedisConnectionInfo, RedisError, RedisResult, ScanOptions, ServerErrorKind, Value,
        aio::ConnectionLike, cmd, pipe,
    };
    use redis_test::TestContext;
    #[cfg(any(feature = "json", feature = "connection-manager"))]
    use redis_test::TestContextBuilder;
    use redis_test::redis_value;
    #[cfg(feature = "json")]
    use redis_test::server::Module;
    use redis_test::server::{redis_settings, use_protocol};
    use std::assert_matches;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use test_macros::async_test;
    use tokio::sync::mpsc::error::TryRecvError;

    #[rstest::rstest]
    #[cfg_attr(feature = "tokio-comp", case::tokio(RuntimeType::Tokio))]
    #[cfg_attr(feature = "smol-comp", case::smol(RuntimeType::Smol))]
    #[should_panic(expected = "Internal thread panicked")]
    fn test_block_on_all_panics_from_spawns(#[case] runtime: RuntimeType) {
        use std::sync::{Arc, atomic::AtomicBool};

        let slept = Arc::new(AtomicBool::new(false));
        let slept_clone = slept.clone();
        block_on_all(
            async {
                spawn(async move {
                    futures_time::task::sleep(futures_time::time::Duration::from_millis(1)).await;
                    slept_clone.store(true, std::sync::atomic::Ordering::Relaxed);
                    panic!("As it should");
                });

                loop {
                    futures_time::task::sleep(futures_time::time::Duration::from_millis(2)).await;
                    if slept.load(std::sync::atomic::Ordering::Relaxed) {
                        break;
                    }
                }
            },
            runtime,
        );
    }

    #[async_test]
    async fn test_args(mut con: impl ConnectionLike) {
        redis::cmd("SET")
            .arg("key1")
            .arg(b"foo")
            .exec_async(&mut con)
            .await
            .unwrap();
        redis::cmd("SET")
            .arg(&["key2", "bar"])
            .exec_async(&mut con)
            .await
            .unwrap();
        let result = redis::cmd("MGET")
            .arg(&["key1", "key2"])
            .query_async(&mut con)
            .await;
        assert_eq!(result, Ok(("foo".to_string(), b"bar".to_vec())));
    }

    #[async_test]
    async fn test_no_response_skips_response_even_on_error(mut con: impl ConnectionLike) {
        redis::cmd("SET")
            .arg("key")
            .arg(b"foo")
            .set_no_response(true)
            .exec_async(&mut con)
            .await
            .unwrap();

        // this should error, since we hset a string value, but we shouldn't receive the error, because we ignore the response
        redis::cmd("HSET")
            .arg("key")
            .arg(b"foo")
            .arg("bar")
            .set_no_response(true)
            .exec_async(&mut con)
            .await
            .unwrap();

        let result = redis::cmd("GET").arg("key").query_async(&mut con).await;
        assert_eq!(result, Ok("foo".to_string()));
    }

    #[cfg(feature = "tokio-comp")]
    #[tokio::test]
    async fn works_with_paused_time_when_no_timeouts_are_set() {
        use redis::AsyncConnectionConfig;
        tokio::time::pause();
        async fn test(mut conn: impl ConnectionLike) {
            // Force the Redis command to take enough time that we have to park the task.  If
            // any timeouts have been created, Tokio will then auto-advance the paused clock to
            // the timeout's expiry time, resulting in a "timed out" error.
            redis::cmd("EVAL")
                .arg(
                    r#"
                          local function now()
                             local t = redis.call("TIME")
                             return t[1] + 0.000001 * t[2]
                          end
                          local t = now() + 0.5
                          while now() < t do end
                        "#,
                )
                .arg(0)
                .exec_async(&mut conn)
                .await
                .unwrap();
        }
        let ctx = TestContext::default();

        let conn = ctx
            .client
            .get_multiplexed_async_connection_with_config(
                &AsyncConnectionConfig::new()
                    .set_connection_timeout(None)
                    .set_response_timeout(None),
            )
            .await
            .unwrap();
        test(conn).await;

        #[cfg(feature = "connection-manager")]
        {
            use redis::aio::ConnectionManagerConfig;

            let conn = ctx
                .client
                .get_connection_manager_with_config(
                    ConnectionManagerConfig::new()
                        .set_connection_timeout(None)
                        .set_response_timeout(None),
                )
                .await
                .unwrap();
            test(conn).await;
        };
    }

    #[async_test]
    async fn test_set_write_backpressure_boundary_does_not_break_connection() {
        let ctx = TestContext::default();
        let config =
            redis::AsyncConnectionConfig::new().set_write_backpressure_boundary(16 * 1024 * 1024);
        let mut conn = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();
        let _: () = conn.set("key", "value").await.unwrap();
        let result: String = conn.get("key").await.unwrap();
        assert_eq!(result, "value");
    }

    #[async_test]
    async fn test_can_authenticate_with_username_and_password() {
        let ctx = TestContext::default();
        let mut con = ctx.async_connection().await.unwrap();

        let username = "foo";
        let password = "bar";

        // adds a "foo" user with "GET permissions"
        let mut set_user_cmd = redis::Cmd::new();
        set_user_cmd
            .arg("ACL")
            .arg("SETUSER")
            .arg(username)
            .arg("on")
            .arg("+acl")
            .arg(format!(">{password}"));
        assert_eq!(con.req_packed_command(&set_user_cmd).await, Ok(Value::Okay));

        let redis = redis_settings()
            .set_username(username)
            .set_password(password);
        let connection_info = ctx.server.connection_info().set_redis_settings(redis);
        let mut conn = redis::Client::open(connection_info)
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();

        let result: String = cmd("ACL")
            .arg("whoami")
            .query_async(&mut conn)
            .await
            .unwrap();
        assert_eq!(result, username);
    }

    #[async_test]
    async fn test_nice_hash_api(mut connection: impl AsyncCommands) {
        assert_eq!(
            connection
                .hset_multiple("my_hash", &[("f1", 1), ("f2", 2), ("f3", 4), ("f4", 8)])
                .await,
            Ok(())
        );

        let hm: HashMap<String, isize> = connection.hgetall("my_hash").await.unwrap();
        assert_eq!(hm.len(), 4);
        assert_eq!(hm.get("f1"), Some(&1));
        assert_eq!(hm.get("f2"), Some(&2));
        assert_eq!(hm.get("f3"), Some(&4));
        assert_eq!(hm.get("f4"), Some(&8));
    }

    #[async_test]
    async fn test_nice_hash_api_in_pipe(mut connection: impl AsyncCommands) {
        assert_eq!(
            connection
                .hset_multiple("my_hash", &[("f1", 1), ("f2", 2), ("f3", 4), ("f4", 8)])
                .await,
            Ok(())
        );

        let mut pipe = redis::pipe();
        pipe.cmd("HGETALL").arg("my_hash");
        let mut vec: Vec<HashMap<String, isize>> = pipe.query_async(&mut connection).await.unwrap();
        assert_eq!(vec.len(), 1);
        let hash = vec.pop().unwrap();
        assert_eq!(hash.len(), 4);
        assert_eq!(hash.get("f1"), Some(&1));
        assert_eq!(hash.get("f2"), Some(&2));
        assert_eq!(hash.get("f3"), Some(&4));
        assert_eq!(hash.get("f4"), Some(&8));
    }

    #[async_test]
    async fn test_async_typed_hmget(mut con: impl redis::AsyncTypedCommands) {
        let _: usize = con.hset("my_hash", "f1", "1").await.unwrap();
        let data: Vec<String> = con
            .hmget("my_hash", &["f1"])
            .await
            .unwrap()
            .into_iter()
            .map(|s| s.unwrap())
            .collect();
        assert_eq!(data, vec!["1"]);

        let data: Vec<Option<String>> = con.hmget("my_hash", &["f1", "f2"]).await.unwrap();
        assert_eq!(data, vec![Some("1".to_string()), None]);

        let data: Vec<Option<String>> = con.hmget("non_existing_hash", &["f1"]).await.unwrap();
        assert_eq!(data, vec![None]);
    }

    #[async_test]
    async fn test_async_typed_sorted_set_range_withscores_returns_member_score_pairs(
        mut con: impl redis::AsyncTypedCommands,
    ) {
        assert_eq!(
            con.zadd_multiple(
                "my_zset_async",
                &[
                    (1.0, "one"),
                    (1.5, "onehalf"),
                    (-0.5, "minushalf"),
                    (-2.0, "minus2"),
                    (5.0, "plus5"),
                    (f64::INFINITY, "posinf"),
                    (f64::NEG_INFINITY, "neginf")
                ]
            )
            .await,
            Ok(7)
        );

        assert_eq!(
            con.zrangebyscore_withscores("my_zset_async", "-inf", "+inf")
                .await,
            Ok(vec![
                ("neginf".to_string(), f64::NEG_INFINITY),
                ("minus2".to_string(), -2.0),
                ("minushalf".to_string(), -0.5),
                ("one".to_string(), 1.0),
                ("onehalf".to_string(), 1.5),
                ("plus5".to_string(), 5.0),
                ("posinf".to_string(), f64::INFINITY)
            ])
        );
        assert_eq!(
            con.zrangebyscore_withscores("my_zset_async", -3, 2).await,
            Ok(vec![
                ("minus2".to_string(), -2.0),
                ("minushalf".to_string(), -0.5),
                ("one".to_string(), 1.0),
                ("onehalf".to_string(), 1.5)
            ])
        );
        assert_eq!(
            con.zrangebyscore_limit_withscores("my_zset_async", -3, 2, 1, 2)
                .await,
            Ok(vec![
                ("minushalf".to_string(), -0.5),
                ("one".to_string(), 1.0)
            ])
        );
        assert_eq!(
            con.zrevrange_withscores("my_zset_async", 0, -1).await,
            Ok(vec![
                ("posinf".to_string(), f64::INFINITY),
                ("plus5".to_string(), 5.0),
                ("onehalf".to_string(), 1.5),
                ("one".to_string(), 1.0),
                ("minushalf".to_string(), -0.5),
                ("minus2".to_string(), -2.0),
                ("neginf".to_string(), f64::NEG_INFINITY)
            ])
        );
        assert_eq!(
            con.zrevrangebyscore_withscores("my_zset_async", 2, -3)
                .await,
            Ok(vec![
                ("onehalf".to_string(), 1.5),
                ("one".to_string(), 1.0),
                ("minushalf".to_string(), -0.5),
                ("minus2".to_string(), -2.0)
            ])
        );
        assert_eq!(
            con.zrevrangebyscore_limit_withscores("my_zset_async", 2, -3, 1, 2)
                .await,
            Ok(vec![
                ("one".to_string(), 1.0),
                ("minushalf".to_string(), -0.5)
            ])
        );
    }

    #[async_test]
    async fn test_async_typed_zpop_returns_member_score_pairs(
        mut con: impl redis::AsyncTypedCommands,
    ) {
        let items = [
            (f64::NEG_INFINITY, "neginf"),
            (-2.0, "neg"),
            (-0.5, "negfrac"),
            (1.0, "one"),
            (1.5, "onehalf"),
            (5.0, "five"),
        ];
        assert_eq!(con.zadd_multiple("zpop_min", &items).await, Ok(6));
        assert_eq!(con.zadd_multiple("zpop_max", &items).await, Ok(6));

        assert_eq!(
            con.zpopmin("zpop_min", 4).await,
            Ok(vec![
                ("neginf".to_string(), f64::NEG_INFINITY),
                ("neg".to_string(), -2.0),
                ("negfrac".to_string(), -0.5),
                ("one".to_string(), 1.0),
            ])
        );
        assert_eq!(con.zcard("zpop_min").await, Ok(2));

        assert_eq!(
            con.zpopmax("zpop_max", 3).await,
            Ok(vec![
                ("five".to_string(), 5.0),
                ("onehalf".to_string(), 1.5),
                ("one".to_string(), 1.0),
            ])
        );
        assert_eq!(con.zcard("zpop_max").await, Ok(3));

        assert_eq!(con.zpopmin("zpop_missing", 3).await, Ok(vec![]));
    }

    #[async_test]
    async fn test_dont_panic_on_closed_multiplexed_connection() {
        let ctx = TestContext::default();
        let client = ctx.client.clone();
        let connect = client.get_multiplexed_async_connection();
        drop(ctx);

        connect
            .and_then(|con| async move {
                let cmd = move || {
                    let mut con = con.clone();
                    async move {
                        redis::cmd("SET")
                            .arg("key1")
                            .arg(b"foo")
                            .query_async(&mut con)
                            .await
                    }
                };
                let result: RedisResult<()> = cmd().await;
                assert_eq!(result.as_ref().unwrap_err().kind(), redis::ErrorKind::Io);
                cmd().await
            })
            .map(|result| {
                assert_eq!(result.as_ref().unwrap_err().kind(), redis::ErrorKind::Io);
            })
            .await;
    }

    #[async_test]
    async fn test_pipeline_transaction(mut con: impl ConnectionLike) {
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("SET")
            .arg("key_1")
            .arg(42)
            .ignore()
            .cmd("SET")
            .arg("key_2")
            .arg(43)
            .ignore()
            .cmd("MGET")
            .arg(&["key_1", "key_2"]);
        pipe.query_async(&mut con)
            .map_ok(|((k1, k2),): ((i32, i32),)| {
                assert_eq!(k1, 42);
                assert_eq!(k2, 43);
            })
            .await
            .unwrap();
    }

    #[async_test]
    async fn test_client_tracking_doesnt_block_execution(mut con: impl AsyncCommands) {
        //It checks if the library distinguish a push-type message from the others and continues its normal operation.

        let mut pipe = redis::pipe();
        pipe.cmd("CLIENT")
            .arg("TRACKING")
            .arg("ON")
            .ignore()
            .cmd("GET")
            .arg("key_1")
            .ignore()
            .cmd("SET")
            .arg("key_1")
            .arg(42)
            .ignore();
        let _: RedisResult<()> = pipe.query_async(&mut con).await;
        let num: i32 = con.get("key_1").await.unwrap();
        assert_eq!(num, 42);
    }

    #[async_test]
    async fn test_pipeline_transaction_with_errors(mut con: impl AsyncCommands) {
        con.set::<_, _, ()>("x", 42).await.unwrap();

        // Make Redis a replica of a nonexistent master, thereby making it read-only.
        redis::cmd("slaveof")
            .arg("1.1.1.1")
            .arg("1")
            .exec_async(&mut con)
            .await
            .unwrap();

        // Ensure that a write command fails with a READONLY error
        let err = redis::pipe()
            .atomic()
            .ping()
            .set("x", 142)
            .ignore()
            .get("x")
            .set("x", 142)
            .query_async::<()>(&mut con)
            .await
            .unwrap_err();

        assert_eq!(err.kind(), ServerErrorKind::ExecAbort.into());
        let errors = err.into_server_errors().unwrap();
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0].0, 1);
        assert_eq!(errors[0].1.kind(), ServerErrorKind::ReadOnly.into());
        assert_eq!(errors[1].0, 3);
        assert_eq!(errors[1].1.kind(), ServerErrorKind::ReadOnly.into());

        let x: i32 = con.get("x").await.unwrap();
        assert_eq!(x, 42);
    }

    #[async_test]
    #[cfg(feature = "json")]
    async fn test_module_json_and_pipeline_transaction_with_ignore_errors() {
        let ctx = TestContextBuilder::new().module(Module::Json).build();
        let mut con = ctx.async_connection().await.unwrap();
        con.set::<_, _, ()>("x", 42).await.unwrap();
        con.json_set::<_, _, _, ()>("y", "$", &serde_json::json!({"path": "value"}))
            .await
            .unwrap();

        let mut pipeline = redis::pipe();
        pipeline
            .atomic()
            .ping()
            .set("x", 142)
            .ignore()
            .json_get("x", ".path")
            .ignore()
            .json_get("x", ".path")
            .json_get("y", ".path")
            .json_get("y", ".other")
            .get("x");

        type IgnoreErrorsResult = (
            RedisResult<Value>,
            RedisResult<Value>,
            RedisResult<Value>,
            RedisResult<Value>,
            RedisResult<Value>,
        );

        let result: IgnoreErrorsResult = pipeline
            .ignore_errors()
            .query_async(&mut con)
            .await
            .unwrap();

        assert_eq!(result.0.unwrap(), redis_value!(simple:"PONG"));
        assert_eq!(result.2.unwrap(), redis_value!("\"value\""));
        assert_eq!(result.4.unwrap(), redis_value!("142"));

        assert_eq!(result.1.unwrap_err().code(), Some("Existing"));
        assert_eq!(
            result.3.unwrap_err().kind(),
            ServerErrorKind::ResponseError.into()
        );
    }

    #[async_test]
    async fn test_pipeline_with_ignore_errors(mut con: impl AsyncCommands) {
        con.set::<_, _, ()>("x", 42).await.unwrap();

        let mut pipeline = redis::pipe();
        pipeline
            .ping()
            .set("x", 142)
            .ignore()
            .cmd("JSON.GET")
            .arg("x")
            .arg(".path")
            .get("x");

        let result: Vec<RedisResult<Value>> = pipeline
            .ignore_errors()
            .query_async(&mut con)
            .await
            .unwrap();

        assert_eq!(result[0].clone().unwrap(), redis_value!(simple:"PONG"));
        assert_eq!(result[2].clone().unwrap(), redis_value!("142"));

        assert_eq!(
            result[1].clone().unwrap_err().kind(),
            ServerErrorKind::ResponseError.into()
        );
    }

    #[async_test]
    async fn test_pipeline_returns_server_errors(mut con: impl AsyncCommands) {
        let mut pipe = redis::pipe();
        pipe.set("x", "x-value")
            .ignore()
            .hset("x", "field", "field_value")
            .ignore()
            .get("x");

        let res = pipe.exec_async(&mut con).await;
        let error_message = res.unwrap_err().to_string();
        assert_eq!(
            &error_message,
            "Pipeline failure: [(Index 1, error: \"WRONGTYPE\": Operation against a key holding the wrong kind of value)]"
        );
    }

    async fn test_cmd(mut con: impl AsyncCommands + Clone, i: i32) {
        let key = format!("key{i}");
        let key_2 = key.clone();
        let key2 = format!("key{i}_2");
        let key2_2 = key2.clone();

        let foo_val = format!("foo{i}");

        redis::cmd("SET")
            .arg(&key[..])
            .arg(foo_val.as_bytes())
            .exec_async(&mut con)
            .await
            .unwrap();
        redis::cmd("SET")
            .arg(&[&key2, "bar"])
            .exec_async(&mut con)
            .await
            .unwrap();
        redis::cmd("MGET")
            .arg(&[&key_2, &key2_2])
            .query_async(&mut con)
            .map(|result| {
                assert_eq!(Ok((foo_val, b"bar".to_vec())), result);
            })
            .await;
    }

    #[async_test]
    async fn test_pipe_over_multiplexed_connection(mut con: impl ConnectionLike) {
        let mut pipe = pipe();
        pipe.zrange("zset", 0, 0);
        pipe.zrange("zset", 0, 0);
        let frames = con.req_packed_commands(&pipe, 0, 2).await.unwrap();
        assert_eq!(frames.len(), 2);
        assert_matches!(frames[0], redis::Value::Array(_));
        assert_matches!(frames[1], redis::Value::Array(_));
    }

    #[async_test]
    async fn test_running_multiple_commands(con: impl AsyncCommands + Clone) {
        let cmds = (0..100).map(move |i| test_cmd(con.clone(), i));
        future::join_all(cmds).await;
    }

    #[async_test]
    async fn test_async_transaction(con: impl ConnectionLike + Clone) {
        let cmds = (0..100).map(move |i| {
            let mut con = con.clone();
            async move {
                let foo_val = i;
                let bar_val = format!("bar{i}");

                let mut pipe = redis::pipe();
                pipe.atomic()
                    .cmd("SET")
                    .arg("key")
                    .arg(foo_val)
                    .ignore()
                    .cmd("SET")
                    .arg(&["key2", &bar_val[..]])
                    .ignore()
                    .cmd("MGET")
                    .arg(&["key", "key2"]);

                pipe.query_async(&mut con)
                    .map(move |result| {
                        assert_eq!(Ok(((foo_val, bar_val.into_bytes()),)), result);
                        result
                    })
                    .await
            }
        });
        future::try_join_all(cmds)
            .map_ok(|results| {
                assert_eq!(results.len(), 100);
            })
            .map_err(|err| panic!("{err}"))
            .await
            .unwrap();
    }

    #[async_test]
    async fn test_async_scanning(mut con: impl ConnectionLike + Send) {
        let mut unseen = std::collections::HashSet::new();

        for x in 0..1000 {
            redis::cmd("SADD")
                .arg("foo")
                .arg(x)
                .exec_async(&mut con)
                .await
                .unwrap();
            unseen.insert(x);
        }

        let mut iter = redis::cmd("SSCAN")
            .arg("foo")
            .cursor_arg(0)
            .clone()
            .iter_async(&mut con)
            .await
            .unwrap();

        while let Some(x) = iter.next_item().await {
            let x = x.unwrap();

            // if this assertion fails, too many items were returned by the iterator.
            assert!(unseen.remove(&x));
        }

        assert!(unseen.is_empty());
    }

    #[async_test]
    async fn test_async_scanning_iterative(mut con: impl ConnectionLike + Send) {
        let mut unseen = std::collections::HashSet::new();

        for x in 0..1000 {
            let key_name = format!("key.{x}");
            redis::cmd("SET")
                .arg(key_name.clone())
                .arg("foo")
                .exec_async(&mut con)
                .await
                .unwrap();
            unseen.insert(key_name.clone());
        }

        let mut iter = redis::cmd("SCAN")
            .cursor_arg(0)
            .arg("MATCH")
            .arg("key*")
            .arg("COUNT")
            .arg(1)
            .clone()
            .iter_async::<String>(&mut con)
            .await
            .unwrap();

        while let Some(item) = iter.next_item().await {
            let item = item.unwrap();

            // if this assertion fails, too many items were returned by the iterator.
            assert!(unseen.remove(&item));
        }

        assert!(unseen.is_empty());
    }

    #[async_test]
    async fn test_async_scanning_stream(mut con: impl ConnectionLike + Sync + Send) {
        let mut unseen = std::collections::HashSet::new();

        for x in 0..1000 {
            let key_name = format!("key.{x}");
            redis::cmd("SET")
                .arg(key_name.clone())
                .arg("foo")
                .exec_async(&mut con)
                .await
                .unwrap();
            unseen.insert(key_name.clone());
        }

        let mut iter = redis::cmd("SCAN")
            .cursor_arg(0)
            .arg("MATCH")
            .arg("key*")
            .arg("COUNT")
            .arg(1)
            .clone()
            .iter_async::<String>(&mut con)
            .await
            .unwrap();

        while let Some(item) = iter.next_item().await {
            let item = item.unwrap();

            // if this assertion fails, too many items were returned by the iterator.
            assert!(unseen.remove(&item));
        }

        assert!(unseen.is_empty());
    }

    #[async_test]
    async fn test_response_timeout_multiplexed_connection() {
        let ctx = TestContext::default();

        let mut connection = ctx.async_connection().await.unwrap();
        connection.set_response_timeout(Duration::from_millis(1));
        let mut cmd = redis::Cmd::new();
        cmd.arg("BLPOP").arg("foo").arg(0); // 0 timeout blocks indefinitely
        let result = connection.req_packed_command(&cmd).await;
        assert_matches!(result, Err(_));
        assert!(result.unwrap_err().is_timeout());
    }

    #[async_test]
    #[cfg(feature = "script")]
    async fn test_script(mut con: impl ConnectionLike) {
        // Note this test runs both scripts twice to test when they have already been loaded
        // into Redis and when they need to be loaded in
        let script1 = redis::Script::new("return redis.call('SET', KEYS[1], ARGV[1])");
        let script2 = redis::Script::new("return redis.call('GET', KEYS[1])");
        let script3 = redis::Script::new("return redis.call('KEYS', '*')");
        script1
            .key("key1")
            .arg("foo")
            .invoke_async::<()>(&mut con)
            .await
            .unwrap();
        let val: String = script2.key("key1").invoke_async(&mut con).await.unwrap();
        assert_eq!(val, "foo");
        let keys: Vec<String> = script3.invoke_async(&mut con).await.unwrap();
        assert_eq!(keys, ["key1"]);
        script1
            .key("key1")
            .arg("bar")
            .invoke_async::<()>(&mut con)
            .await
            .unwrap();
        let val: String = script2.key("key1").invoke_async(&mut con).await.unwrap();
        assert_eq!(val, "bar");
        let keys: Vec<String> = script3.invoke_async(&mut con).await.unwrap();
        assert_eq!(keys, ["key1"]);
    }

    #[async_test]
    #[cfg(feature = "script")]
    async fn test_script_load(mut con: impl ConnectionLike) {
        let script = redis::Script::new("return 'Hello World'");

        let hash = script.prepare_invoke().load_async(&mut con).await.unwrap();
        assert_eq!(hash, script.get_hash().to_string());
    }

    #[async_test]
    #[cfg(feature = "script")]
    async fn test_script_returning_complex_type(mut con: impl ConnectionLike) {
        redis::Script::new("return {1, ARGV[1], true}")
            .arg("hello")
            .invoke_async(&mut con)
            .map_ok(|(i, s, b): (i32, String, bool)| {
                assert_eq!(i, 1);
                assert_eq!(s, "hello");
                assert!(b);
            })
            .await
            .unwrap();
    }

    // Allowing `nth(0)` for similarity with the following `nth(1)`.
    // Allowing `let ()` as `query_async` requires the type it converts the result to.
    #[allow(clippy::let_unit_value, clippy::iter_nth_zero)]
    #[async_test]
    async fn test_io_error_on_kill_issue_320() {
        let ctx = TestContext::default();

        let mut conn_to_kill = ctx.async_connection().await.unwrap();
        kill_client_async(&mut conn_to_kill, &ctx.client)
            .await
            .unwrap();
        let mut killed_client = conn_to_kill;

        let err = loop {
            let _ = match killed_client.get::<_, Option<String>>("a").await {
                // We are racing against the server being shutdown so try until we a get an io error
                Ok(_) => sleep(Duration::from_millis(50).into()).await,
                Err(err) => break err,
            };
        };
        assert_eq!(err.kind(), ErrorKind::Io);
    }

    #[async_test]
    async fn test_invalid_password_issue_343() {
        let ctx = TestContext::default();

        let redis = RedisConnectionInfo::default().set_password("asdcasc");
        let connection_info = ctx
            .server
            .client_addr()
            .clone()
            .into_connection_info()
            .unwrap()
            .set_redis_settings(redis);

        let client = redis::Client::open(connection_info).unwrap();

        let err = client
            .get_multiplexed_async_connection()
            .await
            .err()
            .unwrap();
        assert_eq!(
            err.kind(),
            ErrorKind::AuthenticationFailed,
            "Unexpected error: {err}",
        );
    }

    #[async_test]
    async fn test_scan_with_options_works(mut con: impl AsyncCommands) {
        for i in 0..20usize {
            let _: () = con.append(format!("test/{i}"), i).await.unwrap();
            let _: () = con.append(format!("other/{i}"), i).await.unwrap();
        }
        // scan with pattern
        let opts = ScanOptions::default().with_count(20).with_pattern("test/*");
        let values = con.scan_options::<String>(opts).await.unwrap();
        let values: Vec<_> = values
            .collect()
            .timeout(futures_time::time::Duration::from_millis(100))
            .await
            .unwrap();
        assert_eq!(values.len(), 20);

        // scan without pattern
        let opts = ScanOptions::default();
        let values = con.scan_options::<String>(opts).await.unwrap();
        let values: Vec<_> = values
            .collect()
            .timeout(futures_time::time::Duration::from_millis(100))
            .await
            .unwrap();
        assert_eq!(values.len(), 40);
    }

    // Test issue of Stream trait blocking if we try to iterate more than 10 items
    // https://github.com/mitsuhiko/redis-rs/issues/537 and https://github.com/mitsuhiko/redis-rs/issues/583
    #[async_test]
    async fn test_issue_stream_blocks(mut con: impl AsyncCommands) {
        for i in 0..20usize {
            let _: () = con.append(format!("test/{i}"), i).await.unwrap();
        }
        let values = con.scan_match::<&str, String>("test/*").await.unwrap();
        async move {
            let values: Vec<_> = values.collect().await;
            assert_eq!(values.len(), 20);
        }
        .timeout(futures_time::time::Duration::from_millis(100))
        .await
        .unwrap();
    }

    // Test issue of AsyncCommands::scan returning the wrong number of keys
    // https://github.com/redis-rs/redis-rs/issues/759
    #[async_test]
    async fn test_issue_async_commands_scan_broken(mut con: impl AsyncCommands) {
        let mut keys: Vec<String> = (0..100).map(|k| format!("async-key{k}")).collect();
        keys.sort();
        for key in &keys {
            let _: () = con.set(key, b"foo").await.unwrap();
        }

        let iter: redis::AsyncIter<String> = con.scan().await.unwrap();
        let mut keys_from_redis: Vec<_> = iter.map(std::result::Result::unwrap).collect().await;
        keys_from_redis.sort();
        assert_eq!(keys, keys_from_redis);
        assert_eq!(keys.len(), 100);
    }

    mod pub_sub {
        use std::time::Duration;

        use redis::aio::{MultiplexedConnection, PubSubSink, PubSubStream};
        use redis_test::{REDIS_CE_7_0, TestContextVersioning};

        use super::*;

        // The scenarios build all of their names, and their probe key, from this tag. The
        // connection serves all of the subscriptions, so the tag is a plain prefix.
        const TAG: &str = "issue-2423";

        #[async_test]
        async fn test_pub_sub_subscription() {
            let ctx = TestContext::default();

            let mut pubsub_conn = ctx.async_pubsub().await.unwrap();
            let _: () = pubsub_conn.subscribe("phonewave").await.unwrap();
            let mut pubsub_stream = pubsub_conn.on_message();
            let mut publish_conn = ctx.async_connection().await.unwrap();
            let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();

            let repeats = 6;
            for _ in 0..repeats {
                let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();
            }

            for _ in 0..repeats {
                let message: String = pubsub_stream.next().await.unwrap().get_payload().unwrap();

                assert_eq!("banana".to_string(), message);
            }
        }

        #[async_test]
        async fn test_pub_sub_subscription_to_multiple_channels() {
            let ctx = TestContext::default();

            let mut pubsub_conn = ctx.async_pubsub().await.unwrap();
            let _: () = pubsub_conn
                .subscribe(&["phonewave", "foo", "bar"])
                .await
                .unwrap();
            let mut pubsub_stream = pubsub_conn.on_message();
            let mut publish_conn = ctx.async_connection().await.unwrap();
            let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();

            let msg_payload: String = pubsub_stream.next().await.unwrap().get_payload().unwrap();
            assert_eq!("banana".to_string(), msg_payload);

            let _: () = publish_conn.publish("foo", "foobar").await.unwrap();
            let msg_payload: String = pubsub_stream.next().await.unwrap().get_payload().unwrap();
            assert_eq!("foobar".to_string(), msg_payload);
        }

        // Test issue of AsyncCommands::scan not returning keys because wrong assumptions about the key type were made
        // https://github.com/redis-rs/redis-rs/issues/1309
        #[async_test]
        async fn test_issue_async_commands_scan_finishing_prematurely(mut con: impl AsyncCommands) {
            const PREFIX: &str = "async-key";
            const NUM_KEYS: usize = 100;

            /// Container that is constructed from a string that has [`PREFIX`] as prefix
            struct Container(String);

            impl redis::FromRedisValue for Container {
                fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
                    let text = String::from_redis_value(v.clone()).unwrap();

                    // If container does not start with [`PREFIX`], return error
                    if !text.starts_with(PREFIX) {
                        // hack to create a parsing error
                        return Err(u64::from_redis_value(v).unwrap_err());
                    }

                    Ok(Self(text))
                }
            }

            // Insert 100 keys but one with an incorrect prefix
            let keys: Vec<String> = (0..NUM_KEYS)
                .map(|i| format!("{}{i}", if i == 50 { "NOPE" } else { PREFIX }))
                .collect();

            for key in &keys {
                let _: () = con.set(key, "bar".as_bytes()).await.unwrap();
            }

            // Query all keys
            let mut iter: redis::AsyncIter<Container> = con.scan().await.unwrap();

            let mut error = None;
            let mut count = 0;

            while let Some(key) = iter.next_item().await {
                match key {
                    Ok(key) => {
                        assert!(key.0.starts_with(PREFIX));
                        count += 1;
                    }
                    Err(_) if error.is_some() => {
                        panic!("Encountered multiple errors");
                    }
                    Err(e) => error = Some(e.kind()),
                }
            }

            // Assert that the number of visited keys is all keys minus
            // the one invalid key
            assert_eq!(count, NUM_KEYS - 1);

            // Assert that the encountered error is a type error
            assert_eq!(error, Some(ErrorKind::Parse));
        }

        #[async_test]
        async fn test_pub_sub_unsubscription() {
            const SUBSCRIPTION_KEY: &str = "phonewave-pub-sub-unsubscription";

            let ctx = TestContext::default();

            let mut pubsub_conn = ctx.async_pubsub().await.unwrap();
            pubsub_conn.subscribe(SUBSCRIPTION_KEY).await.unwrap();
            pubsub_conn.unsubscribe(SUBSCRIPTION_KEY).await.unwrap();

            let mut conn = ctx.async_connection().await.unwrap();
            let subscriptions_counts: HashMap<String, u32> = redis::cmd("PUBSUB")
                .arg("NUMSUB")
                .arg(SUBSCRIPTION_KEY)
                .query_async(&mut conn)
                .await
                .unwrap();
            let subscription_count = *subscriptions_counts.get(SUBSCRIPTION_KEY).unwrap();
            assert_eq!(subscription_count, 0);
        }

        #[async_test]
        async fn test_can_receive_messages_while_sending_requests_from_split_pub_sub() {
            let ctx = TestContext::default();

            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let _: () = sink.subscribe("phonewave").await.unwrap();
            let repeats = 6;
            for _ in 0..repeats {
                let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();
            }

            for _ in 0..repeats {
                let message: String = stream.next().await.unwrap().get_payload().unwrap();

                assert_eq!("banana".to_string(), message);
            }
        }

        #[async_test]
        async fn test_can_send_ping_on_split_pubsub() {
            let ctx = TestContext::default();

            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let _: () = sink.subscribe("phonewave").await.unwrap();

            // we publish before the ping, to verify that published messages don't distort the ping's resuilt.
            let repeats = 6;
            for _ in 0..repeats {
                let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();
            }

            if ctx.protocol.supports_resp3() {
                let message: String = sink.ping().await.unwrap();
                assert_eq!(message, "PONG");
            } else {
                let message: Vec<String> = sink.ping().await.unwrap();
                assert_eq!(message, vec!["pong", ""]);
            }

            if ctx.protocol.supports_resp3() {
                let message: String = sink.ping_message("foobar").await.unwrap();
                assert_eq!(message, "foobar");
            } else {
                let message: Vec<String> = sink.ping_message("foobar").await.unwrap();
                assert_eq!(message, vec!["pong", "foobar"]);
            }

            for _ in 0..repeats {
                let message: String = stream.next().await.unwrap().get_payload().unwrap();

                assert_eq!("banana".to_string(), message);
            }

            // after the stream is closed, pinging should fail.
            drop(stream);
            let err = sink.ping_message::<()>("foobar").await.unwrap_err();
            assert!(err.is_unrecoverable_error());
        }

        #[async_test]
        async fn test_can_receive_messages_from_split_pub_sub_after_sink_was_dropped() {
            let ctx = TestContext::default();

            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let _: () = sink.subscribe("phonewave").await.unwrap();
            drop(sink);
            let repeats = 6;
            for _ in 0..repeats {
                let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();
            }

            for _ in 0..repeats {
                let message: String = stream.next().await.unwrap().get_payload().unwrap();

                assert_eq!("banana".to_string(), message);
            }
        }

        #[async_test]
        async fn test_can_receive_messages_from_split_pub_sub_after_into_on_message() {
            let ctx = TestContext::default();

            let mut pubsub = ctx.async_pubsub().await.unwrap();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let _: () = pubsub.subscribe("phonewave").await.unwrap();
            let mut stream = pubsub.into_on_message();
            // wait a bit
            sleep(Duration::from_secs(2).into()).await;
            let repeats = 6;
            for _ in 0..repeats {
                let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();
            }

            for _ in 0..repeats {
                let message: String = stream.next().await.unwrap().get_payload().unwrap();

                assert_eq!("banana".to_string(), message);
            }
        }

        #[async_test]
        async fn test_cannot_subscribe_on_split_pub_sub_after_stream_was_dropped() {
            let ctx = TestContext::default();

            let (mut sink, stream) = ctx.async_pubsub().await.unwrap().split();
            drop(stream);

            assert_matches!(sink.subscribe("phonewave").await, Err(_));
        }

        #[async_test]
        async fn test_automatic_unsubscription() {
            const SUBSCRIPTION_KEY: &str = "phonewave-automatic-unsubscription";

            let ctx = TestContext::default();

            let mut pubsub_conn = ctx.async_pubsub().await.unwrap();
            pubsub_conn.subscribe(SUBSCRIPTION_KEY).await.unwrap();
            drop(pubsub_conn);

            let mut conn = ctx.async_connection().await.unwrap();
            let mut subscription_count = 1;
            // Allow for the unsubscription to occur within 5 seconds
            for _ in 0..100 {
                let subscriptions_counts: HashMap<String, u32> = redis::cmd("PUBSUB")
                    .arg("NUMSUB")
                    .arg(SUBSCRIPTION_KEY)
                    .query_async(&mut conn)
                    .await
                    .unwrap();
                subscription_count = *subscriptions_counts.get(SUBSCRIPTION_KEY).unwrap();
                if subscription_count == 0 {
                    break;
                }

                sleep(Duration::from_millis(50).into()).await;
            }
            assert_eq!(subscription_count, 0);
        }

        #[async_test]
        async fn test_automatic_unsubscription_on_split() {
            const SUBSCRIPTION_KEY: &str = "phonewave-automatic-unsubscription-on-split";

            let ctx = TestContext::default();

            let (mut sink, stream) = ctx.async_pubsub().await.unwrap().split();
            sink.subscribe(SUBSCRIPTION_KEY).await.unwrap();
            let mut conn = ctx.async_connection().await.unwrap();
            sleep(Duration::from_millis(100).into()).await;

            let subscriptions_counts: HashMap<String, u32> = redis::cmd("PUBSUB")
                .arg("NUMSUB")
                .arg(SUBSCRIPTION_KEY)
                .query_async(&mut conn)
                .await
                .unwrap();
            let mut subscription_count = *subscriptions_counts.get(SUBSCRIPTION_KEY).unwrap();
            assert_eq!(subscription_count, 1);

            drop(stream);

            // Allow for the unsubscription to occur within 5 seconds
            for _ in 0..100 {
                let subscriptions_counts: HashMap<String, u32> = redis::cmd("PUBSUB")
                    .arg("NUMSUB")
                    .arg(SUBSCRIPTION_KEY)
                    .query_async(&mut conn)
                    .await
                    .unwrap();
                subscription_count = *subscriptions_counts.get(SUBSCRIPTION_KEY).unwrap();
                if subscription_count == 0 {
                    break;
                }

                sleep(Duration::from_millis(50).into()).await;
            }
            assert_eq!(subscription_count, 0);

            // verify that the sink is unusable after the stream is dropped.
            let err = sink.subscribe(SUBSCRIPTION_KEY).await.unwrap_err();
            assert!(err.is_unrecoverable_error(), "{err}");
        }

        #[async_test]
        async fn test_pipe_errors_do_not_affect_subsequent_commands(mut conn: impl AsyncCommands) {
            conn.lpush::<&str, &str, ()>("key", "value").await.unwrap();

            let err = redis::pipe()
                .get("key") // WRONGTYPE
                .llen("key")
                .exec_async(&mut conn)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Extension);
            let server_errors = err.into_server_errors().unwrap();
            assert_eq!(server_errors.len(), 1);
            assert_eq!(server_errors[0].1.code(), "WRONGTYPE");

            let list: Vec<String> = conn.lrange("key", 0, -1).await.unwrap();

            assert_eq!(list, vec!["value".to_owned()]);
        }

        #[async_test]
        async fn test_multiplexed_pub_sub_subscribe_on_multiple_channels() {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::AsyncConnectionConfig::new().set_push_sender(tx);
            let mut conn = ctx
                .client
                .get_multiplexed_async_connection_with_config(&config)
                .await
                .unwrap();
            let _: () = conn.subscribe(&["phonewave", "foo", "bar"]).await.unwrap();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let msg_payload = rx.recv().await.unwrap();
            assert_eq!(msg_payload.kind, PushKind::Subscribe);

            let _: () = publish_conn.publish("foo", "foobar").await.unwrap();

            let msg_payload = rx.recv().await.unwrap();
            assert_eq!(msg_payload.kind, PushKind::Subscribe);
            let msg_payload = rx.recv().await.unwrap();
            assert_eq!(msg_payload.kind, PushKind::Subscribe);
            let msg_payload = rx.recv().await.unwrap();
            assert_eq!(msg_payload.kind, PushKind::Message);
        }

        #[async_test]
        async fn test_non_transaction_errors_do_not_affect_other_results_in_pipeline(
            mut conn: impl AsyncCommands,
        ) {
            conn.lpush::<&str, &str, ()>("key", "value").await.unwrap();

            let mut results: Vec<Value> = conn
                .req_packed_commands(
                    redis::pipe()
                        .get("key") // WRONGTYPE
                        .llen("key"),
                    0,
                    2,
                )
                .await
                .unwrap();

            assert_eq!(results.pop().unwrap(), redis_value!(1));
            assert_matches!(results.pop().unwrap().extract_error(), Err(_));
        }

        #[async_test]
        async fn test_pub_sub_multiple() {
            let ctx = TestContext::default();
            let redis = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP3);
            let connection_info = ctx.server.connection_info().set_redis_settings(redis);
            let client = redis::Client::open(connection_info).unwrap();

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::AsyncConnectionConfig::new().set_push_sender(tx);
            let mut conn = client
                .get_multiplexed_async_connection_with_config(&config)
                .await
                .unwrap();
            let pub_count = 10;
            let channel_name = "phonewave".to_string();
            conn.subscribe(channel_name.clone()).await.unwrap();
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Subscribe);

            let mut publish_conn = ctx.async_connection().await.unwrap();
            for i in 0..pub_count {
                let _: () = publish_conn
                    .publish(channel_name.clone(), format!("banana {i}"))
                    .await
                    .unwrap();
            }
            for i in 0..pub_count {
                let push = rx.recv().await.unwrap();
                assert_eq!(push.kind, PushKind::Message);
                assert_eq!(
                    push.data,
                    vec![
                        redis_value!("phonewave"),
                        redis_value!(format!("banana {i}")),
                    ]
                );
            }
            assert_matches!(rx.try_recv(), Err(_));

            //Lets test if unsubscribing from individual channel subscription works
            let _: () = publish_conn
                .publish(channel_name.clone(), "banana!")
                .await
                .unwrap();
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Message);
            assert_eq!(
                push.data,
                vec![redis_value!("phonewave"), redis_value!("banana!")]
            );

            //Giving none for channel id should unsubscribe all subscriptions from that channel and send unsubcribe command to server.
            conn.unsubscribe(channel_name.clone()).await.unwrap();
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Unsubscribe);
            let _: () = publish_conn
                .publish(channel_name.clone(), "banana!")
                .await
                .unwrap();
            //Let's wait for 100ms to make sure there is nothing in channel.
            sleep(Duration::from_millis(100).into()).await;
            assert_matches!(rx.try_recv(), Err(_));
        }

        #[async_test]
        async fn test_pub_sub_requires_resp3() {
            if use_protocol().supports_resp3() {
                return;
            }
            let ctx = TestContext::default();
            let mut conn = ctx.async_connection().await.unwrap();

            let res = conn.subscribe("foo").await;

            assert_eq!(
                res.unwrap_err().kind(),
                redis::ErrorKind::InvalidClientConfig
            );
        }

        #[async_test]
        async fn test_push_sender_send_on_disconnect() {
            let ctx = TestContext::default();
            let redis = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP3);
            let connection_info = ctx.server.connection_info().set_redis_settings(redis);
            let client = redis::Client::open(connection_info).unwrap();

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::AsyncConnectionConfig::new().set_push_sender(tx);
            let mut conn = client
                .get_multiplexed_async_connection_with_config(&config)
                .await
                .unwrap();

            let _: () = conn.set("A", "1").await.unwrap();
            assert_eq!(rx.try_recv().unwrap_err(), TryRecvError::Empty);
            kill_client_async(&mut conn, &ctx.client).await.unwrap();

            assert_eq!(rx.recv().await.unwrap().kind, PushKind::Disconnection);
        }

        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_manager_should_resubscribe_to_pubsub_channels_after_disconnect() {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

            let max_delay_between_attempts = Duration::from_millis(2);
            let config = redis::aio::ConnectionManagerConfig::new()
                .set_push_sender(tx)
                .set_automatic_resubscription()
                .set_max_delay(max_delay_between_attempts);

            let mut pubsub_conn = ctx
                .client
                .get_connection_manager_with_config(config)
                .await
                .unwrap();
            let _: () = pubsub_conn
                .subscribe(&["phonewave", "foo", "bar"])
                .await
                .unwrap();
            let _: () = pubsub_conn.psubscribe(&["zoom*"]).await.unwrap();
            let _: () = pubsub_conn.unsubscribe("foo").await.unwrap();

            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Subscribe);
            assert_eq!(push.data, vec![redis_value!("phonewave"), redis_value!(1)]);
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Subscribe);
            assert_eq!(push.data, vec![redis_value!("foo"), redis_value!(2)]);
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Subscribe);
            assert_eq!(push.data, vec![redis_value!("bar"), redis_value!(3)]);
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::PSubscribe);
            assert_eq!(push.data, vec![redis_value!("zoom*"), redis_value!(4)]);
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Unsubscribe);
            assert_eq!(push.data, vec![redis_value!("foo"), redis_value!(3)]);

            let addr = ctx.server.client_addr().clone();
            drop(ctx);
            // a yield, to let the connection manager to notice the broken connection.
            // this is required to reduce differences in test runs between smol & tokio runtime.
            sleep(Duration::from_millis(1).into()).await;
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Disconnection);
            let ctx = TestContextBuilder::new().address(addr).build();

            let push1 = rx.recv().await.unwrap();
            assert_eq!(push1.kind, PushKind::Subscribe);
            // we don't know the order that the resubscription requests will be sent in, so we check if both were received, in either order.
            let push2 = rx.recv().await.unwrap();
            assert_eq!(push2.kind, PushKind::Subscribe);
            assert!(
                (push1.data == vec![redis_value!("phonewave"), redis_value!(1)]
                    && push2.data == vec![redis_value!("bar"), redis_value!(2)])
                    || (push1.data == vec![redis_value!("bar"), redis_value!(1)]
                        && push2.data == vec![redis_value!("phonewave"), redis_value!(2)])
            );
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::PSubscribe);
            assert_eq!(push.data, vec![redis_value!("zoom*"), redis_value!(3)]);

            let mut publish_conn = ctx.async_connection().await.unwrap();
            let _: () = publish_conn.publish("phonewave", "banana").await.unwrap();

            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Message);
            assert_eq!(
                push.data,
                vec![redis_value!("phonewave"), redis_value!("banana")]
            );

            // this should be skipped, because we unsubscribed from foo
            let _: () = publish_conn.publish("foo", "goo").await.unwrap();
            let _: () = publish_conn.publish("zoomer", "foobar").await.unwrap();
            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::PMessage);
            assert_eq!(
                push.data,
                vec![
                    redis_value!("zoom*"),
                    redis_value!("zoomer"),
                    redis_value!("foobar"),
                ]
            );

            // no more messages should be sent.
            assert_matches!(rx.try_recv(), Err(_));
        }

        // A server that sends the confirmations of a resubscription far apart, which happens with
        // a real server when there are many channels or when the network is slow.
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_manager_resubscription_awaits_all_confirmations() {
            fn fake_redis(listener: std::net::TcpListener) {
                use std::io::Write;

                for is_reconnected in [false, true] {
                    let (mut stream, _) = listener.accept().unwrap();
                    let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                    let mut parser = redis::Parser::new();

                    while let Ok(request) = parser.parse_value(&mut reader) {
                        let args: Vec<String> = redis::from_redis_value(request).unwrap();
                        match args[0].as_str() {
                            "HELLO" => stream.write_all(b"%0\r\n").unwrap(),
                            "CLIENT" => stream.write_all(b"+OK\r\n").unwrap(),
                            "SUBSCRIBE" | "PSUBSCRIBE" => {
                                for channel in &args[1..] {
                                    if is_reconnected {
                                        std::thread::sleep(Duration::from_millis(50));
                                    }
                                    let kind = args[0].to_lowercase();
                                    write!(
                                        stream,
                                        ">3\r\n${}\r\n{kind}\r\n${}\r\n{channel}\r\n:1\r\n",
                                        kind.len(),
                                        channel.len()
                                    )
                                    .unwrap();
                                }
                                if !is_reconnected && args[0] == "PSUBSCRIBE" {
                                    // Drops the connection.
                                    break;
                                }
                            }
                            "ECHO" => {
                                write!(stream, "+{}\r\n", args[1]).unwrap();
                            }
                            command => panic!("unexpected command {command}"),
                        }
                    }
                }
            }

            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || fake_redis(listener));

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::aio::ConnectionManagerConfig::new()
                .set_push_sender(tx)
                .set_automatic_resubscription()
                .set_response_timeout(Some(Duration::from_secs(5)));
            let client =
                redis::Client::open(format!("redis://127.0.0.1:{port}/?protocol=resp3")).unwrap();
            let mut manager = client
                .get_connection_manager_with_config(config)
                .await
                .unwrap();
            manager.subscribe(&["a", "b", "c"]).await.unwrap();
            manager.psubscribe(&["d*", "e*"]).await.unwrap();

            while rx.recv().await.unwrap().kind != PushKind::Disconnection {}

            // The confirmations of the resubscription must not be taken as these replies.
            for i in 0..5 {
                let reply: Value = cmd("ECHO").arg(i).query_async(&mut manager).await.unwrap();
                assert_eq!(reply, Value::SimpleString(i.to_string()));
            }
        }

        // Runs `command` concurrently with a PING on a clone of the sink, and asserts that the
        // command succeeded and that the PING response wasn't corrupted by the command's
        // confirmations.
        async fn assert_ping_uncorrupted_during(
            command: impl std::future::Future<Output = RedisResult<()>>,
            ping_sink: &mut PubSubSink,
        ) {
            let (command_result, ping_result) =
                futures::future::join(command, ping_sink.ping::<Value>()).await;
            command_result.unwrap();
            assert_is_pong(ping_result.unwrap());
        }

        // Publishes "banana" to `channel` and asserts that the stream receives it.
        async fn assert_receives_message(
            publish_conn: &mut MultiplexedConnection,
            stream: &mut PubSubStream,
            channel: &str,
        ) {
            let _: () = publish_conn.publish(channel, "banana").await.unwrap();
            let message = stream.next().await.unwrap();
            assert_eq!(message.get_payload::<String>().unwrap(), "banana");
        }

        async fn assert_subscribe_awaits_all_confirmations(kind: SubscriptionKind) {
            let ctx = TestContext::default();
            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut ping_sink = sink.clone();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let channels = ["issue-2423-sub-a", "issue-2423-sub-b"];
            assert_ping_uncorrupted_during(kind.subscribe(&mut sink, &channels), &mut ping_sink)
                .await;

            // The connection isn't left with unattributed confirmations, so it still works.
            assert_is_pong(sink.ping::<Value>().await.unwrap());

            // Messages for the subscribed channels are still passed through to the stream.
            for channel in channels {
                assert_receives_message(&mut publish_conn, &mut stream, channel).await;
            }
        }

        #[async_test]
        async fn test_pubsub_subscribe_awaits_all_confirmations_issue_2423() {
            assert_subscribe_awaits_all_confirmations(SubscriptionKind::Channel).await;
        }

        #[async_test]
        async fn test_pubsub_psubscribe_awaits_all_confirmations_issue_2423() {
            assert_subscribe_awaits_all_confirmations(SubscriptionKind::Pattern).await;
        }

        async fn assert_unsubscribe_awaits_all_confirmations(kind: SubscriptionKind) {
            let ctx = TestContext::default();
            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut ping_sink = sink.clone();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let channels = ["issue-2423-unsub-a", "issue-2423-unsub-b"];
            kind.subscribe(&mut sink, &channels).await.unwrap();
            // A subscription of the other kind stays subscribed, so messages can still be
            // received afterwards.
            kind.other()
                .subscribe(&mut sink, &["issue-2423-unsub-stay"])
                .await
                .unwrap();

            assert_ping_uncorrupted_during(kind.unsubscribe(&mut sink, &channels), &mut ping_sink)
                .await;

            assert_receives_message(&mut publish_conn, &mut stream, "issue-2423-unsub-stay").await;
        }

        #[async_test]
        async fn test_pubsub_unsubscribe_awaits_all_confirmations_issue_2423() {
            assert_unsubscribe_awaits_all_confirmations(SubscriptionKind::Channel).await;
        }

        #[async_test]
        async fn test_pubsub_punsubscribe_awaits_all_confirmations_issue_2423() {
            assert_unsubscribe_awaits_all_confirmations(SubscriptionKind::Pattern).await;
        }

        // Subscribing to one channel and then unsubscribing from it and from channels that were
        // never subscribed must leave the connection usable - the server sends a confirmation
        // for every argument, including the ones that weren't subscribed.
        async fn assert_partial_unsubscribe_leaves_connection_usable(kind: SubscriptionKind) {
            let ctx = TestContext::default();
            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut ping_sink = sink.clone();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            kind.subscribe(&mut sink, &["issue-2423-partial-a"])
                .await
                .unwrap();

            assert_ping_uncorrupted_during(
                kind.unsubscribe(
                    &mut sink,
                    &[
                        "issue-2423-partial-a",
                        "issue-2423-partial-b",
                        "issue-2423-partial-c",
                    ],
                ),
                &mut ping_sink,
            )
            .await;

            // The connection isn't left with unattributed confirmations, so it still works.
            assert_is_pong(sink.ping::<Value>().await.unwrap());

            // Messages can still be received after re-subscribing.
            kind.subscribe(&mut sink, &["issue-2423-partial-a"])
                .await
                .unwrap();
            assert_receives_message(&mut publish_conn, &mut stream, "issue-2423-partial-a").await;
        }

        #[async_test]
        async fn test_pubsub_partial_unsubscribe_leaves_connection_usable_issue_2423() {
            assert_partial_unsubscribe_leaves_connection_usable(SubscriptionKind::Channel).await;
        }

        #[async_test]
        async fn test_pubsub_partial_punsubscribe_leaves_connection_usable_issue_2423() {
            assert_partial_unsubscribe_leaves_connection_usable(SubscriptionKind::Pattern).await;
        }

        // A zero-argument UNSUBSCRIBE/PUNSUBSCRIBE is answered with one confirmation per active
        // subscription (or a single confirmation with a nil channel when there are none), so the
        // number of confirmations is resolved from the tracked subscriptions when the first
        // confirmation arrives.

        async fn assert_empty_unsubscribe_does_not_corrupt_connection(kind: SubscriptionKind) {
            let ctx = TestContext::default();
            let (mut sink, mut stream) = ctx.async_pubsub().await.unwrap().split();
            let mut ping_sink = sink.clone();
            let mut publish_conn = ctx.async_connection().await.unwrap();

            let channels = ["issue-2423-empty-a", "issue-2423-empty-b"];
            kind.subscribe(&mut sink, &channels).await.unwrap();
            // A subscription of the other kind stays subscribed, so messages can still be
            // received after the subscriptions of this kind are removed.
            kind.other()
                .subscribe(&mut sink, &["issue-2423-empty-stay"])
                .await
                .unwrap();

            assert_ping_uncorrupted_during(kind.unsubscribe(&mut sink, &[]), &mut ping_sink).await;

            // The staying subscription still receives messages.
            assert_receives_message(&mut publish_conn, &mut stream, "issue-2423-empty-stay").await;

            // An empty unsubscribe with no subscriptions of this kind is answered with a single
            // confirmation.
            kind.unsubscribe(&mut sink, &[]).await.unwrap();
        }

        #[async_test]
        async fn test_pubsub_empty_unsubscribe_does_not_corrupt_connection_issue_2423() {
            assert_empty_unsubscribe_does_not_corrupt_connection(SubscriptionKind::Channel).await;
        }

        #[async_test]
        async fn test_pubsub_empty_punsubscribe_does_not_corrupt_connection_issue_2423() {
            assert_empty_unsubscribe_does_not_corrupt_connection(SubscriptionKind::Pattern).await;
        }

        // A subscription command that is rejected by the server is answered with a single error
        // rather than with confirmations, and the error must not be swallowed.
        #[async_test]
        async fn test_pubsub_rejected_subscribe_fails_without_waiting_issue_2423() {
            let ctx = TestContext::default();
            let mut pubsub_conn = ctx.async_pubsub().await.unwrap();

            let error = pubsub_conn
                .subscribe(Vec::<String>::new())
                .await
                .unwrap_err();
            assert_eq!(
                error.kind(),
                ErrorKind::Server(ServerErrorKind::ResponseError)
            );

            // The connection is still usable.
            assert_is_pong(pubsub_conn.ping::<Value>().await.unwrap());
        }

        // Runs a scenario on a fresh multiplexed connection that passes its pushes to the
        // returned channel. Subscriptions on a multiplexed connection require RESP3.
        async fn assert_scenario_on_multiplexed(kind: SubscriptionKind, scenario: Scenario) {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::AsyncConnectionConfig::new().set_push_sender(tx);
            let conn = ctx
                .client
                .get_multiplexed_async_connection_with_config(&config)
                .await
                .unwrap();

            assert_scenario_on(TAG, kind, scenario, conn, &mut rx).await;
        }

        #[async_test]
        async fn test_multiplexed_subscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Channel, Scenario::Subscribe).await;
        }

        #[async_test]
        async fn test_multiplexed_psubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Pattern, Scenario::Subscribe).await;
        }

        #[async_test]
        async fn test_multiplexed_unsubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Channel, Scenario::Unsubscribe).await;
        }

        #[async_test]
        async fn test_multiplexed_punsubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Pattern, Scenario::Unsubscribe).await;
        }

        #[async_test]
        async fn test_multiplexed_partial_unsubscribe_leaves_connection_usable_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Channel, Scenario::PartialUnsubscribe)
                .await;
        }

        #[async_test]
        async fn test_multiplexed_partial_punsubscribe_leaves_connection_usable_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Pattern, Scenario::PartialUnsubscribe)
                .await;
        }

        #[async_test]
        async fn test_multiplexed_empty_unsubscribe_does_not_corrupt_connection_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Channel, Scenario::EmptyUnsubscribe)
                .await;
        }

        #[async_test]
        async fn test_multiplexed_empty_punsubscribe_does_not_corrupt_connection_issue_2423() {
            assert_scenario_on_multiplexed(SubscriptionKind::Pattern, Scenario::EmptyUnsubscribe)
                .await;
        }

        // A subscription command that is rejected by the server is answered with a single error
        // rather than with confirmations, so the request must not wait for confirmations that
        // will never arrive.
        #[async_test]
        async fn test_multiplexed_rejected_subscribe_fails_without_waiting_issue_2423() {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }

            let mut conn = ctx.client.get_multiplexed_async_connection().await.unwrap();

            let error = conn.subscribe(Vec::<String>::new()).await.unwrap_err();
            assert_eq!(
                error.kind(),
                ErrorKind::Server(ServerErrorKind::ResponseError)
            );

            // The connection is still usable.
            let key = probe_key(TAG);
            set_probe_key(&mut conn, &key).await;
            assert_connection_usable(&mut conn, &key).await;
        }

        // A subscription command sent through the raw command interface waits for all of its
        // confirmations, like the built-in subscription methods.
        // https://github.com/redis-rs/redis-rs/issues/2533
        #[async_test]
        async fn test_multiplexed_raw_subscription_commands_await_all_confirmations_issue_2533() {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }

            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::AsyncConnectionConfig::new().set_push_sender(tx);
            let mut conn = ctx
                .client
                .get_multiplexed_async_connection_with_config(&config)
                .await
                .unwrap();
            let key = probe_key("issue-2533");
            set_probe_key(&mut conn, &key).await;

            let mut commands = vec![("SUBSCRIBE", "UNSUBSCRIBE"), ("PSUBSCRIBE", "PUNSUBSCRIBE")];
            // Sharded pub/sub was added in Redis 7.0.
            if ctx.supports(REDIS_CE_7_0) {
                commands.push(("SSUBSCRIBE", "SUNSUBSCRIBE"));
            }

            let names = ["issue-2533-a", "issue-2533-b", "issue-2533-c"];
            for (subscribe, unsubscribe) in commands {
                // The last unsubscribe has no arguments, so it's confirmed once for the remaining
                // subscription.
                for (command, args) in [
                    (subscribe, &names[..]),
                    (unsubscribe, &names[..2]),
                    (unsubscribe, &[][..]),
                ] {
                    let mut raw = cmd(command);
                    raw.arg(args);
                    let mut command_conn = conn.clone();
                    assert_requests_uncorrupted_during(
                        async move { raw.exec_async(&mut command_conn).await },
                        &conn,
                        &key,
                    )
                    .await;
                }
            }

            assert_connection_usable(&mut conn, &key).await;
        }

        // Runs a scenario on a fresh connection manager that passes its pushes to the returned
        // channel. Subscriptions on a connection manager require RESP3.
        #[cfg(feature = "connection-manager")]
        async fn assert_scenario_on_connection_manager(kind: SubscriptionKind, scenario: Scenario) {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::aio::ConnectionManagerConfig::new().set_push_sender(tx);
            let conn = ctx
                .client
                .get_connection_manager_with_config(config)
                .await
                .unwrap();

            assert_scenario_on(TAG, kind, scenario, conn, &mut rx).await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_subscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_connection_manager(SubscriptionKind::Channel, Scenario::Subscribe)
                .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_psubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_connection_manager(SubscriptionKind::Pattern, Scenario::Subscribe)
                .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_unsubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_connection_manager(SubscriptionKind::Channel, Scenario::Unsubscribe)
                .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_punsubscribe_awaits_all_confirmations_issue_2423() {
            assert_scenario_on_connection_manager(SubscriptionKind::Pattern, Scenario::Unsubscribe)
                .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_partial_unsubscribe_leaves_connection_usable_issue_2423() {
            assert_scenario_on_connection_manager(
                SubscriptionKind::Channel,
                Scenario::PartialUnsubscribe,
            )
            .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_partial_punsubscribe_leaves_connection_usable_issue_2423()
        {
            assert_scenario_on_connection_manager(
                SubscriptionKind::Pattern,
                Scenario::PartialUnsubscribe,
            )
            .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_empty_unsubscribe_does_not_corrupt_connection_issue_2423()
        {
            assert_scenario_on_connection_manager(
                SubscriptionKind::Channel,
                Scenario::EmptyUnsubscribe,
            )
            .await;
        }

        // https://github.com/redis-rs/redis-rs/issues/2423
        #[cfg(feature = "connection-manager")]
        #[async_test]
        async fn test_connection_manager_empty_punsubscribe_does_not_corrupt_connection_issue_2423()
        {
            assert_scenario_on_connection_manager(
                SubscriptionKind::Pattern,
                Scenario::EmptyUnsubscribe,
            )
            .await;
        }
    }

    #[async_test]
    async fn test_async_basic_pipe_with_parsing_error(mut conn: impl ConnectionLike) {
        // Tests a specific case involving repeated errors in transactions.

        // create a transaction where 2 errors are returned.
        // we call EVALSHA twice with no loaded script, thus triggering 2 errors.
        redis::pipe()
            .atomic()
            .cmd("EVALSHA")
            .arg("foobar")
            .arg(0)
            .cmd("EVALSHA")
            .arg("foobar")
            .arg(0)
            .query_async::<((), ())>(&mut conn)
            .await
            .expect_err("should return an error");

        assert!(
            // Arbitrary Redis command that should not return an error.
            redis::cmd("SMEMBERS")
                .arg("nonexistent_key")
                .query_async::<Vec<String>>(&mut conn)
                .await
                .is_ok(),
            "Failed transaction should not interfere with future calls."
        );
    }

    #[async_test]
    #[cfg(feature = "connection-manager")]
    async fn test_connection_manager_reconnect_after_delay() {
        let max_delay_between_attempts = Duration::from_millis(2);
        let mut config = redis::aio::ConnectionManagerConfig::new()
            .set_exponent_base(10000.0)
            .set_max_delay(max_delay_between_attempts);

        let ctx = TestContext::default();
        let protocol = ctx.protocol;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        if ctx.protocol.supports_resp3() {
            config = config.set_push_sender(tx);
        }
        let mut manager =
            redis::aio::ConnectionManager::new_with_config(ctx.client.clone(), config)
                .await
                .unwrap();

        // Store the server's address and kill the server
        let addr = ctx.server.client_addr().clone();
        drop(ctx);

        let result: RedisResult<redis::Value> = manager.set("foo", "bar").await;
        // we expect a connection failure error.
        assert!(result.unwrap_err().is_unrecoverable_error());
        if protocol.supports_resp3() {
            assert_eq!(rx.recv().await.unwrap().kind, PushKind::Disconnection);
        }

        // Start a new server, re-using the previous address
        let _ctx = TestContextBuilder::new().address(addr).build();

        for _ in 0..5 {
            let Ok(result) = manager.set::<_, _, Value>("foo", "bar").await else {
                sleep(Duration::from_millis(3).into()).await;
                continue;
            };
            assert_eq!(result, redis::Value::Okay);
            if protocol.supports_resp3() {
                assert_matches!(rx.try_recv(), Err(_));
            }
            return;
        }
        panic!("failed to reconnect");
    }

    #[cfg(feature = "connection-manager")]
    #[async_test]
    async fn test_manager_should_reconnect_without_actions_if_resp3_is_set() {
        let ctx = TestContext::default();
        if !ctx.protocol.supports_resp3() {
            return;
        }

        let max_delay_between_attempts = Duration::from_millis(2);
        let config = redis::aio::ConnectionManagerConfig::new()
            .set_exponent_base(10000.0)
            .set_max_delay(max_delay_between_attempts);

        let mut conn = ctx
            .client
            .get_connection_manager_with_config(config)
            .await
            .unwrap();

        let addr = ctx.server.client_addr().clone();
        drop(ctx);
        let _ctx = TestContextBuilder::new().address(addr).build();

        sleep(Duration::from_secs_f32(0.01).into()).await;

        assert_matches!(cmd("PING").exec_async(&mut conn).await, Ok(_));
    }

    #[cfg(feature = "connection-manager")]
    #[async_test]
    async fn test_manager_should_completely_disconnect_when_drop() {
        let ctx = TestContext::default();
        let redis = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP3);
        let connection_info = ctx.server.connection_info().set_redis_settings(redis);
        let client = redis::Client::open(connection_info).unwrap();

        let number_of_connections;

        {
            let mut conn = client
                .get_connection_manager_with_config(redis::aio::ConnectionManagerConfig::new())
                .await
                .unwrap();
            let connections: String = cmd("CLIENT")
                .arg("LIST")
                .query_async(&mut conn)
                .await
                .unwrap();

            number_of_connections = connections.lines().collect::<Vec<_>>().len();
        }
        {
            let mut conn = client
                .get_connection_manager_with_config(redis::aio::ConnectionManagerConfig::new())
                .await
                .unwrap();
            let connections: String = cmd("CLIENT")
                .arg("LIST")
                .query_async(&mut conn)
                .await
                .unwrap();

            assert_eq!(
                number_of_connections,
                connections.lines().collect::<Vec<_>>().len()
            );
        }
    }

    #[cfg(feature = "connection-manager")]
    #[async_test]
    async fn test_manager_should_reconnect_without_actions_if_push_sender_is_set_even_after_sender_returns_error()
     {
        let ctx = TestContext::default();
        if !ctx.protocol.supports_resp3() {
            return;
        }
        println!("running");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let max_delay_between_attempts = Duration::from_millis(2);
        let config = redis::aio::ConnectionManagerConfig::new()
            .set_exponent_base(10000.0)
            .set_push_sender(tx)
            .set_max_delay(max_delay_between_attempts);

        let mut conn = ctx
            .client
            .get_connection_manager_with_config(config)
            .await
            .unwrap();

        let addr = ctx.server.client_addr().clone();
        // drop once, to trigger reconnect and sending the push message
        drop(ctx);
        let push = rx.recv().await.unwrap();
        assert_eq!(push.kind, PushKind::Disconnection);
        let _ctx = TestContextBuilder::new().address(addr.clone()).build();

        assert_matches!(cmd("PING").exec_async(&mut conn).await, Ok(_));
        assert_matches!(rx.try_recv(), Err(_));

        // drop again, to verify that the mechanism works even after the sender returned an error.
        drop(_ctx);
        let push = rx.recv().await.unwrap();
        assert_eq!(push.kind, PushKind::Disconnection);
        let _ctx = TestContextBuilder::new().address(addr).build();

        sleep(Duration::from_secs_f32(0.01).into()).await;
        assert_matches!(cmd("PING").exec_async(&mut conn).await, Ok(_));
        assert_matches!(rx.try_recv(), Err(_));
    }

    #[async_test]
    async fn test_multiplexed_connection_kills_connection_on_drop_even_when_blocking() {
        let ctx = TestContext::default();

        let mut conn = ctx.async_connection().await.unwrap();
        let mut connection_to_dispose_of = ctx.async_connection().await.unwrap();
        connection_to_dispose_of.set_response_timeout(Duration::from_millis(1));

        async fn count_ids(conn: &mut impl redis::aio::ConnectionLike) -> RedisResult<usize> {
            let initial_connections: String =
                cmd("CLIENT").arg("LIST").query_async(conn).await.unwrap();

            Ok(initial_connections
                .as_bytes()
                .windows(3)
                .filter(|substr| substr == b"id=")
                .count())
        }

        assert_eq!(count_ids(&mut conn).await.unwrap(), 2);

        let command_that_blocks = cmd("BLPOP")
            .arg("foo")
            .arg(0)
            .exec_async(&mut connection_to_dispose_of)
            .await;

        let err = command_that_blocks.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Io);

        drop(connection_to_dispose_of);

        sleep(Duration::from_millis(10).into()).await;

        assert_eq!(count_ids(&mut conn).await.unwrap(), 1);
    }

    #[async_test]
    async fn test_monitor() {
        let ctx = TestContext::default();

        let mut conn = ctx.async_connection().await.unwrap();
        let monitor_conn = ctx.client.get_async_monitor().await.unwrap();
        let mut stream = monitor_conn.into_on_message();

        let _: () = conn.set("foo", "bar").await.unwrap();

        let msg: String = stream.next().await.unwrap();
        assert!(msg.ends_with("\"SET\" \"foo\" \"bar\""));

        drop(ctx);

        assert!(stream.next().await.is_none());
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    mod mtls_test {
        use super::*;
        use redis_test::utils::build_single_client;

        #[rstest::rstest]
        #[cfg_attr(feature = "tokio-comp", case::tokio(RuntimeType::Tokio))]
        #[cfg_attr(feature = "smol-comp", case::smol(RuntimeType::Smol))]
        fn test_should_connect_mtls(#[case] runtime: RuntimeType) {
            let ctx = TestContextBuilder::new().mtls(true).build();

            let connect = ctx.client.get_multiplexed_async_connection();
            block_on_all(
                async move {
                    let mut con = connect.await.unwrap();

                    redis::cmd("SET")
                        .arg("key1")
                        .arg(b"foo")
                        .exec_async(&mut con)
                        .await
                        .unwrap();
                    let result = redis::cmd("GET").arg(&["key1"]).query_async(&mut con).await;
                    assert_eq!(result, Ok("foo".to_string()));
                },
                runtime,
            );
        }

        #[rstest::rstest]
        #[cfg_attr(feature = "tokio-comp", case::tokio(RuntimeType::Tokio))]
        #[cfg_attr(feature = "smol-comp", case::smol(RuntimeType::Smol))]
        fn test_should_not_connect_if_tls_active(#[case] runtime: RuntimeType) {
            let ctx = TestContextBuilder::new().mtls(true).build();

            let client =
                build_single_client(ctx.server.connection_info(), &ctx.server.tls_paths, false)
                    .unwrap();
            let connect = client.get_multiplexed_async_connection();
            let result = block_on_all(
                async move {
                    let mut con = connect.await?;
                    redis::cmd("SET")
                        .arg("key1")
                        .arg(b"foo")
                        .exec_async(&mut con)
                        .await
                        .unwrap();
                    let result = redis::cmd("GET").arg(&["key1"]).query_async(&mut con).await;
                    assert_eq!(result, Ok("foo".to_string()));
                    result
                },
                runtime,
            );

            // depends on server type set (REDISRS_SERVER_TYPE)
            match ctx.server.connection_info().addr() {
                redis::ConnectionAddr::TcpTls { .. } => {
                    if result.is_ok() {
                        panic!(
                            "Must NOT be able to connect without client credentials if server accepts TLS"
                        );
                    }
                }
                _ => {
                    if result.is_err() {
                        panic!(
                            "Must be able to connect without client credentials if server does NOT accept TLS"
                        );
                    }
                }
            }
        }
    }

    #[async_test]
    #[cfg(feature = "connection-manager")]
    async fn test_resp3_pushes_connection_manager() {
        let ctx = TestContext::default();
        let redis = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP3);
        let connection_info = ctx.server.connection_info().set_redis_settings(redis);
        let client = redis::Client::open(connection_info).unwrap();

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let config = redis::aio::ConnectionManagerConfig::new().set_push_sender(tx);
        let mut manager = redis::aio::ConnectionManager::new_with_config(client, config)
            .await
            .unwrap();
        manager
            .send_packed_command(cmd("CLIENT").arg("TRACKING").arg("ON"))
            .await
            .unwrap();
        let pipe = build_simple_pipeline_for_invalidation();
        let _: RedisResult<()> = pipe.query_async(&mut manager).await;
        let _: i32 = manager.get("key_1").await.unwrap();
        let redis::PushInfo { kind, data, .. } = rx.try_recv().unwrap();
        assert_eq!(
            (PushKind::Invalidate, vec![redis_value!(["key_1"])]),
            (kind, data)
        );
    }

    #[async_test]
    async fn test_select_db() {
        let ctx = TestContext::default();
        let redis = redis_settings().set_db(5);
        let connection_info = ctx.server.connection_info().set_redis_settings(redis);
        let client = redis::Client::open(connection_info).unwrap();

        let mut connection = client.get_multiplexed_async_connection().await.unwrap();

        let info: String = redis::cmd("CLIENT")
            .arg("info")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(info.contains("db=5"));
    }

    #[async_test]
    async fn test_select_db_out_of_range() {
        let ctx = TestContext::default();
        let redis = redis_settings().set_db(100_000);
        let connection_info = ctx.server.connection_info().set_redis_settings(redis);
        let client = redis::Client::open(connection_info).unwrap();

        let err = client
            .get_multiplexed_async_connection()
            .await
            .err()
            .unwrap();
        assert_eq!(
            err.kind(),
            ServerErrorKind::DbIndexOutOfRange.into(),
            "{err}"
        );
        assert_eq!(err.code(), Some("ERR"));
    }

    #[async_test]
    async fn test_multiplexed_connection_send_single_disconnect_on_connection_failure() {
        let mut ctx = TestContext::default();
        if !ctx.protocol.supports_resp3() {
            return;
        }

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let config = redis::AsyncConnectionConfig::new().set_push_sender(tx);
        let _res = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();
        drop(config);
        ctx.stop_server();

        assert_eq!(rx.recv().await.unwrap().kind, PushKind::Disconnection);
        sleep(Duration::from_millis(1).into()).await;
        assert_matches!(rx.try_recv(), Err(_));
        assert!(rx.is_closed());
    }

    #[async_test]
    async fn test_fail_on_empty_command() {
        let ctx = TestContext::default();
        let mut connection = ctx.async_connection().await.unwrap();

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

    mod transaction {
        use futures::future::join;

        use super::*;

        async fn check_unwatched(con: &mut impl AsyncCommands) {
            let info: String = cmd("CLIENT").arg("INFO").query_async(con).await.unwrap();
            assert!(
                info.contains("watch=0") || !info.contains("watch"),
                "{info}"
            );
        }

        #[async_test]
        async fn test_simple_case_success(mut con: impl AsyncCommands + Clone) {
            let res: Vec<usize> = redis::aio::transaction_async(
                con.clone(),
                &["x", "y"],
                |mut con, mut pipe| async move {
                    pipe.set("x", 42)
                        .ignore()
                        .set("y", 21)
                        .ignore()
                        .get("x")
                        .get("y")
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
            let ctx = TestContext::default();
            let con1 = ctx.async_connection().await.unwrap();
            let mut con2 = ctx.async_connection().await.unwrap();

            let attempts = Arc::new(AtomicUsize::new(0));
            let transaction_started = Arc::new(tokio::sync::Notify::new());
            let transaction_started_clone = transaction_started.clone();
            let interfering_value_sent = Arc::new(tokio::sync::Notify::new());
            let interfering_value_sent_clone = interfering_value_sent.clone();

            let res: Vec<usize> = join(
                redis::aio::transaction_async(con1.clone(), &["x", "y"], |mut con, mut pipe| {
                    let attempts = attempts.clone();
                    let transaction_started = transaction_started_clone.clone();
                    let interfering_value_sent = interfering_value_sent_clone.clone();
                    async move {
                        transaction_started.notify_one();
                        interfering_value_sent.notified().await;
                        let res = attempts.fetch_add(1, Ordering::Relaxed);

                        pipe.set("x", res)
                            .ignore()
                            .get("x")
                            .query_async(&mut con)
                            .await
                    }
                }),
                async move {
                    transaction_started.notified().await;
                    () = con2.set("x", "interfering_value").await.unwrap();
                    interfering_value_sent.notify_one();
                    // we do this again, in order to let the next transaction pass
                    transaction_started.notified().await;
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
            let ctx = TestContext::default();
            let con = ctx.async_connection().await.unwrap();

            let attempts = Arc::new(AtomicUsize::new(0));

            let res: Vec<usize> =
                redis::aio::transaction_async(con.clone(), &["x", "y"], |_con, _pipe| {
                    let attempts = attempts.clone();
                    async move {
                        let res = attempts.fetch_add(1, Ordering::Relaxed);

                        if res > 1 {
                            return Ok(Some(vec![res]));
                        }

                        Ok(None)
                    }
                })
                .await
                .unwrap();

            assert_eq!(&res, &[2]);
            check_unwatched(&mut con.clone()).await;
        }

        #[async_test]
        async fn test_transaction_abort_if_internal_function_returns_error() {
            let ctx = TestContext::default();
            let con = ctx.async_connection().await.unwrap();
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

    #[cfg(feature = "connection-manager")]
    mod lazy_connection_manager {
        use super::*;

        #[async_test]
        async fn test_lazy_connection_manager_can_be_created_synchronously() {
            let ctx = TestContext::default();

            let config = redis::aio::ConnectionManagerConfig::new()
                .set_pipeline_buffer_size(100)
                .set_number_of_retries(3);

            let manager = ctx.client.get_connection_manager_lazy(config).unwrap();

            let mut manager = manager;
            let _: () = manager.set("key", "value").await.unwrap();
            let result: String = manager.get("key").await.unwrap();
            assert_eq!(result, "value");
        }

        #[async_test]
        async fn test_lazy_connection_manager_reconnects_after_disconnect() {
            let ctx = TestContext::default();

            let max_delay_between_attempts = Duration::from_millis(2);
            let config = redis::aio::ConnectionManagerConfig::new()
                .set_max_delay(max_delay_between_attempts);

            let mut manager = ctx.client.get_connection_manager_lazy(config).unwrap();

            let _: () = manager.set("key", "value").await.unwrap();

            let addr = ctx.server.client_addr().clone();
            drop(ctx);

            let result: RedisResult<String> = manager.get("key").await;
            let err = result.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Io);
            assert!(err.is_unrecoverable_error(), "{err}");

            let _ctx = TestContextBuilder::new().address(addr).build();

            for _ in 0..10 {
                sleep(Duration::from_millis(10).into()).await;
                if manager.set::<_, _, ()>("key2", "value2").await.is_ok() {
                    let result: String = manager.get("key2").await.unwrap();
                    assert_eq!(result, "value2");
                    return;
                }
            }
            panic!("Failed to reconnect after multiple attempts");
        }

        #[async_test]
        async fn test_lazy_connection_manager_reconnects_after_non_io_connection_error() {
            let ctx = TestContext::default();

            // The user doesn't exist yet, so connecting fails with a non-I/O error.
            let connection_info = ctx.server.connection_info().set_redis_settings(
                redis_settings()
                    .set_username("manager_user")
                    .set_password("password"),
            );
            let client = redis::Client::open(connection_info).unwrap();
            let config = redis::aio::ConnectionManagerConfig::new().set_number_of_retries(0);
            let mut manager = client.get_connection_manager_lazy(config).unwrap();

            let err = cmd("PING").exec_async(&mut manager).await.unwrap_err();
            assert!(!err.is_io_error(), "{err}");

            let mut admin = ctx.async_connection().await.unwrap();
            cmd("ACL")
                .arg("SETUSER")
                .arg("manager_user")
                .arg("on")
                .arg(">password")
                .arg("+@all")
                .exec_async(&mut admin)
                .await
                .unwrap();

            for _ in 0..5 {
                if cmd("PING").exec_async(&mut manager).await.is_ok() {
                    return;
                }
                sleep(Duration::from_millis(10).into()).await;
            }
            panic!("Failed to reconnect after a non-I/O connection error");
        }

        #[async_test]
        async fn test_connection_manager_does_not_retry_config_errors() {
            let ctx = TestContext::default();
            let invalid_db_client = redis::Client::open(
                ctx.server
                    .connection_info()
                    .set_redis_settings(redis_settings().set_db(100_000)),
            )
            .unwrap();

            let base_config = redis::aio::ConnectionManagerConfig::new()
                .set_min_delay(Duration::from_secs(10))
                .set_number_of_retries(3);

            let cases = [
                (
                    &ctx.client,
                    base_config.clone().set_concurrency_limit(0),
                    redis::ErrorKind::InvalidClientConfig,
                ),
                (
                    &invalid_db_client,
                    base_config,
                    ServerErrorKind::DbIndexOutOfRange.into(),
                ),
            ];

            for (client, config, expected_kind) in cases {
                let start = std::time::Instant::now();
                let err = client
                    .get_connection_manager_with_config(config.clone())
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), expected_kind, "{err}");
                assert!(
                    start.elapsed() < Duration::from_secs(2),
                    "config error should fail immediately without backoff retries (took {:?})",
                    start.elapsed()
                );

                let mut manager = client.get_connection_manager_lazy(config).unwrap();
                let start = std::time::Instant::now();
                let err1 = cmd("PING").exec_async(&mut manager).await.unwrap_err();
                let err2 = cmd("PING").exec_async(&mut manager).await.unwrap_err();
                assert_eq!(err1.kind(), expected_kind, "{err1}");
                assert_eq!(err2.kind(), expected_kind, "{err2}");
                assert!(
                    start.elapsed() < Duration::from_secs(2),
                    "lazy manager should not retry config errors (took {:?})",
                    start.elapsed()
                );
            }
        }

        #[async_test]
        async fn test_lazy_connection_manager_can_be_cloned_before_sending() {
            let ctx = TestContext::default();

            let config = redis::aio::ConnectionManagerConfig::new();
            let manager = ctx.client.get_connection_manager_lazy(config).unwrap();
            let mut manager1 = manager.clone();
            let mut manager2 = manager;

            let _: () = manager1.set("key1", "value1").await.unwrap();
            let _: () = manager2.set("key2", "value2").await.unwrap();

            let result1: String = manager1.get("key2").await.unwrap();
            let result2: String = manager2.get("key1").await.unwrap();

            assert_eq!(result1, "value2");
            assert_eq!(result2, "value1");
        }

        #[async_test]
        async fn test_lazy_connection_manager_with_resp3_push() {
            let ctx = TestContext::default();
            if !ctx.protocol.supports_resp3() {
                return;
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let config = redis::aio::ConnectionManagerConfig::new().set_push_sender(tx);

            let mut manager = ctx.client.get_connection_manager_lazy(config).unwrap();

            let _: () = manager.set("key", "value").await.unwrap();

            manager
                .send_packed_command(cmd("CLIENT").arg("TRACKING").arg("ON"))
                .await
                .unwrap();

            let _: String = manager.get("key").await.unwrap();
            let _: () = manager.set("key", "new_value").await.unwrap();

            let push = rx.recv().await.unwrap();
            assert_eq!(push.kind, PushKind::Invalidate);
        }
    }
}
