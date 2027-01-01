#![cfg(all(feature = "aio", feature = "cache-aio"))]

use crate::support::*;
use futures_time::task::sleep;
use redis::CommandCacheConfig;
#[cfg(feature = "cluster-async")]
use redis::cluster_routing::*;
use redis::{AsyncCommands, RedisError, caching::CacheConfig};
#[cfg(feature = "json")]
use redis_test::server::Module;
use redis_test::{REDIS_CE_7_0, REDIS_CE_7_2, TestContext, TestContextBuilder, run_test_if_version_supported};
#[cfg(feature = "json")]
use serde_json::json;
use std::collections::HashMap;
use std::time::Duration;
use test_macros::async_test;

mod support;

macro_rules! assert_hit {
    ($con:expr, $val:expr) => {
        assert_eq!($con.get_cache_statistics().unwrap().hit, $val);
    };
}

macro_rules! assert_miss {
    ($con:expr, $val:expr) => {
        assert_eq!($con.get_cache_statistics().unwrap().miss, $val);
    };
}

macro_rules! assert_invalidate {
    ($con:expr, $val:expr) => {
        assert_eq!($con.get_cache_statistics().unwrap().invalidate, $val);
    };
}

// Basic testing should work with both CacheMode::All and CacheMode::OptIn if commands has called cache()
#[async_test]
async fn test_cache_basic(test_with_optin: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = if test_with_optin {
        CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn)
    } else {
        CacheConfig::default()
    };
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();
    let val: Option<String> = get_cmd("GET", test_with_optin)
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: Option<String> = get_cmd("GET", test_with_optin)
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    // key_1's value should be returned from cache even if it doesn't exist in server yet.
    assert_hit!(&con, 1);
    assert_miss!(&con, 1);

    let _: () = get_cmd("SET", test_with_optin)
        .arg("key_1")
        .arg("1")
        .query_async(&mut con)
        .await
        .unwrap();
    sleep(Duration::from_millis(50).into()).await; // Give time for push message to be received after invalidating key_1.
    assert_hit!(&con, 1);
    assert_miss!(&con, 1);
    assert_invalidate!(&con, 1);

    let val: String = get_cmd("GET", test_with_optin)
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "1");
    // After invalidating key_1, now it misses the key from cache
    assert_hit!(&con, 1);
    assert_miss!(&con, 2);
    assert_invalidate!(&con, 1);
}

#[async_test]
async fn test_cache_mget() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    // Caching must work with both MGET and GET
    let _: () = get_pipe(true)
        .cmd("SET")
        .arg("key_1")
        .arg(41)
        .ignore()
        .cmd("SET")
        .arg("key_3")
        .arg(43)
        .ignore()
        .query_async(&mut con)
        .await
        .unwrap();

    let res1: Vec<Option<String>> = redis::cmd("MGET")
        .arg("key_1")
        .arg("key_2")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);
    assert_eq!(res1, vec![Some("41".to_string()), None]);

    let res2: Vec<Option<String>> = redis::cmd("MGET")
        .arg("key_1")
        .arg("key_3")
        .arg("key_2")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_hit!(&con, 2);
    assert_miss!(&con, 3);
    assert_eq!(
        res2,
        vec![Some("41".to_string()), Some("43".to_string()), None]
    );

    let _: Option<String> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_hit!(&con, 3);
    assert_miss!(&con, 3);
}

#[cfg(feature = "json")]
#[async_test]
async fn test_module_json_cache_get_mget() {
    let ctx = TestContextBuilder::new().module(Module::Json).build();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn);
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();

    let value_1 = serde_json::to_string(&json!({"value":41i64})).unwrap();
    let value_3 = serde_json::to_string(&json!({"value":43i64})).unwrap();

    let _: () = get_pipe(true)
        .cmd("JSON.SET")
        .arg("key_1")
        .arg("$")
        .arg(value_1.clone())
        .ignore()
        .cmd("JSON.SET")
        .arg("key_3")
        .arg("$")
        .arg(value_3.clone())
        .ignore()
        .query_async(&mut con)
        .await
        .unwrap();

    let res1: Vec<Option<String>> = get_cmd("JSON.MGET", true)
        .arg(&["key_1", "key_2"])
        .arg(".")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res1.len(), 2);
    assert_eq!(res1, vec![Some(value_1.clone()), None]);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);

    let res2: Vec<Option<String>> = get_cmd("JSON.MGET", true)
        .arg("key_1")
        .arg("key_3")
        .arg("key_2")
        .arg(".")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res2.len(), 3);
    assert_eq!(res2, vec![Some(value_1.clone()), Some(value_3), None]);
    assert_hit!(&con, 2);
    assert_miss!(&con, 3);

    let res3: Option<String> = get_cmd("JSON.GET", true)
        .arg("key_1")
        .arg(".")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res3, Some(value_1.clone()));
    assert_hit!(&con, 3);
    assert_miss!(&con, 3);
}

#[cfg(feature = "json")]
#[async_test]
async fn test_module_json_cache_get_mget_different_paths() {
    let ctx = TestContextBuilder::new().module(Module::Json).build();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn);
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();

    let value_1 = serde_json::to_string(&json!({"value":41i64, "id":1i8})).unwrap();
    let value_3 = serde_json::to_string(&json!({"value":43i64, "id":3i8})).unwrap();

    let _: () = get_pipe(true)
        .cmd("JSON.SET")
        .arg("key_1")
        .arg("$")
        .arg(value_1.clone())
        .ignore()
        .cmd("JSON.SET")
        .arg("key_3")
        .arg("$")
        .arg(value_3.clone())
        .ignore()
        .query_async(&mut con)
        .await
        .unwrap();

    let res1: Vec<Option<i64>> = get_cmd("JSON.MGET", true)
        .arg(&["key_1", "key_2"])
        .arg(".value")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res1.len(), 2);
    assert_eq!(res1, vec![Some(41), None]);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);

    let res2: Vec<Option<i64>> = get_cmd("JSON.MGET", true)
        .arg(&["key_1", "key_2"])
        .arg(".value")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res2.len(), 2);
    assert_eq!(res2, vec![Some(41), None]);
    assert_hit!(&con, 2);
    assert_miss!(&con, 2);

    let res3: Vec<Option<i64>> = get_cmd("JSON.MGET", true)
        .arg(&["key_1", "key_3"])
        .arg(".id")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res3.len(), 2);
    assert_eq!(res3, vec![Some(1), Some(3)]);
    assert_hit!(&con, 2);
    assert_miss!(&con, 4);

    let res4: Vec<Option<i64>> = get_cmd("JSON.MGET", true)
        .arg(&["key_2", "key_3"])
        .arg(".id")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res4.len(), 2);
    assert_eq!(res4, vec![None, Some(3)]);
    assert_hit!(&con, 3);
    assert_miss!(&con, 5);

    let res5: Option<i64> = get_cmd("JSON.GET", true)
        .arg("key_1")
        .arg(".value")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res5, Some(41));
    assert_hit!(&con, 4);
    assert_miss!(&con, 5);

    let res6: Option<i64> = get_cmd("JSON.GET", true)
        .arg("key_1")
        .arg(".value")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res6, Some(41));
    assert_hit!(&con, 5);
    assert_miss!(&con, 5);

    let res7: Option<i8> = get_cmd("JSON.GET", true)
        .arg("key_1")
        .arg(".id")
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(res7, Some(1));
    assert_hit!(&con, 6);
    assert_miss!(&con, 5);
}

#[async_test]
async fn test_cache_is_not_target_type_dependent() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let _: () = con.set("KEY", "77").await.unwrap();
    let x: u32 = con.get("KEY").await.unwrap();
    assert_eq!(x, 77);
    let x: String = con.get("KEY").await.unwrap();
    assert_eq!(x, "77");
    let x: u8 = con.get("KEY").await.unwrap();
    assert_eq!(x, 77);
    assert_hit!(&con, 2);
    assert_miss!(&con, 1);
}

#[async_test]
async fn test_cache_with_pipeline(atomic: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    // Test cache for both atomic and non-atomic Pipeline and mix MGET,GET,ignore in the pipeline.
    let (mget_k1_k2,): ((i32, i32),) = get_pipe(atomic)
        .cmd("SET")
        .arg("key_1")
        .arg(41)
        .ignore()
        .cmd("SET")
        .arg("key_2")
        .arg(42)
        .ignore()
        .cmd("MGET")
        .arg(&["key_1", "key_2"])
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(mget_k1_k2, (41, 42));
    // MGET reads keys written earlier in the same pipeline, so it goes to the
    // server and its reply is not stored: no hit and no miss.
    assert_hit!(&con, 0);
    assert_miss!(&con, 0);

    for _ in 0..2 {
        let (k1, mget_k1_k2, k_unknown): (i32, (i32, i32), Option<i32>) = get_pipe(atomic)
            .cmd("GET")
            .arg("key_1")
            .cmd("MGET")
            .arg(&["key_1", "key_2"])
            .cmd("GET")
            .arg("key_doesnt_exists")
            .query_async(&mut con)
            .await
            .unwrap();

        assert_eq!(k1, 41);
        assert_eq!(mget_k1_k2, (41, 42));
        assert_eq!(k_unknown, Option::None);
    }
    // The first read pipeline misses every key and stores the replies, the
    // second one is served from the cache.
    assert_hit!(&con, 4);
    assert_miss!(&con, 4);
}

#[async_test]
async fn test_cache_pipeline_write_then_read(atomic: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let _: () = con.set("foo", 1).await.unwrap();
    let _: () = con.set("bar", 2).await.unwrap();
    // Prime the cache with both keys.
    let val: i32 = con.get("foo").await.unwrap();
    assert_eq!(val, 1);
    let val: i32 = con.get("bar").await.unwrap();
    assert_eq!(val, 2);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);

    // The read of the written key must not be served the stale cached reply,
    // while the read of the other key still uses the cache.
    let (foo_val, bar_val): (i32, i32) = get_pipe(atomic)
        .cmd("SET")
        .arg("foo")
        .arg(3)
        .ignore()
        .cmd("GET")
        .arg("foo")
        .cmd("GET")
        .arg("bar")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(foo_val, 3);
    assert_eq!(bar_val, 2);
    assert_hit!(&con, 1);
    assert_miss!(&con, 2);

    sleep(Duration::from_millis(50).into()).await; // Give time for the invalidation of foo.
    // The pipeline reply for foo was not stored, so this misses and stores 3.
    let val: i32 = con.get("foo").await.unwrap();
    assert_eq!(val, 3);
    let val: i32 = con.get("bar").await.unwrap();
    assert_eq!(val, 2);
    assert_hit!(&con, 2);
    assert_miss!(&con, 3);
}

#[async_test]
async fn test_cache_pipeline_script_then_read(atomic: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let _: () = con.set("foo", 1).await.unwrap();
    let _: () = con.set("bar", 2).await.unwrap();
    let val: i32 = con.get("foo").await.unwrap();
    assert_eq!(val, 1);
    let val: i32 = con.get("bar").await.unwrap();
    assert_eq!(val, 2);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);

    // A script may write keys it did not declare, so no read after it in the
    // same pipeline may use the cache, not even a read of another key.
    let (foo_val, bar_val): (i32, i32) = get_pipe(atomic)
        .cmd("EVAL")
        .arg("return redis.call('SET', 'foo', '3')")
        .arg(0)
        .ignore()
        .cmd("GET")
        .arg("foo")
        .cmd("GET")
        .arg("bar")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(foo_val, 3);
    assert_eq!(bar_val, 2);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);
    run_test_if_version_supported!(REDIS_CE_7_0);

    // A read-only script cannot write, so the read after it uses the cache.
    sleep(Duration::from_millis(50).into()).await; // Give time for the invalidation of foo.
    let val: i32 = con.get("foo").await.unwrap();
    assert_eq!(val, 3);
    let (bar_val,): (i32,) = get_pipe(atomic)
        .cmd("EVAL_RO")
        .arg("return redis.call('GET', KEYS[1])")
        .arg(1)
        .arg("foo")
        .ignore()
        .cmd("GET")
        .arg("bar")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(bar_val, 2);
    assert_hit!(&con, 1);
    assert_miss!(&con, 3);
}

#[async_test]
async fn test_cache_pipeline_client_caching() {
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn);
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();
    let _: () = con.set("foo", 1).await.unwrap();
    let val: i32 = redis::cmd("GET")
        .arg("foo")
        .set_cache_config(CommandCacheConfig::new().set_enable_cache(true))
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 1);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    // CLIENT CACHING applies to the next command, so that read goes to the
    // server. It does not drop the cache, so the read after it still hits.
    // YES is the form valid with the OPTIN tracking this connection uses;
    // NO is only valid in OPTOUT mode and the server rejects it here.
    let (foo_val,): (i32,) = redis::pipe()
        .cmd("CLIENT")
        .arg("CACHING")
        .arg("YES")
        .ignore()
        .cmd("GET")
        .set_cache_config(CommandCacheConfig::new().set_enable_cache(true))
        .arg("foo")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(foo_val, 1);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: i32 = redis::cmd("GET")
        .arg("foo")
        .set_cache_config(CommandCacheConfig::new().set_enable_cache(true))
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 1);
    assert_hit!(&con, 1);
    assert_miss!(&con, 1);
}

#[async_test]
async fn test_cache_basic_partial_opt_in() {
    // In OptIn mode cache must not be utilized without explicit per command configuration.
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn);
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();
    let val: Option<String> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    // GET is not marked with cache(), there should be no MISS/HIT
    assert_hit!(&con, 0);
    assert_miss!(&con, 0);

    let _: () = redis::cmd("SET")
        .arg("key_1")
        .arg("1")
        .query_async(&mut con)
        .await
        .unwrap();
    // There should be no invalidation since cache is not used.
    assert_hit!(&con, 0);
    assert_miss!(&con, 0);
    assert_invalidate!(&con, 0);

    let val: String = redis::cmd("GET")
        .arg("key_1")
        .set_cache_config(CommandCacheConfig::new().set_enable_cache(true))
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "1");
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: String = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "1");
    // Since cache is not used, hit should still be 0
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: String = redis::cmd("GET")
        .arg("key_1")
        .set_cache_config(CommandCacheConfig::new().set_enable_cache(true))
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "1");
    assert_hit!(&con, 1);
    assert_miss!(&con, 1);
    assert_invalidate!(&con, 0);
}

#[async_test]
async fn test_cache_pipeline_partial_opt_in(atomic: bool) {
    // In OptIn mode cache must not be utilized without explicit per command configuration.
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn);
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();
    // Test cache for both atomic and non-atomic Pipeline and mix MGET,GET,ignore in the pipeline.
    let (mget_k1_k2,): ((i32, i32),) = get_pipe(atomic)
        .cmd("SET")
        .arg("key_1")
        .arg(42)
        .ignore()
        .cmd("SET")
        .arg("key_2")
        .arg(43)
        .ignore()
        .cmd("MGET")
        .arg(&["key_1", "key_2"])
        .query_async(&mut con)
        .await
        .unwrap();

    assert_eq!(mget_k1_k2, (42, 43));
    // Since CacheMode::OptIn is enabled, so there should be no miss or hit
    assert_hit!(&con, 0);
    assert_miss!(&con, 0);

    for _ in 0..2 {
        let (mget_k1_k2, k1, k_unknown): ((i32, i32), i32, Option<i32>) = get_pipe(atomic)
            .cmd("MGET")
            .set_cache_config(CommandCacheConfig::new().set_enable_cache(true))
            .arg(&["key_1", "key_2"])
            .cmd("GET")
            .arg("key_1")
            .cmd("GET")
            .arg("key_doesnt_exists")
            .query_async(&mut con)
            .await
            .unwrap();

        assert_eq!(mget_k1_k2, (42, 43));
        assert_eq!(k1, 42);
        assert_eq!(k_unknown, Option::None);
    }
    // Only MGET should be use cache path, since pipeline used twice there should be one miss and one hit.
    assert_hit!(&con, 2);
    assert_miss!(&con, 2);
}

#[async_test]
async fn test_cache_different_commands(test_with_opt_in: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = if test_with_opt_in {
        CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn)
    } else {
        CacheConfig::default()
    };
    let mut con = ctx
        .async_connection_with_cache_config(cache_config)
        .await
        .unwrap();
    let _: () = get_cmd("HSET", test_with_opt_in)
        .arg("user")
        .arg("health")
        .arg("100")
        .query_async(&mut con)
        .await
        .unwrap();

    let val: usize = get_cmd("HGET", test_with_opt_in)
        .arg("user")
        .arg("health")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 100);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: Option<usize> = get_cmd("HGET", test_with_opt_in)
        .arg("user")
        .arg("non_existent_key")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);

    let val: HashMap<String, usize> = get_cmd("HGETALL", test_with_opt_in)
        .arg("user")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val.get("health"), Some(100).as_ref());
    assert_hit!(&con, 0);
    assert_miss!(&con, 3);

    let val: HashMap<String, usize> = get_cmd("HGETALL", test_with_opt_in)
        .arg("user")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val.get("health"), Some(100).as_ref());
    assert_hit!(&con, 1);
    assert_miss!(&con, 3);
}

#[async_test]
async fn test_cache_keeps_argument_boundaries() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let _: () = get_pipe(true)
        .cmd("HSET")
        .arg("hash")
        .arg("a")
        .arg("1")
        .arg("b")
        .arg("2")
        .arg("ab")
        .arg("3")
        .ignore()
        .cmd("SET")
        .arg("str")
        .arg("0123456789abcdefghijklmnopqrstuvwxyz")
        .ignore()
        .query_async(&mut con)
        .await
        .unwrap();

    // `HMGET hash a b` and `HMGET hash ab` concatenate to the same bytes, but must not share a cache entry.
    let val: Vec<Option<usize>> = redis::cmd("HMGET")
        .arg("hash")
        .arg("a")
        .arg("b")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, vec![Some(1), Some(2)]);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: Vec<Option<usize>> = redis::cmd("HMGET")
        .arg("hash")
        .arg("ab")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, vec![Some(3)]);
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);

    // Same for `GETRANGE str 1 23` and `GETRANGE str 12 3`.
    let val: String = redis::cmd("GETRANGE")
        .arg("str")
        .arg(1)
        .arg(23)
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "123456789abcdefghijklmn");
    assert_hit!(&con, 0);
    assert_miss!(&con, 3);

    let val: String = redis::cmd("GETRANGE")
        .arg("str")
        .arg(12)
        .arg(3)
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "");
    assert_hit!(&con, 0);
    assert_miss!(&con, 4);

    // Repeating each command is still served from its own entry.
    let val: Vec<Option<usize>> = redis::cmd("HMGET")
        .arg("hash")
        .arg("a")
        .arg("b")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, vec![Some(1), Some(2)]);
    let val: Vec<Option<usize>> = redis::cmd("HMGET")
        .arg("hash")
        .arg("ab")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, vec![Some(3)]);
    let val: String = redis::cmd("GETRANGE")
        .arg("str")
        .arg(1)
        .arg(23)
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "123456789abcdefghijklmn");
    let val: String = redis::cmd("GETRANGE")
        .arg("str")
        .arg(12)
        .arg(3)
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, "");
    assert_hit!(&con, 4);
    assert_miss!(&con, 4);
}

#[async_test]
async fn test_cache_ignores_reply_invalidated_while_in_flight(atomic: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let _: () = con.set("key_1", 1).await.unwrap();

    // The invalidation caused by SET is received before the pipeline's reply is returned,
    // so the value read by GET is already stale and must not be cached.
    let (val,): (i32,) = get_pipe(atomic)
        .cmd("GET")
        .arg("key_1")
        .cmd("SET")
        .arg("key_1")
        .arg(2)
        .ignore()
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 1);
    sleep(Duration::from_millis(50).into()).await;

    let val: i32 = con.get("key_1").await.unwrap();
    assert_eq!(val, 2);
    assert_hit!(&con, 0);
}

#[cfg(feature = "connection-manager")]
#[async_test]
async fn test_connection_manager_maintains_statistics_after_crashes(test_with_optin: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let cache_config = if test_with_optin {
        CacheConfig::new().set_mode(redis::caching::CacheMode::OptIn)
    } else {
        CacheConfig::default()
    };

    let config = redis::aio::ConnectionManagerConfig::new()
        .set_max_delay(Duration::from_millis(1))
        .set_cache_config(cache_config);

    let mut get = get_cmd("GET", test_with_optin);
    get.arg("key_1");

    let mut manager = ctx
        .client
        .get_connection_manager_with_config(config)
        .await
        .unwrap();

    let val: Option<String> = get.query_async(&mut manager).await.unwrap();
    assert_eq!(val, None);
    assert_hit!(&manager, 0);
    assert_miss!(&manager, 1);

    let val: Option<String> = get.query_async(&mut manager).await.unwrap();
    assert_eq!(val, None);
    assert_hit!(&manager, 1);
    assert_miss!(&manager, 1);

    // Store the server's address and kill the server
    let addr = ctx.server.client_addr().clone();
    drop(ctx);

    // With the server gone, commands should fail
    let result: Result<redis::Value, RedisError> =
        manager.send_packed_command(&redis::cmd("PING")).await;
    assert!(result.unwrap_err().is_unrecoverable_error());

    // Start a new server, re-using the previous address
    let _ctx = TestContextBuilder::new().address(addr).build();

    loop {
        if manager.send_packed_command(&get).await.is_ok() {
            break;
        }
    }

    assert_eq!(val, None);
    // The key should've been invalidated after the disconnect
    assert_hit!(&manager, 1);
    assert_miss!(&manager, 2);
}

#[cfg(feature = "cluster-async")]
#[async_test]
async fn test_cache_async_cluster_reconnect_all_nodes() {
    let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
        builder.cache_config(CacheConfig::default())
    });
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection().await;
    let val: Option<String> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);

    let val: Option<String> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    // key_1's value should be returned from cache even if it doesn't exist in server yet.
    assert_hit!(&con, 1);
    assert_miss!(&con, 1);
    // disconnect from all nodes
    let _ = con
        .route_command(
            redis::cmd("QUIT"),
            redis::cluster_routing::RoutingInfo::MultiNode((
                redis::cluster_routing::MultipleNodeRoutingInfo::AllNodes,
                None,
            )),
        )
        .await
        .unwrap();
    // send ping so connections knows they have been disconnected
    let _ = con
        .route_command(
            redis::cmd("PING"),
            redis::cluster_routing::RoutingInfo::MultiNode((
                redis::cluster_routing::MultipleNodeRoutingInfo::AllNodes,
                None,
            )),
        )
        .await;

    let val: Option<String> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, None);
    // key_1 must be invalidated because a disconnection happened in cluster connection.
    assert_hit!(&con, 1);
    assert_miss!(&con, 2);
    assert_invalidate!(&con, 1);
}

#[cfg(feature = "cluster-async")]
#[async_test]
async fn test_cache_async_cluster_mget() {
    let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
        builder.cache_config(CacheConfig::default())
    });
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection().await;

    let _: redis::Value = con.set("key_1", 41).await.unwrap();
    let _: redis::Value = con.set("key_3", 43).await.unwrap();

    let res1: Vec<Option<String>> = redis::cmd("MGET")
        .arg("key_1")
        .arg("key_2")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);
    assert_eq!(res1, vec![Some("41".to_string()), None]);

    let res2: Vec<Option<String>> = redis::cmd("MGET")
        .arg("key_1")
        .arg("key_3")
        .arg("key_2")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_hit!(&con, 2);
    assert_miss!(&con, 3);
    assert_eq!(
        res2,
        vec![Some("41".to_string()), Some("43".to_string()), None]
    );

    let _: Option<String> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_hit!(&con, 3);
    assert_miss!(&con, 3);
}

// Support function for testing pipelines
fn get_pipe(atomic: bool) -> redis::Pipeline {
    if atomic {
        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe
    } else {
        redis::pipe()
    }
}

#[cfg(feature = "cluster-async")]
#[async_test]
async fn test_cache_async_cluster_slot_change(migrate: bool) {
    let ctx = TestClusterContext::new_with_cluster_client_builder(|builder| {
        builder.cache_config(CacheConfig::default())
    });
    if !ctx.protocol.supports_resp3() {
        return;
    }
    // When not `migrate`, this test relies on Redis commit 8945067 which was included beginning
    // with Redis 7.2
    if !migrate {
        run_test_if_version_supported!(REDIS_CE_7_2);
    }

    struct NodeData {
        id: String,
        host: String,
        port: u16,
        range: std::ops::Range<u16>,
    }
    impl NodeData {
        fn get_singe_route(&self) -> RoutingInfo {
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                host: self.host.clone(),
                port: self.port,
            })
        }
    }
    let key_slot = 11998; // equivalent get_slot("key_1".as_bytes());

    let mut con = ctx.async_connection().await;
    let _: redis::Value = redis::cmd("SET")
        .arg("key_1")
        .arg(77)
        .query_async(&mut con)
        .await
        .unwrap();

    let val: usize = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 77);
    assert_hit!(&con, 0);
    assert_miss!(&con, 1);
    assert_invalidate!(&con, 0);

    let val: usize = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 77);
    assert_hit!(&con, 1);
    assert_miss!(&con, 1);

    let nodes_str: String = redis::cmd("CLUSTER")
        .arg("NODES")
        .query_async(&mut con)
        .await
        .unwrap();

    let node_slot_data: Vec<_> = nodes_str
        .split("\n")
        .filter(|node_str| !node_str.is_empty())
        .map(|node_str| {
            let node_sep: Vec<&str> = node_str.split(" ").collect();
            let node_id = node_sep[0];
            let (node_addr, _cport) = node_sep[1].split_once("@").unwrap();
            let (node_host, node_port) = node_addr.split_once(":").unwrap();
            let (slot_start, slot_end) = node_sep[8].split_once("-").unwrap();
            let range = std::ops::Range {
                start: slot_start.parse().unwrap(),
                end: slot_end.parse::<u16>().unwrap() + 1,
            };
            NodeData {
                id: node_id.to_string(),
                host: node_host.to_string(),
                port: node_port.parse::<u16>().unwrap(),
                range,
            }
        })
        .collect();
    let old_slot_owner = node_slot_data
        .iter()
        .find(|node_data| node_data.range.contains(&key_slot))
        .unwrap();
    let new_slot_owner = node_slot_data
        .iter()
        .find(|node_data| !node_data.range.contains(&key_slot))
        .unwrap();

    con.route_command(
        redis::cmd("CLUSTER")
            .arg("SETSLOT")
            .arg(key_slot)
            .arg("IMPORTING")
            .arg(&old_slot_owner.id)
            .to_owned(),
        new_slot_owner.get_singe_route(),
    )
    .await
    .unwrap();

    con.route_command(
        redis::cmd("CLUSTER")
            .arg("SETSLOT")
            .arg(key_slot)
            .arg("MIGRATING")
            .arg(&new_slot_owner.id)
            .to_owned(),
        old_slot_owner.get_singe_route(),
    )
    .await
    .unwrap();

    if migrate {
        con.route_command(
            redis::cmd("MIGRATE")
                .arg(&new_slot_owner.host)
                .arg(new_slot_owner.port)
                .arg("key_1")
                .arg(0)
                .arg(5000)
                .to_owned(),
            old_slot_owner.get_singe_route(),
        )
        .await
        .unwrap();
        sleep(Duration::from_millis(50).into()).await;
        // Migrating should invalidate
        assert_invalidate!(&con, 1);
    } else {
        assert_invalidate!(&con, 0);
        // Without migration invalidation will happen when receiving `MOVED` from server,
        // which triggers a topology change.
    }

    con.route_command(
        redis::cmd("CLUSTER")
            .arg("SETSLOT")
            .arg(key_slot)
            .arg("NODE")
            .arg(&new_slot_owner.id)
            .take(),
        new_slot_owner.get_singe_route(),
    )
    .await
    .unwrap();

    con.route_command(
        redis::cmd("CLUSTER")
            .arg("SETSLOT")
            .arg(key_slot)
            .arg("NODE")
            .arg(&new_slot_owner.id)
            .take(),
        old_slot_owner.get_singe_route(),
    )
    .await
    .unwrap();

    assert_miss!(&con, 1);
    let val: Option<usize> = redis::cmd("GET")
        .arg("key_1")
        .query_async(&mut con)
        .await
        .unwrap();
    // Without migration, key itself won't be copied over
    if migrate {
        assert_eq!(val, Some(77));
    } else {
        assert_eq!(val, None);
    }
    assert_hit!(&con, 1);
    // It will miss twice because there will be retry after receiving
    // `MOVED` error from server
    assert_miss!(&con, 3);
    assert_invalidate!(&con, 1);
}

// Support function for testing cases where CacheMode::All == CacheMode::OptIn
fn get_cmd(name: &str, enable_opt_in: bool) -> redis::Cmd {
    let mut cmd = redis::cmd(name);
    if enable_opt_in {
        cmd.set_cache_config(CommandCacheConfig::new().set_enable_cache(true));
    }
    cmd
}

#[async_test]
async fn test_readonly_commands_with_patterns_are_not_cached() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx
        .async_connection_with_cache_config(CacheConfig::new())
        .await
        .unwrap();
    let cmd = redis::cmd("KEYS").arg("foo*").take();
    let _: () = cmd.query_async(&mut con).await.unwrap();
    let _: () = cmd.query_async(&mut con).await.unwrap();

    assert_hit!(&con, 0);
    assert_miss!(&con, 0);
}

#[async_test]
async fn test_bitcount_is_handled_correctly() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx
        .async_connection_with_cache_config(CacheConfig::new())
        .await
        .unwrap();
    () = redis::cmd("set")
        .arg("foo")
        .arg("bar")
        .query_async(&mut con)
        .await
        .unwrap();
    let val: u32 = redis::cmd("BITCOUNT")
        .arg("foo")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 10);
    let val: u32 = redis::cmd("BITCOUNT")
        .arg("foo")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 10);

    assert_hit!(&con, 1);
    assert_miss!(&con, 1);
    assert_invalidate!(&con, 0);

    () = redis::cmd("set")
        .arg("foo")
        .arg("brrrrR")
        .query_async(&mut con)
        .await
        .unwrap();
    sleep(Duration::from_millis(10).into()).await; // Give time for push message to be received after invalidating key_1.

    let val: u32 = redis::cmd("BITCOUNT")
        .arg("foo")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val, 22);

    assert_hit!(&con, 1);
    assert_miss!(&con, 2);
    assert_invalidate!(&con, 1);
}

#[async_test]
async fn test_that_a_pipeline_with_all_commands_cached_does_not_hang() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }
    let mut con = ctx
        .async_connection_with_cache_config(CacheConfig::new())
        .await
        .unwrap();

    let mut pipeline = redis::pipe();
    pipeline.get("foobar");
    let _: Vec<Option<String>> = pipeline.query_async(&mut con).await.unwrap();
    // because the pipeline runs twice without any change, the second run should be fully cached, and nothing should be sent to the server
    let _: Vec<Option<String>> = pipeline.query_async(&mut con).await.unwrap();

    assert_hit!(&con, 1);
    assert_miss!(&con, 1);
}

#[async_test]
async fn test_cache_invalidates_every_changed_key() {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let mut other_con = ctx.async_connection().await.unwrap();
    let _: () = other_con
        .mset(&[("key_1", 1), ("key_2", 2), ("key_3", 3)])
        .await
        .unwrap();

    for key in ["key_1", "key_2", "key_3"] {
        let _: Option<String> = con.get(key).await.unwrap();
    }
    assert_hit!(&con, 0);
    assert_miss!(&con, 3);

    let _: () = other_con.del(&["key_1", "key_2"]).await.unwrap();
    sleep(Duration::from_millis(50).into()).await; // Give time for push messages to be received.
    assert_invalidate!(&con, 2);

    let val: Option<String> = con.get("key_1").await.unwrap();
    assert_eq!(val, None);
    let val: Option<String> = con.get("key_2").await.unwrap();
    assert_eq!(val, None);
    let val: Option<String> = con.get("key_3").await.unwrap();
    assert_eq!(val, Some("3".to_string()));
    assert_hit!(&con, 1);
    assert_miss!(&con, 5);
}

// A reply that is in flight while the server flushes the database is from before the flush, so it
// must not be cached once it arrives.
#[async_test]
async fn test_cache_reply_in_flight_during_flush_is_not_cached(flush_all: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let mut other_con = ctx.async_connection().await.unwrap();
    let _: () = other_con.set("key_1", 1).await.unwrap();

    // The server sends the flush invalidation after the reply of FLUSHALL / FLUSHDB, so the PING
    // behind it makes sure it is received before the reply of GET is cached.
    let (val,): (Option<String>,) = redis::pipe()
        .cmd("GET")
        .arg("key_1")
        .cmd(if flush_all { "FLUSHALL" } else { "FLUSHDB" })
        .ignore()
        .cmd("PING")
        .ignore()
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(val.as_deref(), Some("1"));
    assert_miss!(&con, 1);

    let val: Option<String> = con.get("key_1").await.unwrap();
    assert_eq!(val, None, "GET must not be served from before the flush");
    assert_hit!(&con, 0);
    assert_miss!(&con, 2);
}

#[async_test]
async fn test_cache_is_cleared_on_flush(flush_all: bool) {
    let ctx = TestContext::default();
    if !ctx.protocol.supports_resp3() {
        return;
    }

    let mut con = ctx.async_connection_with_cache().await.unwrap();
    let mut other_con = ctx.async_connection().await.unwrap();
    let _: () = other_con.mset(&[("key_1", 1), ("key_2", 2)]).await.unwrap();

    for key in ["key_1", "key_2", "key_1", "key_2"] {
        let _: Option<String> = con.get(key).await.unwrap();
    }
    assert_hit!(&con, 2);
    assert_miss!(&con, 2);

    // The server reports FLUSHALL / FLUSHDB with a null invalidation instead of a list of keys.
    let _: () = redis::cmd(if flush_all { "FLUSHALL" } else { "FLUSHDB" })
        .query_async(&mut other_con)
        .await
        .unwrap();
    sleep(Duration::from_millis(50).into()).await; // Give time for push message to be received.
    assert_invalidate!(&con, 2);

    let val: Option<String> = con.get("key_1").await.unwrap();
    assert_eq!(val, None);
    let val: Option<String> = con.get("key_2").await.unwrap();
    assert_eq!(val, None);
    assert_hit!(&con, 2);
    assert_miss!(&con, 4);
}
