mod support;

use crate::support::TestContext;
use redis::{ErrorKind, RedisError, RedisResult, Value, cmd, transaction};
use redis_test::{MockCmd, MockRedisConnection};

#[test]
fn transaction_unwatches_after_callback_error() {
    let mut connection = MockRedisConnection::new([
        MockCmd::new(cmd("WATCH").arg("key"), Ok(Value::Okay)),
        MockCmd::new(cmd("UNWATCH"), Ok(Value::Okay)),
    ]);
    let result: RedisResult<()> = transaction(&mut connection, &["key"], |_, _| {
        Err(RedisError::from((ErrorKind::Client, "callback failed")))
    });
    assert!(result.unwrap_err().to_string().contains("callback failed"));
    println!("callback error: UNWATCH sent = {}", connection.is_empty());
    assert!(connection.is_empty());
}

#[test]
fn transaction_unwatches_before_retrying_callback() {
    let mut connection = MockRedisConnection::new([
        MockCmd::new(cmd("WATCH").arg("key"), Ok(Value::Okay)),
        MockCmd::new(cmd("UNWATCH"), Ok(Value::Okay)),
        MockCmd::new(cmd("WATCH").arg("key"), Ok(Value::Okay)),
        MockCmd::new(cmd("UNWATCH"), Ok(Value::Okay)),
    ]);
    let mut attempts = 0;
    let result: RedisResult<usize> = transaction(&mut connection, &["key"], |_, _| {
        attempts += 1;
        Ok((attempts == 2).then_some(attempts))
    });
    assert_eq!(result.unwrap(), 2);
    assert!(connection.is_empty());
}

#[test]
fn transaction_preserves_callback_error_if_unwatch_fails() {
    let mut connection = MockRedisConnection::new([
        MockCmd::new(cmd("WATCH").arg("key"), Ok(Value::Okay)),
        MockCmd::new(
            cmd("UNWATCH"),
            Err::<Value, _>(RedisError::from((ErrorKind::Client, "cleanup failed"))),
        ),
    ]);
    let result: RedisResult<()> = transaction(&mut connection, &["key"], |_, _| {
        Err(RedisError::from((ErrorKind::Client, "callback failed")))
    });
    assert!(result.unwrap_err().to_string().contains("callback failed"));
    assert!(connection.is_empty());
}

#[test]
fn transaction_returns_the_result_if_unwatch_fails() {
    let mut connection = MockRedisConnection::new([
        MockCmd::new(cmd("WATCH").arg("key"), Ok(Value::Okay)),
        MockCmd::new(
            cmd("UNWATCH"),
            Err::<Value, _>(RedisError::from((ErrorKind::Client, "cleanup failed"))),
        ),
    ]);
    let result = transaction(&mut connection, &["key"], |_, _| Ok(Some(1)));
    assert_eq!(result.unwrap(), 1);
    assert!(connection.is_empty());
}

#[test]
fn callback_error_does_not_abort_the_next_transaction() {
    let context = TestContext::new();
    let mut connection = context.connection();
    cmd("SET")
        .arg("watched")
        .arg("old")
        .exec(&mut connection)
        .unwrap();
    let result: RedisResult<()> = transaction(&mut connection, &["watched"], |_, _| {
        Err(RedisError::from((ErrorKind::Client, "callback failed")))
    });
    assert!(result.is_err());
    cmd("SET")
        .arg("watched")
        .arg("new")
        .exec(&mut context.connection())
        .unwrap();

    let result: Option<(String,)> = redis::pipe()
        .atomic()
        .cmd("PING")
        .query(&mut connection)
        .unwrap();
    drop(context);
    println!("transaction after callback error: {result:?}");
    assert_eq!(result, Some(("PONG".to_string(),)));
}
