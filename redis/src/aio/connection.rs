use super::AsyncDNSResolver;
use super::RedisRuntime;

use crate::connection::{ConnectionAddr, ConnectionInfo};
#[cfg(feature = "aio")]
use crate::types::RedisResult;

use super::ConnectionLike;
use crate::cmd::{cmd, pipe};
use crate::pipeline::Pipeline;
use crate::{FromRedisValue, RedisError, ToRedisArgs};
use futures_util::future::select_ok;
use std::future::Future;
use std::io;
use std::iter::Peekable;
use std::net::SocketAddr;

async fn resolve_socket_addrs<'a>(
    dns_resolver: &'a dyn AsyncDNSResolver,
    host: &'a str,
    port: u16,
) -> RedisResult<Peekable<Box<dyn Iterator<Item = SocketAddr> + Send + 'a>>> {
    let mut socket_addrs = dns_resolver.resolve(host, port).await?.peekable();
    if socket_addrs.peek().is_none() {
        return Err(RedisError::from(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("No address found for host {host}"),
        )));
    }
    Ok(socket_addrs)
}

pub(crate) async fn connect_simple<T: RedisRuntime>(
    connection_info: &ConnectionInfo,
    dns_resolver: &dyn AsyncDNSResolver,
) -> RedisResult<T> {
    Ok(match connection_info.addr {
        ConnectionAddr::Tcp(ref host, port) => {
            let socket_addrs = resolve_socket_addrs(dns_resolver, host, port).await?;
            select_ok(
                socket_addrs
                    .map(|addr| Box::pin(<T>::connect_tcp(addr, &connection_info.tcp_settings))),
            )
            .await?
            .0
        }

        #[cfg(any(feature = "tls-native-tls", feature = "tls-rustls"))]
        ConnectionAddr::TcpTls {
            ref host,
            port,
            insecure,
            ref tls_params,
        } => {
            let socket_addrs = resolve_socket_addrs(dns_resolver, host, port).await?;
            select_ok(socket_addrs.map(|socket_addr| {
                Box::pin(<T>::connect_tcp_tls(
                    host,
                    socket_addr,
                    insecure,
                    tls_params,
                    &connection_info.tcp_settings,
                ))
            }))
            .await?
            .0
        }

        #[cfg(not(any(feature = "tls-native-tls", feature = "tls-rustls")))]
        ConnectionAddr::TcpTls { .. } => {
            fail!((
                crate::errors::ErrorKind::InvalidClientConfig,
                "Cannot connect to TCP with TLS without the tls feature"
            ));
        }

        #[cfg(unix)]
        ConnectionAddr::Unix(ref path) => <T>::connect_unix(path).await?,

        #[cfg(not(unix))]
        ConnectionAddr::Unix(_) => {
            fail!((
                crate::errors::ErrorKind::InvalidClientConfig,
                "Cannot connect to unix sockets \
                 on this platform",
            ))
        }
    })
}

/// Executes a Redis transaction asynchronously by automatically watching keys and running
/// a transaction loop until it succeeds. Similar to the synchronous [`transaction`](crate::transaction)
/// function but for async execution.
///
/// The provided closure may be executed multiple times if the transaction fails due to
/// watched keys being modified between WATCH and EXEC. Any side effects in the closure
/// should account for possible multiple executions. The closure should return `Ok(None)` to indicate a transaction failure and to
/// retry (this will happen automatically if the last call in the closure is to run the transaction), or `Err(err)` to abort the
/// transaction with an error. A successful transaction should return `Ok(Some(value))` with the desired result from the EXEC command.
///
/// # Examples
///
/// ```rust,no_run
/// use redis::{AsyncCommands, RedisResult, pipe};
///
/// async fn increment(con: redis::aio::MultiplexedConnection) -> RedisResult<isize> {
///     let key = "my_counter";
///     redis::aio::transaction_async(con, &[key], |mut con, mut pipe| async move {
///         // Read the current value first
///         let val: isize = con.get(key).await?;
///         // Build the pipeline and execute it atomically (MULTI/EXEC are added automatically)
///         pipe.set(key, val + 1)
///             .ignore()
///             .get(key)
///             .query_async(&mut con)
///             .await
///     })
///     .await
/// }
/// ```
///
/// # Notes
///
/// - The closure may be executed multiple times if watched keys are modified by other
///   clients between `WATCH` and `EXEC`; its side effects must be idempotent.
/// - A successful `EXEC` automatically discards all `WATCH`es, so no explicit `UNWATCH`
///   is needed on the success path.
/// - The transaction is automatically abandoned if the closure returns an error; an
///   explicit `UNWATCH` is sent in that case to leave the connection in a clean state.
///
/// ## Warning: Concurrent Transactions on Multiplexed Connections
///
/// When using a multiplexed connection (e.g. async connection types in this crate),
/// cloning shares the underlying channel. Running concurrent transactions on clones of
/// the same multiplexed connection could lead to unexpected behavior: the
/// `WATCH`/`MULTI`/`EXEC` sequence from one transaction may interleave with commands from
/// another. Ensure at most one transaction is active on a given multiplexed
/// connection at a time.
///
/// ## Warning: Transactions on cluster connections
///
/// A cluster connection is a collection of multiple underlying connections to different
/// cluster nodes. Running a transaction on a cluster connection is only safe if all the
/// keys being watched and modified in the transaction are guaranteed to be on the same
/// cluster node, since Redis transactions cannot span multiple nodes. It is the caller's
/// responsibility to ensure this condition is met when using `transaction_async` with a
/// cluster connection.
///
/// For more details on Redis transactions, see the [Redis documentation](https://redis.io/topics/transactions)
pub async fn transaction_async<
    C: ConnectionLike + Clone,
    K: ToRedisArgs,
    T: FromRedisValue,
    F: FnMut(C, Pipeline) -> Fut,
    Fut: Future<Output = Result<Option<T>, RedisError>>,
>(
    mut connection: C,
    keys: &[K],
    mut func: F,
) -> Result<T, RedisError> {
    if keys.is_empty() {
        fail!((
            crate::errors::ErrorKind::InvalidClientConfig,
            "At least one key must be provided to watch for transactions"
        ));
    }
    loop {
        cmd("WATCH").arg(keys).exec_async(&mut connection).await?;

        let mut pipeline = pipe();
        pipeline.atomic();
        let response = func(connection.clone(), pipeline).await;
        // Send UNWATCH as a best-effort safety net for any edge cases where EXEC
        // was not reached (e.g. the closure returned None before calling query_async).
        let _ = cmd("UNWATCH").exec_async(&mut connection).await;
        if let Some(result) = response? {
            return Ok(result);
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "cluster-async")]
    use crate::cluster_async;

    use super::super::*;

    #[test]
    fn test_is_sync() {
        const fn assert_sync<T: Sync>() {}

        assert_sync::<MultiplexedConnection>();
        assert_sync::<PubSub>();
        assert_sync::<Monitor>();
        #[cfg(feature = "connection-manager")]
        assert_sync::<ConnectionManager>();
        #[cfg(feature = "cluster-async")]
        assert_sync::<cluster_async::ClusterConnection>();
    }

    #[test]
    fn test_is_send() {
        const fn assert_send<T: Send>() {}

        assert_send::<MultiplexedConnection>();
        assert_send::<PubSub>();
        assert_send::<Monitor>();
        #[cfg(feature = "connection-manager")]
        assert_send::<ConnectionManager>();
        #[cfg(feature = "cluster-async")]
        assert_send::<cluster_async::ClusterConnection>();
    }

    #[cfg(feature = "tokio-comp")]
    mod empty_dns {
        use crate::aio::tokio::Tokio;
        use crate::io::AsyncDNSResolver;
        use crate::{ErrorKind, IntoConnectionInfo, RedisFuture};
        use std::net::SocketAddr;

        struct EmptyDnsResolver;

        impl AsyncDNSResolver for EmptyDnsResolver {
            fn resolve<'a, 'b: 'a>(
                &'a self,
                _host: &'b str,
                _port: u16,
            ) -> RedisFuture<'a, Box<dyn Iterator<Item = SocketAddr> + Send + 'a>> {
                Box::pin(async {
                    Ok(Box::new(std::iter::empty()) as Box<dyn Iterator<Item = SocketAddr> + Send>)
                })
            }
        }

        #[tokio::test]
        async fn test_connect_simple_empty_dns_returns_error() {
            let conn_info = "redis://localhost:6379".into_connection_info().unwrap();
            let err = super::super::connect_simple::<Tokio>(&conn_info, &EmptyDnsResolver)
                .await
                .err()
                .unwrap();
            assert_eq!(err.kind(), ErrorKind::Io);
            assert_eq!(
                err.as_io_error().map(|e| e.kind()),
                Some(std::io::ErrorKind::InvalidInput)
            );
            assert!(err.to_string().contains("localhost"));
        }

        #[cfg(any(feature = "tls-native-tls", feature = "tls-rustls"))]
        #[tokio::test]
        async fn test_connect_simple_tls_empty_dns_returns_error() {
            let conn_info = "rediss://localhost:6379".into_connection_info().unwrap();
            let err = super::super::connect_simple::<Tokio>(&conn_info, &EmptyDnsResolver)
                .await
                .err()
                .unwrap();
            assert_eq!(err.kind(), ErrorKind::Io);
            assert_eq!(
                err.as_io_error().map(|e| e.kind()),
                Some(std::io::ErrorKind::InvalidInput)
            );
            assert!(err.to_string().contains("localhost"));
        }
    }

    #[cfg(any(
        feature = "tokio-native-tls-comp",
        feature = "tokio-rustls-comp",
        feature = "smol-native-tls-comp",
        feature = "smol-rustls-comp"
    ))]
    mod tls_handshake {
        use crate::{RedisError, RetryMethod, aio::RedisRuntime};
        use assert_matches::assert_matches;
        #[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
        use std::error::Error;

        /// The error from a server that closes the connection instead of answering the handshake.
        async fn handshake_error<T: RedisRuntime>() -> RedisError {
            #[cfg(feature = "tls-rustls")]
            // Fails only if another test has already set the provider.
            let _ = rustls::crypto::ring::default_provider().install_default();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            std::thread::spawn(move || drop(listener.accept()));
            T::connect_tcp_tls("127.0.0.1", addr, false, &None, &Default::default())
                .await
                .err()
                .unwrap()
        }

        /// The results must be the same with native-TLS and rustls.
        fn assert_connection_dropped(err: &RedisError) {
            assert!(err.is_io_error(), "{err:?}");
            assert!(err.is_connection_dropped(), "{err:?}");
            assert!(err.is_unrecoverable_error(), "{err:?}");
            assert_matches!(err.retry_method(), RetryMethod::Reconnect);
        }

        #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
        #[tokio::test]
        async fn test_failed_tls_handshake_is_a_dropped_connection_on_tokio() {
            assert_connection_dropped(&handshake_error::<crate::aio::tokio::Tokio>().await);
        }

        #[cfg(any(feature = "smol-native-tls-comp", feature = "smol-rustls-comp"))]
        #[test]
        fn test_failed_tls_handshake_is_a_dropped_connection_on_smol() {
            assert_connection_dropped(&smol::block_on(handshake_error::<crate::aio::smol::Smol>()));
        }

        #[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
        #[tokio::test]
        async fn test_failed_native_tls_handshake_has_the_original_error_as_a_source() {
            let err = handshake_error::<crate::aio::tokio::Tokio>().await;
            let mut sources = std::iter::successors(err.source(), |&err| err.source());
            assert!(sources.any(|err| err.is::<native_tls::Error>()), "{err:?}");
        }
    }
}
