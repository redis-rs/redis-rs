//! Adds async IO support to redis.
use crate::cmd::{Arg, Cmd};
use crate::connection::{
    AuthResult, ConnectionSetupComponents, RedisConnectionInfo, check_connection_setup,
    connection_setup_pipeline,
};
use crate::io::AsyncDNSResolver;
use crate::known_commands::KnownCommand;
use crate::pipeline::ExpectedConfirmations;
use crate::types::{RedisFuture, RedisResult, Value};
use crate::{PushInfo, PushKind, RedisError, ToRedisArgs, errors::closed_connection_error};
use ::tokio::io::{AsyncRead, AsyncWrite};
use futures_util::{
    future::{Future, FutureExt},
    sink::{Sink, SinkExt},
    stream::{Stream, StreamExt},
};
pub use monitor::Monitor;
use std::borrow::Cow;
use std::fmt;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::Path;
use std::pin::Pin;

mod monitor;

#[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
use crate::connection::TlsConnParams;

/// Enables the smol compatibility
#[cfg(feature = "smol-comp")]
#[cfg_attr(docsrs, doc(cfg(feature = "smol-comp")))]
pub mod smol;
/// Enables the tokio compatibility
#[cfg(feature = "tokio-comp")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio-comp")))]
pub mod tokio;

mod pubsub;
pub use pubsub::{PubSub, PubSubSink, PubSubStream};

/// Represents the ability of connecting via TCP or via Unix socket
pub(crate) trait RedisRuntime: AsyncStream + Send + Sync + Sized + 'static {
    /// Performs a TCP connection
    async fn connect_tcp(
        socket_addr: SocketAddr,
        tcp_settings: &crate::io::tcp::TcpSettings,
    ) -> RedisResult<Self>;

    // Performs a TCP TLS connection
    #[cfg(any(feature = "tls-native-tls", feature = "tls-rustls"))]
    async fn connect_tcp_tls(
        hostname: &str,
        socket_addr: SocketAddr,
        insecure: bool,
        tls_params: &Option<TlsConnParams>,
        tcp_settings: &crate::io::tcp::TcpSettings,
    ) -> RedisResult<Self>;

    /// Performs a UNIX connection
    #[cfg(unix)]
    async fn connect_unix(path: &Path) -> RedisResult<Self>;

    fn spawn(f: impl Future<Output = ()> + Send + 'static) -> TaskHandle;

    fn boxed(self) -> Pin<Box<dyn AsyncStream + Send + Sync>> {
        Box::pin(self)
    }
}

/// Trait for objects that implements `AsyncRead` and `AsyncWrite`
pub trait AsyncStream: AsyncRead + AsyncWrite {}
impl<S> AsyncStream for S where S: AsyncRead + AsyncWrite {}

/// An async abstraction over connections.
pub trait ConnectionLike {
    /// Sends an already encoded (packed) command into the TCP socket and
    /// reads the single response from it.
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value>;

    /// Sends multiple already encoded (packed) command into the TCP socket
    /// and reads `count` responses from it.  This is used to implement
    /// pipelining.
    /// Important - this function is meant for internal usage, since it's
    /// easy to pass incorrect `offset` & `count` parameters, which might
    /// cause the connection to enter an erroneous state. Users shouldn't
    /// call it, instead using the Pipeline::query_async function.
    #[doc(hidden)]
    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a crate::Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>>;

    /// Returns the database this connection is bound to.  Note that this
    /// information might be unreliable because it's initially cached and
    /// also might be incorrect if the connection like object is not
    /// actually connected.
    fn get_db(&self) -> i64;
}

/// The pub/sub subscription commands that are answered with one confirmation per argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SubscribeLikeCommand {
    Subscribe,
    Unsubscribe,
    PSubscribe,
    PUnsubscribe,
    SSubscribe,
    SUnsubscribe,
}

impl SubscribeLikeCommand {
    /// Recognizes a subscription command that was built with the raw command interface, e.g.
    /// `cmd("SUBSCRIBE").arg("channel")`, and returns it with its number of arguments.
    pub(crate) fn from_cmd(cmd: &Cmd) -> Option<(Self, usize)> {
        let mut args = cmd.args_iter();
        let Arg::Simple(name) = args.next()? else {
            return None;
        };
        // The names are 9 to 12 bytes long, so other commands are almost always ruled out by
        // their length before any of their bytes are compared.
        if !(9..=12).contains(&name.len()) {
            return None;
        }
        let command = [
            Self::Subscribe,
            Self::Unsubscribe,
            Self::PSubscribe,
            Self::PUnsubscribe,
            Self::SSubscribe,
            Self::SUnsubscribe,
        ]
        .into_iter()
        .find(|command| {
            let (command_name, _) = command.known_command().name_parts();
            name.eq_ignore_ascii_case(command_name.as_bytes())
        })?;
        Some((command, args.len()))
    }

    /// The command as sent to the server.
    pub(crate) const fn known_command(self) -> KnownCommand {
        match self {
            Self::Subscribe => KnownCommand::Subscribe,
            Self::Unsubscribe => KnownCommand::Unsubscribe,
            Self::PSubscribe => KnownCommand::Psubscribe,
            Self::PUnsubscribe => KnownCommand::Punsubscribe,
            Self::SSubscribe => KnownCommand::Ssubscribe,
            Self::SUnsubscribe => KnownCommand::Sunsubscribe,
        }
    }

    /// How many confirmations the server sends for this command when called with `args`.
    pub(crate) fn expected_confirmations(self, args_count: usize) -> ExpectedConfirmations {
        if args_count == 0 {
            match self {
                // A zero-argument un/psubscribe removes all of the connection's current
                // subscriptions of that kind, so the count depends on the connection's state.
                Self::Unsubscribe => ExpectedConfirmations::UnsubscribeAllChannels,
                Self::PUnsubscribe => ExpectedConfirmations::UnsubscribeAllPatterns,
                Self::SUnsubscribe => ExpectedConfirmations::UnsubscribeAllShardChannels,
                // A SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE without arguments is rejected with a single
                // error.
                Self::Subscribe | Self::PSubscribe | Self::SSubscribe => {
                    ExpectedConfirmations::Count(1)
                }
            }
        } else {
            ExpectedConfirmations::Count(args_count)
        }
    }

    /// Whether a push of `kind` is one of the command's confirmations, which are all of the
    /// command's own kind.
    pub(crate) fn is_confirmed_by(self, kind: &PushKind) -> bool {
        matches!(
            (self, kind),
            (Self::Subscribe, PushKind::Subscribe)
                | (Self::Unsubscribe, PushKind::Unsubscribe)
                | (Self::PSubscribe, PushKind::PSubscribe)
                | (Self::PUnsubscribe, PushKind::PUnsubscribe)
                | (Self::SSubscribe, PushKind::SSubscribe)
                | (Self::SUnsubscribe, PushKind::SUnsubscribe)
        )
    }
}

/// Sends a subscription command through the given connection, returning only after the server
/// sent all of the command's confirmations, so that surplus confirmations aren't attributed to
/// the next request. See <https://github.com/redis-rs/redis-rs/issues/2423>.
pub(crate) async fn send_subscribe_like_command(
    connection: &mut impl ConnectionLike,
    command: SubscribeLikeCommand,
    args: impl ToRedisArgs,
) -> RedisResult<()> {
    let arg_count = args.num_of_args();

    let mut pipeline = crate::Pipeline::new();
    pipeline
        .add_command(Cmd::known(command.known_command()))
        .arg(args);
    pipeline.subscription_confirmations =
        Some((command, command.expected_confirmations(arg_count)));

    // The pipeline is a single server command, so it holds a single concurrency limit permit
    // and expects a single response unit, regardless of the number of confirmations it will be
    // answered with. The exact expectations are carried on the pipeline itself.
    let responses = connection.req_packed_commands(&pipeline, 0, 1).await?;
    Value::extract_error_vec(responses)?;
    Ok(())
}

async fn execute_connection_pipeline<T>(
    codec: &mut T,
    (pipeline, instructions): (crate::Pipeline, ConnectionSetupComponents),
) -> RedisResult<AuthResult>
where
    T: Sink<Vec<u8>, Error = RedisError>,
    T: Stream<Item = RedisResult<Value>>,
    T: Unpin + Send + 'static,
{
    let count = pipeline.len();
    if count == 0 {
        return Ok(AuthResult::Succeeded);
    }
    codec.send(pipeline.get_packed_pipeline()).await?;

    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        let value = codec.next().await.ok_or_else(closed_connection_error)??;
        results.push(value);
    }

    check_connection_setup(results, instructions)
}

pub(super) async fn setup_connection<T>(
    codec: &mut T,
    connection_info: &RedisConnectionInfo,
    #[cfg(feature = "cache-aio")] cache_config: Option<crate::caching::CacheConfig>,
) -> RedisResult<()>
where
    T: Sink<Vec<u8>, Error = RedisError>,
    T: Stream<Item = RedisResult<Value>>,
    T: Unpin + Send + 'static,
{
    if execute_connection_pipeline(
        codec,
        connection_setup_pipeline(
            connection_info,
            true,
            #[cfg(feature = "cache-aio")]
            cache_config,
        ),
    )
    .await?
        == AuthResult::ShouldRetryWithoutUsername
    {
        execute_connection_pipeline(
            codec,
            connection_setup_pipeline(
                connection_info,
                false,
                #[cfg(feature = "cache-aio")]
                cache_config,
            ),
        )
        .await?;
    }

    Ok(())
}

mod connection;
pub(crate) use connection::connect_simple;
pub use connection::transaction_async;
mod multiplexed_connection;
pub use multiplexed_connection::*;
#[cfg(feature = "connection-manager")]
mod connection_manager;
#[cfg(feature = "connection-manager")]
#[cfg_attr(docsrs, doc(cfg(feature = "connection-manager")))]
pub use connection_manager::*;
mod runtime;
#[cfg(all(feature = "smol-comp", feature = "tokio-comp"))]
pub use runtime::prefer_smol;
#[cfg(all(feature = "tokio-comp", feature = "smol-comp"))]
pub use runtime::prefer_tokio;
pub(super) use runtime::*;

/// An error that is returned when a push message couldn't be sent to the push sender,
/// e.g. because its receiver was dropped or the push callback returned an error.
#[derive(Debug)]
#[non_exhaustive]
pub struct SendError {
    message: Cow<'static, str>,
}

impl Default for SendError {
    fn default() -> Self {
        Self::new()
    }
}

impl SendError {
    /// Builds a new instance.
    pub fn new() -> Self {
        Self {
            message: Cow::Borrowed("push message wasn't sent to the receiver"),
        }
    }

    pub(crate) fn message(message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "failed to send push message: {}", self.message)
    }
}

impl std::error::Error for SendError {}

/// Sends a push message via the given sender.
///
/// If the send fails, the error is logged via the `log` crate when the `log` feature is enabled.
pub(crate) fn send_push(sender: &dyn AsyncPushSender, info: PushInfo) {
    if let Err(err) = sender.send(info) {
        // these features use the `log` dependency for logging errors. If we ever change - add log to other
        // features, this will need to be updated accordingly. Not solved by adding a log feature, because that
        // makes the combinatorical exploration of features slower than it already is.
        #[cfg(any(
            feature = "cluster-async",
            feature = "token-based-authentication",
            feature = "sentinel"
        ))]
        log::warn!("{err}");
        let _ = err;
    }
}

/// A trait for sender parts of a channel that can be used for sending push messages from async
/// connection.
pub trait AsyncPushSender: Send + Sync + 'static {
    /// The sender must send without blocking, otherwise it will block the sending connection.
    fn send(&self, info: PushInfo) -> Result<(), SendError>;
}

impl AsyncPushSender for futures_channel::mpsc::UnboundedSender<PushInfo> {
    fn send(&self, info: PushInfo) -> Result<(), SendError> {
        match self.unbounded_send(info) {
            Ok(_) => Ok(()),
            Err(_) => Err(SendError::message(
                "the receiving end of the channel was dropped",
            )),
        }
    }
}

// TODO - move to behind a feature, to allow removing the tokio dependency.
impl AsyncPushSender for ::tokio::sync::mpsc::UnboundedSender<PushInfo> {
    fn send(&self, info: PushInfo) -> Result<(), SendError> {
        match self.send(info) {
            Ok(_) => Ok(()),
            Err(_) => Err(SendError::message(
                "the receiving end of the channel was dropped",
            )),
        }
    }
}

// TODO - move to behind a feature, to allow removing the tokio dependency.
impl AsyncPushSender for ::tokio::sync::broadcast::Sender<PushInfo> {
    fn send(&self, info: PushInfo) -> Result<(), SendError> {
        match self.send(info) {
            Ok(_) => Ok(()),
            Err(_) => Err(SendError::message(
                "the broadcast channel has no active receivers",
            )),
        }
    }
}

impl<T, Func: Fn(PushInfo) -> Result<(), T> + Send + Sync + 'static> AsyncPushSender for Func
where
    T: fmt::Display,
{
    fn send(&self, info: PushInfo) -> Result<(), SendError> {
        match self(info) {
            Ok(_) => Ok(()),
            Err(error) => Err(SendError::message(error.to_string())),
        }
    }
}

impl AsyncPushSender for std::sync::mpsc::Sender<PushInfo> {
    fn send(&self, info: PushInfo) -> Result<(), SendError> {
        match self.send(info) {
            Ok(_) => Ok(()),
            Err(_) => Err(SendError::message(
                "the receiving end of the channel was dropped",
            )),
        }
    }
}

impl<T> AsyncPushSender for std::sync::Arc<T>
where
    T: AsyncPushSender + ?Sized,
{
    fn send(&self, info: PushInfo) -> Result<(), SendError> {
        self.as_ref().send(info)
    }
}

/// Default DNS resolver which uses the system's DNS resolver.
#[derive(Clone)]
pub(crate) struct DefaultAsyncDNSResolver;

impl AsyncDNSResolver for DefaultAsyncDNSResolver {
    fn resolve<'a, 'b: 'a>(
        &'a self,
        host: &'b str,
        port: u16,
    ) -> RedisFuture<'a, Box<dyn Iterator<Item = SocketAddr> + Send + 'a>> {
        Box::pin(get_socket_addrs(host, port).map(|vec| {
            Ok(Box::new(vec?.into_iter()) as Box<dyn Iterator<Item = SocketAddr> + Send>)
        }))
    }
}

// An empty result is not an error here: `resolve_socket_addrs` reports it as an I/O error for
// every resolver, so callers that retry on I/O errors also retry on it.
async fn get_socket_addrs(host: &str, port: u16) -> RedisResult<Vec<SocketAddr>> {
    match Runtime::locate() {
        #[cfg(feature = "tokio-comp")]
        Runtime::Tokio => ::tokio::net::lookup_host((host, port))
            .await
            .map_err(RedisError::from)
            .map(|iter| iter.collect()),

        #[cfg(feature = "smol-comp")]
        Runtime::Smol => ::smol::net::resolve((host, port))
            .await
            .map_err(RedisError::from),
    }
}

#[cfg(test)]
mod tests {
    use super::SubscribeLikeCommand;
    use crate::cmd;

    #[test]
    fn test_from_cmd_recognizes_only_subscription_commands() {
        for command in [
            SubscribeLikeCommand::Subscribe,
            SubscribeLikeCommand::Unsubscribe,
            SubscribeLikeCommand::PSubscribe,
            SubscribeLikeCommand::PUnsubscribe,
            SubscribeLikeCommand::SSubscribe,
            SubscribeLikeCommand::SUnsubscribe,
        ] {
            let (name, _) = command.known_command().name_parts();
            assert_eq!(
                SubscribeLikeCommand::from_cmd(cmd(name).arg("a").arg("b")),
                Some((command, 2))
            );
            assert_eq!(
                SubscribeLikeCommand::from_cmd(&cmd(&name.to_ascii_lowercase())),
                Some((command, 0))
            );
        }
        for name in ["GET", "PUBSUB", "SUBSCRIBED", "XSUBSCRIBE", "SUBSCRIBERS"] {
            assert_eq!(SubscribeLikeCommand::from_cmd(cmd(name).arg("a")), None);
        }
    }
}
