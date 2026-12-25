use std::{
    cell::Cell,
    collections::HashMap,
    sync::{
        Arc, LazyLock, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use redis::{
    FromRedisValue, ServerErrorKind,
    cluster::{self, ClusterClient, ClusterClientBuilder},
};

use redis::{IntoConnectionInfo, RedisError, RedisResult, Value};

#[cfg(feature = "cluster-async")]
use redis::{RedisFuture, aio, cluster_async};

#[cfg(feature = "cluster-async")]
use futures::future;

#[cfg(feature = "cluster-async")]
use tokio::{runtime::Runtime, sync::watch};

type Handler = Arc<dyn Fn(&[u8], u16) -> Result<(), RedisResult<Value>> + Send + Sync>;

static HANDLERS: LazyLock<RwLock<HashMap<String, Handler>>> = LazyLock::new(Default::default);

#[cfg(feature = "cluster-async")]
type ReplyDelay = Arc<dyn Fn(&[u8], u16) -> Duration + Send + Sync>;

#[cfg(feature = "cluster-async")]
static REPLY_DELAYS: LazyLock<RwLock<HashMap<String, ReplyDelay>>> =
    LazyLock::new(Default::default);

#[cfg(feature = "cluster-async")]
pub fn add_mock_delay(id: &str, delay: impl Fn(&[u8], u16) -> Duration + Send + Sync + 'static) {
    REPLY_DELAYS
        .write()
        .unwrap()
        .insert(id.to_string(), Arc::new(delay));
}

#[cfg(feature = "cluster-async")]
type ReplyHold = Arc<dyn Fn(&[u8], u16) -> Option<watch::Receiver<bool>> + Send + Sync>;

#[cfg(feature = "cluster-async")]
static REPLY_HOLDS: LazyLock<RwLock<HashMap<String, ReplyHold>>> = LazyLock::new(Default::default);

/// Holds each reply that `hold` returns a receiver for until the receiver sees `true`.
#[cfg(feature = "cluster-async")]
pub fn add_mock_hold(
    id: &str,
    hold: impl Fn(&[u8], u16) -> Option<watch::Receiver<bool>> + Send + Sync + 'static,
) {
    REPLY_HOLDS
        .write()
        .unwrap()
        .insert(id.to_string(), Arc::new(hold));
}

#[derive(Clone)]
pub struct MockConnection {
    pub handler: Handler,
    pub port: u16,
    pub id: String,
    /// Set once the handler fails a request with an IO error, like a real connection does.
    closed: Arc<AtomicBool>,
    connection_id: usize,
}

static NEXT_CONNECTION_ID: AtomicUsize = AtomicUsize::new(1);

thread_local! {
    static CURRENT_CONNECTION_ID: Cell<usize> = const { Cell::new(0) };
}

/// The id of the connection that the handler is replying on. Connections made later have greater
/// ids.
pub fn current_mock_connection_id() -> usize {
    CURRENT_CONNECTION_ID.get()
}

impl MockConnection {
    fn execute_cmd(&self, cmd: &redis::Cmd) -> RedisResult<Value> {
        self.execute_buffered_cmd(&cmd.get_packed_command())
    }

    fn execute_buffered_cmd(&self, cmd: &[u8]) -> RedisResult<Value> {
        let cmd_str = String::from_utf8_lossy(cmd);
        let port = self.port;
        println!("Cmd: `{cmd_str}` port: `{port}`");
        CURRENT_CONNECTION_ID.set(self.connection_id);
        let result =
            (self.handler)(cmd, self.port).expect_err("Handler did not specify a response");
        if matches!(&result, Err(err) if err.is_io_error()) {
            self.closed.store(true, Ordering::SeqCst);
        }
        result
    }
}

#[cfg(feature = "cluster-async")]
impl cluster_async::Connect for MockConnection {
    fn connect_with_config<'a, T>(
        info: T,
        _config: redis::AsyncConnectionConfig,
    ) -> RedisFuture<'a, Self>
    where
        T: IntoConnectionInfo + Send + 'a,
    {
        let info = info.into_connection_info().unwrap();

        let (name, port) = match &info.addr() {
            redis::ConnectionAddr::Tcp(addr, port) => (addr, *port),
            _ => unreachable!(),
        };
        Box::pin(future::ok(Self {
            handler: HANDLERS
                .read()
                .unwrap()
                .get(name)
                .unwrap_or_else(|| panic!("Handler `{name}` were not installed"))
                .clone(),
            port,
            id: name.clone(),
            closed: Arc::default(),
            connection_id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::SeqCst),
        }))
    }
}

impl cluster::Connect for MockConnection {
    fn connect<'a, T>(info: T, _timeout: Option<Duration>) -> RedisResult<Self>
    where
        T: IntoConnectionInfo,
    {
        let info = info.into_connection_info().unwrap();

        let (name, port) = match &info.addr() {
            redis::ConnectionAddr::Tcp(addr, port) => (addr, *port),
            _ => unreachable!(),
        };
        Ok(Self {
            handler: HANDLERS
                .read()
                .unwrap()
                .get(name)
                .unwrap_or_else(|| panic!("Handler `{name}` were not installed"))
                .clone(),
            port,
            id: name.clone(),
            closed: Arc::default(),
            connection_id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::SeqCst),
        })
    }

    fn send_packed_command(&mut self, _cmd: &[u8]) -> RedisResult<()> {
        Ok(())
    }

    fn set_write_timeout(&self, _dur: Option<std::time::Duration>) -> RedisResult<()> {
        Ok(())
    }

    fn set_read_timeout(&self, _dur: Option<std::time::Duration>) -> RedisResult<()> {
        Ok(())
    }

    fn recv_response(&mut self) -> RedisResult<Value> {
        Ok(Value::Nil)
    }
}

pub fn contains_slice(xs: &[u8], ys: &[u8]) -> bool {
    for i in 0..xs.len() {
        if xs[i..].starts_with(ys) {
            return true;
        }
    }
    false
}

pub fn is_connection_check(cmd: &[u8]) -> bool {
    contains_slice(cmd, b"READONLY") || contains_slice(cmd, b"PING")
}

pub fn respond_startup(name: &str, cmd: &[u8]) -> Result<(), RedisResult<Value>> {
    if is_connection_check(cmd) {
        Err(Ok(Value::SimpleString("OK".into())))
    } else if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
        Err(Ok(Value::Array(vec![Value::Array(vec![
            Value::Int(0),
            Value::Int(16383),
            Value::Array(vec![
                Value::BulkString(name.as_bytes().to_vec()),
                Value::Int(6379),
            ]),
        ])])))
    } else {
        Ok(())
    }
}

#[derive(Clone)]
pub struct MockSlotRange {
    pub primary_port: u16,
    pub replica_ports: Vec<u16>,
    pub slot_range: std::ops::Range<u16>,
}

pub fn respond_startup_with_replica(name: &str, cmd: &[u8]) -> Result<(), RedisResult<Value>> {
    respond_startup_with_replica_using_config(name, cmd, None)
}

pub fn respond_startup_two_nodes(name: &str, cmd: &[u8]) -> Result<(), RedisResult<Value>> {
    respond_startup_with_replica_using_config(
        name,
        cmd,
        Some(vec![
            MockSlotRange {
                primary_port: 6379,
                replica_ports: vec![],
                slot_range: (0..8191),
            },
            MockSlotRange {
                primary_port: 6380,
                replica_ports: vec![],
                slot_range: (8192..16383),
            },
        ]),
    )
}

pub fn respond_startup_with_replica_using_config(
    name: &str,
    cmd: &[u8],
    slots_config: Option<Vec<MockSlotRange>>,
) -> Result<(), RedisResult<Value>> {
    let slots_config = slots_config.unwrap_or_else(|| {
        vec![
            MockSlotRange {
                primary_port: 6379,
                replica_ports: vec![6380],
                slot_range: (0..8191),
            },
            MockSlotRange {
                primary_port: 6381,
                replica_ports: vec![6382],
                slot_range: (8192..16383),
            },
        ]
    });
    if is_connection_check(cmd) {
        Err(Ok(Value::SimpleString("OK".into())))
    } else if contains_slice(cmd, b"CLUSTER") && contains_slice(cmd, b"SLOTS") {
        let slots = slots_config
            .into_iter()
            .map(|slot_config| {
                let mut entry = vec![
                    Value::Int(slot_config.slot_range.start as i64),
                    Value::Int(slot_config.slot_range.end as i64),
                    Value::Array(vec![
                        Value::BulkString(name.as_bytes().to_vec()),
                        Value::Int(slot_config.primary_port as i64),
                    ]),
                ];
                for replica_port in slot_config.replica_ports {
                    entry.push(Value::Array(vec![
                        Value::BulkString(name.as_bytes().to_vec()),
                        Value::Int(replica_port as i64),
                    ]));
                }
                Value::Array(entry)
            })
            .collect();
        Err(Ok(Value::Array(slots)))
    } else {
        Ok(())
    }
}

pub fn broken_pipe_error() -> RedisError {
    RedisError::from(std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "mock-io-error",
    ))
}

#[cfg(feature = "cluster-async")]
impl aio::ConnectionLike for MockConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a redis::Cmd) -> RedisFuture<'a, Value> {
        let delay = REPLY_DELAYS
            .read()
            .unwrap()
            .get(&self.id)
            .map(|delay| delay(&cmd.get_packed_command(), self.port));
        let hold = REPLY_HOLDS
            .read()
            .unwrap()
            .get(&self.id)
            .and_then(|hold| hold(&cmd.get_packed_command(), self.port));
        let result = self.execute_cmd(cmd);
        Box::pin(async move {
            if let Some(delay) = delay {
                if tokio::runtime::Handle::try_current().is_ok() {
                    tokio::time::sleep(delay).await;
                } else {
                    futures_time::task::sleep(delay.into()).await;
                }
            }
            if let Some(mut hold) = hold {
                hold.wait_for(|&released| released).await.unwrap();
            }
            result
        })
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a redis::Pipeline,
        offset: usize,
        _count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        let asking = redis::cmd("ASKING");
        if offset > 0
            && pipeline
                .get_packed_pipeline()
                .starts_with(&asking.get_packed_command())
            && let Err(err) = self.execute_cmd(&asking)
        {
            return Box::pin(future::ready(Err(err)));
        }
        Box::pin(future::ready(
            pipeline
                .cmd_iter()
                .map(|cmd| self.execute_cmd(&cmd.to_cmd()))
                .collect(),
        ))
    }

    fn get_db(&self) -> i64 {
        0
    }
}

impl redis::ConnectionLike for MockConnection {
    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        self.execute_buffered_cmd(cmd)
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        _count: usize,
    ) -> RedisResult<Vec<Value>> {
        let res = self.execute_buffered_cmd(cmd);
        match res {
            Err(err) => Err(err),
            Ok(res) => {
                if let Value::Array(results) = res {
                    match results.into_iter().nth(offset) {
                        Some(Value::Array(res)) => Ok(res),
                        _ => Err(
                            (ServerErrorKind::ResponseError.into(), "non-array response").into(),
                        ),
                    }
                } else {
                    Err((
                        ServerErrorKind::ResponseError.into(),
                        "non-array response",
                        String::from_redis_value(res).unwrap(),
                    )
                        .into())
                }
            }
        }
    }

    fn get_db(&self) -> i64 {
        0
    }

    fn check_connection(&mut self) -> bool {
        true
    }

    fn is_open(&self) -> bool {
        !self.closed.load(Ordering::SeqCst)
    }
}

pub struct MockEnv {
    #[cfg(feature = "cluster-async")]
    pub runtime: Runtime,
    pub client: redis::cluster::ClusterClient,
    pub connection: redis::cluster::ClusterConnection<MockConnection>,
    #[cfg(feature = "cluster-async")]
    pub async_connection: redis::cluster_async::ClusterConnection<MockConnection>,
    #[allow(unused)]
    pub handler: RemoveHandler,
}

pub struct RemoveHandler(Vec<String>);

impl Drop for RemoveHandler {
    fn drop(&mut self) {
        for id in &self.0 {
            HANDLERS.write().unwrap().remove(id);
            #[cfg(feature = "cluster-async")]
            REPLY_DELAYS.write().unwrap().remove(id);
            #[cfg(feature = "cluster-async")]
            REPLY_HOLDS.write().unwrap().remove(id);
        }
    }
}

impl MockEnv {
    pub fn new(
        id: &str,
        handler: impl Fn(&[u8], u16) -> Result<(), RedisResult<Value>> + Send + Sync + 'static,
    ) -> Self {
        Self::with_client_builder(
            ClusterClient::builder(vec![&*format!("redis://{id}")]),
            id,
            handler,
        )
    }

    pub fn with_client_builder(
        client_builder: ClusterClientBuilder,
        id: &str,
        handler: impl Fn(&[u8], u16) -> Result<(), RedisResult<Value>> + Send + Sync + 'static,
    ) -> Self {
        #[cfg(feature = "cluster-async")]
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .unwrap();

        let id = id.to_string();
        HANDLERS
            .write()
            .unwrap()
            .insert(id.clone(), Arc::new(move |cmd, port| handler(cmd, port)));

        let client = client_builder.build().unwrap();
        let connection = client.get_generic_connection().unwrap();
        #[cfg(feature = "cluster-async")]
        let async_connection = runtime
            .block_on(client.get_async_generic_connection())
            .unwrap();
        Self {
            #[cfg(feature = "cluster-async")]
            runtime,
            client,
            connection,
            #[cfg(feature = "cluster-async")]
            async_connection,
            handler: RemoveHandler(vec![id]),
        }
    }
}
