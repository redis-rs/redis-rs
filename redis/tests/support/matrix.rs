//! Runtime helpers called by the code the `test-macros` matrix macros generate.
//!
//! The macros only decide *which* cases exist; everything a case does (building the server,
//! cluster or sentinel deployment for its protocol and transport, skipping unsupported servers) is
//! ordinary code here.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Mutex, OnceLock};

use redis::ProtocolVersion;
use redis_test::server::{Module, ServerType};
use redis_test::version::{AvailableComponents, ComponentMatcher, TestContextVersioning};

use crate::support::{TestContext, TestContextBuilder};

/// The transport a matrix case connects over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    Tcp,
    Tls,
    Unix,
}

impl Transport {
    pub fn server_type(self) -> ServerType {
        match self {
            Self::Tcp => ServerType::Tcp,
            Self::Tls => ServerType::TcpTls,
            Self::Unix => ServerType::Unix,
        }
    }

    /// The cluster type for this transport. The macros never generate unix cases for clusters.
    #[cfg(any(feature = "cluster", feature = "cluster-async"))]
    pub fn cluster_type(self) -> redis_test::cluster::ClusterType {
        match self {
            Self::Tcp => redis_test::cluster::ClusterType::Tcp,
            Self::Tls => redis_test::cluster::ClusterType::TcpTls,
            Self::Unix => panic!("clusters don't support unix sockets"),
        }
    }
}

/// The async connection a single-server test taking an `impl` connection trait runs against.
#[cfg(feature = "aio")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsyncConnectionKind {
    Multiplexed,
    #[cfg(feature = "connection-manager")]
    ConnectionManager,
}

/// Starts a single server for the given protocol and transport.
pub fn single_server_context(
    protocol: ProtocolVersion,
    transport: Transport,
    modules: &[Module],
    mtls: bool,
) -> TestContext {
    TestContextBuilder::new()
        .protocol(protocol)
        .server_type(transport.server_type())
        .modules(modules)
        .mtls(mtls)
        .build()
}

/// Starts a cluster for the given protocol and transport, using `config` (or the default insecure
/// TLS configuration) with the transport's cluster type, and `client_builder` to customize the
/// client.
#[cfg(any(feature = "cluster", feature = "cluster-async"))]
pub fn cluster_context(
    protocol: ProtocolVersion,
    transport: Transport,
    config: Option<redis_test::cluster::RedisClusterConfiguration>,
    database_id: Option<i64>,
    client_builder: impl FnOnce(
        redis::cluster::ClusterClientBuilder,
    ) -> redis::cluster::ClusterClientBuilder,
) -> crate::support::TestClusterContext {
    let config = config
        .unwrap_or_else(|| redis_test::cluster::RedisClusterConfiguration::default().insecure_tls())
        .cluster_type(transport.cluster_type());
    crate::support::TestClusterContext::new_with_config_and_builder_and_protocol(
        config,
        |builder| {
            let builder = match database_id {
                Some(id) => builder.database_id(id),
                None => builder,
            };
            client_builder(builder)
        },
        protocol,
    )
}

/// Starts a sentinel deployment for the given protocol and transport.
#[cfg(feature = "sentinel")]
pub fn sentinel_context(
    protocol: ProtocolVersion,
    transport: Transport,
    masters: u16,
    replicas_per_master: u16,
    sentinels: u16,
) -> crate::support::TestSentinelContext {
    crate::support::TestSentinelContext::new_with_server_type_and_protocol(
        masters,
        replicas_per_master,
        sentinels,
        transport.server_type(),
        protocol,
    )
}

fn module_name(module: &Module) -> &'static str {
    match module {
        Module::Json => "json",
        Module::Bloom => "bloom",
        Module::Search => "search",
        _ => "other",
    }
}

/// Returns whether a plain server (with `modules` loaded) supports `component`, logging why the
/// test is skipped if it doesn't.
///
/// This runs before the test's context is built, since an unsupported server may not even start
/// with the requested configuration (e.g. `cluster-databases` on Redis). The probed versions are
/// cached per set of modules, so tests sharing a process only start one probe server.
pub fn server_supports_or_skip<'a, T>(modules: &[Module], component: T) -> bool
where
    T: Into<ComponentMatcher<'a>> + Debug + Clone,
{
    type Cache = Mutex<HashMap<Vec<&'static str>, AvailableComponents>>;
    static CACHE: OnceLock<Cache> = OnceLock::new();

    let key: Vec<_> = modules.iter().map(module_name).collect();
    let available = CACHE
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(key)
        .or_insert_with(|| {
            TestContextBuilder::new()
                .modules(modules)
                .build()
                .get_available_components()
        })
        .clone();
    let supported = component.clone().into().matches(&available);
    if !supported {
        eprintln!("Skipping the test because the running server does not support {component:?}.");
    }
    supported
}
