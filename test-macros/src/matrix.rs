//! The single matrix definition shared by every test macro.
//!
//! A test case is one combination of protocol × transport × runtime × async connection kind.
//! Each dimension contributes a name fragment (used for the rstest case description, and so for the
//! test name nextest filters on), a `cfg` predicate gating the case, and an argument expression.

use proc_macro2::TokenStream;
use quote::quote;

use crate::args::Topology;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transport {
    Tcp,
    Tls,
    Unix,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Protocol {
    Resp2,
    Resp3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Runtime {
    Tokio,
    TokioMultiThread,
    Smol,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectionKind {
    Multiplexed,
    ConnectionManager,
}

impl Protocol {
    pub(crate) const ALL: [Self; 2] = [Self::Resp2, Self::Resp3];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Resp2 => "resp2",
            Self::Resp3 => "resp3",
        }
    }

    fn variant(self) -> TokenStream {
        match self {
            Self::Resp2 => quote!(RESP2),
            Self::Resp3 => quote!(RESP3),
        }
    }
}

impl Transport {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Tls => "tls",
            Self::Unix => "unix",
        }
    }

    fn variant(self) -> TokenStream {
        match self {
            Self::Tcp => quote!(Tcp),
            Self::Tls => quote!(Tls),
            Self::Unix => quote!(Unix),
        }
    }

    /// The transports a topology supports. Clusters and sentinels have no unix-socket support.
    pub(crate) fn all_for(topology: Topology) -> &'static [Self] {
        match topology {
            Topology::Single => &[Self::Tcp, Self::Tls, Self::Unix],
            Topology::Cluster | Topology::Sentinel => &[Self::Tcp, Self::Tls],
        }
    }
}

impl Runtime {
    fn name(self) -> &'static str {
        match self {
            Self::Tokio => "tokio",
            Self::TokioMultiThread => "tokio_multi_thread",
            Self::Smol => "smol",
        }
    }

    /// The crate-feature prefix of the runtime (`tokio-comp`, `smol-rustls-comp`, ...).
    fn feature_prefix(self) -> &'static str {
        match self {
            Self::Tokio | Self::TokioMultiThread => "tokio",
            Self::Smol => "smol",
        }
    }

    fn variant(self) -> TokenStream {
        match self {
            Self::Tokio => quote!(Tokio),
            Self::TokioMultiThread => quote!(TokioMultiThread),
            Self::Smol => quote!(Smol),
        }
    }

    pub(crate) fn all(multi_thread: bool) -> Vec<Self> {
        let mut runtimes = vec![Self::Tokio];
        if multi_thread {
            runtimes.push(Self::TokioMultiThread);
        }
        runtimes.push(Self::Smol);
        runtimes
    }
}

impl ConnectionKind {
    fn name(self) -> &'static str {
        match self {
            Self::Multiplexed => "multiplexed",
            Self::ConnectionManager => "connection_manager",
        }
    }
}

/// Which dimensions the generated matrix has.
pub(crate) struct Dimensions {
    pub topology: Topology,
    pub is_async: bool,
    /// Ignored when the test takes no context.
    pub protocols: Vec<Protocol>,
    /// Empty when the test takes no context, so no server is built.
    pub transports: Vec<Transport>,
    /// Empty for sync tests.
    pub runtimes: Vec<Runtime>,
    /// Empty unless the test takes an `impl` connection trait.
    pub connection_kinds: Vec<ConnectionKind>,
}

/// One rstest case.
pub(crate) struct Case {
    pub description: String,
    /// The conjunction of `cfg` predicates gating the case. Empty means always enabled.
    pub cfg: Vec<TokenStream>,
    pub args: Vec<TokenStream>,
}

impl Case {
    pub(crate) fn cfg_predicate(&self) -> Option<TokenStream> {
        all(&self.cfg)
    }
}

/// Builds `all(..)` of the given predicates, or `None` when there are none.
pub(crate) fn all(predicates: &[TokenStream]) -> Option<TokenStream> {
    match predicates {
        [] => None,
        [single] => Some(single.clone()),
        many => Some(quote!(all(#(#many),*))),
    }
}

fn topology_feature(topology: Topology, is_async: bool) -> Option<TokenStream> {
    match (topology, is_async) {
        (Topology::Single, _) => None,
        (Topology::Cluster, false) => Some(quote!(feature = "cluster")),
        (Topology::Cluster, true) => Some(quote!(feature = "cluster-async")),
        (Topology::Sentinel, _) => Some(quote!(feature = "sentinel")),
    }
}

/// The `cfg` predicate for running `transport` (if any) on `runtime` (if any).
fn transport_runtime_cfg(
    transport: Option<Transport>,
    runtime: Option<Runtime>,
) -> Vec<TokenStream> {
    let mut cfg = Vec::new();
    match (transport, runtime) {
        (Some(Transport::Tls), None) => {
            cfg.push(quote!(any(
                feature = "tls-rustls",
                feature = "tls-native-tls"
            )));
        }
        (Some(Transport::Tls), Some(runtime)) => {
            let prefix = runtime.feature_prefix();
            let rustls = format!("{prefix}-rustls-comp");
            let native = format!("{prefix}-native-tls-comp");
            cfg.push(quote!(any(feature = #rustls, feature = #native)));
        }
        (_, Some(runtime)) => {
            let comp = format!("{}-comp", runtime.feature_prefix());
            cfg.push(quote!(feature = #comp));
        }
        (_, None) => {}
    }
    if transport == Some(Transport::Unix) {
        cfg.push(quote!(unix));
    }
    cfg
}

/// Expands the dimensions into the full list of cases, in a stable order.
pub(crate) fn cases(dims: &Dimensions) -> Vec<Case> {
    // Each dimension is a list of (name, cfg, arg); a missing dimension is a single neutral entry.
    type Axis = Vec<(Option<&'static str>, Vec<TokenStream>, Option<TokenStream>)>;
    let neutral: Axis = vec![(None, Vec::new(), None)];

    let protocols: Axis = if dims.transports.is_empty() {
        neutral.clone()
    } else {
        dims.protocols
            .iter()
            .map(|protocol| {
                let variant = protocol.variant();
                (
                    Some(protocol.name()),
                    Vec::new(),
                    Some(quote!(redis::ProtocolVersion::#variant)),
                )
            })
            .collect()
    };
    let transports: Vec<Option<Transport>> = if dims.transports.is_empty() {
        vec![None]
    } else {
        dims.transports.iter().copied().map(Some).collect()
    };
    let runtimes: Vec<Option<Runtime>> = if dims.runtimes.is_empty() {
        vec![None]
    } else {
        dims.runtimes.iter().copied().map(Some).collect()
    };
    let connection_kinds: Axis = if dims.connection_kinds.is_empty() {
        neutral
    } else {
        dims.connection_kinds
            .iter()
            .map(|kind| {
                let (cfg, variant) = match kind {
                    ConnectionKind::Multiplexed => (Vec::new(), quote!(Multiplexed)),
                    ConnectionKind::ConnectionManager => (
                        vec![quote!(feature = "connection-manager")],
                        quote!(ConnectionManager),
                    ),
                };
                (
                    Some(kind.name()),
                    cfg,
                    Some(quote!(crate::support::AsyncConnectionKind::#variant)),
                )
            })
            .collect()
    };
    let topology_cfg: Vec<TokenStream> = topology_feature(dims.topology, dims.is_async)
        .into_iter()
        .collect();

    let mut cases = Vec::new();
    for (protocol_name, _, protocol_arg) in &protocols {
        for transport in &transports {
            for runtime in &runtimes {
                for (kind_name, kind_cfg, kind_arg) in &connection_kinds {
                    let names = [
                        *protocol_name,
                        transport.map(Transport::name),
                        runtime.map(Runtime::name),
                        *kind_name,
                    ];
                    let transport_arg = transport.map(|transport| {
                        let variant = transport.variant();
                        quote!(crate::support::Transport::#variant)
                    });
                    let runtime_arg = runtime.map(|runtime| {
                        let variant = runtime.variant();
                        quote!(crate::support::RuntimeType::#variant)
                    });
                    let mut cfg = topology_cfg.clone();
                    cfg.extend(transport_runtime_cfg(*transport, *runtime));
                    cfg.extend(kind_cfg.iter().cloned());
                    cases.push(Case {
                        description: names.into_iter().flatten().collect::<Vec<_>>().join("_"),
                        cfg,
                        args: [
                            protocol_arg.clone(),
                            transport_arg,
                            runtime_arg,
                            kind_arg.clone(),
                        ]
                        .into_iter()
                        .flatten()
                        .collect(),
                    });
                }
            }
        }
    }
    cases
}
