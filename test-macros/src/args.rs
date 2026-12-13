//! Parsing and validation of the arguments accepted by the matrix test macros.

use proc_macro2::TokenStream;
use syn::{Expr, LitBool, LitInt, LitStr};

use crate::matrix::{Protocol, Transport};

/// Which server topology a macro targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Topology {
    Single,
    Cluster,
    Sentinel,
}

/// The modules a single-server test can load.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Module {
    Json,
    Bloom,
    Search,
}

impl Module {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "json" => Some(Self::Json),
            "bloom" => Some(Self::Bloom),
            "search" => Some(Self::Search),
            _ => None,
        }
    }

    pub(crate) fn variant(self) -> &'static str {
        match self {
            Self::Json => "Json",
            Self::Bloom => "Bloom",
            Self::Search => "Search",
        }
    }
}

/// The parsed macro arguments. Each macro only accepts the subset relevant to its topology.
#[derive(Default)]
pub(crate) struct Args {
    pub modules: Vec<Module>,
    pub mtls: bool,
    pub multi_thread: bool,
    pub supported_versions: Option<Expr>,
    pub cluster_config: Option<Expr>,
    pub database_id: Option<LitInt>,
    pub masters: Option<LitInt>,
    pub replicas: Option<LitInt>,
    pub sentinels: Option<LitInt>,
    /// Restricts the matrix to one transport, for tests whose body is transport-specific.
    pub transport: Option<Transport>,
    /// Restricts the matrix to one protocol, for tests whose body only does something over it.
    pub protocol: Option<Protocol>,
    pub client_builder: Option<Expr>,
    /// The arguments that configure the context, so they can be rejected on tests without one.
    pub context_only: Vec<syn::Path>,
}

fn expected_args(topology: Topology, is_async: bool) -> String {
    let mut expected: Vec<&str> = match topology {
        Topology::Single => vec![
            "`module = \"json\" | \"bloom\" | \"search\"`",
            "`json`",
            "`bloom`",
            "`search`",
            "`mtls = true`",
            "`supported_versions = \"...\"`",
            "`transport = \"tcp\" | \"tls\" | \"unix\"`",
            "`protocol = \"resp2\" | \"resp3\"`",
        ],
        Topology::Cluster => vec![
            "`config = \"...\"`",
            "`client_builder = \"|builder| ...\"`",
            "`database_id = N`",
            "`supported_versions = \"...\"`",
            "`transport = \"tcp\" | \"tls\"`",
            "`protocol = \"resp2\" | \"resp3\"`",
        ],
        Topology::Sentinel => vec![
            "`masters = N`",
            "`replicas = N`",
            "`sentinels = N`",
            "`transport = \"tcp\" | \"tls\"`",
            "`protocol = \"resp2\" | \"resp3\"`",
        ],
    };
    if is_async {
        expected.push("`multi_thread`");
    }
    expected.join(", ")
}

pub(crate) fn parse(attr: TokenStream, topology: Topology, is_async: bool) -> syn::Result<Args> {
    let mut args = Args::default();
    let mut mtls_span = None;
    let parser = syn::meta::parser(|meta| {
        let path = &meta.path;
        let is = |name: &str| path.is_ident(name);
        if !is("multi_thread") {
            args.context_only.push(path.clone());
        }
        if is("transport") {
            let value: LitStr = meta.value()?.parse()?;
            let transport = Transport::all_for(topology)
                .iter()
                .copied()
                .find(|transport| transport.name() == value.value())
                .ok_or_else(|| {
                    syn::Error::new_spanned(
                        &value,
                        format!(
                            "unsupported transport; expected one of {}",
                            Transport::all_for(topology)
                                .iter()
                                .map(|transport| format!("\"{}\"", transport.name()))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    )
                })?;
            args.transport = Some(transport);
            return Ok(());
        }
        if is("protocol") {
            let value: LitStr = meta.value()?.parse()?;
            let protocol = Protocol::ALL
                .into_iter()
                .find(|protocol| protocol.name() == value.value())
                .ok_or_else(|| {
                    syn::Error::new_spanned(
                        &value,
                        "unsupported protocol; expected \"resp2\" or \"resp3\"",
                    )
                })?;
            args.protocol = Some(protocol);
            return Ok(());
        }
        let module_path = path
            .get_ident()
            .and_then(|ident| Module::from_name(&ident.to_string()));

        match topology {
            Topology::Single if is("module") => {
                let value: LitStr = meta.value()?.parse()?;
                let module = Module::from_name(&value.value()).ok_or_else(|| {
                    syn::Error::new_spanned(
                        &value,
                        "unsupported module; expected \"json\", \"bloom\" or \"search\"",
                    )
                })?;
                args.modules.push(module);
                return Ok(());
            }
            Topology::Single if module_path.is_some() && meta.input.is_empty_or_comma() => {
                args.modules.extend(module_path);
                return Ok(());
            }
            Topology::Single if is("mtls") => {
                let value: LitBool = meta.value()?.parse()?;
                if !value.value() {
                    return Err(syn::Error::new_spanned(&value, "`mtls` can only be `true`"));
                }
                args.mtls = true;
                mtls_span = Some(value);
                return Ok(());
            }
            Topology::Single | Topology::Cluster if is("supported_versions") => {
                let value: LitStr = meta.value()?.parse()?;
                args.supported_versions = Some(value.parse()?);
                return Ok(());
            }
            Topology::Cluster if is("config") => {
                let value: LitStr = meta.value()?.parse()?;
                args.cluster_config = Some(value.parse()?);
                return Ok(());
            }
            Topology::Cluster if is("client_builder") => {
                let value: LitStr = meta.value()?.parse()?;
                args.client_builder = Some(value.parse()?);
                return Ok(());
            }
            Topology::Cluster if is("database_id") => {
                let value: LitInt = meta.value()?.parse()?;
                value.base10_parse::<i64>()?;
                args.database_id = Some(value);
                return Ok(());
            }
            Topology::Sentinel if is("masters") || is("replicas") || is("sentinels") => {
                let value: LitInt = meta.value()?.parse()?;
                value.base10_parse::<u16>()?;
                let slot = if is("masters") {
                    &mut args.masters
                } else if is("replicas") {
                    &mut args.replicas
                } else {
                    &mut args.sentinels
                };
                *slot = Some(value);
                return Ok(());
            }
            _ if is_async && is("multi_thread") => {
                args.multi_thread = true;
                return Ok(());
            }
            _ => {}
        }
        Err(meta.error(format!(
            "unsupported argument; expected one of {}",
            expected_args(topology, is_async)
        )))
    });
    syn::parse::Parser::parse2(parser, attr)?;
    if let Some(mtls) = mtls_span
        && args
            .transport
            .is_some_and(|transport| transport != Transport::Tls)
    {
        return Err(syn::Error::new_spanned(
            mtls,
            "`mtls` tests only run over `transport = \"tls\"`",
        ));
    }
    Ok(args)
}

/// Small extension so a bare path like `json` is not confused with `json = ...`.
trait ParseStreamExt {
    fn is_empty_or_comma(&self) -> bool;
}

impl ParseStreamExt for syn::parse::ParseStream<'_> {
    fn is_empty_or_comma(&self) -> bool {
        self.is_empty() || self.peek(syn::Token![,])
    }
}
