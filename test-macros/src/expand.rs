//! Turns an annotated test function into an rstest matrix.
//!
//! The user's function is renamed to `<name>_internal` and an `#[rstest::rstest]` function named
//! `<name>` is generated next to it, with one `#[case::<description>(..)]` per matrix entry. The
//! generated body only builds the context through the helpers in `redis/tests/support/matrix.rs`
//! and calls the internal function.
//!
//! Parameters marked `#[case]` or `#[values(..)]` are forwarded to the rstest function. The
//! function's own `#[case::name(..)]` attributes are crossed with the matrix cases.

use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, format_ident, quote};
use syn::punctuated::Punctuated;
use syn::{Attribute, Expr, ItemFn, Meta, Token};

use crate::args::{self, Args, Topology};
use crate::matrix::{self, ConnectionKind, Dimensions, Protocol, Runtime, Transport};
use crate::signature::{self, Arg, Param, Signature};

/// Expands one of the matrix test macros, turning any error into a `compile_error!`.
pub(crate) fn expand(
    topology: Topology,
    is_async: bool,
    attr: TokenStream,
    input: TokenStream,
) -> TokenStream {
    try_expand(topology, is_async, attr, input).unwrap_or_else(syn::Error::into_compile_error)
}

/// A `#[case::description(args)]` the user wrote on the test function.
struct UserCase {
    description: Option<syn::Ident>,
    args: Vec<Expr>,
}

/// Where each of the user's attributes goes.
#[derive(Default)]
struct SplitAttrs {
    /// `#[cfg]`: gates both functions.
    gates: Vec<Attribute>,
    /// `#[ignore]`, `#[should_panic]`: only make sense on the test.
    test: Vec<Attribute>,
    /// `#[allow]`: applies to both functions.
    both: Vec<Attribute>,
    /// Docs, other lint attributes, ...
    internal: Vec<Attribute>,
    cases: Vec<UserCase>,
}

fn try_expand(
    topology: Topology,
    is_async: bool,
    attr: TokenStream,
    input: TokenStream,
) -> syn::Result<TokenStream> {
    let args = args::parse(attr, topology, is_async)?;
    let mut item: ItemFn = syn::parse2(input)?;
    check_asyncness(&item, is_async)?;
    let signature = signature::classify(&mut item.sig, topology)?;
    if !signature.param.needs_context()
        && let Some(path) = args.context_only.first()
    {
        return Err(syn::Error::new_spanned(
            path,
            "this argument configures the test's context, but the test doesn't take one",
        ));
    }
    let attrs = split_attrs(std::mem::take(&mut item.attrs))?;
    check_user_cases(&signature, &attrs.cases, &item.sig.ident)?;

    let dims = dimensions(topology, is_async, &args, &signature.param);
    let matrix_cases = matrix::cases(&dims);

    // Sync tests without a context have a single matrix "case" with an empty description and no
    // arguments: it doesn't become an rstest case, and its cfg (the topology's feature, if any)
    // only gates the functions below.
    //
    // If every case is cfg-gated, gate the functions on "any case is enabled" so that builds with
    // no enabled case don't end up with an unused internal function.
    let any_case = matrix_cases
        .iter()
        .all(|case| !case.cfg.is_empty())
        .then(|| {
            let mut predicates: Vec<TokenStream> = Vec::new();
            for predicate in matrix_cases.iter().filter_map(matrix::Case::cfg_predicate) {
                if !predicates
                    .iter()
                    .any(|p| p.to_string() == predicate.to_string())
                {
                    predicates.push(predicate);
                }
            }
            quote!(#[cfg(any(#(#predicates),*))])
        });

    let test_name = item.sig.ident.clone();
    let internal_name = format_ident!("{}_internal", test_name);
    item.sig.ident = internal_name.clone();
    item.attrs = attrs.both.iter().chain(&attrs.internal).cloned().collect();

    let case_attrs = case_attrs(&matrix_cases, &attrs.cases);

    let mut params = Vec::new();
    if !dims.transports.is_empty() {
        params.push(quote!(#[case] protocol: redis::ProtocolVersion));
        params.push(quote!(#[case] transport: crate::support::Transport));
    }
    if !dims.runtimes.is_empty() {
        params.push(quote!(#[case] runtime: crate::support::RuntimeType));
    }
    if !dims.connection_kinds.is_empty() {
        params.push(quote!(#[case] connection_kind: crate::support::AsyncConnectionKind));
    }
    // User `#[case]` parameters come after the matrix ones, matching the order of the case
    // arguments.
    let (cases, values): (Vec<_>, Vec<_>) = signature.forwarded().partition(|f| f.is_case());
    for forwarded in cases.into_iter().chain(values) {
        let signature::Forwarded { ident, ty, attr } = forwarded;
        params.push(quote!(#attr #ident: #ty));
    }
    if let Param::Bool(ident) = &signature.param {
        params.push(quote!(#[values(true, false)] #ident: bool));
    }

    let body = body(topology, is_async, &args, &signature, &internal_name);
    let SplitAttrs {
        gates, test, both, ..
    } = attrs;

    Ok(quote! {
        #(#gates)*
        #any_case
        #item

        #(#gates)*
        #any_case
        #[rstest::rstest]
        #(#case_attrs)*
        #(#test)*
        #(#both)*
        fn #test_name(#(#params),*) {
            #body
        }
    })
}

fn check_asyncness(item: &ItemFn, is_async: bool) -> syn::Result<()> {
    match (is_async, &item.sig.asyncness) {
        (true, None) => Err(syn::Error::new_spanned(
            item.sig.fn_token,
            "async matrix tests must be `async fn`",
        )),
        (false, Some(asyncness)) => Err(syn::Error::new_spanned(
            asyncness,
            "sync matrix tests cannot be `async fn`; use the async variant of the macro",
        )),
        _ => Ok(()),
    }
}

fn check_user_cases(
    signature: &Signature,
    cases: &[UserCase],
    name: &syn::Ident,
) -> syn::Result<()> {
    if let Some(reserved) = signature.forwarded().find(|f| {
        ["protocol", "transport", "runtime", "connection_kind"]
            .contains(&f.ident.to_string().as_str())
    }) {
        return Err(syn::Error::new_spanned(
            &reserved.ident,
            "this name is used by the generated matrix parameters; rename the argument",
        ));
    }
    let case_params = signature.forwarded().filter(|f| f.is_case()).count();
    if case_params > 0 && cases.is_empty() {
        return Err(syn::Error::new_spanned(
            name,
            "`#[case]` arguments need `#[case(..)]` attributes on the function",
        ));
    }
    if case_params == 0 && !cases.is_empty() {
        return Err(syn::Error::new_spanned(
            name,
            "`#[case(..)]` attributes need `#[case]` arguments",
        ));
    }
    Ok(())
}

/// Crosses the matrix cases with the user's cases.
fn case_attrs(matrix_cases: &[matrix::Case], user_cases: &[UserCase]) -> Vec<TokenStream> {
    let has_user_cases = !user_cases.is_empty();
    let no_user_case = [UserCase {
        description: None,
        args: Vec::new(),
    }];
    let user_cases = if has_user_cases {
        user_cases
    } else {
        &no_user_case[..]
    };

    let mut attrs = Vec::new();
    for case in matrix_cases {
        if case.description.is_empty() && !has_user_cases {
            continue;
        }
        for user_case in user_cases {
            let description = [
                Some(case.description.clone()),
                user_case.description.as_ref().map(ToString::to_string),
            ]
            .into_iter()
            .flatten()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("_");
            let path = if description.is_empty() {
                quote!(case)
            } else {
                let description = syn::Ident::new(&description, Span::call_site());
                quote!(case::#description)
            };
            let mut args = case.args.clone();
            args.extend(user_case.args.iter().map(ToTokens::to_token_stream));
            let attr = quote!(#path(#(#args),*));
            attrs.push(match case.cfg_predicate() {
                Some(cfg) => quote!(#[cfg_attr(#cfg, #attr)]),
                None => quote!(#[#attr]),
            });
        }
    }
    attrs
}

/// Decides the matrix dimensions for a test.
fn dimensions(topology: Topology, is_async: bool, args: &Args, param: &Param) -> Dimensions {
    let transports = if !param.needs_context() {
        // Server-independent test: don't build a context at all.
        Vec::new()
    } else if let Some(transport) = args.transport {
        vec![transport]
    } else if args.mtls {
        vec![Transport::Tls]
    } else if !args.modules.is_empty() {
        // Module tests only check the module commands; one transport is enough.
        vec![Transport::Tcp]
    } else {
        Transport::all_for(topology).to_vec()
    };
    let protocols = match args.protocol {
        Some(protocol) => vec![protocol],
        None => Protocol::ALL.to_vec(),
    };
    let runtimes = if is_async {
        Runtime::all(args.multi_thread)
    } else {
        Vec::new()
    };
    let connection_kinds = match param {
        Param::Connection { generic: true, .. } if is_async && topology == Topology::Single => {
            vec![
                ConnectionKind::Multiplexed,
                ConnectionKind::ConnectionManager,
            ]
        }
        _ => Vec::new(),
    };
    Dimensions {
        topology,
        is_async,
        protocols,
        transports,
        runtimes,
        connection_kinds,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AttrKind {
    Test,
    Both,
    Internal,
}

fn kind_of(meta: &Meta) -> AttrKind {
    let path = meta.path();
    if path.is_ident("ignore") || path.is_ident("should_panic") {
        AttrKind::Test
    } else if path.is_ident("allow") {
        AttrKind::Both
    } else {
        AttrKind::Internal
    }
}

fn is_case_path(path: &syn::Path) -> bool {
    path.segments.first().is_some_and(|s| s.ident == "case") && path.segments.len() <= 2
}

/// Splits the user's attributes by where they belong.
fn split_attrs(attrs: Vec<Attribute>) -> syn::Result<SplitAttrs> {
    let mut split = SplitAttrs::default();
    for attr in attrs {
        let path = attr.path();
        if path.is_ident("cfg") {
            split.gates.push(attr);
        } else if is_case_path(path) {
            split.cases.push(parse_user_case(&attr)?);
        } else if path.is_ident("cfg_attr") {
            // `#[cfg_attr(predicate, attr, ..)]` goes where its inner attributes go.
            let inner = attr.parse_args_with(|input: syn::parse::ParseStream| {
                input.parse::<Meta>()?;
                input.parse::<Token![,]>()?;
                Punctuated::<Meta, Token![,]>::parse_terminated(input)
            })?;
            if let Some(case) = inner.iter().find(|meta| is_case_path(meta.path())) {
                return Err(syn::Error::new_spanned(
                    case,
                    "cfg-gated `#[case]` attributes are not supported on matrix tests",
                ));
            }
            let kinds: Vec<_> = inner.iter().map(kind_of).collect();
            if kinds.contains(&AttrKind::Test) {
                split.test.push(attr);
            } else if !kinds.is_empty() && kinds.iter().all(|kind| *kind == AttrKind::Both) {
                split.both.push(attr);
            } else {
                split.internal.push(attr);
            }
        } else {
            match kind_of(&attr.meta) {
                AttrKind::Test => split.test.push(attr),
                AttrKind::Both => split.both.push(attr),
                AttrKind::Internal => split.internal.push(attr),
            }
        }
    }
    Ok(split)
}

fn parse_user_case(attr: &Attribute) -> syn::Result<UserCase> {
    let description = attr.path().segments.get(1).map(|s| s.ident.clone());
    let args = attr.parse_args_with(Punctuated::<Expr, Token![,]>::parse_terminated)?;
    if args.is_empty() {
        return Err(syn::Error::new_spanned(
            attr,
            "`#[case(..)]` needs arguments",
        ));
    }
    Ok(UserCase {
        description,
        args: args.into_iter().collect(),
    })
}

/// Builds the context for the test's topology.
fn context_expr(topology: Topology, args: &Args) -> TokenStream {
    let some_or_none = |value: Option<TokenStream>| match value {
        Some(value) => quote!(::core::option::Option::Some(#value)),
        None => quote!(::core::option::Option::None),
    };
    match topology {
        Topology::Single => {
            let modules = modules_expr(args);
            let mtls = args.mtls;
            quote!(crate::support::single_server_context(protocol, transport, #modules, #mtls))
        }
        Topology::Cluster => {
            let config = some_or_none(args.cluster_config.as_ref().map(ToTokens::to_token_stream));
            let database_id =
                some_or_none(args.database_id.as_ref().map(ToTokens::to_token_stream));
            let client_builder = match &args.client_builder {
                Some(builder) => builder.to_token_stream(),
                None => quote!(|builder| builder),
            };
            quote!(crate::support::cluster_context(protocol, transport, #config, #database_id, #client_builder))
        }
        Topology::Sentinel => {
            let lit = |value: &Option<syn::LitInt>, default: u16| match value {
                Some(value) => quote!(#value),
                None => proc_macro2::Literal::u16_unsuffixed(default).into_token_stream(),
            };
            let masters = lit(&args.masters, 2);
            let replicas = lit(&args.replicas, 3);
            let sentinels = lit(&args.sentinels, 3);
            quote!(crate::support::sentinel_context(protocol, transport, #masters, #replicas, #sentinels))
        }
    }
}

fn modules_expr(args: &Args) -> TokenStream {
    let modules = args.modules.iter().map(|module| {
        let variant = syn::Ident::new(module.variant(), Span::call_site());
        quote!(redis_test::server::Module::#variant)
    });
    quote!(&[#(#modules),*])
}

/// How to open a connection from the context.
fn connection_expr(topology: Topology, is_async: bool, kind: ConnectionKind) -> TokenStream {
    match (topology, is_async, kind) {
        (Topology::Single, true, ConnectionKind::ConnectionManager) => {
            quote!(ctx.client.get_connection_manager().await.unwrap())
        }
        (Topology::Single, true, ConnectionKind::Multiplexed) => {
            quote!(ctx.async_connection().await.unwrap())
        }
        (_, true, _) => quote!(ctx.async_connection().await),
        (_, false, _) => quote!(ctx.connection()),
    }
}

/// Calls the internal function, with `matrix_arg` in the matrix parameter's position.
fn call(
    internal: &syn::Ident,
    signature: &Signature,
    matrix_arg: TokenStream,
    is_async: bool,
) -> TokenStream {
    let args = signature.args.iter().map(|arg| match arg {
        Arg::Matrix => matrix_arg.clone(),
        Arg::Forwarded(forwarded) => forwarded.ident.to_token_stream(),
    });
    let call = quote!(#internal(#(#args),*));
    if is_async { quote!(#call.await) } else { call }
}

fn connection_call(
    topology: Topology,
    is_async: bool,
    kind: ConnectionKind,
    by_ref: bool,
    internal: &syn::Ident,
    signature: &Signature,
) -> TokenStream {
    let connection = connection_expr(topology, is_async, kind);
    if by_ref {
        let call = call(internal, signature, quote!(&mut conn), is_async);
        quote!({
            let mut conn = #connection;
            #call
        })
    } else {
        call(internal, signature, connection, is_async)
    }
}

fn body(
    topology: Topology,
    is_async: bool,
    args: &Args,
    signature: &Signature,
    internal: &syn::Ident,
) -> TokenStream {
    let run = match &signature.param {
        Param::None => call(internal, signature, quote!(), is_async),
        Param::Bool(ident) => call(internal, signature, quote!(#ident), is_async),
        Param::Context { by_ref: true } => call(internal, signature, quote!(&mut ctx), is_async),
        Param::Context { by_ref: false } => call(internal, signature, quote!(ctx), is_async),
        Param::Connection {
            by_ref,
            generic: true,
        } if is_async && topology == Topology::Single => {
            let [multiplexed, manager] = [
                ConnectionKind::Multiplexed,
                ConnectionKind::ConnectionManager,
            ]
            .map(|kind| connection_call(topology, is_async, kind, *by_ref, internal, signature));
            quote! {
                match connection_kind {
                    crate::support::AsyncConnectionKind::Multiplexed => #multiplexed,
                    #[cfg(feature = "connection-manager")]
                    crate::support::AsyncConnectionKind::ConnectionManager => #manager,
                }
            }
        }
        Param::Connection { by_ref, .. } => connection_call(
            topology,
            is_async,
            ConnectionKind::Multiplexed,
            *by_ref,
            internal,
            signature,
        ),
    };

    let setup = signature.param.needs_context().then(|| {
        // The version check runs before the context is built, since an unsupported server may
        // not even start with the requested configuration.
        let version_check = args.supported_versions.as_ref().map(|component| {
            let modules = modules_expr(args);
            quote! {
                if !crate::support::server_supports_or_skip(#modules, #component) {
                    return;
                }
            }
        });
        let context = context_expr(topology, args);
        let binding = if matches!(signature.param, Param::Context { by_ref: true }) {
            quote!(let mut ctx)
        } else {
            quote!(let ctx)
        };
        quote! {
            #version_check
            #binding = #context;
        }
    });

    if is_async {
        quote! {
            #setup
            crate::support::block_on_all(async move { #run; }, runtime);
        }
    } else {
        quote! {
            #setup
            #run;
        }
    }
}
