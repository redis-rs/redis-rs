//! Classification of the parameters of a matrix test function.

use syn::{FnArg, Pat, Type, TypeParamBound};

use crate::args::Topology;

/// What the generated test has to provide to the test function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Param {
    /// `fn test()`
    None,
    /// `fn test(flag: bool)`: shorthand for `#[values(true, false)] flag: bool`.
    Bool(syn::Ident),
    /// `fn test(ctx: TestContext)` / `&mut TestContext` (or the cluster/sentinel contexts).
    Context { by_ref: bool },
    /// `fn test(conn: &mut Connection)`, `impl ConnectionLike`, ...
    ///
    /// `generic` is set for `impl Trait` parameters, which can be fed by either a multiplexed
    /// connection or a `ConnectionManager`.
    Connection { by_ref: bool, generic: bool },
}

impl Param {
    pub(crate) fn needs_context(&self) -> bool {
        matches!(self, Self::Context { .. } | Self::Connection { .. })
    }
}

const CONNECTION_TRAITS: &[&str] = &[
    "ConnectionLike",
    "AsyncCommands",
    "AsyncTypedCommands",
    "Commands",
    "TypedCommands",
];

fn context_type(topology: Topology) -> &'static str {
    match topology {
        Topology::Single => "TestContext",
        Topology::Cluster => "TestClusterContext",
        Topology::Sentinel => "TestSentinelContext",
    }
}

fn last_ident(ty: &Type) -> Option<&syn::Ident> {
    match ty {
        Type::Path(path) if path.qself.is_none() => {
            path.path.segments.last().map(|segment| &segment.ident)
        }
        _ => None,
    }
}

fn is_connection_trait(ty: &Type) -> bool {
    let Type::ImplTrait(impl_trait) = ty else {
        return false;
    };
    impl_trait.bounds.iter().any(|bound| {
        matches!(bound, TypeParamBound::Trait(trait_bound)
        if trait_bound.path.segments.last().is_some_and(|segment| {
            CONNECTION_TRAITS.iter().any(|name| segment.ident == name)
        }))
    })
}

fn is_connection_type(ty: &Type) -> bool {
    last_ident(ty).is_some_and(|ident| {
        let ident = ident.to_string();
        ident.ends_with("Connection") || ident == "ConnectionManager"
    })
}

/// A parameter forwarded as-is to the generated rstest function: `#[case] x: T` (filled from the
/// function's own `#[case(..)]` attributes) or `#[values(..)] x: T`.
pub(crate) struct Forwarded {
    pub ident: syn::Ident,
    pub ty: Type,
    /// The `#[case]` or `#[values(..)]` attribute.
    pub attr: syn::Attribute,
}

impl Forwarded {
    pub(crate) fn is_case(&self) -> bool {
        self.attr.path().is_ident("case")
    }
}

/// One parameter of the test function, in declaration order.
pub(crate) enum Arg {
    /// The parameter the matrix provides.
    Matrix,
    Forwarded(Box<Forwarded>),
}

pub(crate) struct Signature {
    pub param: Param,
    pub args: Vec<Arg>,
}

impl Signature {
    pub(crate) fn forwarded(&self) -> impl Iterator<Item = &Forwarded> {
        self.args.iter().filter_map(|arg| match arg {
            Arg::Forwarded(forwarded) => Some(&**forwarded),
            Arg::Matrix => None,
        })
    }
}

/// Splits the parameters into the (at most one) matrix-provided parameter and the forwarded rstest
/// parameters, removing the rstest attributes from the user's signature.
pub(crate) fn classify(sig: &mut syn::Signature, topology: Topology) -> syn::Result<Signature> {
    let mut param = None;
    let mut args = Vec::new();
    for arg in &mut sig.inputs {
        let FnArg::Typed(pat_type) = arg else {
            return Err(syn::Error::new_spanned(
                arg,
                "matrix test functions cannot take `self`",
            ));
        };
        let rstest_attr = pat_type
            .attrs
            .iter()
            .position(|attr| attr.path().is_ident("case") || attr.path().is_ident("values"));
        if let Some(position) = rstest_attr {
            let attr = pat_type.attrs.remove(position);
            let Pat::Ident(pat) = &*pat_type.pat else {
                return Err(syn::Error::new_spanned(
                    &pat_type.pat,
                    "`#[case]`/`#[values]` arguments must be bound to an identifier",
                ));
            };
            args.push(Arg::Forwarded(Box::new(Forwarded {
                ident: pat.ident.clone(),
                ty: (*pat_type.ty).clone(),
                attr,
            })));
            continue;
        }
        if param.is_some() {
            return Err(syn::Error::new_spanned(
                &*pat_type,
                "matrix test functions take at most one argument without `#[case]`/`#[values]`",
            ));
        }
        param = Some(classify_param(pat_type, topology)?);
        args.push(Arg::Matrix);
    }
    Ok(Signature {
        param: param.unwrap_or(Param::None),
        args,
    })
}

fn classify_param(pat_type: &syn::PatType, topology: Topology) -> syn::Result<Param> {
    let (by_ref, ty) = match &*pat_type.ty {
        Type::Reference(reference) => {
            if reference.mutability.is_none() {
                return Err(syn::Error::new_spanned(
                    reference,
                    "reference arguments must be `&mut`",
                ));
            }
            (true, &*reference.elem)
        }
        ty => (false, ty),
    };

    if last_ident(ty).is_some_and(|ident| ident == "bool") && !by_ref {
        let Pat::Ident(pat) = &*pat_type.pat else {
            return Err(syn::Error::new_spanned(
                &pat_type.pat,
                "`bool` arguments must be bound to an identifier",
            ));
        };
        return Ok(Param::Bool(pat.ident.clone()));
    }

    let context = context_type(topology);
    if last_ident(ty).is_some_and(|ident| ident == context) {
        return Ok(Param::Context { by_ref });
    }

    let generic = is_connection_trait(ty);
    if generic || is_connection_type(ty) {
        if topology == Topology::Sentinel {
            return Err(syn::Error::new_spanned(
                ty,
                "sentinel tests cannot take a connection; take a `TestSentinelContext` instead",
            ));
        }
        return Ok(Param::Connection { by_ref, generic });
    }

    Err(syn::Error::new_spanned(
        &pat_type.ty,
        format!(
            "unsupported argument type; expected `{context}`, `&mut {context}`, a connection type, \
             an `impl` connection trait, or `bool` (other arguments need `#[case]` or `#[values(..)]`)"
        ),
    ))
}
