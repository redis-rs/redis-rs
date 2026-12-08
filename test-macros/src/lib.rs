//! Attribute macros that run a test over the redis-rs test matrix.
//!
//! Each macro renames the annotated function to `<name>_internal` and generates an
//! `#[rstest::rstest]` function `<name>` with one case per matrix entry (protocol × transport ×
//! async runtime × async connection kind), gated on the cargo features that entry needs. The case
//! descriptions (`resp3_tls_tokio`, `resp2_unix`, ...) end up in the test names, so tests can be
//! selected with nextest filters such as `test(/tls/)`.
//!
//! The test function takes at most one argument, which decides what the generated test builds:
//! - nothing: no server is started; async tests only get one case per runtime;
//! - `bool`: like nothing, but runs once with `true` and once with `false`;
//! - the topology's context (`TestContext`, `TestClusterContext`, `TestSentinelContext`), by value
//!   or `&mut`;
//! - a connection (`&mut Connection`, `impl ConnectionLike`, ...). Async single-server tests taking
//!   an `impl` connection trait also run against a `ConnectionManager`.
//!
//! Further parameters marked `#[case]` (filled from `#[case::name(..)]` attributes on the function,
//! crossed with the matrix) or `#[values(..)]` are forwarded to rstest.
//!
//! Every macro taking a context also accepts `transport = "tcp" | "tls" | "unix"` (no unix for
//! clusters and sentinels) for tests whose body only does something over one transport, and
//! `protocol = "resp2" | "resp3"` for tests whose body only does something over one protocol.
//! Arguments that configure the context are rejected on tests that don't take one.
//!
//! The generated code calls the helpers in `redis/tests/support/matrix.rs`.

use proc_macro::TokenStream;

mod args;
mod expand;
mod matrix;
mod signature;

#[cfg(test)]
mod tests;

use args::Topology;

/// Runs a sync test against a single server over every protocol and transport.
///
/// Accepts `module = "json" | "bloom" | "search"` (or the bare `json`/`bloom`/`search`),
/// `mtls = true` and `supported_versions = "<component expression>"`.
#[proc_macro_attribute]
pub fn single_server_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Single, false, attr.into(), input.into()).into()
}

/// The async version of [`macro@single_server_test`]. Also accepts `multi_thread`, which adds a
/// case on a multi-threaded tokio runtime.
#[proc_macro_attribute]
pub fn async_single_server_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Single, true, attr.into(), input.into()).into()
}

/// Alias of [`macro@async_single_server_test`].
#[proc_macro_attribute]
pub fn async_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Single, true, attr.into(), input.into()).into()
}

/// Runs a sync test against a cluster over every protocol and transport.
///
/// Accepts `config = "<RedisClusterConfiguration expression>"`,
/// `client_builder = "<closure customizing the ClusterClientBuilder>"`, `database_id = N` and
/// `supported_versions = "<component expression>"`.
#[proc_macro_attribute]
pub fn cluster_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Cluster, false, attr.into(), input.into()).into()
}

/// The async version of [`macro@cluster_test`]. Also accepts `multi_thread`.
#[proc_macro_attribute]
pub fn async_cluster_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Cluster, true, attr.into(), input.into()).into()
}

/// Runs a sync test against a sentinel deployment over every protocol and transport.
///
/// Accepts `masters = N`, `replicas = N` (per master) and `sentinels = N`; the defaults are 2, 3
/// and 3.
#[proc_macro_attribute]
pub fn sentinel_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Sentinel, false, attr.into(), input.into()).into()
}

/// The async version of [`macro@sentinel_test`]. Also accepts `multi_thread`.
#[proc_macro_attribute]
pub fn async_sentinel_test(attr: TokenStream, input: TokenStream) -> TokenStream {
    expand::expand(Topology::Sentinel, true, attr.into(), input.into()).into()
}
