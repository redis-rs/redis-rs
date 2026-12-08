//! Tests for the expansion shape: the generated case names, their gating, and compile errors.

use proc_macro2::TokenStream;
use quote::ToTokens;
use syn::{Item, ItemFn};

use crate::args::Topology;
use crate::expand::expand;

struct Expansion {
    internal: ItemFn,
    test: ItemFn,
}

impl Expansion {
    /// Each case as `description` or `description if <cfg>`.
    fn cases(&self) -> Vec<String> {
        self.test
            .attrs
            .iter()
            .filter_map(|attr| {
                let tokens = attr.meta.to_token_stream().to_string();
                let path = attr.path();
                if path.segments.first().is_some_and(|s| s.ident == "case") {
                    Some(case_description(&tokens))
                } else if path.is_ident("cfg_attr") && tokens.contains("case ::") {
                    let (cfg, case) = tokens
                        .strip_prefix("cfg_attr (")
                        .unwrap()
                        .split_once(", case ::")
                        .unwrap();
                    Some(format!(
                        "{} if {}",
                        case_description(&format!("case ::{case}")),
                        cfg.trim()
                    ))
                } else {
                    None
                }
            })
            .collect()
    }

    fn descriptions(&self) -> Vec<String> {
        self.cases()
            .into_iter()
            .map(|case| case.split(' ').next().unwrap().to_owned())
            .collect()
    }

    fn test_attrs(&self) -> Vec<String> {
        attrs(&self.test)
            .into_iter()
            .filter(|attr| !attr.starts_with("case") && !attr.starts_with("cfg_attr"))
            .collect()
    }

    fn body(&self) -> String {
        self.test.block.to_token_stream().to_string()
    }
}

fn attrs(item: &ItemFn) -> Vec<String> {
    item.attrs
        .iter()
        .map(|attr| attr.meta.to_token_stream().to_string())
        .collect()
}

fn case_description(case: &str) -> String {
    let rest = case.strip_prefix("case :: ").unwrap();
    rest.split([' ', '(']).next().unwrap().to_owned()
}

fn try_expand(topology: Topology, is_async: bool, attr: &str, item: &str) -> TokenStream {
    expand(
        topology,
        is_async,
        attr.parse().unwrap(),
        item.parse().unwrap(),
    )
}

fn expand_ok(topology: Topology, is_async: bool, attr: &str, item: &str) -> Expansion {
    let tokens = try_expand(topology, is_async, attr, item);
    let file: syn::File = syn::parse2(tokens.clone())
        .unwrap_or_else(|err| panic!("invalid expansion ({err}): {tokens}"));
    let mut fns = file.items.into_iter().map(|item| match item {
        Item::Fn(item) => item,
        other => panic!("unexpected item {}", other.to_token_stream()),
    });
    let internal = fns.next().unwrap();
    let test = fns.next().unwrap();
    assert!(fns.next().is_none());
    assert!(internal.sig.ident.to_string().ends_with("_internal"));
    Expansion { internal, test }
}

fn expand_err(topology: Topology, is_async: bool, attr: &str, item: &str) -> String {
    let tokens = try_expand(topology, is_async, attr, item).to_string();
    assert!(tokens.contains("compile_error"), "{tokens}");
    tokens
}

const TLS: &str = r#"any (feature = "tls-rustls" , feature = "tls-native-tls")"#;

#[test]
fn sync_single_server_context() {
    let expansion = expand_ok(
        Topology::Single,
        false,
        "",
        "fn test_foo(ctx: TestContext) {}",
    );
    assert_eq!(expansion.test.sig.ident, "test_foo");
    assert_eq!(expansion.internal.sig.ident, "test_foo_internal");
    assert_eq!(
        expansion.cases(),
        [
            "resp2_tcp".to_owned(),
            format!("resp2_tls if {TLS}"),
            "resp2_unix if unix".to_owned(),
            "resp3_tcp".to_owned(),
            format!("resp3_tls if {TLS}"),
            "resp3_unix if unix".to_owned(),
        ]
    );
    assert_eq!(expansion.test_attrs(), ["rstest :: rstest"]);
    assert!(expansion.body().contains("single_server_context"));
    assert!(expansion.body().contains("test_foo_internal (ctx)"));
}

#[test]
fn async_single_server_cases() {
    let expansion = expand_ok(
        Topology::Single,
        true,
        "",
        "async fn test_foo(ctx: &mut TestContext) {}",
    );
    let cases = expansion.cases();
    assert_eq!(cases.len(), 12);
    assert_eq!(cases[0], r#"resp2_tcp_tokio if feature = "tokio-comp""#);
    assert_eq!(
        cases[3],
        r#"resp2_tls_smol if any (feature = "smol-rustls-comp" , feature = "smol-native-tls-comp")"#
    );
    assert_eq!(
        cases[4],
        r#"resp2_unix_tokio if all (feature = "tokio-comp" , unix)"#
    );
    assert!(expansion.body().contains("let mut ctx"));
    assert!(expansion.body().contains("block_on_all"));
}

#[test]
fn async_multi_thread_and_connection_manager() {
    let expansion = expand_ok(
        Topology::Single,
        true,
        "multi_thread",
        "async fn test_foo(mut con: impl ConnectionLike + Send) {}",
    );
    let descriptions = expansion.descriptions();
    // 2 protocols × 3 transports × 3 runtimes × 2 connection kinds.
    assert_eq!(descriptions.len(), 36);
    assert!(descriptions.contains(&"resp3_tls_tokio_multi_thread_connection_manager".to_owned()));
    assert!(expansion.cases().contains(
        &r#"resp2_tcp_smol_connection_manager if all (feature = "smol-comp" , feature = "connection-manager")"#.to_owned()
    ));
    assert!(expansion.body().contains("get_connection_manager"));
}

#[test]
fn concrete_async_connection_has_no_connection_manager_case() {
    let expansion = expand_ok(
        Topology::Single,
        true,
        "",
        "async fn test_foo(con: &mut MultiplexedConnection) {}",
    );
    assert_eq!(expansion.descriptions().len(), 12);
    assert!(!expansion.body().contains("get_connection_manager"));
}

#[test]
fn no_argument_tests_do_not_build_a_context() {
    let sync = expand_ok(Topology::Single, false, "", "fn test_foo() {}");
    assert!(sync.cases().is_empty());
    assert!(sync.test.sig.inputs.is_empty());
    assert!(!sync.body().contains("context"));

    let expansion = expand_ok(
        Topology::Cluster,
        true,
        "multi_thread",
        "async fn test_foo() {}",
    );
    assert_eq!(
        expansion.descriptions(),
        ["tokio", "tokio_multi_thread", "smol"]
    );
    assert!(!expansion.body().contains("context"));
}

#[test]
fn bool_argument_uses_values() {
    let expansion = expand_ok(
        Topology::Single,
        true,
        "",
        "async fn test_foo(flush: bool) {}",
    );
    assert_eq!(expansion.descriptions(), ["tokio", "smol"]);
    let inputs = expansion.test.sig.inputs.to_token_stream().to_string();
    assert!(
        inputs.contains("# [values (true , false)] flush : bool"),
        "{inputs}"
    );
}

#[test]
fn modules_only_run_over_tcp() {
    let expansion = expand_ok(
        Topology::Single,
        false,
        r#"module = "json""#,
        "fn test_module_json_foo(ctx: TestContext) {}",
    );
    assert_eq!(expansion.descriptions(), ["resp2_tcp", "resp3_tcp"]);
    assert!(expansion.body().contains("Module :: Json"));
}

#[test]
fn mtls_and_tls_tests_only_run_over_tls() {
    let mtls = expand_ok(
        Topology::Single,
        false,
        "mtls = true",
        "fn test_foo(ctx: TestContext) {}",
    );
    assert_eq!(mtls.descriptions(), ["resp2_tls", "resp3_tls"]);

    let tls = expand_ok(
        Topology::Cluster,
        false,
        r#"transport = "tls""#,
        "fn test_foo(ctx: TestClusterContext) {}",
    );
    assert_eq!(tls.descriptions(), ["resp2_tls", "resp3_tls"]);

    // The name alone doesn't restrict the transports.
    let named = expand_ok(
        Topology::Cluster,
        false,
        "",
        "fn test_tls_foo(ctx: TestClusterContext) {}",
    );
    assert_eq!(named.descriptions().len(), 4);

    let module_over_tls = expand_ok(
        Topology::Single,
        true,
        r#"module = "json", transport = "unix""#,
        "async fn test_foo(ctx: TestContext) {}",
    );
    assert_eq!(
        module_over_tls.descriptions(),
        [
            "resp2_unix_tokio",
            "resp2_unix_smol",
            "resp3_unix_tokio",
            "resp3_unix_smol"
        ]
    );
}

#[test]
fn protocol_restricts_the_matrix() {
    let cluster = expand_ok(
        Topology::Cluster,
        true,
        r#"protocol = "resp3""#,
        "async fn test_foo(ctx: TestClusterContext) {}",
    );
    assert_eq!(
        cluster.descriptions(),
        [
            "resp3_tcp_tokio",
            "resp3_tcp_smol",
            "resp3_tls_tokio",
            "resp3_tls_smol"
        ]
    );

    let single = expand_ok(
        Topology::Single,
        false,
        r#"protocol = "resp2", transport = "tcp""#,
        "fn test_foo(ctx: TestContext) {}",
    );
    assert_eq!(single.descriptions(), ["resp2_tcp"]);
}

#[test]
fn cluster_and_sentinel_matrices() {
    let cluster = expand_ok(
        Topology::Cluster,
        false,
        r#"config = "RedisClusterConfiguration::single_replica_config()", database_id = 3, supported_versions = "REDIS_CE_7_0", client_builder = "|b| b.retries(2)""#,
        "fn test_foo(ctx: TestClusterContext) {}",
    );
    assert_eq!(
        cluster.cases(),
        [
            r#"resp2_tcp if feature = "cluster""#.to_owned(),
            format!(r#"resp2_tls if all (feature = "cluster" , {TLS})"#),
            r#"resp3_tcp if feature = "cluster""#.to_owned(),
            format!(r#"resp3_tls if all (feature = "cluster" , {TLS})"#),
        ]
    );
    let body = cluster.body();
    assert!(body.contains("single_replica_config"), "{body}");
    assert!(body.contains("Some (3)"), "{body}");
    assert!(body.contains("| b | b . retries (2)"), "{body}");
    // The version is checked before the cluster is started.
    let check = body
        .find("server_supports_or_skip (& [] , REDIS_CE_7_0)")
        .expect(&body);
    assert!(check < body.find("cluster_context").unwrap(), "{body}");

    let sentinel = expand_ok(
        Topology::Sentinel,
        true,
        "replicas = 2",
        "async fn test_foo(ctx: TestSentinelContext) {}",
    );
    assert_eq!(sentinel.descriptions().len(), 8);
    assert!(
        sentinel
            .body()
            .contains("(protocol , transport , 2 , 2 , 3)")
    );
}

#[test]
fn attributes_are_split_between_the_functions() {
    let expansion = expand_ok(
        Topology::Single,
        true,
        "",
        r#"
        /// docs
        #[ignore]
        #[cfg(feature = "json")]
        #[allow(unused)]
        #[cfg_attr(unix, should_panic)]
        #[cfg_attr(unix, allow(dead_code))]
        #[cfg_attr(unix, doc = "ignore")]
        async fn test_foo(ctx: TestContext) {}
        "#,
    );
    let test_attrs = expansion.test_attrs();
    assert_eq!(test_attrs[0], r#"cfg (feature = "json")"#);
    for attr in ["ignore", "allow (unused)"] {
        assert!(test_attrs.contains(&attr.to_owned()), "{test_attrs:?}");
    }
    // `cfg_attr`s are filtered out of `test_attrs`.
    let all_test_attrs = attrs(&expansion.test);
    assert!(all_test_attrs.contains(&"cfg_attr (unix , should_panic)".to_owned()));
    assert!(all_test_attrs.contains(&"cfg_attr (unix , allow (dead_code))".to_owned()));
    assert!(!all_test_attrs.contains(&r#"cfg_attr (unix , doc = "ignore")"#.to_owned()));

    let internal_attrs = attrs(&expansion.internal);
    for attr in [
        r#"cfg (feature = "json")"#,
        "allow (unused)",
        "cfg_attr (unix , allow (dead_code))",
        r#"cfg_attr (unix , doc = "ignore")"#,
        r#"doc = " docs""#,
    ] {
        assert!(
            internal_attrs.contains(&attr.to_owned()),
            "{internal_attrs:?}"
        );
    }
    assert!(!internal_attrs.contains(&"ignore".to_owned()));
    assert!(!internal_attrs.contains(&"cfg_attr (unix , should_panic)".to_owned()));
}

#[test]
fn fully_gated_matrices_gate_both_functions() {
    let expansion = expand_ok(Topology::Single, true, "", "async fn test_foo() {}");
    let gate = r#"cfg (any (feature = "tokio-comp" , feature = "smol-comp"))"#;
    assert_eq!(attrs(&expansion.internal), [gate]);
    assert_eq!(expansion.test_attrs()[0], gate);
}

#[test]
fn errors() {
    for (topology, is_async, attr, item, message) in [
        (
            Topology::Single,
            false,
            "foo",
            "fn t() {}",
            "unsupported argument",
        ),
        (
            Topology::Single,
            false,
            r#"module = "x""#,
            "fn t() {}",
            "unsupported module",
        ),
        (
            Topology::Single,
            false,
            "mtls = false",
            "fn t() {}",
            "`mtls` can only be `true`",
        ),
        (
            Topology::Single,
            false,
            "multi_thread",
            "fn t() {}",
            "unsupported argument",
        ),
        (
            Topology::Cluster,
            false,
            "mtls = true",
            "fn t() {}",
            "unsupported argument",
        ),
        (Topology::Cluster, false, r#"config = "(""#, "fn t() {}", ""),
        (
            Topology::Sentinel,
            false,
            r#"protocol = "resp4""#,
            "fn t(ctx: TestSentinelContext) {}",
            "unsupported protocol",
        ),
        (Topology::Sentinel, false, "replicas = -1", "fn t() {}", ""),
        (
            Topology::Single,
            false,
            "",
            "fn t(a: TestContext, b: bool) {}",
            "at most one argument",
        ),
        (
            Topology::Single,
            false,
            "",
            "fn t(a: u32) {}",
            "unsupported argument type",
        ),
        (
            Topology::Single,
            false,
            "",
            "fn t(a: &TestContext) {}",
            "must be `&mut`",
        ),
        (
            Topology::Single,
            false,
            "",
            "fn t(a: TestClusterContext) {}",
            "unsupported argument type",
        ),
        (
            Topology::Sentinel,
            false,
            "",
            "fn t(a: Connection) {}",
            "cannot take a connection",
        ),
        (
            Topology::Single,
            true,
            "",
            "fn t() {}",
            "must be `async fn`",
        ),
        (
            Topology::Single,
            false,
            "",
            "async fn t() {}",
            "cannot be `async fn`",
        ),
    ] {
        let error = expand_err(topology, is_async, attr, item);
        assert!(error.contains(message), "{attr} / {item}: {error}");
    }
}

#[test]
fn user_cases_are_crossed_with_the_matrix() {
    let expansion = expand_ok(
        Topology::Single,
        false,
        r#"transport = "tcp""#,
        r#"
        #[case::cpu(Metric::Cpu)]
        #[case(Metric::Net)]
        fn test_foo(ctx: TestContext, #[case] metric: Metric, #[values(1, 2)] n: u8) {}
        "#,
    );
    assert_eq!(
        expansion.descriptions(),
        ["resp2_tcp_cpu", "resp2_tcp", "resp3_tcp_cpu", "resp3_tcp"]
    );
    let cases = attrs(&expansion.test)
        .into_iter()
        .filter(|attr| attr.starts_with("case"))
        .collect::<Vec<_>>();
    assert_eq!(
        cases[1],
        "case :: resp2_tcp (redis :: ProtocolVersion :: RESP2 , crate :: support :: Transport :: Tcp , Metric :: Net)"
    );
    let inputs = expansion.test.sig.inputs.to_token_stream().to_string();
    assert!(
        inputs.ends_with("# [case] metric : Metric , # [values (1 , 2)] n : u8"),
        "{inputs}"
    );
    // The rstest attributes are removed from the internal function.
    let internal_inputs = expansion.internal.sig.inputs.to_token_stream().to_string();
    assert_eq!(
        internal_inputs,
        "ctx : TestContext , metric : Metric , n : u8"
    );
    assert!(
        expansion
            .body()
            .contains("test_foo_internal (ctx , metric , n)")
    );

    // Without a context, the user's cases are the only ones.
    let sync = expand_ok(
        Topology::Single,
        false,
        "",
        "#[case::a(1)] #[case::b(2)] fn test_foo(#[case] n: u8) {}",
    );
    assert_eq!(sync.descriptions(), ["a", "b"]);
}

#[test]
fn context_errors() {
    for (attr, item, message) in [
        (
            r#"supported_versions = "REDIS_CE_7_0""#,
            "fn t() {}",
            "doesn't take one",
        ),
        (
            r#"transport = "tls""#,
            "fn t(flag: bool) {}",
            "doesn't take one",
        ),
        (
            r#"transport = "tcp", mtls = true"#,
            "fn t(ctx: TestContext) {}",
            "only run over",
        ),
        (
            r#"transport = "x""#,
            "fn t(ctx: TestContext) {}",
            "unsupported transport",
        ),
        (
            "",
            "fn t(ctx: TestContext, #[values(1)] protocol: u8) {}",
            "used by the generated matrix",
        ),
        (
            "",
            "fn t(ctx: TestContext, #[case] n: u8) {}",
            "need `#[case(..)]` attributes",
        ),
        (
            "",
            "#[case(1)] fn t(ctx: TestContext) {}",
            "need `#[case]` arguments",
        ),
        (
            "",
            "#[cfg_attr(unix, case(1))] fn t(ctx: TestContext, #[case] n: u8) {}",
            "cfg-gated",
        ),
    ] {
        let error = expand_err(Topology::Single, false, attr, item);
        assert!(error.contains(message), "{attr} / {item}: {error}");
    }
    let error = expand_err(
        Topology::Cluster,
        false,
        r#"transport = "unix""#,
        "fn t(ctx: TestClusterContext) {}",
    );
    assert!(error.contains("unsupported transport"), "{error}");
}
