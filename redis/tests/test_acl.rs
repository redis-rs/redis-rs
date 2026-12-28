#![cfg(feature = "acl")]

use redis::acl::Rule;
use redis::{Client, ConnectionAddr, TypedCommands, Value};
use redis_test::REDIS_CE_7_2;
use redis_test::TestContext;
use redis_test::run_test_if_version_supported;
use std::collections::HashSet;

mod support;
use crate::support::*;
use crate::utils::needs_sanitize_payload;

mod utils {
    use super::*;
    /// Check if `sanitize-payload` should be present or not.
    ///
    /// Valkey started to always deep-sanitize data upload loading, which made `sanitize-payload` moot.
    /// Hence, they removed it in:
    /// * 9.2 onwards.
    /// * 9.1.2 onwards,
    /// * 9.0.6 onwards,
    /// * 8.1.10 onwards
    /// * 8.0.11 onwards, and
    /// * 7.2.15 onwards (if that'll be released in the future).
    ///
    /// See https://github.com/valkey-io/valkey/pull/3721 and for example their commit `e4fdae4`.
    ///
    /// As this condition is longish, we put it in a dedicated function
    pub fn needs_sanitize_payload(ctx: &TestContext) -> bool {
        // This acl drop only affects Valkey, so other vendors are out.
        if !ctx.supports(VALKEY_ANY) {
            return true;
        }

        // Above 9.2, no Valkey version needs it
        if ctx.supports(VALKEY_9_2) {
            return false;
        }

        if ctx.supports(VALKEY_9_1) {
            return !ctx.supports(VALKEY_9_1_2);
        }

        if ctx.supports(VALKEY_9_0) {
            return !ctx.supports(VALKEY_9_0_6);
        }

        if ctx.supports(VALKEY_8_1) {
            return !ctx.supports(VALKEY_8_1_10);
        }

        if ctx.supports(VALKEY_8_0) {
            return !ctx.supports(VALKEY_8_0_11);
        }

        !ctx.supports(VALKEY_7_2_15)
    }
}

#[test]
fn test_acl_whoami() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();
    assert_eq!(con.acl_whoami(), Ok("default".to_owned()));
}

const NOPASS_USER: &str = "nopass_user";

fn clients_without_url_passwords(ctx: &TestContext) -> ([Client; 2], Client) {
    let mut con = ctx.connection();
    let password_user = "password_user";
    for (user, password_rule) in [(NOPASS_USER, "nopass"), (password_user, ">secret")] {
        redis::cmd("ACL")
            .arg("SETUSER")
            .arg(user)
            .arg(&[
                "on",
                password_rule,
                "+@connection",
                "+acl|whoami",
                "+get",
                "~test:*",
            ])
            .exec(&mut con)
            .unwrap();
    }

    let protocol = if ctx.protocol.supports_resp3() {
        "resp3"
    } else {
        "resp2"
    };
    let addr = ctx.server.client_addr();
    let client = |user, explicit_empty_password| {
        let (colon, pass) = if explicit_empty_password {
            (":", "&pass=")
        } else {
            ("", "")
        };
        let url = match addr {
            ConnectionAddr::Tcp(..) => format!("redis://{user}{colon}@{addr}/?protocol={protocol}"),
            ConnectionAddr::TcpTls { insecure, .. } => {
                let fragment = if *insecure { "#insecure" } else { "" };
                format!("rediss://{user}{colon}@{addr}/?protocol={protocol}{fragment}")
            }
            ConnectionAddr::Unix(_) => {
                format!("redis+unix://{addr}?user={user}{pass}&protocol={protocol}")
            }
            _ => unreachable!(),
        };
        redis_test::utils::build_single_client(url, &ctx.server.tls_paths, ctx.server.mtls).unwrap()
    };

    (
        [client(NOPASS_USER, false), client(NOPASS_USER, true)],
        client(password_user, false),
    )
}

#[test]
fn test_acl_auth_with_username_only_url() {
    let ctx = TestContext::default();
    let (nopass_clients, password_client) = clients_without_url_passwords(&ctx);

    for client in nopass_clients {
        let mut con = client.get_connection().unwrap();
        assert_eq!(con.acl_whoami().unwrap(), NOPASS_USER);
    }

    let err = password_client.get_connection().err().unwrap();
    assert_eq!(err.code(), Some("WRONGPASS"), "{err}");
}

#[test]
fn test_acl_auth_with_username_set_without_password() {
    let ctx = TestContext::default();
    let (nopass_clients, _) = clients_without_url_passwords(&ctx);
    // The clients' URLs already set an empty password, so replace all of their settings.
    let info = nopass_clients[0].get_connection_info().clone();
    let settings = redis::RedisConnectionInfo::default()
        .set_protocol(ctx.protocol)
        .set_username(NOPASS_USER);
    assert_eq!(settings.password(), None);

    let client = redis_test::utils::build_single_client(
        info.set_redis_settings(settings),
        &ctx.server.tls_paths,
        ctx.server.mtls,
    )
    .unwrap();
    let mut con = client.get_connection().unwrap();
    assert_eq!(con.acl_whoami().unwrap(), NOPASS_USER);
}

#[cfg(feature = "aio")]
#[test_macros::async_test]
async fn test_acl_async_auth_with_username_only_url() {
    use redis::AsyncTypedCommands;

    let ctx = TestContext::default();
    let (nopass_clients, password_client) = clients_without_url_passwords(&ctx);

    for client in nopass_clients {
        let mut con = client.get_multiplexed_async_connection().await.unwrap();
        assert_eq!(con.acl_whoami().await.unwrap(), NOPASS_USER);
    }

    let err = password_client
        .get_multiplexed_async_connection()
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("WRONGPASS"), "{err}");
}

#[test]
fn test_acl_help() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();
    let res = con.acl_help().expect("Got help manual");
    assert!(!res.is_empty());
}

#[test]
fn test_acl_cat() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();
    let res: HashSet<String> = con.acl_cat().expect("Got categories");
    let expects = vec![
        "keyspace",
        "read",
        "write",
        "set",
        "sortedset",
        "list",
        "hash",
        "string",
        "bitmap",
        "hyperloglog",
        "geo",
        "stream",
        "pubsub",
        "admin",
        "fast",
        "slow",
        "blocking",
        "dangerous",
        "connection",
        "transaction",
        "scripting",
    ];
    for cat in expects.iter() {
        assert!(res.contains(*cat), "Category `{cat}` does not exist");
    }

    let expects = ["pfmerge", "pfcount", "pfselftest", "pfadd"];
    let res = con
        .acl_cat_categoryname("hyperloglog")
        .expect("Got commands of a category");
    for cmd in expects.iter() {
        assert!(res.contains(*cmd), "Command `{cmd}` does not exist");
    }
}

#[test]
fn test_acl_genpass() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();
    let pass: String = con.acl_genpass().expect("Got password");
    assert_eq!(pass.len(), 64);

    let pass: String = con.acl_genpass_bits(1024).expect("Got password");
    assert_eq!(pass.len(), 256);
}

#[test]
fn test_acl_log() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();
    let logs = con.acl_log(1).expect("Got logs");
    assert_eq!(logs.len(), 0);

    // Each failed AUTH is logged as an entry with its fields, the latest first.
    for user in ["nosuchuser", "otheruser"] {
        assert!(
            redis::cmd("AUTH")
                .arg(user)
                .arg("wrongpass")
                .exec(&mut con)
                .is_err()
        );
    }
    let logs = con.acl_log(2).expect("Got logs");
    assert_eq!(logs.len(), 2);
    for (log, user) in logs.iter().zip(["otheruser", "nosuchuser"]) {
        assert_eq!(
            log.get("reason"),
            Some(&Value::BulkString(b"auth".to_vec()))
        );
        assert_eq!(
            log.get("username"),
            Some(&Value::BulkString(user.as_bytes().to_vec()))
        );
        assert_eq!(log.get("count"), Some(&Value::Int(1)));
    }

    assert_eq!(con.acl_log_reset(), Ok(()));
    assert_eq!(con.acl_log(1).map(|logs| logs.len()), Ok(0));
}

#[test]
fn test_acl_dryrun() {
    // Skip the test <7.2, as the error message at the end was different before 7.2
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);

    let mut con = ctx.connection();

    redis::cmd("ACL")
        .arg("SETUSER")
        .arg("VIRGINIA")
        .arg("+SET")
        .arg("~*")
        .exec(&mut con)
        .unwrap();

    assert_eq!(
        con.acl_dryrun(b"VIRGINIA", String::from("SET"), &["foo", "bar"])
            .unwrap(),
        "OK"
    );

    let res: String = con
        .acl_dryrun(b"VIRGINIA", String::from("GET"), "foo")
        .unwrap();
    assert_eq!(
        res,
        "User VIRGINIA has no permissions to run the 'get' command"
    );
}

#[test]
fn test_acl_selector_rule_stays_one_rule() {
    // Selectors and the DRYRUN messages checked here need 7.2.
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);
    let mut con = ctx.connection();

    // Read as several rules, this pattern would allow every command on every key. Kept as one
    // rule it is refused, since the server doesn't accept whitespace in a key pattern, and the
    // user is not created.
    let err = con
        .acl_setuser_rules(
            "selector_user",
            &[
                Rule::On,
                Rule::NoCommands,
                Rule::Selector(vec![
                    Rule::AddCommand("GET".to_string()),
                    Rule::Pattern("x +@all ~*".to_string()),
                ]),
            ],
        )
        .unwrap_err();
    assert_eq!(err.code(), Some("ERR"));
    assert_eq!(
        err.detail(),
        Some("Error in ACL SETUSER modifier '(+GET \"~x +@all ~*\")': Syntax error")
    );
    let users: Vec<String> = con.acl_users().unwrap();
    assert!(!users.iter().any(|user| user == "selector_user"));

    // A rule with a byte outside printable ASCII is sent quoted and escaped, and the server
    // decodes it back to the pattern given.
    let pattern = "café";
    con.acl_setuser_rules(
        "selector_user",
        &[
            Rule::On,
            Rule::NoCommands,
            Rule::Selector(vec![
                Rule::AddCommand("GET".to_string()),
                Rule::Pattern(pattern.to_string()),
            ]),
        ],
    )
    .unwrap();

    assert_eq!(
        con.acl_dryrun(b"selector_user", String::from("GET"), pattern)
            .unwrap(),
        "OK"
    );
    assert_eq!(
        con.acl_dryrun(b"selector_user", String::from("GET"), "foo")
            .unwrap(),
        "User selector_user has no permissions to access the 'foo' key"
    );
    assert_eq!(
        con.acl_dryrun(b"selector_user", String::from("SET"), &["foo", "bar"])
            .unwrap(),
        "User selector_user has no permissions to run the 'set' command"
    );
}

#[test]
fn test_acl_read_and_write_only_key_patterns() {
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);
    let mut con = ctx.connection();
    con.acl_setuser_rules(
        "read_write_user",
        &[
            Rule::On,
            Rule::AllCommands,
            Rule::ReadPattern("config:*".to_string()),
            Rule::WritePattern("log:*".to_string()),
            Rule::Pattern("app:*".to_string()),
        ],
    )
    .unwrap();
    let keys = con.acl_getuser("read_write_user").unwrap().unwrap().keys;
    assert_eq!(
        keys,
        vec![
            Rule::ReadPattern("config:*".to_string()),
            Rule::WritePattern("log:*".to_string()),
            Rule::Pattern("app:*".to_string()),
        ]
    );

    // The keys read from one user grant the same access to another.
    let mut rules = vec![Rule::On, Rule::AllCommands];
    rules.extend(keys);
    con.acl_setuser_rules("copied_user", &rules).unwrap();

    assert_eq!(
        con.acl_dryrun(b"copied_user", String::from("GET"), "config:a")
            .unwrap(),
        "OK"
    );
    assert_eq!(
        con.acl_dryrun(b"copied_user", String::from("SET"), &["config:a", "1"])
            .unwrap(),
        "User copied_user has no permissions to access the 'config:a' key"
    );
    assert_eq!(
        con.acl_dryrun(b"copied_user", String::from("SET"), &["log:a", "1"])
            .unwrap(),
        "OK"
    );
    assert_eq!(
        con.acl_dryrun(b"copied_user", String::from("GET"), "log:a")
            .unwrap(),
        "User copied_user has no permissions to access the 'log:a' key"
    );
}

#[test]
fn test_acl_parsed_key_pattern_with_quote_keeps_its_quote_in_a_selector() {
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);
    let mut con = ctx.connection();
    con.acl_setuser_rules(
        "quoted_source",
        &[Rule::On, Rule::Other(r#"%R~a"b""#.to_string())],
    )
    .unwrap();
    let keys = con.acl_getuser("quoted_source").unwrap().unwrap().keys;

    let mut selector = vec![Rule::AddCommand("GET".to_string())];
    selector.extend(keys);
    con.acl_setuser_rules("quoted_copy", &[Rule::On, Rule::Selector(selector)])
        .unwrap();

    assert_eq!(
        con.acl_dryrun(b"quoted_copy", String::from("GET"), r#"a"b""#)
            .unwrap(),
        "OK"
    );
    assert_eq!(
        con.acl_dryrun(b"quoted_copy", String::from("GET"), "ab")
            .unwrap(),
        "User quoted_copy has no permissions to access the 'ab' key"
    );
}

#[test]
fn test_acl_info() {
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);
    let mut conn = ctx.connection();
    let username = "tenant";
    let password = "securepassword123";
    const DEFAULT_QUEUE_NAME: &str = "default";
    let rules = vec![
        // Basic permissions: on, +@all, -@dangerous, +keys, -info
        Rule::On,
        Rule::ResetChannels,
        Rule::AllCommands,
        Rule::RemoveCategory("dangerous".to_string()),
        Rule::AddCommand("keys".to_string()),
        Rule::RemoveCommand("info".to_string()),
        // Database restrictions: -select
        Rule::RemoveCommand("select".to_string()),
        // Password
        Rule::AddPass(password.to_string()),
        // Add default queue pattern - uses hashtag {DEFAULT_QUEUE_NAME} for Redis cluster routing
        Rule::Pattern(format!("asynq:{{{DEFAULT_QUEUE_NAME}}}:*")),
        // Add tenant-specific key patterns
        Rule::Pattern(format!("asynq:{{{username}:*")),
        // Add default key patterns
        Rule::Pattern("asynq:queues".to_string()),
        Rule::Pattern("asynq:servers:*".to_string()),
        Rule::Pattern("asynq:servers".to_string()),
        Rule::Pattern("asynq:workers".to_string()),
        Rule::Pattern("asynq:workers:*".to_string()),
        Rule::Pattern("asynq:schedulers".to_string()),
        Rule::Pattern("asynq:schedulers:*".to_string()),
        Rule::Channel("asynq:cancel".to_string()),
    ];
    assert_eq!(conn.acl_setuser_rules(username, &rules), Ok(()));
    let info = conn.acl_getuser(username).expect("Got user");
    assert!(info.is_some());
    let info = info.expect("Got asynq");
    let mut expected_flags = vec![Rule::On];
    if needs_sanitize_payload(&ctx) {
        expected_flags.push(Rule::Other("sanitize-payload".to_string()));
    }
    assert_eq!(info.flags, expected_flags);
    assert_eq!(
        info.passwords,
        vec![Rule::AddHashedPass(
            "dda69783f28fdf6f1c5a83e8400f2472e9300887d1dffffe12a07b92a3d0aa25".to_string()
        )]
    );
    assert_eq!(
        info.commands,
        vec![
            Rule::AddCategory("all".to_string()),
            Rule::RemoveCategory("dangerous".to_string()),
            Rule::AddCommand("keys".to_string()),
            Rule::RemoveCommand("info".to_string()),
            Rule::RemoveCommand("select".to_string()),
        ]
    );
    assert_eq!(
        info.keys,
        vec![
            Rule::Pattern("asynq:{default}:*".to_string()),
            Rule::Pattern("asynq:{tenant:*".to_string()),
            Rule::Pattern("asynq:queues".to_string()),
            Rule::Pattern("asynq:servers:*".to_string()),
            Rule::Pattern("asynq:servers".to_string()),
            Rule::Pattern("asynq:workers".to_string()),
            Rule::Pattern("asynq:workers:*".to_string()),
            Rule::Pattern("asynq:schedulers".to_string()),
            Rule::Pattern("asynq:schedulers:*".to_string()),
        ]
    );
    assert_eq!(
        info.channels,
        vec![Rule::Channel("asynq:cancel".to_string())]
    );
    assert_eq!(info.selectors, vec![]);
}
#[test]
fn test_acl_sample_info() {
    let ctx = run_test_if_version_supported!(REDIS_CE_7_2);
    let mut conn = ctx.connection();
    let sample_rule = vec![
        Rule::On,
        Rule::NoPass,
        Rule::AddCommand("GET".to_string()),
        Rule::AllKeys,
        Rule::Channel("*".to_string()),
        Rule::Selector(vec![
            Rule::AddCommand("SET".to_string()),
            Rule::Pattern("key2".to_string()),
        ]),
    ];
    conn.acl_setuser_rules("sample", &sample_rule)
        .expect("Set sample user");
    let sample_user = conn.acl_getuser("sample").expect("Got user");
    let sample_user = sample_user.expect("Got sample user");
    let mut expected_flags = vec![Rule::On, Rule::NoPass];
    if needs_sanitize_payload(&ctx) {
        expected_flags.push(Rule::Other("sanitize-payload".to_string()));
    }
    assert_eq!(sample_user.flags, expected_flags);
    assert_eq!(sample_user.passwords, vec![]);
    assert_eq!(
        sample_user.commands,
        vec![
            Rule::RemoveCategory("all".to_string()),
            Rule::AddCommand("get".to_string()),
        ]
    );
    assert_eq!(sample_user.keys, vec![Rule::AllKeys]);
    assert_eq!(sample_user.channels, vec![Rule::Channel("*".to_string())]);
    assert_eq!(
        sample_user.selectors,
        vec![
            Rule::RemoveCategory("all".to_string()),
            Rule::AddCommand("set".to_string()),
            Rule::Pattern("key2".to_string()),
        ]
    );
}

#[cfg(all(
    feature = "acl",
    feature = "aio",
    feature = "token-based-authentication"
))]
mod token_based_authentication_acl_tests {
    use crate::support::*;
    use futures_channel::oneshot;
    use futures_time::task::sleep;
    use futures_util::{Stream, StreamExt};
    use redis::{
        AsyncTypedCommands, RedisResult,
        aio::ConnectionLike,
        auth::{BasicAuth, StreamingCredentialsProvider},
    };
    use redis_test::TestContext;
    use std::{
        pin::Pin,
        sync::{Arc, Mutex, Once, RwLock},
        time::Duration,
    };
    use test_macros::async_test;
    use tokio::sync::mpsc::Sender;

    static INIT_LOGGER: Once = Once::new();

    /// Initialize the logger for tests. Only initializes once even if called multiple times.
    /// Respects RUST_LOG environment variable if set, otherwise defaults to Debug level.
    fn init_logger() {
        INIT_LOGGER.call_once(|| {
            let mut builder = env_logger::builder();
            builder.is_test(true);
            if std::env::var("RUST_LOG").is_err() {
                builder.filter_level(log::LevelFilter::Debug);
            }
            builder.init();
        });
    }

    const TOKEN_PAYLOAD: &str = "eyJvaWQiOiIxMjM0NTY3OC05YWJjLWRlZi0xMjM0LTU2Nzg5YWJjZGVmMCJ9"; // Payload with "oid" claim
    const OID_CLAIM_VALUE: &str = "12345678-9abc-def-1234-56789abcdef0";
    const TOKEN_SIGNATURE: &str = "signature";

    static MOCKED_TOKEN: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| format!("mock_jwt_token.{TOKEN_PAYLOAD}.{TOKEN_SIGNATURE}"));

    const DEFAULT_USER: &str = "default";
    const TEST_USER: &str = "test";

    const ALICE_OID_CLAIM: &str = "a11ce000-7a1c-4a1c-9e11-ace000000001";
    const ALICE_TOKEN: &str = "alice_mock_jwt_token.eyJvaWQiOiJhMTFjZTAwMC03YTFjLTRhMWMtOWUxMS1hY2UwMDAwMDAwMDEifQ.signature";
    const BOB_OID_CLAIM: &str = "b0b00000-0b01-4b0b-9b0b-0b0000000002";
    const BOB_TOKEN: &str = "bob_mock_jwt_token.eyJvaWQiOiJiMGIwMDAwMC0wYjAxLTRiMGItOWIwYi0wYjAwMDAwMDAwMDIifQ.signature";
    const CHARLIE_OID_CLAIM: &str = "c0a11e00-7c1a-4a1e-9c11-0ca11e000003";
    const CHARLIE_TOKEN: &str = "charlie_mock_jwt_token.eyJvaWQiOiJjMGExMWUwMC03YzFhLTRhMWUtOWMxMS0wY2ExMWUwMDAwMDAzIn0.signature";

    const CREDENTIALS: [(&str, &str); 3] = [
        (ALICE_OID_CLAIM, ALICE_TOKEN),
        (BOB_OID_CLAIM, BOB_TOKEN),
        (CHARLIE_OID_CLAIM, CHARLIE_TOKEN),
    ];

    // Invalid credentials - user that doesn't exist in Redis
    const INVALID_USER: &str = "nonexistent_user";
    const INVALID_TOKEN: &str = "invalid_token";
    /// Configuration for the mock streaming credentials provider
    ///
    /// This struct allows customization of the mock provider's behavior for testing
    /// different scenarios like token rotation, authentication errors, and timing.
    #[derive(Debug, Clone)]
    pub struct MockProviderConfig {
        /// Sequence of credentials to provide
        pub credentials_sequence: Vec<BasicAuth>,
        /// Interval between token refreshes
        pub refresh_interval: Duration,
        /// Whether to simulate errors (and at which positions in the sequence)
        pub error_positions: Vec<usize>,
    }

    impl Default for MockProviderConfig {
        /// Create a default config with a single token
        fn default() -> Self {
            Self {
                credentials_sequence: vec![BasicAuth::new(
                    OID_CLAIM_VALUE.to_string(),
                    MOCKED_TOKEN.clone(),
                )],
                refresh_interval: Duration::from_millis(100),
                error_positions: vec![],
            }
        }
    }

    impl MockProviderConfig {
        /// Create config for multiple token rotations
        pub fn multiple_tokens() -> Self {
            let mut credentials_sequence = Vec::new();

            for (username, token_payload) in CREDENTIALS.iter() {
                credentials_sequence.push(BasicAuth::new(
                    username.to_string(),
                    token_payload.to_string(),
                ));
            }

            Self {
                credentials_sequence,
                refresh_interval: Duration::from_millis(500),
                error_positions: vec![],
            }
        }

        /// Create config with multiple tokens and error simulation
        pub fn multiple_tokens_with_errors(error_positions: Vec<usize>) -> Self {
            let mut config = Self::multiple_tokens();
            config.error_positions = error_positions;
            config
        }

        /// Create config with valid credentials initially, then invalid credentials that the Redis server will reject.
        /// This simulates a scenario where the provider yields credentials, but the Redis server rejects the AUTH command.
        pub fn valid_then_invalid_credentials() -> Self {
            Self {
                credentials_sequence: vec![
                    // Valid credentials (Alice is supposed to exist)
                    BasicAuth::new(ALICE_OID_CLAIM.to_string(), ALICE_TOKEN.to_string()),
                    // Invalid credentials (user is supposed to not exist)
                    BasicAuth::new(INVALID_USER.to_string(), INVALID_TOKEN.to_string()),
                ],
                refresh_interval: Duration::from_millis(500),
                error_positions: vec![],
            }
        }

        /// Create config with valid credentials, then invalid credentials that the Redis server will reject, then valid credentials again.
        /// This simulates a scenario where the provider recovers after the Redis server rejected an AUTH command.
        pub fn valid_then_invalid_then_valid_credentials() -> Self {
            Self {
                credentials_sequence: vec![
                    // Valid credentials (Alice is supposed to exist)
                    BasicAuth::new(ALICE_OID_CLAIM.to_string(), ALICE_TOKEN.to_string()),
                    // Invalid credentials (user is supposed to not exist)
                    BasicAuth::new(INVALID_USER.to_string(), INVALID_TOKEN.to_string()),
                    // Valid credentials (Bob is supposed to exist)
                    BasicAuth::new(BOB_OID_CLAIM.to_string(), BOB_TOKEN.to_string()),
                ],
                refresh_interval: Duration::from_millis(500),
                error_positions: vec![],
            }
        }
    }

    type Subscriptions = Vec<Sender<RedisResult<BasicAuth>>>;
    type SharedSubscriptions = Arc<Mutex<Subscriptions>>;
    /// Mock streaming credentials provider that simulates token-based authentication.
    ///
    /// This provider is designed to test the token-based authentication flow in Redis
    /// connections. It supports:
    ///
    /// - **Token rotation**: Cycling through multiple tokens over time
    /// - **Error simulation**: Injecting authentication failures at specific points
    /// - **Configurable timing**: Custom refresh intervals for testing
    ///
    /// # Example Usage
    ///
    /// ```rust
    /// // Basic usage with default token
    /// let mut provider = MockStreamingCredentialsProvider::new();
    /// provider.start();
    ///
    /// // Token rotation testing
    /// let mut provider = MockStreamingCredentialsProvider::multiple_tokens();
    /// provider.start();
    ///
    /// // Error simulation
    /// let mut provider = MockStreamingCredentialsProvider::multiple_tokens_with_errors(vec![1, 3]);
    /// provider.start();
    /// ```
    #[derive(Debug, Clone)]
    pub struct MockStreamingCredentialsProvider {
        config: MockProviderConfig,
        abort_handle: Arc<Mutex<Option<oneshot::Sender<()>>>>,
        subscribers: SharedSubscriptions,
        current_credentials: Arc<RwLock<Option<BasicAuth>>>,
        current_position: Arc<Mutex<usize>>,
    }

    impl MockStreamingCredentialsProvider {
        /// Create a new mock provider with default configuration
        pub fn new() -> Self {
            Self::with_config(MockProviderConfig::default())
        }

        /// Create a new mock provider with custom configuration
        pub fn with_config(config: MockProviderConfig) -> Self {
            Self {
                config,
                abort_handle: Default::default(),
                subscribers: Default::default(),
                current_credentials: Default::default(),
                current_position: Default::default(),
            }
        }

        /// Create a provider that supports multiple token rotations
        pub fn multiple_tokens() -> Self {
            Self::with_config(MockProviderConfig::multiple_tokens())
        }

        /// Create a provider with multiple tokens and error simulation
        pub fn multiple_tokens_with_errors(error_positions: Vec<usize>) -> Self {
            Self::with_config(MockProviderConfig::multiple_tokens_with_errors(
                error_positions,
            ))
        }

        /// Start the background token refresh process
        pub fn start(&mut self) {
            // Prevent multiple calls to start
            if self.abort_handle.lock().unwrap().is_some() {
                return;
            }

            let config = self.config.clone();
            let subscribers_arc = Arc::clone(&self.subscribers);
            let current_credentials_arc = Arc::clone(&self.current_credentials);
            let current_position_arc = Arc::clone(&self.current_position);

            let (abort_sender, abort_receiver) = oneshot::channel();
            *self.abort_handle.lock().unwrap() = Some(abort_sender);
            let notifier_future = async move {
                let mut attempt = 0;

                loop {
                    let position = {
                        let mut pos = current_position_arc
                            .lock()
                            .expect("could not acquire lock for current_position");
                        let current_pos = *pos;
                        *pos = (*pos + 1) % config.credentials_sequence.len();
                        current_pos
                    };

                    println!("Mock provider: Refreshing credentials. Attempt {attempt}");

                    let result = if config.error_positions.contains(&position) {
                        Err(redis::RedisError::from((
                            redis::ErrorKind::AuthenticationFailed,
                            "Mock authentication failed",
                        )))
                    } else {
                        // Use the credentials at the current position
                        let credentials = config.credentials_sequence[position].clone();
                        {
                            let mut current = current_credentials_arc.write().unwrap();
                            *current = Some(credentials.clone());
                        }

                        println!("Mock provider: Providing credentials: {credentials:?}");
                        Ok(credentials)
                    };

                    Self::notify_subscribers(&subscribers_arc, result.clone()).await;

                    attempt += 1;
                    sleep(config.refresh_interval.into()).await;
                }
            };

            spawn(async move {
                futures::future::select(abort_receiver, Box::pin(notifier_future)).await
            });
        }

        /// Stop the background refresh process
        pub fn stop(&mut self) {
            if let Some(handle) = self.abort_handle.lock().unwrap().take() {
                _ = handle.send(());
            }
        }

        /// Notify all subscribers of new credentials
        async fn notify_subscribers(
            subscribers_arc: &SharedSubscriptions,
            result: RedisResult<BasicAuth>,
        ) {
            let subscribers_list = {
                let mut guard = subscribers_arc
                    .lock()
                    .expect("could not acquire lock for subscribers");
                guard.retain(|sender| !sender.is_closed());
                guard.clone()
            };

            futures_util::future::join_all(
                subscribers_list
                    .iter()
                    .map(|sender| sender.send(result.clone())),
            )
            .await;
        }
    }

    impl StreamingCredentialsProvider for MockStreamingCredentialsProvider {
        fn subscribe(
            &self,
        ) -> Pin<Box<dyn Stream<Item = RedisResult<BasicAuth>> + Send + 'static>> {
            let (tx, rx) = tokio::sync::mpsc::channel::<RedisResult<BasicAuth>>(1);

            self.subscribers
                .lock()
                .expect("could not acquire lock for subscribers")
                .push(tx);

            let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });

            if let Some(credentials) = self.current_credentials.read().unwrap().clone() {
                futures_util::stream::once(async move { Ok(credentials) })
                    .chain(stream)
                    .boxed()
            } else {
                stream.boxed()
            }
        }
    }

    impl Drop for MockStreamingCredentialsProvider {
        fn drop(&mut self) {
            self.stop();
        }
    }

    #[async_test]
    async fn test_authentication_with_mock_streaming_credentials_provider() {
        init_logger();
        let ctx = TestContext::default();
        // Set up a Redis user that expects a JWT token as password
        let mut admin_con = ctx.async_connection().await.unwrap();
        let expected_username = OID_CLAIM_VALUE;
        let users_cmd = redis::cmd("ACL").arg("USERS").clone();

        // Create a user with the JWT token as password and full permissions
        println!("Setting up Redis user with JWT token authentication...");
        let result = admin_con
            .req_packed_command(
                redis::cmd("ACL")
                    .arg("SETUSER")
                    .arg(expected_username)
                    .arg("on") // Enable the user
                    .arg(format!(">{}", MOCKED_TOKEN.as_str())) // Set JWT token as plain text password
                    .arg("~*") // Allow access to all keys
                    .arg("+@all"),
            ) // Allow all commands
            .await;
        assert_eq!(result, Ok(redis::Value::Okay));

        // Set up the mock streaming credentials provider and attach it to the client
        println!("Setting up mock streaming credentials provider with default token...");
        let mut mock_provider = MockStreamingCredentialsProvider::new();
        mock_provider.start();
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        println!("Establishing multiplexed connection with JWT authentication...");
        let mut con = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        // Verify that the currently authenticated user is the expected one
        let current_user: String = redis::cmd("ACL")
            .arg("WHOAMI")
            .query_async(&mut con)
            .await
            .unwrap();
        assert_eq!(current_user, expected_username);
        println!("Authenticated as user: {current_user}.");

        // Perform a basic ACL test, using the connection authenticated with the JWT token
        let users: Vec<String> = users_cmd.query_async(&mut con).await.unwrap();
        assert!(users.contains(&DEFAULT_USER.to_owned()));
        assert!(users.contains(&expected_username.to_owned()));

        println!("Testing ACL admin operations...");
        let _: () = redis::cmd("ACL")
            .arg("SETUSER")
            .arg(TEST_USER)
            .query_async(&mut con)
            .await
            .unwrap();

        let updated_users: Vec<String> = users_cmd.query_async(&mut con).await.unwrap();
        assert!(updated_users.contains(&DEFAULT_USER.to_owned()));
        assert!(updated_users.contains(&expected_username.to_owned()));
        assert!(updated_users.contains(&TEST_USER.to_owned()));

        println!("JWT authentication and ACL operations completed successfully!");
    }

    /// Sets up Redis users for each token in the rotation sequence.
    async fn add_users_with_jwt_tokens(ctx: &TestContext) {
        let mut admin_con = ctx.async_connection().await.unwrap();
        for (username, token_payload) in CREDENTIALS.iter() {
            let result = admin_con
                .req_packed_command(
                    redis::cmd("ACL")
                        .arg("SETUSER")
                        .arg(username)
                        .arg("on") // Enable the user
                        .arg(format!(">{token_payload}")) // Set JWT token as plain text password
                        .arg("~*") // Allow access to all keys
                        .arg("+@all"),
                ) // Allow all commands
                .await;
            assert_eq!(result, Ok(redis::Value::Okay));
        }
    }

    #[async_test]
    async fn token_rotation_with_mock_streaming_credentials_provider() {
        init_logger();
        let ctx = TestContext::default();
        let users_cmd = redis::cmd("ACL").arg("USERS").clone();
        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();

        // Create a user with the JWT token as password and full permissions for each token
        println!("Setting up Redis users for token rotation test...");
        add_users_with_jwt_tokens(&ctx).await;

        // Set up the mock streaming credentials provider with multiple tokens and attach it to the client
        println!("Setting up mock provider with multiple tokens...");
        let mut mock_provider = MockStreamingCredentialsProvider::multiple_tokens();
        mock_provider.start();
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        println!("Establishing multiplexed connection with JWT authentication...");
        let mut con = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        // Verify that the currently authenticated user is the first in the sequence
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        assert_eq!(current_user, ALICE_OID_CLAIM);
        println!("Authenticated as user: {current_user}.");

        // Wait for token rotation to occur and test that the connection can still be used
        println!("Waiting for token rotation...");
        sleep(Duration::from_millis(600).into()).await;

        // Check who the current user is after the first rotation
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        println!("First rotation completed. Authenticated as user: {current_user}.");
        // Should now be authenticated as Bob
        assert_eq!(current_user, BOB_OID_CLAIM);

        // Test that operations can still be performed after the first rotation
        let users: Vec<String> = users_cmd.query_async(&mut con).await.unwrap();
        println!("Users after first rotation: {users:?}");

        // Wait for another rotation
        println!("Waiting for second token rotation...");
        sleep(Duration::from_millis(600).into()).await;

        // Check who the current user is after the second rotation
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        println!("Second rotation completed. Authenticated as user: {current_user}.");
        // Should now be authenticated as Charlie
        assert_eq!(current_user, CHARLIE_OID_CLAIM);

        // Test that operations can still be performed after the second rotation
        let users: Vec<String> = users_cmd.query_async(&mut con).await.unwrap();
        println!("Users after second rotation: {users:?}");

        println!("Token rotation test completed successfully!");
    }

    #[async_test]
    async fn test_authentication_error_handling_with_mock_streaming_credentials_provider() {
        init_logger();
        let ctx = TestContext::default();
        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();

        // Create a user with the JWT token as password and full permissions for each token
        println!("Setting up Redis users for authentication error test...");
        add_users_with_jwt_tokens(&ctx).await;

        // Set up mock provider with error at position 1 (second attempt)
        println!("Setting up mock provider with authentication error at position 1...");
        let mut mock_provider =
            MockStreamingCredentialsProvider::multiple_tokens_with_errors(vec![1]);
        mock_provider.start();
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        println!("Establishing multiplexed connection with JWT authentication...");
        let mut con = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        // Verify initial authentication (position 0 - should succeed)
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        assert_eq!(current_user, ALICE_OID_CLAIM);
        println!("Initial authentication successful as user: {current_user}.");

        // Wait for the first rotation attempt to occur (position 1 - should fail)
        println!("Waiting for first rotation attempt (should fail)...");
        sleep(Duration::from_millis(600).into()).await;

        let current_user_after_error: String = whoami_cmd.query_async(&mut con).await.unwrap();
        // The current user should still be Alice since re-authentication failed
        println!("Current user after error: {current_user_after_error}");
        assert_eq!(current_user_after_error, ALICE_OID_CLAIM);

        // Wait for the second rotation attempt to occur (position 2 - should succeed)
        println!("Waiting for second rotation attempt (should succeed)...");
        sleep(Duration::from_millis(600).into()).await;

        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        // Should now be authenticated as Charlie (position 2, since position 1 was skipped due to error)
        println!("User after successful rotation: {current_user}");
        assert_eq!(current_user, CHARLIE_OID_CLAIM);

        // Wait for a third rotation attempt (back to position 0 - Alice)
        println!("Waiting for third rotation attempt (back to Alice)...");
        sleep(Duration::from_millis(600).into()).await;

        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        // Should now be back to Alice (position 0, cycling back)
        println!("User after cycling back: {current_user}");
        assert_eq!(current_user, ALICE_OID_CLAIM);

        println!("Authentication error handling test completed successfully!");
    }

    #[async_test]
    async fn test_multiple_connections_from_one_client_sharing_a_single_credentials_provider() {
        init_logger();
        let ctx = TestContext::default();
        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();

        // Create a user with the JWT token as password and full permissions for each token
        println!(
            "Setting up Redis users for token rotation test in which a single client establishes multiple connections that share a single credentials provider..."
        );
        add_users_with_jwt_tokens(&ctx).await;

        // Set up the mock streaming credentials provider with multiple tokens
        println!("Setting up mock provider with multiple tokens...");
        let mut mock_provider = MockStreamingCredentialsProvider::multiple_tokens();
        mock_provider.start();

        // Create a configuration with credentials provider
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        // Create multiple connections from the same client
        println!("Establishing multiplexed connections with JWT authentication...");
        let mut con1 = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();
        let mut con2 = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();
        let mut con3 = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        // Verify that all connections are initially authenticated as Alice and can set keys
        for (i, con) in [&mut con1, &mut con2, &mut con3].into_iter().enumerate() {
            let i = i + 1;
            let current_user: String = whoami_cmd.query_async(con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);
            assert_eq!(con.set(format!("test_key_{i}"), i).await, Ok(()));
        }

        println!("Waiting for token rotation...");
        sleep(Duration::from_millis(600).into()).await;

        // Verify that after the rotation, all connections:
        // 1. Are authenticated as Bob (position 1 in the rotation sequence)
        // 2. Can still retrieve the keys that were set before the rotation
        for (i, con) in [&mut con1, &mut con2, &mut con3].into_iter().enumerate() {
            let i = i + 1;
            let current_user: String = whoami_cmd.query_async(con).await.unwrap();
            assert_eq!(current_user, BOB_OID_CLAIM);
            assert_eq!(
                con.get(format!("test_key_{i}")).await,
                Ok(Some(i.to_string()))
            );
        }

        println!(
            "Multiple connections sharing a single credentials provider test completed successfully!"
        );
    }

    #[async_test]
    async fn test_multiple_clients_sharing_a_single_credentials_provider() {
        init_logger();
        let ctx1 = TestContext::default();
        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();

        // Create a user with the JWT token as password and full permissions for each token
        println!(
            "Setting up Redis users for token rotation test with multiple clients that share a single credentials provider..."
        );
        add_users_with_jwt_tokens(&ctx1).await;

        // Set up the mock streaming credentials provider with multiple tokens
        println!("Setting up mock provider with multiple tokens...");
        let mut mock_provider = MockStreamingCredentialsProvider::multiple_tokens();
        mock_provider.start();

        // Create a configuration with credentials provider
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        // Create a second client, with the same server connection info as the first client
        let client2 = redis::Client::open(ctx1.server.connection_info()).unwrap();

        // Establish connections from both clients
        println!("Establishing multiplexed connections with JWT authentication...");
        let mut con1 = ctx1
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();
        let mut con2 = client2
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        // Verify that all connections are initially authenticated as Alice and can set keys
        for (i, con) in [&mut con1, &mut con2].into_iter().enumerate() {
            let i = i + 1;
            let current_user: String = whoami_cmd.query_async(con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);
            assert_eq!(con.set(format!("test_key_{i}"), i).await, Ok(()));
        }

        println!("Waiting for token rotation...");
        sleep(Duration::from_millis(600).into()).await;

        // Verify that after the rotation, all connections:
        // 1. Are authenticated as Bob (position 1 in the rotation sequence)
        // 2. Can still retrieve the keys that were set before the rotation
        for (i, con) in [&mut con1, &mut con2].into_iter().enumerate() {
            let i = i + 1;
            let current_user: String = whoami_cmd.query_async(con).await.unwrap();
            assert_eq!(current_user, BOB_OID_CLAIM);
            assert_eq!(
                con.get(format!("test_key_{i}")).await,
                Ok(Some(i.to_string()))
            );
        }

        println!(
            "Multiple clients sharing a single credentials provider test completed successfully!"
        );
    }

    /// Tests the full re-authentication failure lifecycle:
    ///
    /// 1. Provider yields valid credentials (Alice) - connection succeeds
    /// 2. Provider yields credentials for a non-existent user - the Redis server rejects the AUTH command
    /// 3. Connection should still work because the previous auth session is unaffected
    /// 4. Admin invalidates Alice via ACL DELUSER
    /// 5. The server rejects the next command — proving we rely on the server for auth enforcement
    #[async_test]
    async fn test_server_rejects_after_user_invalidated() {
        init_logger();
        let ctx = TestContext::default();

        // Create a user with the JWT token as password and full permissions for each token
        println!("Setting up Redis users for re-authentication failure test...");
        add_users_with_jwt_tokens(&ctx).await;

        // Set up mock provider that yields valid credentials initially, then invalid credentials
        println!("Setting up mock provider that yields valid then invalid credentials...");
        let mut mock_provider = MockStreamingCredentialsProvider::with_config(
            MockProviderConfig::valid_then_invalid_credentials(),
        );
        mock_provider.start();

        // Create a configuration with credentials provider
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        println!("Establishing multiplexed connection with JWT authentication...");
        let mut con = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        // Verify initial authentication succeeded
        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        assert_eq!(current_user, ALICE_OID_CLAIM);
        println!("Initial authentication successful as user: {current_user}.");

        // Wait for the failed re-auth attempt to occur
        println!("Waiting for token rotation to yield invalid credentials...");
        sleep(Duration::from_millis(600).into()).await;

        // The connection should still work — a failed AUTH doesn't invalidate the existing session
        println!("Verifying connection still works after failed re-authentication...");
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        assert_eq!(current_user, ALICE_OID_CLAIM);

        // Now simulate token expiry on the server side by deleting Alice's user
        println!("Admin invalidating Alice via ACL DELUSER...");
        let mut admin_con = ctx.async_connection().await.unwrap();
        let del_result = admin_con
            .req_packed_command(redis::cmd("ACL").arg("DELUSER").arg(ALICE_OID_CLAIM))
            .await;
        assert_eq!(del_result, Ok(redis::Value::Int(1)));

        // The server should reject the next command since Alice no longer exists:
        // deleting a user closes its connections, so no credential update can fix it
        println!("Verifying server rejects commands after user invalidation...");
        let result: redis::RedisResult<String> = whoami_cmd.query_async(&mut con).await;
        let err = result.unwrap_err();
        assert!(
            err.is_io_error(),
            "expected the server to close the connection after user invalidation, got: {err}"
        );
        println!("Server correctly rejected command after user invalidation: {err}");
    }

    /// Polls `ACL WHOAMI` until the connection is authenticated as `expected_user`.
    ///
    /// Polling keeps a test independent of how the provider's refresh interval
    /// lines up with the time the test's setup took.
    async fn wait_for_user(con: &mut impl redis::aio::ConnectionLike, expected_user: &str) {
        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
        let mut current_user = String::new();
        for _ in 0..100 {
            current_user = whoami_cmd.query_async(con).await.unwrap();
            if current_user == expected_user {
                return;
            }
            sleep(Duration::from_millis(50).into()).await;
        }
        panic!("Connection is authenticated as {current_user}, not {expected_user}");
    }

    /// Tests that a connection keeps following the provider after a failed re-authentication:
    ///
    /// 1. Provider yields valid credentials (Alice) - connection succeeds
    /// 2. Provider yields credentials for a non-existent user - the Redis server rejects the AUTH command
    /// 3. Provider yields valid credentials (Bob) - the connection re-authenticates as Bob
    #[async_test]
    async fn test_re_authentication_continues_after_server_rejects_credentials() {
        init_logger();
        let ctx = TestContext::default();
        add_users_with_jwt_tokens(&ctx).await;

        let mut mock_provider = MockStreamingCredentialsProvider::with_config(
            MockProviderConfig::valid_then_invalid_then_valid_credentials(),
        );
        mock_provider.start();
        let config = redis::AsyncConnectionConfig::new().set_credentials_provider(mock_provider);

        let mut con = ctx
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .unwrap();

        let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
        let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
        assert_eq!(current_user, ALICE_OID_CLAIM);

        // The provider reaches Bob only after the credentials the server rejects
        wait_for_user(&mut con, BOB_OID_CLAIM).await;
    }

    #[cfg(feature = "cluster-async")]
    mod cluster {
        use super::*;
        use redis::cluster::ClusterClientBuilder;

        /// Sets up a single ACL user on every node in the cluster.
        async fn add_user_on_all_nodes(cluster: &TestClusterContext, username: &str, token: &str) {
            for server in &cluster.cluster.servers {
                let client = redis::Client::open(server.connection_info()).unwrap();
                let mut con = client.get_multiplexed_async_connection().await.unwrap();
                redis::cmd("ACL")
                    .arg("SETUSER")
                    .arg(username)
                    .arg("on")
                    .arg(format!(">{token}"))
                    .arg("~*")
                    .arg("+@all")
                    .exec_async(&mut con)
                    .await
                    .expect("ACL SETUSER should succeed");
            }
        }

        /// Sets up Redis users for each token in the rotation sequence on every node.
        async fn add_users_with_jwt_tokens_on_all_nodes(cluster: &TestClusterContext) {
            for (username, token_payload) in CREDENTIALS.iter() {
                add_user_on_all_nodes(cluster, username, token_payload).await;
            }
        }

        #[async_test]
        async fn test_cluster_authentication_with_mock_streaming_credentials_provider() {
            init_logger();
            let cluster = TestClusterContext::new_with_cluster_client_builder(
                |builder: ClusterClientBuilder| {
                    let mut mock_provider = MockStreamingCredentialsProvider::new();
                    mock_provider.start();
                    builder.set_credentials_provider(mock_provider)
                },
            );

            add_user_on_all_nodes(&cluster, OID_CLAIM_VALUE, &MOCKED_TOKEN).await;

            let mut connection = cluster.async_connection().await;

            let current_user: String = redis::cmd("ACL")
                .arg("WHOAMI")
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(current_user, OID_CLAIM_VALUE);

            redis::cmd("SET")
                .arg("test_key")
                .arg("test_value")
                .exec_async(&mut connection)
                .await
                .expect("SET should succeed with credentials provider");

            let result: String = redis::cmd("GET")
                .arg("test_key")
                .query_async(&mut connection)
                .await
                .expect("GET should succeed with credentials provider");

            assert_eq!(result, "test_value");
        }

        #[async_test]
        async fn test_cluster_token_rotation_with_mock_streaming_credentials_provider() {
            init_logger();
            let cluster = TestClusterContext::new_with_cluster_client_builder(
                |builder: ClusterClientBuilder| {
                    let mut mock_provider = MockStreamingCredentialsProvider::multiple_tokens();
                    mock_provider.start();
                    builder.set_credentials_provider(mock_provider)
                },
            );

            add_users_with_jwt_tokens_on_all_nodes(&cluster).await;

            let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
            let mut con = cluster.async_connection().await;

            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);

            sleep(Duration::from_millis(600).into()).await;

            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, BOB_OID_CLAIM);

            sleep(Duration::from_millis(600).into()).await;

            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, CHARLIE_OID_CLAIM);
        }

        #[async_test]
        async fn test_cluster_authentication_error_handling_with_mock_streaming_credentials_provider()
         {
            init_logger();
            let cluster = TestClusterContext::new_with_cluster_client_builder(
                |builder: ClusterClientBuilder| {
                    let mut mock_provider =
                        MockStreamingCredentialsProvider::multiple_tokens_with_errors(vec![1]);
                    mock_provider.start();
                    builder.set_credentials_provider(mock_provider)
                },
            );

            add_users_with_jwt_tokens_on_all_nodes(&cluster).await;

            let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
            let mut con = cluster.async_connection().await;

            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);

            // Position 1 is an error — user should remain Alice
            sleep(Duration::from_millis(600).into()).await;
            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);

            // Position 2 succeeds — should rotate to Charlie
            sleep(Duration::from_millis(600).into()).await;
            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, CHARLIE_OID_CLAIM);

            // Cycles back to position 0 — Alice
            sleep(Duration::from_millis(600).into()).await;
            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);
        }

        #[async_test]
        async fn test_cluster_multiple_connections_sharing_a_single_credentials_provider() {
            init_logger();
            let cluster = TestClusterContext::new_with_cluster_client_builder(
                |builder: ClusterClientBuilder| {
                    let mut mock_provider = MockStreamingCredentialsProvider::multiple_tokens();
                    mock_provider.start();
                    builder.set_credentials_provider(mock_provider)
                },
            );

            add_users_with_jwt_tokens_on_all_nodes(&cluster).await;

            let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
            let mut con1 = cluster.client.get_async_connection().await.unwrap();
            let mut con2 = cluster.client.get_async_connection().await.unwrap();

            for (i, con) in [&mut con1, &mut con2].into_iter().enumerate() {
                let current_user: String = whoami_cmd.query_async(con).await.unwrap();
                assert_eq!(current_user, ALICE_OID_CLAIM);
                redis::cmd("SET")
                    .arg(format!("test_key_{i}"))
                    .arg(i.to_string())
                    .exec_async(con)
                    .await
                    .unwrap();
            }

            sleep(Duration::from_millis(600).into()).await;

            for (i, con) in [&mut con1, &mut con2].into_iter().enumerate() {
                let current_user: String = whoami_cmd.query_async(con).await.unwrap();
                assert_eq!(current_user, BOB_OID_CLAIM);
                let val: String = redis::cmd("GET")
                    .arg(format!("test_key_{i}"))
                    .query_async(con)
                    .await
                    .unwrap();
                assert_eq!(val, i.to_string());
            }
        }

        #[async_test]
        async fn test_cluster_multiple_clients_sharing_a_single_credentials_provider() {
            init_logger();
            let cluster = TestClusterContext::new();

            add_users_with_jwt_tokens_on_all_nodes(&cluster).await;

            let mut mock_provider = MockStreamingCredentialsProvider::multiple_tokens();
            mock_provider.start();

            let client1 = ClusterClientBuilder::new(cluster.nodes.clone())
                .set_credentials_provider(mock_provider.clone())
                .build()
                .unwrap();
            let client2 = ClusterClientBuilder::new(cluster.nodes.clone())
                .set_credentials_provider(mock_provider)
                .build()
                .unwrap();

            let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
            let mut con1 = client1.get_async_connection().await.unwrap();
            let mut con2 = client2.get_async_connection().await.unwrap();

            for (i, con) in [&mut con1, &mut con2].into_iter().enumerate() {
                let current_user: String = whoami_cmd.query_async(con).await.unwrap();
                assert_eq!(current_user, ALICE_OID_CLAIM);
                redis::cmd("SET")
                    .arg(format!("test_key_{i}"))
                    .arg(i.to_string())
                    .exec_async(con)
                    .await
                    .unwrap();
            }

            sleep(Duration::from_millis(600).into()).await;

            for (i, con) in [&mut con1, &mut con2].into_iter().enumerate() {
                let current_user: String = whoami_cmd.query_async(con).await.unwrap();
                assert_eq!(current_user, BOB_OID_CLAIM);
                let val: String = redis::cmd("GET")
                    .arg(format!("test_key_{i}"))
                    .query_async(con)
                    .await
                    .unwrap();
                assert_eq!(val, i.to_string());
            }
        }

        /// Deletes a single ACL user on every node in the cluster.
        async fn delete_user_on_all_nodes(cluster: &TestClusterContext, username: &str) {
            for server in &cluster.cluster.servers {
                let client = redis::Client::open(server.connection_info()).unwrap();
                let mut con = client.get_multiplexed_async_connection().await.unwrap();
                redis::cmd("ACL")
                    .arg("DELUSER")
                    .arg(username)
                    .exec_async(&mut con)
                    .await
                    .expect("ACL DELUSER should succeed");
            }
        }

        /// Tests the full re-authentication failure lifecycle in a cluster:
        ///
        /// 1. Provider yields valid credentials (Alice) - connection succeeds
        /// 2. Provider yields credentials for a non-existent user - the Redis server rejects the AUTH command
        /// 3. Connection should still work because the previous auth session is unaffected
        /// 4. Admin invalidates Alice via ACL DELUSER on all nodes
        /// 5. The server rejects the next command — proving we rely on the server for auth enforcement
        #[async_test]
        async fn test_cluster_server_rejects_after_user_invalidated() {
            init_logger();
            let cluster = TestClusterContext::new_with_cluster_client_builder(
                |builder: ClusterClientBuilder| {
                    let mut mock_provider = MockStreamingCredentialsProvider::with_config(
                        MockProviderConfig::valid_then_invalid_credentials(),
                    );
                    mock_provider.start();
                    builder.set_credentials_provider(mock_provider)
                },
            );

            add_users_with_jwt_tokens_on_all_nodes(&cluster).await;

            let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
            let mut con = cluster.async_connection().await;

            // Verify initial authentication succeeded
            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);

            // Wait for the failed re-auth attempt to occur
            sleep(Duration::from_millis(600).into()).await;

            // The connection should still work — a failed AUTH doesn't invalidate the existing session
            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);

            // Now simulate token expiry on the server side by deleting Alice's user on all nodes
            delete_user_on_all_nodes(&cluster, ALICE_OID_CLAIM).await;

            // The server should reject the next command since Alice no longer exists:
            // deleting a user closes its connections, so no credential update can fix it
            let result: redis::RedisResult<String> = whoami_cmd.query_async(&mut con).await;
            assert!(
                result.is_err(),
                "Commands should fail after the authenticated user is deleted from the server."
            );
        }

        /// Tests that a cluster connection keeps following the provider after a failed re-authentication:
        ///
        /// 1. Provider yields valid credentials (Alice) - connection succeeds
        /// 2. Provider yields credentials for a non-existent user - the Redis server rejects the AUTH command
        /// 3. Provider yields valid credentials (Bob) - the connection re-authenticates as Bob
        #[async_test]
        async fn test_cluster_re_authentication_continues_after_server_rejects_credentials() {
            init_logger();
            let cluster = TestClusterContext::new_with_cluster_client_builder(
                |builder: ClusterClientBuilder| {
                    let mut mock_provider = MockStreamingCredentialsProvider::with_config(
                        MockProviderConfig::valid_then_invalid_then_valid_credentials(),
                    );
                    mock_provider.start();
                    builder.set_credentials_provider(mock_provider)
                },
            );

            add_users_with_jwt_tokens_on_all_nodes(&cluster).await;

            let whoami_cmd = redis::cmd("ACL").arg("WHOAMI").clone();
            let mut con = cluster.async_connection().await;

            let current_user: String = whoami_cmd.query_async(&mut con).await.unwrap();
            assert_eq!(current_user, ALICE_OID_CLAIM);

            // The provider reaches Bob only after the credentials the server rejects
            wait_for_user(&mut con, BOB_OID_CLAIM).await;
        }
    }
}
