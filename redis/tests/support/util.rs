#[macro_export]
macro_rules! assert_args {
    ($value:expr, $($args:expr),+) => {
        let args = $value.to_redis_args();
        let strings: Vec<_> = args.iter()
                                .map(|a| std::str::from_utf8(a.as_ref()).unwrap())
                                .collect();
        assert_eq!(strings, vec![$($args),+]);
    }
}

use redis_test::utils::{CommandMultiArgs, OpensslCommand};

/// Builds a root-CA certificate that is unrelated to the test servers' certificates.
///
/// The CA gets a freshly generated key and a subject distinct from the test servers' CA, so it
/// can never verify the servers' certificates. This is unlike
/// [`build_keys_and_certs_for_tls`](redis_test::utils::build_keys_and_certs_for_tls), whose CA
/// key is loaded from the `REDISRS_TLS_KEY_CA` environment variable when set - and in CI that
/// same re-usable key is also used to sign the test servers' certificates, so a "wrong CA"
/// built through it still verifies them there.
pub fn build_unrelated_root_ca() -> Vec<u8> {
    let tempdir = tempfile::TempDir::new().unwrap();
    let ca_key = tempdir.path().join("unrelated-ca.key");
    let ca_crt = tempdir.path().join("unrelated-ca.crt");

    // Generate a fresh key, unrelated to the key that signed the servers' certificates.
    OpensslCommand::new("generate unrelated-CA key")
        .arg("genrsa")
        .arg2("-out", &ca_key)
        .arg("2048")
        .spawn();

    // Self-certify the CA, with a subject distinct from the test servers' CA.
    OpensslCommand::new("self-certify unrelated CA")
        .arg("req")
        .arg("-x509")
        .arg("-new")
        .arg("-nodes")
        .arg("-sha256")
        .arg2("-key", &ca_key)
        .arg2("-days", "3650")
        .arg2("-subj", "/O=Redis Test/CN=Unrelated Certificate Authority")
        .arg2("-out", &ca_crt)
        .spawn();

    std::fs::read(&ca_crt).unwrap()
}
