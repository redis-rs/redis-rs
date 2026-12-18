use std::io::Error;

#[cfg(feature = "tls-rustls")]
use rustls::RootCertStore;
#[cfg(feature = "tls-rustls")]
use rustls::pki_types::pem::PemObject;
#[cfg(feature = "tls-rustls")]
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::connection::TlsConnParams;
use crate::types::redacted_if_set;
use crate::{Client, ConnectionAddr, ConnectionInfo, ErrorKind, RedisError, RedisResult, TlsMode};

/// Structure to hold mTLS client _certificate_ and _key_ binaries in PEM format
///
#[non_exhaustive]
#[derive(Clone)]
pub struct ClientTlsConfig {
    /// client certificate byte stream in PEM format
    pub client_cert: Vec<u8>,
    /// client key byte stream in PEM format
    pub client_key: Vec<u8>,
}

impl ClientTlsConfig {
    /// Builds a new instance
    pub fn new(client_cert: Vec<u8>, client_key: Vec<u8>) -> Self {
        Self {
            client_cert,
            client_key,
        }
    }
}

impl std::fmt::Debug for ClientTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Destructured so that adding or removing a field breaks this impl; the bindings are
        // unused because neither field's contents may be printed.
        let Self {
            client_cert: _,
            client_key: _,
        } = self;
        f.debug_struct("ClientTlsConfig")
            .field("client_cert", &"<redacted>")
            .field("client_key", &"<redacted>")
            .finish()
    }
}

/// Structure to hold TLS certificates
/// - `client_tls`: binaries of clientkey and certificate within a `ClientTlsConfig` structure if mTLS is used
/// - `root_cert`: binary CA certificate in PEM format if CA is not in local truststore
///
/// A `root_cert` cannot be combined with insecure TLS (`#insecure` or [`TlsMode::Insecure`]),
/// which skips server certificate verification. Building such a client returns an
/// [`InvalidClientConfig`](ErrorKind::InvalidClientConfig) error. `client_tls` alone is still
/// accepted with insecure TLS.
///
/// [`TlsMode::Insecure`]: crate::TlsMode::Insecure
#[non_exhaustive]
#[derive(Clone, Default)]
pub struct TlsCertificates {
    /// 'ClientTlsConfig' containing client certificate and key if mTLS is to be used
    pub client_tls: Option<ClientTlsConfig>,
    /// root certificate byte stream in PEM format if the local truststore is *not* to be used
    pub root_cert: Option<Vec<u8>>,
}

impl TlsCertificates {
    /// Builds a new instance
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a client TLS Config
    pub fn client_tls_config(mut self, client_tls_config: ClientTlsConfig) -> Self {
        self.client_tls = Some(client_tls_config);
        self
    }

    /// Sets a root certificate
    pub fn root_cert(mut self, root_cert: Vec<u8>) -> Self {
        self.root_cert = Some(root_cert);
        self
    }
}

impl std::fmt::Debug for TlsCertificates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            client_tls,
            root_cert,
        } = self;

        // Both fields are certificates, so their contents are never printed.
        f.debug_struct("TlsCertificates")
            .field("client_tls", &redacted_if_set(client_tls))
            .field("root_cert", &redacted_if_set(root_cert))
            .finish()
    }
}

const ROOT_CERT_WITH_INSECURE_ERROR: &str = "A root certificate cannot be used with insecure TLS, which skips server certificate verification.";

fn validate_root_cert(has_root_cert: bool, insecure: bool) -> RedisResult<()> {
    if has_root_cert && insecure {
        return Err(RedisError::from((
            ErrorKind::InvalidClientConfig,
            ROOT_CERT_WITH_INSECURE_ERROR,
        )));
    }
    Ok(())
}

/// Rejects a root certificate in `certificates` when `mode` skips server certificate verification.
pub(crate) fn validate_certificates(
    certificates: &TlsCertificates,
    mode: TlsMode,
) -> RedisResult<()> {
    validate_root_cert(certificates.root_cert.is_some(), mode == TlsMode::Insecure)
}

/// Rejects already parsed TLS parameters that hold a root certificate when the connection uses
/// insecure TLS.
#[cfg(any(
    feature = "sentinel",
    all(feature = "tls-native-tls", not(feature = "tls-rustls")),
    all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
    all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
))]
pub(crate) fn validate_tls_conn_params(
    tls_params: &TlsConnParams,
    insecure: bool,
) -> RedisResult<()> {
    validate_root_cert(tls_params.has_root_cert(), insecure)
}

/// Rejects an address whose already parsed TLS parameters hold a root certificate while the
/// address uses insecure TLS.
#[cfg(feature = "sentinel")]
pub(crate) fn validate_addr_tls_params(addr: &ConnectionAddr) -> RedisResult<()> {
    match addr {
        ConnectionAddr::TcpTls {
            insecure,
            tls_params: Some(tls_params),
            ..
        } => validate_tls_conn_params(tls_params, *insecure),
        _ => Ok(()),
    }
}

#[cfg(any(
    feature = "sentinel",
    all(feature = "tls-native-tls", not(feature = "tls-rustls")),
    all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
    all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
))]
impl TlsConnParams {
    pub(crate) fn has_root_cert(&self) -> bool {
        // When both backends are enabled, they parse the same certificate bundle.
        #[cfg(feature = "tls-rustls")]
        {
            self.root_cert_store.is_some()
        }
        #[cfg(not(feature = "tls-rustls"))]
        {
            self.native_tls_params
                .as_ref()
                .is_some_and(|params| !params.root_certs.is_empty())
        }
    }
}

pub(crate) fn inner_build_with_tls(
    mut connection_info: ConnectionInfo,
    certificates: &TlsCertificates,
) -> RedisResult<Client> {
    if let Some(mode) = connection_info.addr.tls_mode() {
        validate_certificates(certificates, mode)?;
    }

    let tls_params = retrieve_tls_certificates(certificates)?;

    connection_info.addr = if let ConnectionAddr::TcpTls {
        host,
        port,
        insecure,
        ..
    } = connection_info.addr
    {
        ConnectionAddr::TcpTls {
            host,
            port,
            insecure,
            tls_params: Some(tls_params),
        }
    } else {
        return Err(RedisError::from((
            ErrorKind::InvalidClientConfig,
            "Constructing a TLS client requires a URL with the `rediss://` scheme",
        )));
    };

    Ok(Client { connection_info })
}

#[cfg(feature = "tls-rustls")]
pub(crate) fn retrieve_tls_certificates(
    certificates: &TlsCertificates,
) -> RedisResult<TlsConnParams> {
    let TlsCertificates {
        client_tls,
        root_cert,
    } = certificates;

    let client_tls_params = if let Some(ClientTlsConfig {
        client_cert,
        client_key,
    }) = client_tls
    {
        let client_cert_chain = CertificateDer::pem_slice_iter(client_cert)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| {
                Error::other(format!(
                    "Unable to parse client certificate chain PEM: {err}"
                ))
            })?;

        let client_key = PrivateKeyDer::from_pem_slice(client_key).map_err(|err| {
            Error::other(format!(
                "Unable to extract private key from PEM file: {err}"
            ))
        })?;

        Some(ClientTlsParams {
            client_cert_chain,
            client_key,
        })
    } else {
        None
    };

    let root_cert_store = if let Some(root_cert) = root_cert {
        let mut root_cert_store = RootCertStore::empty();
        for result in CertificateDer::pem_slice_iter(root_cert) {
            let cert = result.map_err(|err| {
                Error::other(format!("Unable to parse root certificate PEM: {err}"))
            })?;

            if root_cert_store.add(cert).is_err() {
                return Err(Error::other("Unable to parse TLS trust anchors").into());
            }
        }

        Some(root_cert_store)
    } else {
        None
    };

    Ok(TlsConnParams {
        client_tls_params,
        root_cert_store,
        // Populated as well as the rustls fields, for a build in which another runtime selects
        // `native-tls`.
        #[cfg(any(
            all(feature = "tls-native-tls", not(feature = "tls-rustls")),
            all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
            all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
        ))]
        native_tls_params: parse_native_tls_params(certificates)?,
        #[cfg(any(feature = "tls-rustls-insecure", feature = "tls-native-tls"))]
        danger_accept_invalid_hostnames: false,
    })
}

#[cfg(all(feature = "tls-native-tls", not(feature = "tls-rustls")))]
pub(crate) fn retrieve_tls_certificates(
    certificates: &TlsCertificates,
) -> RedisResult<TlsConnParams> {
    Ok(TlsConnParams {
        native_tls_params: parse_native_tls_params(certificates)?,
        danger_accept_invalid_hostnames: false,
    })
}

/// Certificates and keys in the form the `native-tls` backends consume them.
///
/// Parsed when the client is built rather than when it connects, so that a malformed PEM is
/// reported at the call that supplied it.
#[cfg(any(
    all(feature = "tls-native-tls", not(feature = "tls-rustls")),
    all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
    all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
))]
#[derive(Clone)]
pub(crate) struct NativeTlsParams {
    pub(crate) identity: Option<native_tls::Identity>,
    pub(crate) root_certs: Vec<native_tls::Certificate>,
}

#[cfg(any(
    all(feature = "tls-native-tls", not(feature = "tls-rustls")),
    all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
    all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
))]
impl std::fmt::Debug for NativeTlsParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeTlsParams")
            .field("identity", &redacted_if_set(&self.identity))
            .field("root_certs", &self.root_certs.len())
            .finish()
    }
}

#[cfg(any(
    all(feature = "tls-native-tls", not(feature = "tls-rustls")),
    all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
    all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
))]
pub(crate) fn parse_native_tls_params(
    certificates: &TlsCertificates,
) -> RedisResult<Option<NativeTlsParams>> {
    const PEM_BEGIN: &str = "-----BEGIN CERTIFICATE-----";
    const PEM_END: &str = "-----END CERTIFICATE-----";

    let TlsCertificates {
        client_tls,
        root_cert,
    } = certificates;

    if client_tls.is_none() && root_cert.is_none() {
        return Ok(None);
    }

    let identity = client_tls
        .as_ref()
        .map(
            |ClientTlsConfig {
                 client_cert,
                 client_key,
             }| {
                native_tls::Identity::from_pkcs8(client_cert, client_key).map_err(|err| {
                    Error::other(format!("Unable to parse client identity PEM: {err}"))
                })
            },
        )
        .transpose()?;

    // `Certificate::from_pem` reads a single certificate, so a bundle is split into its blocks
    // first. Otherwise every certificate after the first is dropped without an error.
    let root_certs = match root_cert {
        Some(pem) => {
            let text = std::str::from_utf8(pem).map_err(|err| {
                Error::other(format!("Root certificate PEM is not valid UTF-8: {err}"))
            })?;
            let certs = text
                .split_inclusive(PEM_END)
                .filter_map(|block| block.find(PEM_BEGIN).map(|start| &block[start..]))
                .map(|block| {
                    native_tls::Certificate::from_pem(block.as_bytes()).map_err(|err| {
                        Error::other(format!("Unable to parse root certificate PEM: {err}"))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;

            if certs.is_empty() {
                return Err(Error::other("Root certificate PEM contains no certificates").into());
            }
            certs
        }
        None => Vec::new(),
    };

    Ok(Some(NativeTlsParams {
        identity,
        root_certs,
    }))
}

#[cfg(feature = "tls-rustls")]
#[derive(Debug)]
pub struct ClientTlsParams {
    pub(crate) client_cert_chain: Vec<CertificateDer<'static>>,
    pub(crate) client_key: PrivateKeyDer<'static>,
}

/// [`PrivateKeyDer`] does not implement `Clone` so we need to implement it manually.
#[cfg(feature = "tls-rustls")]
impl Clone for ClientTlsParams {
    fn clone(&self) -> Self {
        use PrivateKeyDer::*;
        Self {
            client_cert_chain: self.client_cert_chain.clone(),
            client_key: match &self.client_key {
                Pkcs1(key) => Pkcs1(key.secret_pkcs1_der().to_vec().into()),
                Pkcs8(key) => Pkcs8(key.secret_pkcs8_der().to_vec().into()),
                Sec1(key) => Sec1(key.secret_sec1_der().to_vec().into()),
                _ => unreachable!(),
            },
        }
    }
}

/// A lazily-populated cache of the platform's native root certificates.
///
/// Reading the native trust store is expensive (it hits the filesystem, or the
/// platform keychain) and it is read for every new TLS connection, including
/// the connections made by health checks and topology refreshes.
///
/// A successful, non-empty read is cached forever; a failed or empty read is
/// not cached, so the next caller retries the load. Under concurrent calls, one caller attempts to
/// parse the certs and all others wait for the result.
#[cfg(feature = "tls-rustls-native-roots")]
pub(crate) struct NativeCertBundle {
    parsed: std::sync::Mutex<Option<RootCertStore>>,
}

#[cfg(feature = "tls-rustls-native-roots")]
impl NativeCertBundle {
    pub(crate) const fn new() -> Self {
        Self {
            parsed: std::sync::Mutex::new(None),
        }
    }

    /// Return the native root certificate store, loading it from the platform
    /// trust store if it has not already been loaded successfully.
    pub(crate) fn load(&self) -> RedisResult<RootCertStore> {
        // The lock is held across the load so that concurrent callers wait for,
        // and then share, a single read of the platform trust store.
        let mut guard = self.parsed.lock().unwrap();

        if let Some(store) = guard.as_ref() {
            return Ok(store.clone());
        }

        let mut certificate_result = rustls_native_certs::load_native_certs();
        if let Some(error) = certificate_result.errors.pop() {
            // Not cached - the next caller retries the load.
            return Err(error.into());
        }

        let mut store = RootCertStore::empty();
        for cert in certificate_result.certs {
            store.add(cert)?;
        }

        if store.is_empty() {
            // Not cached - the next caller retries the load.
            return Ok(store);
        }

        Ok(guard.insert(store).clone())
    }

    /// Purge the cached certs so that the next call to [`Self::load()`] causes
    /// the bundle to be reparsed.
    pub(crate) fn invalidate(&self) {
        *self.parsed.lock().unwrap() = None;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn root_certificates() -> TlsCertificates {
        // A self-signed CA used to exercise certificate parsing in both TLS backends.
        TlsCertificates::new().root_cert(
            b"-----BEGIN CERTIFICATE-----
MIIBjjCCATOgAwIBAgIUQL9mK4ld077MSUxJfomDn/P7OHYwCgYIKoZIzj0EAwIw
GzEZMBcGA1UEAwwQcmVkaXMtcnMgdGVzdCBDQTAgFw0yNjEyMDYyMjM0NDJaGA8y
MTI2MTExMjIyMzQ0MlowGzEZMBcGA1UEAwwQcmVkaXMtcnMgdGVzdCBDQTBZMBMG
ByqGSM49AgEGCCqGSM49AwEHA0IABMiq55/gGT74wAf4sgacIE7xVMDAUdqYhqjU
2rdfr8CruKwVEJfyGLIqRcuKOMoStYFCgmAB/WaQJgLRgCC9Z5ajUzBRMB0GA1Ud
DgQWBBS0f7rjGFQ1oEfhP1LEg/9jX+MysTAfBgNVHSMEGDAWgBS0f7rjGFQ1oEfh
P1LEg/9jX+MysTAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0kAMEYCIQCi
YWGaaO2Yvaehb7uxRCc2IbUMgysLHjHNB//gfb13lgIhANCUG6pYRx3XJe7VTFnO
orae3++zC6kIUJZAn24Be8P0
-----END CERTIFICATE-----
"
            .to_vec(),
        )
    }

    // Used by the sentinel TLS tests and the native-tls connector tests.
    #[cfg(any(
        all(
            feature = "sentinel",
            any(feature = "tls-rustls", feature = "tls-native-tls")
        ),
        all(feature = "tls-native-tls", not(feature = "tls-rustls")),
        all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")),
        all(feature = "smol-native-tls-comp", not(feature = "smol-rustls-comp"))
    ))]
    pub(crate) fn client_only_certificates() -> TlsCertificates {
        // Throwaway key; the certificate is the test CA, as only parsing is exercised.
        let cert = root_certificates().root_cert.unwrap();
        let key = b"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgbtVYWH5jhQ0nf5tK
e8+VLvStjfAFjDGMhHEuKC/5f/6hRANCAAQ5B55DH0vRCPtGF9OpsEIq8km715WA
0lsmfj7S/l7qg0hqXF9Z4rGz2K5uFrdQ2LHAa/FnXNSCFZizYCotxhHf
-----END PRIVATE KEY-----
";
        TlsCertificates::new().client_tls_config(ClientTlsConfig::new(cert, key.to_vec()))
    }

    pub(crate) fn assert_root_cert_with_insecure_error(error: RedisError) {
        assert_eq!(error.kind(), ErrorKind::InvalidClientConfig);
        assert!(
            error.to_string().contains(ROOT_CERT_WITH_INSECURE_ERROR),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn build_with_tls_rejects_root_cert_with_insecure_url() {
        let error = Client::build_with_tls(
            "rediss://127.0.0.1:6379/#insecure",
            TlsCertificates::new()
                .root_cert(Vec::new())
                .client_tls_config(ClientTlsConfig::new(Vec::new(), Vec::new())),
        )
        .unwrap_err();
        assert_root_cert_with_insecure_error(error);
    }

    #[test]
    fn build_with_tls_accepts_root_cert_with_secure_url() {
        let client =
            Client::build_with_tls("rediss://127.0.0.1:6379/", root_certificates()).unwrap();
        assert_eq!(
            client.get_connection_info().addr().tls_mode(),
            Some(crate::TlsMode::Secure)
        );
    }

    #[test]
    fn build_with_tls_accepts_insecure_url_without_certificates() {
        let client =
            Client::build_with_tls("rediss://127.0.0.1:6379/#insecure", TlsCertificates::new())
                .unwrap();
        assert_eq!(
            client.get_connection_info().addr().tls_mode(),
            Some(crate::TlsMode::Insecure)
        );
    }

    /// The platform trust store is read at most once, and every caller observes
    /// the same set of roots.
    #[cfg(feature = "tls-rustls-native-roots")]
    #[test]
    fn test_native_cert_bundle_cache() {
        let bundle = NativeCertBundle::new();

        // Reads the platform trust store.
        let first = bundle.load().expect("failed to load native certs");

        assert!(!first.is_empty(), "no native certs found");

        // Helper fn to capture the identity of the backing allocation of the
        // cached store.
        let cached_ptr = |bundle: &NativeCertBundle| {
            bundle
                .parsed
                .lock()
                .unwrap()
                .as_ref()
                .expect("successful load was not cached")
                .roots
                .as_ptr()
        };

        let first_ptr = cached_ptr(&bundle);
        let second = bundle.load().expect("failed to load native certs");

        // The cached store was neither reloaded nor mutated.
        assert_eq!(first_ptr, cached_ptr(&bundle));
        assert_eq!(first.roots, second.roots);

        // Invalidate the cached bundle.
        bundle.invalidate();
        assert!(bundle.parsed.lock().unwrap().is_none());
    }
}
