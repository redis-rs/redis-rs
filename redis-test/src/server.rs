use redis::{ConnectionAddr, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo};
use std::ffi::{OsStr, OsString};
use std::fmt::{Debug, Formatter};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};
use std::{env, fs, path::PathBuf, process, thread::sleep};

use crate::utils::{
    CommandMultiArgs, TlsFilePaths, build_keys_and_certs_for_tls, get_random_available_port,
};

pub fn use_protocol() -> ProtocolVersion {
    if env::var("PROTOCOL").unwrap_or_default() == "RESP3" {
        ProtocolVersion::RESP3
    } else {
        ProtocolVersion::RESP2
    }
}

pub fn redis_settings() -> RedisConnectionInfo {
    RedisConnectionInfo::default().set_protocol(use_protocol())
}

/// Get the default host to use for TCP connections.
pub fn get_default_host() -> String {
    "127.0.0.1".to_string()
}

#[derive(PartialEq, Clone, Copy, Debug)]
#[non_exhaustive]
pub enum ServerType {
    Tcp,
    TcpTls,
    Unix,
}

impl ServerType {
    pub fn get_intended() -> Self {
        match env::var("REDISRS_SERVER_TYPE")
            .ok()
            .as_ref()
            .map(|x| &x[..])
        {
            Some("tcp+tls") => Self::TcpTls,
            Some("unix") => Self::Unix,
            Some("tcp") | None => Self::Tcp,
            Some(val) => {
                panic!("Unknown server type {val:?}");
            }
        }
    }
}

/// Represents a module that can be loaded into the Redis server.
#[derive(Clone)]
#[non_exhaustive]
pub enum Module {
    Bloom,
    Json,
    Search,
}

/// A builder for [`RedisServer`]
///
/// # Example
///
/// ```rust,no_run
/// use redis_test::server::{RedisServerBuilder, Module};
///
/// let server = RedisServerBuilder::new().module(Module::Json).build();
/// let info = server.connection_info();
/// // Connect to the server using `info`...
/// ```
// Note that this builder is an owned-builder as we want to build in a single chain anyway and do
// not have to build multiple instances from the same builder. Also, this spares us cloning
// considerations.
#[derive(Default)]
pub struct RedisServerBuilder {
    server_type: Option<ServerType>,
    protocol: Option<ProtocolVersion>,
    address: Option<ConnectionAddr>,
    config_file: Option<PathBuf>,
    cert_auth_field: Option<String>,
    modules: Vec<Module>,
    mtls: bool,
    tls_paths: Option<TlsFilePaths>,
    /// If the built instance is dropped while panicking, dump the server info to this output
    ///
    /// This is `None` by default to avoid noisy output. But it's useful when developing server
    /// modules.
    ///
    /// See [`Self::panicking_drop_info_output`]
    panicking_drop_info_output: Output,
}

impl RedisServerBuilder {
    /// Starts a fresh builder
    pub fn new() -> Self {
        Default::default()
    }

    pub fn server_type(mut self, server_type: ServerType) -> Self {
        self.server_type = Some(server_type);
        self
    }

    /// Sets the protocol used by [`RedisServer::connection_info`]. Defaults to the `PROTOCOL`
    /// environment variable (see [`use_protocol`]).
    pub fn protocol(mut self, protocol: ProtocolVersion) -> Self {
        self.protocol = Some(protocol);
        self
    }

    pub fn address(mut self, address: ConnectionAddr) -> Self {
        self.address = Some(address);
        self
    }

    pub fn config(mut self, config_file: PathBuf) -> Self {
        self.config_file = Some(config_file);
        self
    }

    pub fn cert_auth_field(mut self, cert_auth_field: impl Into<String>) -> Self {
        self.cert_auth_field = Some(cert_auth_field.into());
        self
    }

    pub fn cert_auth_field_opt(mut self, opt_cert_auth_field: Option<impl Into<String>>) -> Self {
        self.cert_auth_field = opt_cert_auth_field.map(|value| value.into());
        self
    }

    pub fn module(self, module: Module) -> Self {
        self.modules(&[module])
    }

    pub fn modules(mut self, modules: &[Module]) -> Self {
        self.modules = modules.to_vec();
        self
    }

    pub fn mtls(mut self, enable_mtls: bool) -> Self {
        self.mtls = enable_mtls;
        self
    }

    pub fn tls_paths(mut self, tls_paths: TlsFilePaths) -> Self {
        self.tls_paths = Some(tls_paths);
        self
    }

    pub fn tls_paths_opt(mut self, opt_tls_paths: Option<TlsFilePaths>) -> Self {
        self.tls_paths = opt_tls_paths;
        self
    }

    /// Whether to dump server info when dropping the instance while panicking
    ///
    /// By default, dumping server info on random panicking drops is disabled to avoid noisy output
    /// for a simple failed assertion in integration tests of applications.
    ///
    /// But when developing server modules, this allows to see server stdout/stderr/logs upon
    /// issues, which is helpful during debugging.
    pub fn panicking_drop_info_output(mut self, output: Output) -> Self {
        self.panicking_drop_info_output = output;
        self
    }

    /// Builds the [`RedisServer`] for this instance
    pub fn build(self) -> RedisServer {
        self.refine_and_build(|_| {})
    }

    /// Builds the [`RedisServer`] for this instance after refining the arguments for the server
    ///
    /// # Arguments
    ///
    /// * `refiner` - This method is called just before starting the server. It takes one argument,
    ///   which is the command to start the server with. This allows to add additional config to
    ///   the server command.
    pub fn refine_and_build(self, refiner: impl FnOnce(&mut RedisServerCommand)) -> RedisServer {
        RedisServer::from_builder(self, refiner)
    }
}

/// A standalone Redis server instance for testing.
///
/// `RedisServer` manages the lifecycle of a Redis process, including startup,
/// configuration, and shutdown.
///
/// # Example
///
/// Use `default()` to build a [`RedisServer`] with default settings:
///
/// ```rust,no_run
/// use redis_test::server::RedisServer;
///
/// let server = RedisServer::default();
/// let info = server.connection_info();
/// // Connect to the server using `info`...
/// ```
///
/// If you need a custom setup, use [`RedisServerBuilder`]:
///
/// ```rust,no_run
/// use redis_test::server::{RedisServerBuilder, Module};
///
/// let server = RedisServerBuilder::new().module(Module::Json).build();
/// let info = server.connection_info();
/// // Connect to the server using `info`...
/// ```
#[non_exhaustive]
pub struct RedisServer {
    /// The server's process
    ///
    /// To spare working with the process API direcly, [`is_alive`](Self::is_alive) allows to check
    /// liveness, and [`stop_with_info`](Self::stop_with_info) yields relevant process info for
    /// error messages.
    pub process: Option<process::Child>,
    /// The command that was used to start the server
    ///
    /// This is only used for debugging purposes
    pub command: RedisServerCommand,
    pub tempdir: tempfile::TempDir,

    /// The log file used by the server
    ///
    /// The [`log_file_contents`](Self::log_file_contents) helper function gives the file's
    /// contents.
    pub log_file: PathBuf,
    pub addr: redis::ConnectionAddr,
    protocol: ProtocolVersion,
    pub tls_paths: Option<TlsFilePaths>,
    pub mtls: bool,
    /// The target to output the server info when dropping the built instance while panicking.
    ///
    /// See [`RedisServerBuilder::panicking_drop_info_output`].
    pub panicking_drop_info_output: Output,
}

impl Drop for RedisServer {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Some(mut writer) = self.panicking_drop_info_output.writer() {
                writeln!(writer, "{}", self.stop_with_info()).unwrap();
            }
        } else {
            self.stop();
        }
    }
}

impl Default for RedisServer {
    fn default() -> Self {
        RedisServerBuilder::new().build()
    }
}

impl RedisServer {
    /// Returns the contents of this server's log file
    pub fn log_file_contents(&self) -> std::io::Result<String> {
        std::fs::read_to_string(self.log_file.clone())
    }

    pub fn get_addr(port: u16) -> ConnectionAddr {
        Self::get_addr_for_type(port, ServerType::get_intended())
    }

    pub fn get_addr_for_type(port: u16, server_type: ServerType) -> ConnectionAddr {
        match server_type {
            ServerType::Tcp => redis::ConnectionAddr::Tcp(get_default_host(), port),
            ServerType::TcpTls => redis::ConnectionAddr::TcpTls {
                host: get_default_host(),
                port,
                insecure: true,
                tls_params: None,
            },
            ServerType::Unix => {
                let (a, b) = rand::random::<(u64, u64)>();
                let path = format!("/tmp/redis-rs-test-{a}-{b}.sock");
                redis::ConnectionAddr::Unix(PathBuf::from(&path))
            }
        }
    }

    /// Builds a new instance from a [`RedisServerBuilder`]
    fn from_builder(
        mut builder: RedisServerBuilder,
        cmd_refiner: impl FnOnce(&mut RedisServerCommand),
    ) -> Self {
        let mut addr = builder.address.unwrap_or_else(|| {
            // This is technically a race, but we can't do better with
            // the tools that redis gives us :(
            let redis_port = get_random_available_port();
            let st = builder.server_type.unwrap_or_else(ServerType::get_intended);
            Self::get_addr_for_type(redis_port, st)
        });

        // Guard against unsupported settings
        if builder.tls_paths.is_some() && !matches!(addr, ConnectionAddr::TcpTls { .. }) {
            panic!("'tls_paths' is only supported for TCP with TLS");
        }

        if builder.mtls && !matches!(addr, ConnectionAddr::TcpTls { .. }) {
            panic!("'mtls' is only supported for TCP with TLS");
        }

        if builder.cert_auth_field.is_some() && !matches!(addr, ConnectionAddr::TcpTls { .. }) {
            panic!("'cert_auth_field' is only supported for TCP with TLS");
        }

        if builder.cert_auth_field.is_some() && !builder.mtls {
            panic!("'cert_auth_field' is only supported for mTLS");
        }

        // From here on, settings are good and supported
        let mut redis_cmd = RedisServerCommand::new();

        if let Some(config_path) = builder.config_file {
            redis_cmd.arg(config_path);
        }

        // Disable snapshotting
        // This stops littering `dump.rdb` files during testing/development.
        redis_cmd.arg2("--save", "");

        // We'd like to prohibit loading dumps by setting `dbfilename` to the empty string. But that
        // only works on Redis and is prohibited in Valkey.

        // We'd prefer `flushdb` here to prohibit more disk actions, but this is only available on
        // Redis 8.6+. So we fall back to `on-empty-db`, which also covers the typical setup.
        redis_cmd.arg2("--repl-diskless-load", "on-empty-db");

        redis_cmd.load_modules(&builder.modules);

        let tempdir = tempfile::Builder::new()
            .prefix("redis")
            .tempdir()
            .expect("failed to create tempdir");
        let log_file = tempfile::Builder::new()
            .prefix("server-")
            .suffix(".log")
            .disable_cleanup(true) // Cleanup is handled by `tempdir` (above)
            .tempfile_in(tempdir.path())
            .expect("failed to create log file")
            .path()
            .to_path_buf();
        redis_cmd.arg2("--logfile", &log_file);
        if get_major_version() > 6 {
            redis_cmd.arg2("--enable-debug-command", "yes");
        }

        // Disable all default listening
        redis_cmd.arg2("--port", "0");

        // Enable one kind of listening
        match addr {
            redis::ConnectionAddr::Tcp(ref host, port) => {
                redis_cmd
                    .arg2("--port", port.to_string())
                    .arg2("--bind", host);
            }
            redis::ConnectionAddr::TcpTls { ref host, port, .. } => {
                let tls_paths = builder
                    .tls_paths
                    .get_or_insert_with(|| build_keys_and_certs_for_tls(&tempdir));

                let auth_client = if builder.mtls { "yes" } else { "no" };

                // prepare redis with TLS
                redis_cmd
                    .arg2("--tls-port", port.to_string())
                    .arg2("--tls-cert-file", &tls_paths.redis_crt)
                    .arg2("--tls-key-file", &tls_paths.redis_key)
                    .arg2("--tls-ca-cert-file", &tls_paths.ca_crt)
                    .arg2("--tls-auth-clients", auth_client)
                    .arg2("--bind", host);

                // Enable certificate-based authentication (Redis 8.6+)
                // The cert_auth_field specifies which certificate field to use for username mapping
                // (e.g., "CN" for Common Name)
                if let Some(field) = builder.cert_auth_field {
                    redis_cmd.arg2("--tls-auth-clients-user", field);
                }

                // Insecure only disabled if `mtls` is enabled
                let insecure = !builder.mtls;

                addr = redis::ConnectionAddr::TcpTls {
                    host: host.clone(),
                    port,
                    insecure,
                    tls_params: None,
                };
            }
            redis::ConnectionAddr::Unix(ref path) => {
                redis_cmd.arg2("--unixsocket", path);
            }
            _ => panic!("Unknown address format: {addr:?}"),
        }

        cmd_refiner(&mut redis_cmd);

        // If unset, set the server's working directory to the command's current directory, falling
        // back to the temp dir.
        // This helps to have dumps and other output files in expected places and avoids accidental
        // littering of repos.
        //
        // Checking for `--dir` is not bullet-proof. If someone used `--dir` as arg for a command
        // (e.g.: as file name for dumps, as in `redis-server --dbfilename --dir`), the
        // `contains_arg` would still trigger.
        if !redis_cmd.contains_arg("--dir") {
            let working_dir = redis_cmd
                .get_current_dir()
                .unwrap_or_else(|| tempdir.path())
                .to_owned();
            redis_cmd.arg2("--dir", &working_dir);
        }

        let process = Some(redis_cmd.spawn());
        Self {
            process,
            command: redis_cmd,
            log_file,
            tempdir,
            addr,
            protocol: builder.protocol.unwrap_or_else(use_protocol),
            tls_paths: builder.tls_paths,
            mtls: builder.mtls,
            panicking_drop_info_output: builder.panicking_drop_info_output,
        }
    }

    pub fn client_addr(&self) -> &redis::ConnectionAddr {
        &self.addr
    }

    pub fn host_and_port(&self) -> Option<(&str, u16)> {
        match &self.addr {
            ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. } => {
                Some((host, *port))
            }
            _ => None,
        }
    }

    /// The protocol [`Self::connection_info`] uses.
    pub fn protocol(&self) -> ProtocolVersion {
        self.protocol
    }

    pub fn connection_info(&self) -> redis::ConnectionInfo {
        self.connection_info_with_protocol(self.protocol)
    }

    pub fn connection_info_with_protocol(
        &self,
        protocol: ProtocolVersion,
    ) -> redis::ConnectionInfo {
        self.client_addr()
            .clone()
            .into_connection_info()
            .unwrap()
            .set_redis_settings(redis::RedisConnectionInfo::default().set_protocol(protocol))
    }

    /// Stops the server (if running) and optionally yields formatted process information
    ///
    /// It's safe to call this function on an already stopped server.
    ///
    /// If `format_process_info` is `true` for an instance's first call to this method, the
    /// returned string holds the formatted process information (exit code, ...), which is useful
    /// to build error messages.
    fn stop_internal(&mut self, format_process_info: bool) -> String {
        let Some(mut process) = self.process.take() else {
            return "Server information no longer available (it has been reaped before)"
                .to_string();
        };
        // In this branch, `process` will get consumed. To allow reporting its id even after
        // consuming, we store it beforehand.
        let process_id = process.id();

        // The process is still running. So we signal it to stop.
        if let Err(err) = process.kill() {
            // Stopping the process failed. Maybe it between the above check and now, or we lack
            // permission. We flag the issue and continue to clean up.
            eprintln!("Failed to kill server process {process_id}: {err}");
        }

        // Wait for the process to stop and collect its info (if needed)
        let info = if format_process_info {
            let exit_output_info = match process.wait_with_output() {
                Ok(output) => {
                    format!(
                        "Server {}\nServer stdout:\n{}\nServer stderr:\n{}",
                        output.status,
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr),
                    )
                }
                Err(err) => {
                    format!("Server exit/output information unavailable: {err}")
                }
            };

            let log_info = match self.log_file_contents() {
                Ok(contents) => {
                    format!(
                        "Server logs (file: {} ):\n{contents}",
                        self.log_file.as_path().display()
                    )
                }
                Err(err) => {
                    format!("Server logs not available: {err}")
                }
            };

            format!(
                "Server at {:?}\nServer command: {:?}\nServer process id: {process_id}\n{exit_output_info}\n{log_info}",
                self.addr, self.command
            )
        } else {
            if let Err(err) = process.wait() {
                eprintln!("Failed to wait for server process {process_id}: {err}");
            }
            String::new()
        };

        // Clean up unix sockets
        if let redis::ConnectionAddr::Unix(ref path) = *self.client_addr()
            && let Err(err) = fs::remove_file(path)
        {
            eprintln!("Failed to remove unix socket {}: {err}", path.display());
        }

        info
    }

    /// Stops the server (if it was running)
    ///
    /// It's safe to call this function on an already stopped server.
    pub fn stop(&mut self) {
        self.stop_internal(false);
    }

    /// Stops the server (if running) and yields returns process information on first `stop*` call
    ///
    /// It's safe to call this function on an already stopped server.
    ///
    /// If it's the first `stop*` call for this instance, the returned string holds the formatted
    /// process information (exit code, ...), which is useful to build error messages.
    pub fn stop_with_info(&mut self) -> String {
        self.stop_internal(true)
    }

    /// Waits for a client connection to the server.
    ///
    /// See [`Self::wait_until_ready`] for how `retry_after` and `timeout` are used.
    pub(crate) fn wait_for_connection(
        &mut self,
        client: &redis::Client,
        timeout: Duration,
        retry_after: impl Fn(&redis::RedisError) -> Option<Duration>,
    ) -> Result<redis::Connection, String> {
        self.wait_until_ready(timeout, || client.get_connection(), retry_after)
    }

    /// Polls `probe` until it succeeds, for as long as the spawned process is alive.
    ///
    /// When `probe` fails, `retry_after` decides what happens next: `Some(interval)` sleeps for
    /// `interval` and probes again, `None` gives up. Probing also stops once `timeout` has passed
    /// or the process has exited.
    ///
    /// A failed wait stops the process and includes its diagnostics in the error.
    pub(crate) fn wait_until_ready<T, E: std::fmt::Display>(
        &mut self,
        timeout: Duration,
        mut probe: impl FnMut() -> Result<T, E>,
        retry_after: impl Fn(&E) -> Option<Duration>,
    ) -> Result<T, String> {
        let started = Instant::now();
        let reason = loop {
            if !self.is_alive() {
                break "Redis process exited before it was ready".to_owned();
            }

            match probe() {
                Ok(value) => {
                    if self.is_alive() {
                        return Ok(value);
                    }
                    break "Redis process exited before it was ready".to_owned();
                }
                Err(err) => match retry_after(&err) {
                    None => break format!("Redis readiness check failed: {err}"),
                    Some(_) if started.elapsed() >= timeout => {
                        break format!("Timed out waiting for Redis to become ready: {err}");
                    }
                    Some(interval) => {
                        sleep(interval.min(timeout.saturating_sub(started.elapsed())));
                    }
                },
            }
        };
        let process_info = self.stop_with_info();
        Err(format!("{reason}\n{process_info}"))
    }

    /// Check if the server is still running
    pub fn is_alive(&mut self) -> bool {
        if let Some(process) = &mut self.process {
            match process.try_wait() {
                Ok(opt_exit_status) => return opt_exit_status.is_none(),
                Err(err) => {
                    eprintln!(
                        "failed to check exit status of process {}, assuming stopped: {err}",
                        process.id()
                    );
                }
            }
        }
        false
    }
}

pub struct RedisServerCommand {
    // The actual command to run
    cmd: process::Command,
}

impl Default for RedisServerCommand {
    fn default() -> Self {
        Self::new()
    }
}

impl RedisServerCommand {
    pub fn new() -> Self {
        let bin = env::var("REDISRS_SERVER_BIN").unwrap_or_else(|_| "redis-server".to_string());

        // Build the main command
        let mut cmd = process::Command::new(&bin);

        // Capture the command's stdout and stderr
        cmd.stdout(process::Stdio::piped());
        cmd.stderr(process::Stdio::piped());

        // Build the instance
        Self { cmd }
    }

    /// Check if a given argument is present
    pub fn contains_arg<S: AsRef<OsStr>>(&self, arg: S) -> bool {
        self.cmd
            .get_args()
            .any(|candidate| candidate == arg.as_ref())
    }

    /// Set the directory to run the command in
    pub fn current_dir<P: AsRef<Path>>(&mut self, dir: P) -> &mut Self {
        self.cmd.current_dir(dir);
        self
    }

    /// Gets the directory the command is set to run in
    pub(crate) fn get_current_dir(&self) -> Option<&Path> {
        self.cmd.get_current_dir()
    }

    /// Runs the command
    ///
    /// # Panics
    ///
    /// This method panics if spawning fails.
    ///
    /// If the command itself exits (immediately or not, regardless of the exit code) this function
    /// does _not_ panic but returns the `Child` instance.
    pub fn spawn(&mut self) -> process::Child {
        self.cmd
            .spawn()
            .unwrap_or_else(|err| panic!("Failed to run {:?}: {err}", self.cmd))
    }

    /// Loads a single module
    // Although the passed `path_env_var_name`s will have some common parts, these are on purpose
    // _not_ abstracted away. This forces callers to pass the full environment variable name, which
    // makes sure that grepping for environment variable names leads to the relevant code.
    fn load_module(&mut self, path_env_var_name: &str, description: &str) {
        self.load_module_with_args(path_env_var_name, description, "");
    }

    /// Loads a single module with the given module args
    ///
    /// See [`Self::load_module`] for `path_env_var_name`.
    pub(crate) fn load_module_with_args(
        &mut self,
        path_env_var_name: &str,
        description: &str,
        args: &str,
    ) {
        let path = env::var_os(path_env_var_name).unwrap_or_else(|| {
            panic!(
                "Environment variable {path_env_var_name} is empty, but should hold the path to a {description} module"
            )
        });

        if !Path::new(&path).is_file() {
            panic!("Path for the {description} module doesn't exist or is not a file: {path:?}");
        }
        if args.is_empty() {
            self.arg2("--loadmodule", path);
        } else {
            // Pass the path and the args as one `--loadmodule` directive. Otherwise the server
            // reads args that start with `--` as its own config options.
            let mut directive = OsString::from("--loadmodule ");
            directive.push(path);
            directive.push(" ");
            directive.push(args);
            self.arg(directive);
        }
    }

    /// Loads the given modules
    ///
    /// The paths to the modules are inferred from environment variables.
    pub(crate) fn load_modules(&mut self, modules: &[Module]) {
        for module in modules {
            match module {
                Module::Json => {
                    self.load_module("REDISRS_MODULE_JSON_PATH", "JSON");
                }
                Module::Bloom => {
                    self.load_module("REDISRS_MODULE_BLOOM_PATH", "Bloom");
                }
                Module::Search => {
                    self.load_module("REDISRS_MODULE_SEARCH_PATH", "Search");
                }
            }
        }
    }
}

impl CommandMultiArgs for RedisServerCommand {
    fn arg<S: AsRef<OsStr>>(&mut self, arg: S) -> &mut Self {
        self.cmd.arg(arg);
        self
    }
}

impl Debug for RedisServerCommand {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.cmd.fmt(f)
    }
}

/// Output specifier that converts to a [`Write`].
#[non_exhaustive]
#[derive(Default)]
pub enum Output {
    /// Does not output anything
    ///
    /// This is the default.
    #[default]
    None,
    /// Outputs to `stdout`
    Stdout,
    /// Outputs to `stderr`
    Stderr,
}

impl Output {
    /// Gets a writer for this [`Output`]
    pub fn writer(&self) -> Option<Box<dyn Write>> {
        match self {
            Self::None => None,
            Self::Stdout => Some(Box::new(std::io::stdout())),
            Self::Stderr => Some(Box::new(std::io::stderr())),
        }
    }
}

fn get_major_version() -> u8 {
    let full_string = String::from_utf8(
        RedisServerCommand::new()
            .arg("-v")
            .spawn()
            .wait_with_output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    let (_, res) = full_string.split_once(" v=").unwrap();
    let (res, _) = res.split_once(".").unwrap();
    res.parse().unwrap()
}

#[cfg(test)]
mod tests {
    use super::{CommandMultiArgs, RedisServerCommand};

    #[test]
    fn server_command_arg_presence() {
        let mut command = RedisServerCommand::new();

        // `--foo` is not yet present
        assert!(!command.contains_arg("--foo"));

        // Add `--bar`
        command.arg("--bar");

        // `--foo` is still not present, but `--bar` is now present
        assert!(!command.contains_arg("--foo"));
        assert!(command.contains_arg("--bar"));

        // Add more arguments
        command.arg("--bar");
        command.arg("--foo");

        assert!(command.contains_arg("--foo"));
        assert!(command.contains_arg("--bar")); // Occurs twice
        assert!(!command.contains_arg("--baz"));
    }
}
