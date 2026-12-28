//! Worker daemon configuration, parsed from CLI flags and environment
//! variables (`STROBENGINE_*`).

use std::collections::HashMap;
use std::path::PathBuf;

use clap::Parser;
use sysinfo::System;

use super::error::WorkerError;
use super::proto::ResourceCapacity;

/// Default heartbeat cadence in milliseconds.
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 2_000;
/// Default telemetry aggregation window in milliseconds.
pub const DEFAULT_METRIC_WINDOW_MS: u64 = 1_000;
/// Default per-request timeout in milliseconds.
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 10_000;
/// Virtual users advertised per logical CPU core when `--max-vus` is unset.
pub const VUS_PER_CORE: u32 = 100;

/// Configuration for the worker daemon.
///
/// Every field is settable from the command line and from an environment
/// variable, which makes the daemon easy to configure in containers.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "strobengine-worker",
    about = "strobengine distributed load-testing worker daemon",
    version
)]
pub struct WorkerConfig {
    /// Master controller gRPC endpoint (e.g. `http://127.0.0.1:50051`).
    #[arg(long, env = "STROBENGINE_MASTER_ENDPOINT", value_name = "URL")]
    pub master_endpoint: String,

    /// Stable worker identifier; defaults to the hostname.
    #[arg(long, env = "STROBENGINE_WORKER_ID", value_name = "ID")]
    pub worker_id: Option<String>,

    /// Reported host name; defaults to the system host name.
    #[arg(long, env = "STROBENGINE_HOSTNAME", value_name = "NAME")]
    pub hostname: Option<String>,

    /// Reachable IP address advertised to the master; defaults to 127.0.0.1.
    #[arg(long, env = "STROBENGINE_IP_ADDRESS", value_name = "IP")]
    pub ip_address: Option<String>,

    /// Maximum virtual users this worker will run (0 = derive from CPU cores).
    #[arg(long, env = "STROBENGINE_MAX_VUS", default_value_t = 0)]
    pub max_vus: u32,

    /// Operator tags as `key=value` (repeatable or comma-separated).
    #[arg(
        long = "label",
        env = "STROBENGINE_LABELS",
        value_delimiter = ',',
        value_name = "KEY=VALUE"
    )]
    pub labels: Vec<String>,

    /// Heartbeat interval in milliseconds.
    #[arg(
        long,
        env = "STROBENGINE_HEARTBEAT_INTERVAL_MS",
        default_value_t = DEFAULT_HEARTBEAT_INTERVAL_MS
    )]
    pub heartbeat_interval_ms: u64,

    /// Telemetry aggregation window in milliseconds.
    #[arg(
        long,
        env = "STROBENGINE_METRIC_WINDOW_MS",
        default_value_t = DEFAULT_METRIC_WINDOW_MS
    )]
    pub metric_window_ms: u64,

    /// Per-request timeout in milliseconds.
    #[arg(
        long,
        env = "STROBENGINE_REQUEST_TIMEOUT_MS",
        default_value_t = DEFAULT_REQUEST_TIMEOUT_MS
    )]
    pub request_timeout_ms: u64,

    /// Whether the worker must connect to the master over TLS.
    #[arg(long, env = "STROBENGINE_TLS", default_value_t = false)]
    pub tls: bool,

    /// Path to a PEM CA certificate used to verify the master's TLS
    /// certificate. When omitted, built-in webpki roots are used.
    #[arg(
        long = "tls-ca-cert",
        env = "STROBENGINE_TLS_CA_CERT",
        value_name = "PATH"
    )]
    pub tls_ca_cert: Option<PathBuf>,

    /// Override the domain name used for TLS SNI and certificate verification.
    #[arg(
        long = "tls-domain",
        env = "STROBENGINE_TLS_DOMAIN",
        value_name = "NAME"
    )]
    pub tls_domain: Option<String>,

    /// Path to a PEM client certificate for mutual TLS.
    #[arg(long = "tls-cert", env = "STROBENGINE_TLS_CERT", value_name = "PATH")]
    pub tls_cert: Option<PathBuf>,

    /// Path to the PEM client private key for mutual TLS.
    #[arg(long = "tls-key", env = "STROBENGINE_TLS_KEY", value_name = "PATH")]
    pub tls_key: Option<PathBuf>,
}

impl WorkerConfig {
    /// Parse labels (`key=value`) into a map, rejecting malformed entries.
    pub fn labels_map(&self) -> Result<HashMap<String, String>, WorkerError> {
        let mut map = HashMap::new();
        for entry in &self.labels {
            let (key, value) = entry.split_once('=').ok_or_else(|| {
                WorkerError::Config(format!("invalid label '{entry}' (want key=value)"))
            })?;
            if key.is_empty() {
                return Err(WorkerError::Config(format!(
                    "label '{entry}' has an empty key"
                )));
            }
            map.insert(key.to_string(), value.to_string());
        }
        Ok(map)
    }

    fn endpoint_scheme(&self) -> Option<&str> {
        self.master_endpoint
            .trim()
            .split_once("://")
            .map(|(scheme, _)| scheme)
    }

    /// Whether the worker will use TLS for the master connection.
    ///
    /// TLS is enabled by `--tls` or an explicit `https://` master endpoint.
    pub fn tls_enabled(&self) -> bool {
        self.tls
            || self
                .endpoint_scheme()
                .is_some_and(|s| s.eq_ignore_ascii_case("https"))
    }

    /// Normalised endpoint URI (`host:port` is prefixed with a scheme).
    ///
    /// An explicit `scheme://` is preserved; otherwise the scheme is `https`
    /// when `--tls` is set and `http` otherwise.
    pub fn endpoint_uri(&self) -> String {
        if self.master_endpoint.contains("://") {
            return self.master_endpoint.clone();
        }
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://{}", self.master_endpoint)
    }

    /// The worker id, falling back to the resolved hostname.
    pub fn resolved_worker_id(&self) -> String {
        self.worker_id
            .clone()
            .unwrap_or_else(|| self.resolved_hostname())
    }

    /// The reported hostname, falling back to the system host name.
    pub fn resolved_hostname(&self) -> String {
        self.hostname
            .clone()
            .or_else(|| System::host_name().ok())
            .unwrap_or_else(|| "unknown-host".to_string())
    }

    /// The advertised IP address, falling back to loopback.
    pub fn resolved_ip_address(&self) -> String {
        self.ip_address
            .clone()
            .unwrap_or_else(|| "127.0.0.1".to_string())
    }

    /// The effective VU ceiling (`max_vus`, or `cores * VUS_PER_CORE`).
    pub fn resolved_max_vus(&self) -> u32 {
        if self.max_vus > 0 {
            self.max_vus
        } else {
            let cores = std::thread::available_parallelism()
                .map(|n| n.get() as u32)
                .unwrap_or(1);
            cores.saturating_mul(VUS_PER_CORE).max(VUS_PER_CORE)
        }
    }

    /// Build the resource-capacity snapshot advertised at registration.
    pub fn capacity(&self) -> ResourceCapacity {
        let mut system = match System::new_all() {
            Ok(system) => system,
            Err(e) => {
                tracing::warn!(error = %e, "system capacity unavailable; using CPU fallback");
                return ResourceCapacity {
                    cpu_cores: std::thread::available_parallelism()
                        .map(|n| n.get() as u32)
                        .unwrap_or(1),
                    total_memory_bytes: 0,
                    available_memory_bytes: 0,
                    available_cpu_percent: 0.0,
                };
            }
        };
        system.refresh_all();
        ResourceCapacity {
            cpu_cores: system.cpus().len() as u32,
            total_memory_bytes: system.total_memory(),
            available_memory_bytes: system.available_memory(),
            available_cpu_percent: 0.0,
        }
    }

    /// Validate the configuration at startup.
    pub fn validate(&self) -> Result<(), WorkerError> {
        if self.master_endpoint.trim().is_empty() {
            return Err(WorkerError::Config(
                "master endpoint must not be empty".into(),
            ));
        }
        if self.heartbeat_interval_ms == 0 {
            return Err(WorkerError::Config(
                "heartbeat interval must be greater than zero".into(),
            ));
        }
        if self.metric_window_ms == 0 {
            return Err(WorkerError::Config(
                "metric window must be greater than zero".into(),
            ));
        }
        if self.tls
            && let Some(scheme) = self.endpoint_scheme()
            && !scheme.eq_ignore_ascii_case("https")
        {
            return Err(WorkerError::Config(format!(
                "--tls requires an https:// master endpoint (got {scheme}://)"
            )));
        }
        let has_tls_options = self.tls_ca_cert.is_some()
            || self.tls_domain.is_some()
            || self.tls_cert.is_some()
            || self.tls_key.is_some();
        if has_tls_options && !self.tls_enabled() {
            return Err(WorkerError::Config(
                "TLS options require --tls or an https:// master endpoint".into(),
            ));
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err(WorkerError::Config(
                "--tls-cert and --tls-key must be provided together".into(),
            ));
        }
        if self
            .tls_domain
            .as_deref()
            .is_some_and(|domain| domain.trim().is_empty())
        {
            return Err(WorkerError::Config("TLS domain must not be empty".into()));
        }
        self.labels_map()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_args() -> Vec<&'static str> {
        vec!["strobengine-worker", "--master-endpoint", "127.0.0.1:50051"]
    }

    #[test]
    fn parses_endpoint_and_defaults() {
        let config = WorkerConfig::try_parse_from(base_args()).unwrap();
        assert_eq!(config.master_endpoint, "127.0.0.1:50051");
        assert_eq!(config.endpoint_uri(), "http://127.0.0.1:50051");
        assert_eq!(config.heartbeat_interval_ms, DEFAULT_HEARTBEAT_INTERVAL_MS);
        assert_eq!(config.metric_window_ms, DEFAULT_METRIC_WINDOW_MS);
        assert!(!config.tls);
    }

    #[test]
    fn endpoint_uri_is_not_double_prefixed() {
        let config =
            WorkerConfig::try_parse_from(["w", "--master-endpoint", "http://host:50051"]).unwrap();
        assert_eq!(config.endpoint_uri(), "http://host:50051");
    }

    #[test]
    fn labels_parse_and_reject_malformed() {
        let config = WorkerConfig::try_parse_from([
            "w",
            "--master-endpoint",
            "h:1",
            "--label",
            "zone=a",
            "--label",
            "pool=b",
        ])
        .unwrap();
        let labels = config.labels_map().unwrap();
        assert_eq!(labels.get("zone").map(String::as_str), Some("a"));
        assert_eq!(labels.get("pool").map(String::as_str), Some("b"));

        let bad =
            WorkerConfig::try_parse_from(["w", "--master-endpoint", "h:1", "--label", "oops"])
                .unwrap();
        assert!(bad.labels_map().is_err());
    }

    #[test]
    fn max_vus_defaults_to_cores() {
        let config = WorkerConfig::try_parse_from(base_args()).unwrap();
        assert!(config.resolved_max_vus() >= VUS_PER_CORE);

        let explicit =
            WorkerConfig::try_parse_from(["w", "--master-endpoint", "h:1", "--max-vus", "7"])
                .unwrap();
        assert_eq!(explicit.resolved_max_vus(), 7);
    }

    #[test]
    fn validates_tls_endpoint_rules() {
        let bare_tls =
            WorkerConfig::try_parse_from(["w", "--master-endpoint", "h:1", "--tls"]).unwrap();
        assert!(bare_tls.tls_enabled());
        assert_eq!(bare_tls.endpoint_uri(), "https://h:1");
        assert!(bare_tls.validate().is_ok());

        let https = WorkerConfig::try_parse_from([
            "w",
            "--master-endpoint",
            "https://h:1",
            "--tls-ca-cert",
            "ca.pem",
            "--tls-domain",
            "master.test",
            "--tls-cert",
            "client.pem",
            "--tls-key",
            "client-key.pem",
        ])
        .unwrap();
        assert!(https.tls_enabled());
        assert!(https.validate().is_ok());

        let conflict =
            WorkerConfig::try_parse_from(["w", "--master-endpoint", "http://h:1", "--tls"])
                .unwrap();
        assert!(conflict.validate().is_err());

        let options_without_tls = WorkerConfig::try_parse_from([
            "w",
            "--master-endpoint",
            "h:1",
            "--tls-ca-cert",
            "ca.pem",
        ])
        .unwrap();
        assert!(options_without_tls.validate().is_err());

        let unpaired = WorkerConfig::try_parse_from([
            "w",
            "--master-endpoint",
            "h:1",
            "--tls",
            "--tls-cert",
            "client.pem",
        ])
        .unwrap();
        assert!(unpaired.validate().is_err());

        let empty_domain = WorkerConfig::try_parse_from([
            "w",
            "--master-endpoint",
            "h:1",
            "--tls",
            "--tls-domain",
            "  ",
        ])
        .unwrap();
        assert!(empty_domain.validate().is_err());
    }

    #[test]
    fn validate_rejects_zero_intervals() {
        let config = WorkerConfig::try_parse_from([
            "w",
            "--master-endpoint",
            "h:1",
            "--metric-window-ms",
            "0",
        ])
        .unwrap();
        assert!(config.validate().is_err());
    }
}
