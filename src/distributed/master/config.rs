//! Master controller configuration, parsed from CLI flags and environment
//! variables (`STROBENGINE_*`).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, ValueEnum};

use crate::distributed::proto::ClusterConfiguration;

use super::error::{MasterError, MasterResult};

/// Default gRPC listen port.
pub const DEFAULT_PORT: u16 = 50_051;
/// Default heartbeat interval advertised to workers.
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u32 = 2_000;
/// Default telemetry flush interval advertised to workers.
pub const DEFAULT_METRIC_FLUSH_INTERVAL_MS: u32 = 1_000;
/// Default health-sweep cadence.
pub const DEFAULT_SWEEP_INTERVAL_MS: u64 = 1_000;
/// Default number of latency histogram buckets.
pub const DEFAULT_HISTOGRAM_BUCKET_COUNT: u32 = 10;
/// Heartbeats missed before a worker is considered disconnected.
pub const MISSED_HEARTBEATS_BEFORE_EVICTION: u32 = 3;
/// Default barrier timeout.
pub const DEFAULT_BARRIER_TIMEOUT_MS: u64 = 30_000;
/// Default live sliding-window length, in seconds.
pub const DEFAULT_WINDOW_SECS: u64 = 5;

/// Load profile selected for the optional single distributed run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RunProfile {
    Constant,
    Ramp,
    Spike,
}

/// Configuration for the master controller daemon.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "strobengine-master",
    about = "strobengine distributed load-testing master controller",
    version
)]
pub struct MasterConfig {
    /// Cluster identifier handed to every worker.
    #[arg(long, env = "STROBENGINE_CLUSTER_ID", default_value = "strobengine")]
    pub cluster_id: String,

    /// Address to bind the gRPC server to.
    #[arg(long = "bind", env = "STROBENGINE_BIND", default_value = "0.0.0.0")]
    pub bind_address: String,

    /// Port to bind the gRPC server to.
    #[arg(long, env = "STROBENGINE_PORT", default_value_t = DEFAULT_PORT)]
    pub port: u16,

    /// Heartbeat interval recommended to workers (milliseconds).
    #[arg(
        long,
        env = "STROBENGINE_HEARTBEAT_INTERVAL_MS",
        default_value_t = DEFAULT_HEARTBEAT_INTERVAL_MS
    )]
    pub heartbeat_interval_ms: u32,

    /// Telemetry flush interval recommended to workers (milliseconds).
    #[arg(
        long,
        env = "STROBENGINE_METRIC_FLUSH_INTERVAL_MS",
        default_value_t = DEFAULT_METRIC_FLUSH_INTERVAL_MS
    )]
    pub metric_flush_interval_ms: u32,

    /// Worker timeout before eviction (milliseconds); 0 derives it from the
    /// heartbeat interval.
    #[arg(long, env = "STROBENGINE_WORKER_TIMEOUT_MS", default_value_t = 0)]
    pub worker_timeout_ms: u64,

    /// Health-sweep cadence (milliseconds).
    #[arg(
        long,
        env = "STROBENGINE_SWEEP_INTERVAL_MS",
        default_value_t = DEFAULT_SWEEP_INTERVAL_MS
    )]
    pub sweep_interval_ms: u64,

    /// Workers to wait for before broadcasting a run; 0 uses every ready worker.
    #[arg(long, env = "STROBENGINE_EXPECTED_WORKERS", default_value_t = 0)]
    pub expected_workers: usize,

    /// Barrier timeout (milliseconds).
    #[arg(
        long,
        env = "STROBENGINE_BARRIER_TIMEOUT_MS",
        default_value_t = DEFAULT_BARRIER_TIMEOUT_MS
    )]
    pub barrier_timeout_ms: u64,

    /// Latency histogram bucket count (must match the workers).
    #[arg(
        long,
        env = "STROBENGINE_HISTOGRAM_BUCKET_COUNT",
        default_value_t = DEFAULT_HISTOGRAM_BUCKET_COUNT
    )]
    pub histogram_bucket_count: u32,

    /// Live sliding-window length in seconds.
    #[arg(long, env = "STROBENGINE_WINDOW_SECS", default_value_t = DEFAULT_WINDOW_SECS)]
    pub window_secs: u64,

    /// Disable the live terminal dashboard (it is on by default on a TTY).
    #[arg(long = "no-live", env = "STROBENGINE_NO_LIVE", default_value_t = false)]
    pub no_live: bool,

    /// Whether the master requires TLS on the worker channel.
    #[arg(long, env = "STROBENGINE_TLS", default_value_t = false)]
    pub tls: bool,

    /// Path to the PEM server certificate (leaf plus optional chain) for TLS.
    #[arg(long = "tls-cert", env = "STROBENGINE_TLS_CERT", value_name = "PATH")]
    pub tls_cert: Option<PathBuf>,

    /// Path to the PEM private key for TLS.
    #[arg(long = "tls-key", env = "STROBENGINE_TLS_KEY", value_name = "PATH")]
    pub tls_key: Option<PathBuf>,

    /// Path to a PEM CA certificate used to require and verify worker client
    /// certificates (mutual TLS).
    #[arg(
        long = "tls-client-ca",
        env = "STROBENGINE_TLS_CLIENT_CA",
        value_name = "PATH"
    )]
    pub tls_client_ca: Option<PathBuf>,

    /// Optional single-run target URL; when set the daemon runs once and exits.
    #[arg(long, env = "STROBENGINE_RUN_URL", value_name = "URL")]
    pub run_url: Option<String>,

    /// Load profile for the optional single run.
    #[arg(
        long = "run-profile",
        env = "STROBENGINE_RUN_PROFILE",
        value_enum,
        default_value_t = RunProfile::Constant
    )]
    pub run_profile: RunProfile,

    /// Virtual users to place on each worker for a constant run.
    #[arg(long = "run-vus", env = "STROBENGINE_RUN_VUS", default_value_t = 0)]
    pub run_virtual_users: u32,

    /// Duration of the optional constant run, in seconds.
    #[arg(
        long = "run-duration-secs",
        env = "STROBENGINE_RUN_DURATION_SECS",
        default_value_t = 0
    )]
    pub run_duration_secs: u64,

    /// Starting VUs per worker for a ramp run.
    #[arg(
        long = "run-start-vus",
        env = "STROBENGINE_RUN_START_VUS",
        default_value_t = 0
    )]
    pub run_start_vus: u32,

    /// Target VUs per worker for a ramp run.
    #[arg(
        long = "run-target-vus",
        env = "STROBENGINE_RUN_TARGET_VUS",
        default_value_t = 0
    )]
    pub run_target_vus: u32,

    /// Ramp duration in seconds for a ramp run.
    #[arg(
        long = "run-ramp-secs",
        env = "STROBENGINE_RUN_RAMP_SECS",
        default_value_t = 0
    )]
    pub run_ramp_secs: u64,

    /// Hold duration in seconds at the ramp target.
    #[arg(
        long = "run-hold-secs",
        env = "STROBENGINE_RUN_HOLD_SECS",
        default_value_t = 0
    )]
    pub run_hold_secs: u64,

    /// Baseline VUs per worker for a spike run.
    #[arg(
        long = "run-baseline-vus",
        env = "STROBENGINE_RUN_BASELINE_VUS",
        default_value_t = 0
    )]
    pub run_baseline_vus: u32,

    /// Peak VUs per worker for a spike run.
    #[arg(
        long = "run-peak-vus",
        env = "STROBENGINE_RUN_PEAK_VUS",
        default_value_t = 0
    )]
    pub run_peak_vus: u32,

    /// Pre-spike baseline duration in seconds.
    #[arg(
        long = "run-pre-spike-secs",
        env = "STROBENGINE_RUN_PRE_SPIKE_SECS",
        default_value_t = 0
    )]
    pub run_pre_spike_secs: u64,

    /// Spike duration in seconds.
    #[arg(
        long = "run-spike-secs",
        env = "STROBENGINE_RUN_SPIKE_SECS",
        default_value_t = 0
    )]
    pub run_spike_secs: u64,

    /// Post-spike baseline duration in seconds.
    #[arg(
        long = "run-post-spike-secs",
        env = "STROBENGINE_RUN_POST_SPIKE_SECS",
        default_value_t = 0
    )]
    pub run_post_spike_secs: u64,

    /// Path to write the aggregated JSON report of the optional single run.
    #[arg(long = "report", env = "STROBENGINE_REPORT", value_name = "PATH")]
    pub report_path: Option<String>,
}

impl MasterConfig {
    /// The socket address to bind the gRPC server to.
    pub fn listen_addr(&self) -> MasterResult<SocketAddr> {
        format!("{}:{}", self.bind_address, self.port)
            .parse()
            .map_err(|e| MasterError::Config(format!("invalid bind address: {e}")))
    }

    /// Effective worker timeout before eviction.
    pub fn worker_timeout(&self) -> Duration {
        if self.worker_timeout_ms > 0 {
            Duration::from_millis(self.worker_timeout_ms)
        } else {
            Duration::from_millis(
                u64::from(self.heartbeat_interval_ms)
                    * u64::from(MISSED_HEARTBEATS_BEFORE_EVICTION),
            )
        }
    }

    /// Health-sweep cadence.
    pub fn sweep_interval(&self) -> Duration {
        Duration::from_millis(self.sweep_interval_ms.max(50))
    }

    /// Barrier timeout.
    pub fn barrier_timeout(&self) -> Duration {
        Duration::from_millis(self.barrier_timeout_ms.max(100))
    }

    /// Whether an optional single-run specification was provided.
    pub fn has_run_spec(&self) -> bool {
        self.run_url.is_some()
    }

    /// Total duration in seconds for the configured optional run profile.
    pub fn run_total_duration_secs(&self) -> u64 {
        match self.run_profile {
            RunProfile::Constant => self.run_duration_secs,
            RunProfile::Ramp => self.run_ramp_secs.saturating_add(self.run_hold_secs),
            RunProfile::Spike => self
                .run_pre_spike_secs
                .saturating_add(self.run_spike_secs)
                .saturating_add(self.run_post_spike_secs),
        }
    }

    /// Build the cluster configuration handed to a registering worker.
    pub fn cluster_configuration(&self, master_endpoint: &str) -> ClusterConfiguration {
        ClusterConfiguration {
            cluster_id: self.cluster_id.clone(),
            master_endpoint: master_endpoint.to_string(),
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            metric_flush_interval_ms: self.metric_flush_interval_ms,
            max_batch_size: 0,
            tls_required: self.tls,
            histogram_bucket_count: self.histogram_bucket_count,
            cluster_labels: Default::default(),
        }
    }

    /// Validate the configuration at startup.
    pub fn validate(&self) -> MasterResult<()> {
        self.listen_addr()?;
        if self.port == 0 {
            return Err(MasterError::Config("port must be non-zero".into()));
        }
        if self.heartbeat_interval_ms == 0 {
            return Err(MasterError::Config(
                "heartbeat interval must be greater than zero".into(),
            ));
        }
        if self.histogram_bucket_count == 0 {
            return Err(MasterError::Config(
                "histogram bucket count must be greater than zero".into(),
            ));
        }
        if self.window_secs == 0 {
            return Err(MasterError::Config(
                "window seconds must be greater than zero".into(),
            ));
        }
        if self.tls {
            if self.tls_cert.is_none() || self.tls_key.is_none() {
                return Err(MasterError::Config(
                    "--tls requires --tls-cert and --tls-key".into(),
                ));
            }
        } else if self.tls_cert.is_some() || self.tls_key.is_some() || self.tls_client_ca.is_some()
        {
            return Err(MasterError::Config(
                "TLS certificate options require --tls".into(),
            ));
        }
        if self.has_run_spec() {
            let has_ramp_fields = self.run_start_vus != 0
                || self.run_target_vus != 0
                || self.run_ramp_secs != 0
                || self.run_hold_secs != 0;
            let has_spike_fields = self.run_baseline_vus != 0
                || self.run_peak_vus != 0
                || self.run_pre_spike_secs != 0
                || self.run_spike_secs != 0
                || self.run_post_spike_secs != 0;

            match self.run_profile {
                RunProfile::Constant => {
                    if has_ramp_fields || has_spike_fields {
                        return Err(MasterError::Config(
                            "ramp/spike run flags require --run-profile ramp or --run-profile spike"
                                .into(),
                        ));
                    }
                    if self.run_virtual_users == 0 {
                        return Err(MasterError::Config(
                            "run virtual-users must be greater than zero".into(),
                        ));
                    }
                    if self.run_duration_secs == 0 {
                        return Err(MasterError::Config(
                            "run duration must be greater than zero".into(),
                        ));
                    }
                }
                RunProfile::Ramp => {
                    if self.run_virtual_users != 0 || self.run_duration_secs != 0 {
                        return Err(MasterError::Config(
                            "--run-vus/--run-duration-secs apply to the constant profile only"
                                .into(),
                        ));
                    }
                    if has_spike_fields {
                        return Err(MasterError::Config(
                            "spike run flags cannot be combined with --run-profile ramp".into(),
                        ));
                    }
                    if self.run_start_vus == 0 || self.run_target_vus == 0 {
                        return Err(MasterError::Config(
                            "run start-vus and target-vus must be greater than zero".into(),
                        ));
                    }
                    if self.run_total_duration_secs() == 0 {
                        return Err(MasterError::Config(
                            "run ramp duration must be greater than zero".into(),
                        ));
                    }
                }
                RunProfile::Spike => {
                    if self.run_virtual_users != 0 || self.run_duration_secs != 0 {
                        return Err(MasterError::Config(
                            "--run-vus/--run-duration-secs apply to the constant profile only"
                                .into(),
                        ));
                    }
                    if has_ramp_fields {
                        return Err(MasterError::Config(
                            "ramp run flags cannot be combined with --run-profile spike".into(),
                        ));
                    }
                    if self.run_baseline_vus == 0 || self.run_peak_vus == 0 {
                        return Err(MasterError::Config(
                            "run baseline-vus and peak-vus must be greater than zero".into(),
                        ));
                    }
                    if self.run_total_duration_secs() == 0 {
                        return Err(MasterError::Config(
                            "run spike duration must be greater than zero".into(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> Vec<&'static str> {
        vec!["strobengine-master"]
    }

    #[test]
    fn parses_defaults() {
        let config = MasterConfig::try_parse_from(base()).unwrap();
        assert_eq!(config.port, DEFAULT_PORT);
        assert_eq!(config.heartbeat_interval_ms, DEFAULT_HEARTBEAT_INTERVAL_MS);
        assert!(!config.has_run_spec());
        assert_eq!(
            config.listen_addr().unwrap().to_string(),
            format!("0.0.0.0:{DEFAULT_PORT}")
        );
    }

    #[test]
    fn derives_worker_timeout_from_heartbeat() {
        let config = MasterConfig::try_parse_from(base()).unwrap();
        assert_eq!(
            config.worker_timeout(),
            Duration::from_millis(u64::from(DEFAULT_HEARTBEAT_INTERVAL_MS) * 3)
        );
    }

    #[test]
    fn explicit_worker_timeout_wins() {
        let config = MasterConfig::try_parse_from(["m", "--worker-timeout-ms", "1234"]).unwrap();
        assert_eq!(config.worker_timeout(), Duration::from_millis(1234));
    }

    #[test]
    fn run_spec_requires_vus_and_duration() {
        let config =
            MasterConfig::try_parse_from(["m", "--run-url", "http://127.0.0.1:9/x"]).unwrap();
        assert!(config.validate().is_err());

        let ok = MasterConfig::try_parse_from([
            "m",
            "--run-url",
            "http://127.0.0.1:9/x",
            "--run-vus",
            "10",
            "--run-duration-secs",
            "5",
        ])
        .unwrap();
        assert!(ok.validate().is_ok());
        assert!(ok.has_run_spec());
    }

    #[test]
    fn cluster_configuration_carries_settings() {
        let config = MasterConfig::try_parse_from(base()).unwrap();
        let cluster = config.cluster_configuration("http://127.0.0.1:50051");
        assert_eq!(cluster.master_endpoint, "http://127.0.0.1:50051");
        assert_eq!(cluster.heartbeat_interval_ms, DEFAULT_HEARTBEAT_INTERVAL_MS);
        assert_eq!(
            cluster.histogram_bucket_count,
            DEFAULT_HISTOGRAM_BUCKET_COUNT
        );
        assert!(!cluster.tls_required);
    }

    #[test]
    fn validates_tls_configuration_flags() {
        let missing_files = MasterConfig::try_parse_from(["m", "--tls"]).unwrap();
        assert!(missing_files.validate().is_err());

        let missing_key =
            MasterConfig::try_parse_from(["m", "--tls", "--tls-cert", "server.pem"]).unwrap();
        assert!(missing_key.validate().is_err());

        let stray = MasterConfig::try_parse_from([
            "m",
            "--tls-cert",
            "server.pem",
            "--tls-key",
            "server-key.pem",
        ])
        .unwrap();
        assert!(stray.validate().is_err());

        let stray_ca = MasterConfig::try_parse_from(["m", "--tls-client-ca", "ca.pem"]).unwrap();
        assert!(stray_ca.validate().is_err());

        let tls = MasterConfig::try_parse_from([
            "m",
            "--tls",
            "--tls-cert",
            "server.pem",
            "--tls-key",
            "server-key.pem",
        ])
        .unwrap();
        assert!(tls.validate().is_ok());
        assert!(
            tls.cluster_configuration("https://127.0.0.1:50051")
                .tls_required
        );

        let mtls = MasterConfig::try_parse_from([
            "m",
            "--tls",
            "--tls-cert",
            "server.pem",
            "--tls-key",
            "server-key.pem",
            "--tls-client-ca",
            "ca.pem",
        ])
        .unwrap();
        assert!(mtls.validate().is_ok());
    }

    #[test]
    fn validates_ramp_profile_flags() {
        let config = MasterConfig::try_parse_from([
            "m",
            "--run-url",
            "http://127.0.0.1:9/x",
            "--run-profile",
            "ramp",
            "--run-start-vus",
            "2",
            "--run-target-vus",
            "20",
            "--run-ramp-secs",
            "10",
            "--run-hold-secs",
            "5",
        ])
        .unwrap();
        assert!(config.validate().is_ok());
        assert_eq!(config.run_profile, RunProfile::Ramp);
        assert_eq!(config.run_total_duration_secs(), 15);

        let mixed = MasterConfig::try_parse_from([
            "m",
            "--run-url",
            "http://127.0.0.1:9/x",
            "--run-profile",
            "ramp",
            "--run-start-vus",
            "2",
            "--run-target-vus",
            "20",
            "--run-ramp-secs",
            "10",
            "--run-vus",
            "5",
        ])
        .unwrap();
        assert!(mixed.validate().is_err());
    }

    #[test]
    fn validates_spike_profile_flags() {
        let config = MasterConfig::try_parse_from([
            "m",
            "--run-url",
            "http://127.0.0.1:9/x",
            "--run-profile",
            "spike",
            "--run-baseline-vus",
            "2",
            "--run-peak-vus",
            "20",
            "--run-pre-spike-secs",
            "5",
            "--run-spike-secs",
            "10",
            "--run-post-spike-secs",
            "5",
        ])
        .unwrap();
        assert!(config.validate().is_ok());
        assert_eq!(config.run_profile, RunProfile::Spike);
        assert_eq!(config.run_total_duration_secs(), 20);

        let missing_peak = MasterConfig::try_parse_from([
            "m",
            "--run-url",
            "http://127.0.0.1:9/x",
            "--run-profile",
            "spike",
            "--run-baseline-vus",
            "2",
            "--run-spike-secs",
            "10",
        ])
        .unwrap();
        assert!(missing_peak.validate().is_err());
    }
}
