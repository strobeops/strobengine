use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::chaos::ChaosMetrics;
use crate::metrics::{
    DatabaseMetrics, GraphqlMetrics, GraphqlWsMetrics, GrpcMetrics, Http3Metrics, QuicMetrics,
    SoapMetrics, SseMetrics, StompMetrics, WebsocketMetrics,
};

/// Top-level report artifact persisted to disk after each load test.
// NOTE: `src/strobengine/artifact.py` is a thin delegate to this module; the
// Rust serde output is the single source of truth for the Python report schema.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ReportArtifact {
    pub metadata: ReportMetadata,
    pub summary: ReportSummary,
    pub latency_percentiles: LatencyPercentiles,
    pub error_breakdown: HashMap<String, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_connection_latency_us: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quic: Option<QuicMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sse: Option<SseMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub websocket: Option<WebsocketMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grpc: Option<GrpcMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http3: Option<Http3Metrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graphql: Option<GraphqlMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graphql_ws: Option<GraphqlWsMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub soap: Option<SoapMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stomp: Option<StompMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<DatabaseMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slo: Option<SloResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeline: Option<crate::metrics::Timeline>,
    #[serde(rename = "chaos_faults", skip_serializing_if = "Option::is_none")]
    pub chaos: Option<ChaosMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_histogram: Option<HashMap<String, u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_metrics: Option<SystemMetricsDisplay>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_pool: Option<ConnectionPoolMetrics>,
}

/// Connection pool and DNS resolution metrics.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct ConnectionPoolMetrics {
    pub socket_creation_rate: f64,
    pub socket_reuse_rate: f64,
    pub dns_lookup_ms: f64,
}

/// Outcome of evaluating configured SLO thresholds against a run.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SloResult {
    pub passed: bool,
    pub checks: Vec<SloCheck>,
}

/// A single SLO threshold evaluation.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SloCheck {
    pub name: String,
    pub observed: f64,
    pub threshold: f64,
    pub comparator: String,
    pub passed: bool,
}

/// Client resource footprint in the documented report display shape.
///
/// Mirrors `_format_system_metrics` in `src/strobengine/artifact.py` and the
/// schema in `docs/reports.md` (`summary` + `samples`). The raw `SystemMetrics`
/// (flat `peak_*` / `time_series`) is intentionally not serialized here: the
/// HTML template probes `system_metrics.summary.*` and `system_metrics.samples`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SystemMetricsDisplay {
    pub summary: SystemSummaryDisplay,
    pub samples: Vec<SystemSampleDisplay>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SystemSummaryDisplay {
    pub peak_cpu_percent: f64,
    pub avg_cpu_percent: f64,
    pub peak_memory_mb: f64,
    pub avg_memory_mb: f64,
    pub peak_threads: usize,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SystemSampleDisplay {
    pub elapsed_sec: f64,
    pub cpu_percent: f64,
    pub memory_mb: f64,
    pub threads: usize,
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

impl From<&crate::metrics::system::SystemMetrics> for SystemMetricsDisplay {
    fn from(sm: &crate::metrics::system::SystemMetrics) -> Self {
        Self {
            summary: SystemSummaryDisplay {
                peak_cpu_percent: f64::from(sm.peak_cpu_percent),
                avg_cpu_percent: f64::from(sm.avg_cpu_percent),
                peak_memory_mb: round1(sm.peak_memory_rss_bytes as f64 / (1024.0 * 1024.0)),
                avg_memory_mb: round1(sm.avg_memory_rss_bytes as f64 / (1024.0 * 1024.0)),
                peak_threads: sm.peak_thread_count,
            },
            samples: sm
                .time_series
                .iter()
                .map(|s| SystemSampleDisplay {
                    elapsed_sec: round1(s.timestamp_us as f64 / 1_000_000.0),
                    cpu_percent: f64::from(s.cpu_usage_percent),
                    memory_mb: round1(s.memory_rss_bytes as f64 / (1024.0 * 1024.0)),
                    threads: s.thread_count,
                })
                .collect(),
        }
    }
}

/// Test run metadata including configuration and system information.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ReportMetadata {
    pub timestamp: String,
    pub duration_secs: f64,
    pub target_url: String,
    #[serde(default)]
    pub stopped: bool,
    #[serde(default)]
    pub stop_reason: Option<String>,
    pub cli_options: CliOptions,
    pub system_info: SystemInfo,
}

/// CLI options that produced this test run.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CliOptions {
    pub method: String,
    pub concurrency: usize,
    pub timeout_secs: u64,
    pub chaos: bool,
    pub chaos_rate: f32,
    #[serde(default)]
    pub test_seed: u64,
    #[serde(default)]
    pub scenario: Option<String>,
    pub body: Option<String>,
    pub headers: Option<Vec<(String, String)>>,
    pub slo_p95_ms: Option<f64>,
    pub slo_p99_ms: Option<f64>,
    pub slo_error_rate: Option<f64>,
    pub slo_min_rps: Option<f64>,
}

/// System information about the machine that ran the test.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SystemInfo {
    pub hostname: String,
    pub platform: String,
    pub version: String,
}

/// Aggregate request statistics.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ReportSummary {
    pub total_requests: u64,
    pub successful_requests: u64,
    pub failed_requests: u64,
    pub rps: f64,
    pub bytes_transferred: u64,
}

/// Latency percentiles in microseconds.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct LatencyPercentiles {
    pub p50_us: f64,
    pub p90_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub p99_99_us: f64,
    pub min_us: f64,
    pub max_us: f64,
    pub mean_us: f64,
    pub std_dev_us: f64,
}

impl From<&crate::metrics::TestSummary> for LatencyPercentiles {
    fn from(s: &crate::metrics::TestSummary) -> Self {
        Self {
            p50_us: s.p50_latency_ms * 1000.0,
            p90_us: s.p90_latency_ms * 1000.0,
            p95_us: s.p95_latency_ms * 1000.0,
            p99_us: s.p99_latency_ms * 1000.0,
            p99_99_us: s.p99_99_latency_ms * 1000.0,
            min_us: s.min_latency_ms * 1000.0,
            max_us: s.max_latency_ms * 1000.0,
            mean_us: s.average_latency_ms * 1000.0,
            std_dev_us: s.std_dev_latency_ms * 1000.0,
        }
    }
}

fn get_system_info() -> SystemInfo {
    SystemInfo {
        hostname: std::env::var("HOSTNAME")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .unwrap_or_else(|_| "unknown".to_string()),
        platform: std::env::consts::OS.to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    }
}

/// Evaluate the configured SLO thresholds against observed metrics.
///
/// Returns `None` when no thresholds are configured.
fn evaluate_slo(
    config: &crate::config::TestConfig,
    p95_ms: f64,
    p99_ms: f64,
    error_rate_percent: f64,
    rps: f64,
) -> Option<SloResult> {
    let mut checks = Vec::new();

    let mut push = |name: &str, observed: f64, threshold: f64, comparator: &str| {
        let passed = if comparator == ">=" {
            observed >= threshold
        } else {
            observed <= threshold
        };
        checks.push(SloCheck {
            name: name.to_string(),
            observed,
            threshold,
            comparator: comparator.to_string(),
            passed,
        });
    };

    if let Some(t) = config.slo_p95_ms {
        push("p95_latency_ms", p95_ms, t, "<=");
    }
    if let Some(t) = config.slo_p99_ms {
        push("p99_latency_ms", p99_ms, t, "<=");
    }
    if let Some(t) = config.slo_error_rate {
        push("error_rate_percent", error_rate_percent, t, "<=");
    }
    if let Some(t) = config.slo_min_rps {
        push("rps", rps, t, ">=");
    }

    if checks.is_empty() {
        None
    } else {
        Some(SloResult {
            passed: checks.iter().all(|c| c.passed),
            checks,
        })
    }
}

impl ReportArtifact {
    /// Build a ReportArtifact from an enriched TestSummary and TestConfig.
    ///
    /// The summary is borrowed because Python reuses the same `TestSummary` for
    /// persistence, HTML/Markdown/JUnit/CSV exports, and baseline comparison.
    /// Taking it by value would clone it at the PyO3 boundary (`TestSummary`
    /// does not implement `FromPyObject`), and `Option::take` would mutate a
    /// user-visible object. The section/timeline/histogram clones below are
    /// therefore intentional and happen once per report, not per load-test
    /// iteration.
    ///
    /// Latency values are converted from milliseconds to microseconds (x 1000.0).
    /// Status codes are mapped from `HashMap<u16, u64>` to `HashMap<String, u64>`.
    pub fn from_summary_and_config(
        summary: &crate::metrics::TestSummary,
        config: &crate::config::TestConfig,
    ) -> Self {
        let successful = (summary.total_requests).saturating_sub(summary.total_errors) as u64;
        let rps = if summary.duration_secs > 0.0 {
            summary.total_requests as f64 / summary.duration_secs
        } else {
            0.0
        };

        let error_breakdown: HashMap<String, u64> = summary
            .status_codes
            .iter()
            .map(|(&k, &v)| (k.to_string(), v))
            .collect();

        let error_rate_percent = if summary.total_requests > 0 {
            summary.total_errors as f64 / summary.total_requests as f64 * 100.0
        } else {
            0.0
        };

        let slo = evaluate_slo(
            config,
            summary.p95_latency_ms,
            summary.p99_latency_ms,
            error_rate_percent,
            rps,
        );
        ReportArtifact {
            metadata: ReportMetadata {
                timestamp: summary.timestamp.clone(),
                duration_secs: summary.duration_secs,
                target_url: config.url.clone(),
                stopped: summary.stopped,
                stop_reason: summary.stop_reason.clone(),
                cli_options: CliOptions {
                    method: config.method.clone(),
                    concurrency: config.concurrency,
                    timeout_secs: config.timeout_secs,
                    chaos: config.chaos,
                    chaos_rate: config.chaos_rate,
                    test_seed: config.test_seed,
                    scenario: config.scenario.clone(),
                    body: config.body.clone(),
                    headers: config.headers.clone(),
                    slo_p95_ms: config.slo_p95_ms,
                    slo_p99_ms: config.slo_p99_ms,
                    slo_error_rate: config.slo_error_rate,
                    slo_min_rps: config.slo_min_rps,
                },
                system_info: get_system_info(),
            },
            summary: ReportSummary {
                total_requests: summary.total_requests as u64,
                successful_requests: successful,
                failed_requests: summary.total_errors as u64,
                rps,
                bytes_transferred: summary.total_bytes_received,
            },
            latency_percentiles: LatencyPercentiles::from(summary),
            error_breakdown,
            avg_connection_latency_us: if summary.avg_connection_latency_us > 0.0 {
                Some(summary.avg_connection_latency_us)
            } else {
                None
            },
            quic: summary.quic.clone(),
            sse: summary.sse.clone(),
            websocket: summary.ws.clone(),
            grpc: summary.grpc.clone(),
            http3: summary.http3.clone(),
            graphql: summary.graphql.clone(),
            graphql_ws: summary.graphql_ws.clone(),
            soap: summary.soap.clone(),
            stomp: summary.stomp.clone(),
            database: summary.database.clone(),
            slo,
            timeline: summary.timeline.clone(),
            chaos: if summary.chaos_injected_total > 0 {
                Some(ChaosMetrics {
                    total_injected: summary.chaos_injected_total,
                    faults_by_type: summary.chaos_faults_by_type.clone(),
                })
            } else {
                None
            },
            latency_histogram: Some(summary.latency_histogram.clone()),
            system_metrics: summary
                .system_metrics
                .as_ref()
                .map(SystemMetricsDisplay::from),
            connection_pool: if summary.total_requests > 0 {
                Some(ConnectionPoolMetrics {
                    socket_creation_rate: 1.0 - summary.connection_reuse_ratio,
                    socket_reuse_rate: summary.connection_reuse_ratio,
                    dns_lookup_ms: summary.avg_dns_resolution_ms,
                })
            } else {
                None
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluate_slo_passes_when_all_thresholds_met() {
        let config = crate::config::TestConfig::builder("http://x".into())
            .slo_p95_ms(Some(50.0))
            .slo_error_rate(Some(0.1))
            .slo_min_rps(Some(100.0))
            .build();
        let result = evaluate_slo(&config, 40.0, 0.0, 0.05, 200.0).unwrap();
        assert!(result.passed);
        assert_eq!(result.checks.len(), 3);
        assert!(result.checks.iter().all(|c| c.passed));
    }

    #[test]
    fn evaluate_slo_fails_when_a_threshold_is_violated() {
        let config = crate::config::TestConfig::builder("http://x".into())
            .slo_p95_ms(Some(50.0))
            .build();
        let result = evaluate_slo(&config, 80.0, 0.0, 0.0, 0.0).unwrap();
        assert!(!result.passed);
        assert_eq!(result.checks[0].name, "p95_latency_ms");
        assert!(!result.checks[0].passed);
    }

    #[test]
    fn evaluate_slo_none_without_thresholds() {
        let config = crate::config::TestConfig::builder("http://x".into()).build();
        assert!(evaluate_slo(&config, 10.0, 10.0, 0.0, 10.0).is_none());
    }

    fn sample_artifact() -> ReportArtifact {
        let mut error_breakdown = HashMap::new();
        error_breakdown.insert("200".to_string(), 95);
        error_breakdown.insert("500".to_string(), 5);

        ReportArtifact {
            metadata: ReportMetadata {
                timestamp: "2026-08-28T10:30:00Z".to_string(),
                duration_secs: 30.0,
                target_url: "http://localhost:8080/api".to_string(),
                stopped: false,
                stop_reason: None,
                cli_options: CliOptions {
                    method: "GET".to_string(),
                    concurrency: 50,
                    timeout_secs: 10,
                    chaos: false,
                    chaos_rate: 0.1,
                    test_seed: 0,
                    scenario: None,
                    body: None,
                    headers: Some(vec![(
                        "Authorization".to_string(),
                        "Bearer tok".to_string(),
                    )]),
                    slo_p95_ms: None,
                    slo_p99_ms: None,
                    slo_error_rate: None,
                    slo_min_rps: None,
                },
                system_info: SystemInfo {
                    hostname: "test-host".to_string(),
                    platform: "linux".to_string(),
                    version: "0.5.0".to_string(),
                },
            },
            summary: ReportSummary {
                total_requests: 1000,
                successful_requests: 950,
                failed_requests: 50,
                rps: 33.33,
                bytes_transferred: 524288,
            },
            latency_percentiles: LatencyPercentiles {
                p50_us: 1500.0,
                p90_us: 3000.0,
                p95_us: 4500.0,
                p99_us: 9000.0,
                p99_99_us: 14000.0,
                min_us: 100.0,
                max_us: 15000.0,
                mean_us: 2200.0,
                std_dev_us: 3500.0,
            },
            error_breakdown,
            avg_connection_latency_us: None,
            quic: None,
            sse: None,
            websocket: None,
            grpc: None,
            http3: None,
            graphql: None,
            graphql_ws: None,
            soap: None,
            stomp: None,
            database: None,
            slo: None,
            timeline: None,
            chaos: None,
            latency_histogram: Some(std::collections::HashMap::new()),
            system_metrics: None,
            connection_pool: None,
        }
    }

    #[test]
    fn test_report_artifact_serialization_roundtrip() {
        let artifact = sample_artifact();
        let json = serde_json::to_string(&artifact).unwrap();
        let deserialized: ReportArtifact = serde_json::from_str(&json).unwrap();

        assert_eq!(
            artifact.metadata.target_url,
            deserialized.metadata.target_url
        );
        assert_eq!(
            artifact.summary.total_requests,
            deserialized.summary.total_requests
        );
        assert_eq!(
            artifact.latency_percentiles.p50_us,
            deserialized.latency_percentiles.p50_us
        );
        assert_eq!(
            artifact.error_breakdown.get("200"),
            deserialized.error_breakdown.get("200")
        );
    }

    #[test]
    fn test_report_artifact_json_structure() {
        let artifact = sample_artifact();
        let json = serde_json::to_value(&artifact).unwrap();

        assert!(json.get("metadata").is_some());
        assert!(json.get("summary").is_some());
        assert!(json.get("latency_percentiles").is_some());
        assert!(json.get("error_breakdown").is_some());

        // Metadata fields
        assert!(json["metadata"]["timestamp"].is_string());
        assert!(json["metadata"]["duration_secs"].is_f64());
        assert!(json["metadata"]["target_url"].is_string());
        assert!(json["metadata"]["cli_options"].is_object());
        assert!(json["metadata"]["system_info"].is_object());

        // Summary fields
        assert!(json["summary"]["total_requests"].is_u64());
        assert!(json["summary"]["successful_requests"].is_u64());
        assert!(json["summary"]["failed_requests"].is_u64());
        assert!(json["summary"]["rps"].is_f64());
        assert!(json["summary"]["bytes_transferred"].is_u64());

        // Latency fields
        assert!(json["latency_percentiles"]["p50_us"].is_f64());
        assert!(json["latency_percentiles"]["p99_us"].is_f64());

        // Latency histogram
        assert!(json.get("latency_histogram").is_some());
        assert!(json["latency_histogram"].is_object());
    }

    #[test]
    fn test_websocket_field_skipped_when_none() {
        let artifact = sample_artifact();
        let json = serde_json::to_value(&artifact).unwrap();
        assert!(json.get("websocket").is_none());
    }

    #[test]
    fn test_websocket_field_serializes_when_present() {
        let mut artifact = sample_artifact();
        artifact.websocket = Some(crate::metrics::WebsocketMetrics {
            pings_sent_total: 4,
            pings_received_total: 2,
            pongs_solicited_total: 4,
            pongs_unsolicited_total: 1,
            backpressure_max_bytes: 8192,
            backpressure_mean_bytes: 1024.0,
            backpressure_threshold_breaches: 3,
        });

        let json = serde_json::to_value(&artifact).unwrap();
        let ws = &json["websocket"];
        assert_eq!(ws["pings_sent_total"], 4);
        assert_eq!(ws["backpressure_max_bytes"], 8192);
        assert_eq!(ws["backpressure_threshold_breaches"], 3);
        assert!((ws["backpressure_mean_bytes"].as_f64().unwrap() - 1024.0).abs() < 1e-6);

        let s = serde_json::to_string(&artifact).unwrap();
        let back: ReportArtifact = serde_json::from_str(&s).unwrap();
        assert_eq!(back.websocket.unwrap().pongs_unsolicited_total, 1);
    }

    #[test]
    fn test_grpc_field_skipped_when_none() {
        let artifact = sample_artifact();
        let json = serde_json::to_value(&artifact).unwrap();
        assert!(json.get("grpc").is_none());
    }

    #[test]
    fn top_level_key_set_matches_python_contract() {
        // Must match ReportArtifactDict in src/strobengine/report_schema.py:
        // optional blocks serialize only when present (skip_serializing_if),
        // never as null.
        let required: &[&str] = &[
            "metadata",
            "summary",
            "latency_percentiles",
            "latency_histogram",
            "error_breakdown",
        ];
        let optional: &[&str] = &[
            "avg_connection_latency_us",
            "quic",
            "sse",
            "websocket",
            "grpc",
            "http3",
            "graphql",
            "graphql_ws",
            "soap",
            "stomp",
            "database",
            "slo",
            "timeline",
            "chaos_faults",
            "system_metrics",
            "connection_pool",
        ];

        let value = serde_json::to_value(sample_artifact()).unwrap();
        let keys: std::collections::BTreeSet<String> =
            value.as_object().unwrap().keys().cloned().collect();
        let expected: std::collections::BTreeSet<String> =
            required.iter().map(|s| s.to_string()).collect();
        assert_eq!(
            keys, expected,
            "all-None artifact must only carry the required keys"
        );

        let mut full = sample_artifact();
        full.avg_connection_latency_us = Some(850.0);
        full.quic = Some(crate::metrics::QuicMetrics::default());
        full.sse = Some(crate::metrics::SseMetrics::default());
        full.websocket = Some(crate::metrics::WebsocketMetrics::default());
        full.grpc = Some(crate::metrics::GrpcMetrics::default());
        full.http3 = Some(crate::metrics::Http3Metrics::default());
        full.graphql = Some(crate::metrics::GraphqlMetrics::default());
        full.graphql_ws = Some(crate::metrics::GraphqlWsMetrics::default());
        full.soap = Some(crate::metrics::SoapMetrics::default());
        full.stomp = Some(crate::metrics::StompMetrics::default());
        full.database = Some(crate::metrics::DatabaseMetrics::default());
        full.slo = Some(SloResult {
            passed: true,
            checks: Vec::new(),
        });
        full.timeline = Some(crate::metrics::Timeline {
            interval_ms: 1000,
            samples: Vec::new(),
        });
        full.chaos = Some(ChaosMetrics {
            total_injected: 1,
            faults_by_type: std::collections::HashMap::new(),
        });
        full.system_metrics = Some(SystemMetricsDisplay {
            summary: SystemSummaryDisplay {
                peak_cpu_percent: 0.0,
                avg_cpu_percent: 0.0,
                peak_memory_mb: 0.0,
                avg_memory_mb: 0.0,
                peak_threads: 1,
            },
            samples: Vec::new(),
        });
        full.connection_pool = Some(ConnectionPoolMetrics {
            socket_creation_rate: 0.0,
            socket_reuse_rate: 1.0,
            dns_lookup_ms: 1.0,
        });

        let value = serde_json::to_value(&full).unwrap();
        let keys: std::collections::BTreeSet<String> =
            value.as_object().unwrap().keys().cloned().collect();
        let expected: std::collections::BTreeSet<String> = required
            .iter()
            .chain(optional.iter())
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            keys, expected,
            "all-present artifact must carry every schema key"
        );
    }

    #[test]
    fn test_grpc_field_serializes_when_present() {
        let mut artifact = sample_artifact();
        artifact.grpc = Some(crate::metrics::GrpcMetrics {
            active_streams_peak: 6,
            concurrency_utilization_peak: 0.06,
            concurrency_utilization_mean: 0.05,
            window_exhaustion_events_total: 3,
            window_stall_duration_ms_total: 4.5,
            send_capacity_min_bytes: 32768,
        });

        let json = serde_json::to_value(&artifact).unwrap();
        let g = &json["grpc"];
        assert_eq!(g["active_streams_peak"], 6);
        assert_eq!(g["window_exhaustion_events_total"], 3);
        assert_eq!(g["send_capacity_min_bytes"], 32768);
        assert!((g["concurrency_utilization_mean"].as_f64().unwrap() - 0.05).abs() < 1e-9);
        assert!((g["window_stall_duration_ms_total"].as_f64().unwrap() - 4.5).abs() < 1e-9);

        let s = serde_json::to_string(&artifact).unwrap();
        let back: ReportArtifact = serde_json::from_str(&s).unwrap();
        assert_eq!(back.grpc.unwrap().active_streams_peak, 6);
    }

    #[test]
    fn test_http3_field_skipped_when_none() {
        let artifact = sample_artifact();
        let json = serde_json::to_value(&artifact).unwrap();
        assert!(json.get("http3").is_none());
    }

    #[test]
    fn test_http3_field_serializes_when_present() {
        let mut artifact = sample_artifact();
        artifact.http3 = Some(crate::metrics::Http3Metrics {
            cwnd_bytes_current: 4000,
            cwnd_bytes_min: 1000,
            cwnd_bytes_max: 8000,
            cwnd_bytes_mean: 3500.0,
            migrations_attempted_total: 4,
            migrations_successful_total: 3,
            migration_success_rate: 0.75,
        });

        let json = serde_json::to_value(&artifact).unwrap();
        let h = &json["http3"];
        assert_eq!(h["cwnd_bytes_max"], 8000);
        assert_eq!(h["migrations_attempted_total"], 4);
        assert_eq!(h["migrations_successful_total"], 3);
        assert!((h["cwnd_bytes_mean"].as_f64().unwrap() - 3500.0).abs() < 1e-9);
        assert!((h["migration_success_rate"].as_f64().unwrap() - 0.75).abs() < 1e-9);

        let s = serde_json::to_string(&artifact).unwrap();
        let back: ReportArtifact = serde_json::from_str(&s).unwrap();
        assert_eq!(back.http3.unwrap().cwnd_bytes_min, 1000);
    }

    #[test]
    fn test_latency_percentiles_values() {
        let lp = LatencyPercentiles {
            p50_us: 1500.0,
            p90_us: 3000.0,
            p95_us: 4500.0,
            p99_us: 9000.0,
            p99_99_us: 14000.0,
            min_us: 100.0,
            max_us: 15000.0,
            mean_us: 2200.0,
            std_dev_us: 3500.0,
        };
        let json = serde_json::to_value(&lp).unwrap();
        assert_eq!(json["p50_us"], 1500.0);
        assert_eq!(json["p90_us"], 3000.0);
        assert_eq!(json["p95_us"], 4500.0);
        assert_eq!(json["p99_us"], 9000.0);
        assert_eq!(json["p99_99_us"], 14000.0);
        assert_eq!(json["min_us"], 100.0);
        assert_eq!(json["max_us"], 15000.0);
        assert_eq!(json["mean_us"], 2200.0);
        assert_eq!(json["std_dev_us"], 3500.0);
    }

    #[test]
    fn test_error_breakdown_from_status_codes() {
        let mut breakdown = HashMap::new();
        breakdown.insert("200".to_string(), 90);
        breakdown.insert("404".to_string(), 7);
        breakdown.insert("500".to_string(), 3);

        let json = serde_json::to_value(&breakdown).unwrap();
        assert_eq!(json["200"], 90);
        assert_eq!(json["404"], 7);
        assert_eq!(json["500"], 3);
    }

    #[test]
    fn test_report_artifact_pretty_json() {
        let artifact = sample_artifact();
        let json = serde_json::to_string_pretty(&artifact).unwrap();

        assert!(json.contains("\"metadata\""));
        assert!(json.contains("\"latency_percentiles\""));
        assert!(json.contains("1500"));
        // Pretty-printed should have newlines
        assert!(json.contains('\n'));
    }

    #[test]
    fn test_empty_error_breakdown() {
        let mut artifact = sample_artifact();
        artifact.error_breakdown = HashMap::new();

        let json = serde_json::to_value(&artifact).unwrap();
        assert!(json["error_breakdown"].as_object().unwrap().is_empty());
    }

    #[test]
    fn test_optional_cli_options() {
        let mut artifact = sample_artifact();
        artifact.metadata.cli_options.body = Some(r#"{"key":"val"}"#.to_string());
        artifact.metadata.cli_options.headers = None;

        let json_str = serde_json::to_string(&artifact).unwrap();
        let deserialized: ReportArtifact = serde_json::from_str(&json_str).unwrap();

        assert_eq!(
            deserialized.metadata.cli_options.body,
            Some(r#"{"key":"val"}"#.to_string())
        );
        assert!(deserialized.metadata.cli_options.headers.is_none());
    }

    #[test]
    fn test_from_summary_and_config() {
        use crate::config::{SoapVersion, StompAck, StompMode, TestConfig, WsMode};
        use crate::metrics::TestSummary;

        let mut status_codes = std::collections::HashMap::new();
        status_codes.insert(200, 95u64);
        status_codes.insert(500, 5u64);

        let summary = TestSummary {
            url: "http://localhost:8080".to_string(),
            total_requests: 100,
            total_errors: 5,
            average_latency_ms: 12.5,
            p95_latency_ms: 25.0,
            p99_latency_ms: 50.0,
            min_latency_ms: 1.0,
            p50_latency_ms: 10.0,
            p90_latency_ms: 20.0,
            max_latency_ms: 100.0,
            total_bytes_received: 1024,
            duration_secs: 10.0,
            workers: 5,
            timestamp: "2026-08-28T10:00:00Z".to_string(),
            raw_command: None,
            stopped: false,
            stop_reason: None,
            status_codes,
            avg_e2e_latency_us: 0.0,
            avg_connection_latency_us: 0.0,
            quic: None,
            sse: None,
            ws: None,
            grpc: None,
            http3: None,
            graphql: None,
            graphql_ws: None,
            soap: None,
            stomp: None,
            database: None,
            timeline: None,
            chaos_injected_total: 0,
            chaos_faults_by_type: std::collections::HashMap::new(),
            std_dev_latency_ms: 0.0,
            p99_99_latency_ms: 0.0,
            latency_histogram: std::collections::HashMap::new(),
            system_metrics: None,
            connection_reuse_ratio: 0.0,
            avg_dns_resolution_ms: 0.0,
        };

        let config = TestConfig::new(
            "http://localhost:8080".into(),
            10,
            10,
            10,
            false,
            0.1,
            false,
            "GET",
            None,
            None,
            None,
            WsMode::Handshake,
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            false,
            1000u64,
            1_048_576u64,
            0.8f32,
            false,
            false,
            50u64,
            None,
            None,
            None,
            None,
            1000u64,
            false,
            None,
            SoapVersion::Soap11,
            None,
            None,
            StompMode::Produce,
            StompAck::Auto,
            false,
            None,
            None,
            None,
            false,
            None,
            None,
            0,
            5,
            None,
        )
        .unwrap();

        let artifact = ReportArtifact::from_summary_and_config(&summary, &config);

        assert_eq!(artifact.summary.total_requests, 100);
        assert_eq!(artifact.summary.successful_requests, 95);
        assert_eq!(artifact.summary.failed_requests, 5);
        assert!((artifact.summary.rps - 10.0).abs() < 0.01);
        assert_eq!(artifact.latency_percentiles.p50_us, 10000.0);
        assert_eq!(artifact.latency_percentiles.p99_us, 50000.0);
        assert_eq!(artifact.latency_percentiles.min_us, 1000.0);
        assert_eq!(artifact.latency_percentiles.max_us, 100000.0);
        assert_eq!(artifact.error_breakdown.get("200"), Some(&95));
        assert_eq!(artifact.error_breakdown.get("500"), Some(&5));
        assert_eq!(artifact.metadata.target_url, "http://localhost:8080");
        assert_eq!(artifact.metadata.cli_options.method, "GET");
        assert_eq!(artifact.metadata.cli_options.concurrency, 10);
        assert_eq!(artifact.metadata.cli_options.test_seed, 0);
        assert!(!artifact.metadata.cli_options.chaos);
        assert!(artifact.latency_histogram.is_some());
        assert!(artifact.latency_histogram.unwrap().is_empty());
    }

    #[test]
    fn system_metrics_serializes_to_display_shape() {
        use crate::config::{SoapVersion, StompAck, StompMode, TestConfig, WsMode};
        use crate::metrics::TestSummary;
        use crate::metrics::system::{ResourceSample, SystemMetrics};

        let mut status_codes = std::collections::HashMap::new();
        status_codes.insert(200, 100u64);

        let system_metrics = SystemMetrics::from_samples(&[
            ResourceSample {
                timestamp_us: 1_000_000,
                cpu_usage_percent: 45.0,
                memory_rss_bytes: 67_633_152, // 64.5 MiB
                thread_count: 4,
                open_fds: None,
            },
            ResourceSample {
                timestamp_us: 1_500_000,
                cpu_usage_percent: 20.0,
                memory_rss_bytes: 33_554_432, // 32 MiB
                thread_count: 8,
                open_fds: None,
            },
        ]);

        let summary = TestSummary {
            url: "http://localhost:8080".to_string(),
            total_requests: 100,
            total_errors: 0,
            average_latency_ms: 12.5,
            p95_latency_ms: 25.0,
            p99_latency_ms: 50.0,
            min_latency_ms: 1.0,
            p50_latency_ms: 10.0,
            p90_latency_ms: 20.0,
            max_latency_ms: 100.0,
            total_bytes_received: 1024,
            duration_secs: 10.0,
            workers: 5,
            timestamp: "2026-08-28T10:00:00Z".to_string(),
            raw_command: None,
            stopped: false,
            stop_reason: None,
            status_codes,
            avg_e2e_latency_us: 0.0,
            avg_connection_latency_us: 0.0,
            quic: None,
            sse: None,
            ws: None,
            grpc: None,
            http3: None,
            graphql: None,
            graphql_ws: None,
            soap: None,
            stomp: None,
            database: None,
            timeline: None,
            chaos_injected_total: 0,
            chaos_faults_by_type: std::collections::HashMap::new(),
            std_dev_latency_ms: 0.0,
            p99_99_latency_ms: 0.0,
            latency_histogram: std::collections::HashMap::new(),
            system_metrics: Some(system_metrics),
            connection_reuse_ratio: 0.0,
            avg_dns_resolution_ms: 0.0,
        };

        let config = TestConfig::new(
            "http://localhost:8080".into(),
            10,
            10,
            10,
            false,
            0.1,
            false,
            "GET",
            None,
            None,
            None,
            WsMode::Handshake,
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            false,
            1000u64,
            1_048_576u64,
            0.8f32,
            false,
            false,
            50u64,
            None,
            None,
            None,
            None,
            1000u64,
            false,
            None,
            SoapVersion::Soap11,
            None,
            None,
            StompMode::Produce,
            StompAck::Auto,
            false,
            None,
            None,
            None,
            false,
            None,
            None,
            0,
            5,
            None,
        )
        .unwrap();

        let artifact = ReportArtifact::from_summary_and_config(&summary, &config);
        let value = serde_json::to_value(&artifact).expect("artifact serializes");
        let sm = &value["system_metrics"];

        // Documented display shape (docs/reports.md): summary + samples.
        assert_eq!(sm["summary"]["peak_cpu_percent"], 45.0);
        assert_eq!(sm["summary"]["avg_cpu_percent"], 32.5);
        assert_eq!(sm["summary"]["peak_memory_mb"], 64.5);
        assert_eq!(sm["summary"]["avg_memory_mb"], 48.3);
        assert_eq!(sm["summary"]["peak_threads"], 8);

        assert_eq!(sm["samples"].as_array().map(Vec::len), Some(2));
        assert_eq!(sm["samples"][0]["elapsed_sec"], 1.0);
        assert_eq!(sm["samples"][0]["cpu_percent"], 45.0);
        assert_eq!(sm["samples"][0]["memory_mb"], 64.5);
        assert_eq!(sm["samples"][0]["threads"], 4);
        assert_eq!(sm["samples"][1]["elapsed_sec"], 1.5);
        assert_eq!(sm["samples"][1]["cpu_percent"], 20.0);
        assert_eq!(sm["samples"][1]["memory_mb"], 32.0);
        assert_eq!(sm["samples"][1]["threads"], 8);

        // The raw flat SystemMetrics shape must never leak into the artifact.
        assert!(sm.get("time_series").is_none());
        assert!(sm.get("peak_cpu_percent").is_none());
        assert!(sm["summary"].get("peak_memory_rss_bytes").is_none());
    }
}
