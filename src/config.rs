use std::time::Duration;

use crate::chaos::DEFAULT_CHAOS_RATE;
use pyo3::prelude::*;

// Keep in sync with MAX_CONCURRENCY in src/strobengine/constants.py.
pub const MAX_CONCURRENCY: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[pyclass(from_py_object)]
pub enum WsMode {
    #[default]
    Handshake,
    PingPong,
    Stream,
}

#[pymethods]
impl WsMode {
    #[staticmethod]
    fn handshake() -> Self {
        Self::Handshake
    }

    #[staticmethod]
    fn ping_pong() -> Self {
        Self::PingPong
    }

    #[staticmethod]
    fn stream() -> Self {
        Self::Stream
    }
}

/// SOAP protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[pyclass(from_py_object)]
pub enum SoapVersion {
    #[default]
    Soap11,
    Soap12,
}

#[pymethods]
impl SoapVersion {
    #[staticmethod]
    fn soap11() -> Self {
        Self::Soap11
    }

    #[staticmethod]
    fn soap12() -> Self {
        Self::Soap12
    }
}

impl SoapVersion {
    /// Wire label used in metrics and reports (`"1.1"` / `"1.2"`).
    pub fn as_str(self) -> &'static str {
        match self {
            SoapVersion::Soap11 => "1.1",
            SoapVersion::Soap12 => "1.2",
        }
    }
}

/// STOMP (JMS broker) benchmarking mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[pyclass(from_py_object)]
pub enum StompMode {
    /// Publish messages to a destination (`SEND` per iteration).
    #[default]
    Produce,
    /// Subscribe to a destination and drain messages (`SUBSCRIBE` + `MESSAGE`).
    Consume,
}

#[pymethods]
impl StompMode {
    #[staticmethod]
    fn produce() -> Self {
        Self::Produce
    }

    #[staticmethod]
    fn consume() -> Self {
        Self::Consume
    }
}

impl StompMode {
    /// Wire label used in metrics and reports (`"produce"` / `"consume"`).
    pub fn as_str(self) -> &'static str {
        match self {
            StompMode::Produce => "produce",
            StompMode::Consume => "consume",
        }
    }
}

/// STOMP acknowledgement mode used when subscribing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[pyclass(from_py_object)]
pub enum StompAck {
    /// Broker considers messages acknowledged on delivery (`auto`).
    #[default]
    Auto,
    /// Client acknowledges cumulatively (`client`).
    Client,
    /// Client acknowledges each message individually (`client-individual`).
    ClientIndividual,
}

#[pymethods]
impl StompAck {
    #[staticmethod]
    fn auto() -> Self {
        Self::Auto
    }

    #[staticmethod]
    fn client() -> Self {
        Self::Client
    }

    #[staticmethod]
    fn client_individual() -> Self {
        Self::ClientIndividual
    }
}

impl StompAck {
    /// STOMP `ack` header value for the `SUBSCRIBE` frame.
    pub fn as_str(self) -> &'static str {
        match self {
            StompAck::Auto => "auto",
            StompAck::Client => "client",
            StompAck::ClientIndividual => "client-individual",
        }
    }
}

#[pyclass(from_py_object)]
#[derive(Clone)]
pub struct TestConfig {
    #[pyo3(get, set)]
    pub url: String,
    #[pyo3(get, set)]
    pub concurrency: usize,
    #[pyo3(get, set)]
    pub duration_secs: u64,
    #[pyo3(get, set)]
    pub timeout_secs: u64,
    #[pyo3(get, set)]
    pub grace_period_secs: u64,
    #[pyo3(get, set)]
    pub chaos: bool,
    #[pyo3(get, set)]
    pub chaos_rate: f32,
    #[pyo3(get, set)]
    pub test_seed: u64,
    #[pyo3(get, set)]
    pub scenario: Option<String>,
    #[pyo3(get, set)]
    pub no_progress: bool,
    #[pyo3(get, set)]
    pub method: String,
    #[pyo3(get, set)]
    pub body: Option<String>,
    #[pyo3(get, set)]
    pub form: Option<Vec<(String, String)>>,
    #[pyo3(get, set)]
    pub headers: Option<Vec<(String, String)>>,
    #[pyo3(get, set)]
    pub ws_mode: WsMode,
    #[pyo3(get, set)]
    pub ws_payload: Option<String>,
    #[pyo3(get, set)]
    pub grpc_service: Option<String>,
    #[pyo3(get, set)]
    pub grpc_method: Option<String>,
    #[pyo3(get, set)]
    pub grpc_payload: Option<String>,
    #[pyo3(get, set)]
    pub grpc_deadline_ms: Option<u64>,
    #[pyo3(get, set)]
    pub proto_path: Option<String>,
    #[pyo3(get, set)]
    pub grpc_use_reflection: bool,
    #[pyo3(get, set)]
    pub ws_persistent: bool,
    #[pyo3(get, set)]
    pub ws_keepalive_secs: Option<u64>,
    #[pyo3(get, set)]
    pub ws_max_messages: Option<u64>,
    #[pyo3(get, set)]
    pub ws_role: Option<String>,
    #[pyo3(get, set)]
    pub ws_publish_interval_ms: Option<u64>,
    #[pyo3(get, set)]
    pub ws_subscribers: Option<usize>,
    #[pyo3(get, set)]
    pub http3_enabled: bool,
    #[pyo3(get, set)]
    pub quic_zero_rtt: bool,
    #[pyo3(get, set)]
    pub quic_max_idle_timeout_ms: Option<u64>,
    #[pyo3(get, set)]
    pub sse_enabled: bool,
    #[pyo3(get, set)]
    pub sse_max_events: Option<u64>,
    #[pyo3(get, set)]
    pub graphql_query: Option<String>,
    #[pyo3(get, set)]
    pub graphql_variables: Option<String>,
    #[pyo3(get, set)]
    pub graphql_operation_name: Option<String>,
    #[pyo3(get, set)]
    pub output_dir: Option<String>,
    #[pyo3(get, set)]
    pub no_save: bool,
    #[pyo3(get, set)]
    pub sys_sample_interval: u64,
    #[pyo3(get, set)]
    pub ws_max_buffer_bytes: u64,
    #[pyo3(get, set)]
    pub ws_backpressure_warn_ratio: f32,
    #[pyo3(get, set)]
    pub grpc_h2_multiplex: bool,
    #[pyo3(get, set)]
    pub http3_migrate: bool,
    #[pyo3(get, set)]
    pub http3_migrate_every: u64,
    #[pyo3(get, set)]
    pub slo_p95_ms: Option<f64>,
    #[pyo3(get, set)]
    pub slo_p99_ms: Option<f64>,
    #[pyo3(get, set)]
    pub slo_error_rate: Option<f64>,
    #[pyo3(get, set)]
    pub slo_min_rps: Option<f64>,
    #[pyo3(get, set)]
    pub timeline_interval_ms: u64,
    #[pyo3(get, set)]
    pub soap_enabled: bool,
    #[pyo3(get, set)]
    pub soap_action: Option<String>,
    #[pyo3(get, set)]
    pub soap_version: SoapVersion,
    #[pyo3(get, set)]
    pub stomp_destination: Option<String>,
    #[pyo3(get, set)]
    pub stomp_message: Option<String>,
    #[pyo3(get, set)]
    pub stomp_mode: StompMode,
    #[pyo3(get, set)]
    pub stomp_ack: StompAck,
    #[pyo3(get, set)]
    pub stomp_receipt: bool,
    #[pyo3(get, set)]
    pub stomp_headers: Option<Vec<(String, String)>>,
    #[pyo3(get, set)]
    pub db_query: Option<String>,
    #[pyo3(get, set)]
    pub db_pool_size: Option<usize>,
    #[pyo3(get, set)]
    pub db_fetch: bool,
    #[pyo3(get, set)]
    pub db_max_rows: Option<u64>,
    #[pyo3(get, set)]
    pub db_params: Option<Vec<String>>,
}

#[pymethods]
impl TestConfig {
    #[new]
    #[pyo3(signature = (
        url,
        concurrency=10,
        duration_secs=10,
        timeout_secs=10,
        chaos=false,
        chaos_rate=DEFAULT_CHAOS_RATE,
        no_progress=false,
        method="GET",
        body=None,
        form=None,
        headers=None,
        ws_mode=WsMode::Handshake,
        ws_payload=None,
        grpc_service=None,
        grpc_method=None,
        grpc_payload=None,
        grpc_deadline_ms=None,
        proto_path=None,
        grpc_use_reflection=false,
        ws_persistent=false,
        ws_keepalive_secs=None,
        ws_max_messages=None,
        ws_role=None,
        ws_publish_interval_ms=None,
        ws_subscribers=None,
        http3_enabled=false,
        quic_zero_rtt=false,
        quic_max_idle_timeout_ms=None,
        sse_enabled=false,
        sse_max_events=None,
        graphql_query=None,
        graphql_variables=None,
        graphql_operation_name=None,
        output_dir=None,
        no_save=false,
        sys_sample_interval=1000u64,
        ws_max_buffer_bytes=1048576u64,
        ws_backpressure_warn_ratio=0.8f32,
        grpc_h2_multiplex=false,
        http3_migrate=false,
        http3_migrate_every=50u64,
        slo_p95_ms=None,
        slo_p99_ms=None,
        slo_error_rate=None,
        slo_min_rps=None,
        timeline_interval_ms=1000u64,
        soap_enabled=false,
        soap_action=None,
        soap_version=SoapVersion::Soap11,
        stomp_destination=None,
        stomp_message=None,
        stomp_mode=StompMode::Produce,
        stomp_ack=StompAck::Auto,
        stomp_receipt=false,
        stomp_headers=None,
        db_query=None,
        db_pool_size=None,
        db_fetch=false,
        db_max_rows=None,
        db_params=None,
        test_seed=0u64,
        grace_period_secs=5u64,
        scenario=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        url: String,
        concurrency: usize,
        duration_secs: u64,
        timeout_secs: u64,
        chaos: bool,
        chaos_rate: f32,
        no_progress: bool,
        method: &str,
        body: Option<String>,
        form: Option<Vec<(String, String)>>,
        headers: Option<Vec<(String, String)>>,
        ws_mode: WsMode,
        ws_payload: Option<String>,
        grpc_service: Option<String>,
        grpc_method: Option<String>,
        grpc_payload: Option<String>,
        grpc_deadline_ms: Option<u64>,
        proto_path: Option<String>,
        grpc_use_reflection: bool,
        ws_persistent: bool,
        ws_keepalive_secs: Option<u64>,
        ws_max_messages: Option<u64>,
        ws_role: Option<String>,
        ws_publish_interval_ms: Option<u64>,
        ws_subscribers: Option<usize>,
        http3_enabled: bool,
        quic_zero_rtt: bool,
        quic_max_idle_timeout_ms: Option<u64>,
        sse_enabled: bool,
        sse_max_events: Option<u64>,
        graphql_query: Option<String>,
        graphql_variables: Option<String>,
        graphql_operation_name: Option<String>,
        output_dir: Option<String>,
        no_save: bool,
        sys_sample_interval: u64,
        ws_max_buffer_bytes: u64,
        ws_backpressure_warn_ratio: f32,
        grpc_h2_multiplex: bool,
        http3_migrate: bool,
        http3_migrate_every: u64,
        slo_p95_ms: Option<f64>,
        slo_p99_ms: Option<f64>,
        slo_error_rate: Option<f64>,
        slo_min_rps: Option<f64>,
        timeline_interval_ms: u64,
        soap_enabled: bool,
        soap_action: Option<String>,
        soap_version: SoapVersion,
        stomp_destination: Option<String>,
        stomp_message: Option<String>,
        stomp_mode: StompMode,
        stomp_ack: StompAck,
        stomp_receipt: bool,
        stomp_headers: Option<Vec<(String, String)>>,
        db_query: Option<String>,
        db_pool_size: Option<usize>,
        db_fetch: bool,
        db_max_rows: Option<u64>,
        db_params: Option<Vec<String>>,
        test_seed: u64,
        grace_period_secs: u64,
        scenario: Option<String>,
    ) -> PyResult<Self> {
        let config = Self {
            url,
            concurrency,
            duration_secs,
            timeout_secs,
            chaos,
            chaos_rate,
            no_progress,
            method: method.to_string(),
            body,
            form,
            headers,
            ws_mode,
            ws_payload,
            grpc_service,
            grpc_method,
            grpc_payload,
            grpc_deadline_ms,
            proto_path,
            grpc_use_reflection,
            ws_persistent,
            ws_keepalive_secs,
            ws_max_messages,
            ws_role,
            ws_publish_interval_ms,
            ws_subscribers,
            http3_enabled,
            quic_zero_rtt,
            quic_max_idle_timeout_ms,
            sse_enabled,
            sse_max_events,
            graphql_query,
            graphql_variables,
            graphql_operation_name,
            output_dir,
            no_save,
            sys_sample_interval,
            ws_max_buffer_bytes,
            ws_backpressure_warn_ratio,
            grpc_h2_multiplex,
            http3_migrate,
            http3_migrate_every,
            slo_p95_ms,
            slo_p99_ms,
            slo_error_rate,
            slo_min_rps,
            timeline_interval_ms,
            soap_enabled,
            soap_action,
            soap_version,
            stomp_destination,
            stomp_message,
            stomp_mode,
            stomp_ack,
            stomp_receipt,
            stomp_headers,
            db_query,
            db_pool_size,
            db_fetch,
            db_max_rows,
            db_params,
            test_seed,
            scenario,
            grace_period_secs,
        };
        config.validate()?;
        Ok(config)
    }
}

impl TestConfig {
    /// Validate config invariants at the Python FFI boundary. Callers from
    /// Rust-internal factories (builder paths) are responsible for their own
    /// checks; this guards values arriving from Python before any run starts.
    fn validate(&self) -> PyResult<()> {
        if !(1..=MAX_CONCURRENCY).contains(&self.concurrency) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "concurrency must be between 1 and 10000",
            ));
        }
        // Range check rejects NaN as well (all comparisons false).
        if !(0.0..=1.0).contains(&self.chaos_rate) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "chaos_rate must be between 0.0 and 1.0",
            ));
        }
        if let Some(query) = self.graphql_query.as_deref() {
            if query.trim().is_empty() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "graphql_query must not be empty",
                ));
            }
            if self.body.is_some() || self.form.is_some() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "graphql_query cannot be combined with body or form",
                ));
            }
        } else if self.graphql_variables.is_some() || self.graphql_operation_name.is_some() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "graphql_variables/graphql_operation_name require graphql_query",
            ));
        }
        if let Some(vars) = self.graphql_variables.as_deref() {
            match serde_json::from_str::<serde_json::Value>(vars) {
                Ok(serde_json::Value::Object(_)) => {}
                Ok(_) => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "graphql_variables must be a JSON object",
                    ));
                }
                Err(e) => {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "graphql_variables is not valid JSON: {e}"
                    )));
                }
            }
        }
        if self.soap_enabled {
            if self.graphql_query.is_some() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "soap_enabled cannot be combined with graphql_query",
                ));
            }
            if self.form.is_some() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "soap_enabled cannot be combined with form",
                ));
            }
            match self.body.as_deref() {
                Some(body) if !body.trim().is_empty() => {}
                _ => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "soap_enabled requires an XML envelope in body",
                    ));
                }
            }
        }
        if self.url.starts_with("stomp://") || self.url.starts_with("stomps://") {
            match self.stomp_destination.as_deref() {
                Some(d) if !d.trim().is_empty() => {}
                _ => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "stomp:// URLs require stomp_destination",
                    ));
                }
            }
            if self.stomp_receipt && self.stomp_mode == StompMode::Consume {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "stomp_receipt applies to stomp_mode=produce only",
                ));
            }
        }
        if self.url.starts_with("postgres://")
            || self.url.starts_with("postgresql://")
            || self.url.starts_with("mysql://")
            || self.url.starts_with("mariadb://")
            || self.url.starts_with("sqlite:")
        {
            match self.db_query.as_deref() {
                Some(q) if !q.trim().is_empty() => {}
                _ => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "database URLs require a non-empty db_query",
                    ));
                }
            }
            if self.db_pool_size == Some(0) {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "db_pool_size must be at least 1",
                ));
            }
        }
        for (name, value) in [
            ("slo_p95_ms", self.slo_p95_ms),
            ("slo_p99_ms", self.slo_p99_ms),
            ("slo_min_rps", self.slo_min_rps),
        ] {
            if let Some(v) = value
                && (!v.is_finite() || v < 0.0)
            {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "{name} must be a non-negative number"
                )));
            }
        }
        if let Some(rate) = self.slo_error_rate
            && (!rate.is_finite() || !(0.0..=100.0).contains(&rate))
        {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "slo_error_rate must be between 0 and 100 (percent)",
            ));
        }
        Ok(())
    }

    /// Create a builder for programmatic construction (tests, internal factories).
    pub fn builder(url: String) -> TestConfigBuilder {
        TestConfigBuilder::new(url)
    }

    /// Minimal config for protocol detection (used by `run_load_profiles`).
    pub fn for_protocol_detection(
        url: String,
        concurrency: usize,
        duration_secs: u64,
        timeout_secs: u64,
    ) -> Self {
        Self::builder(url)
            .concurrency(concurrency)
            .duration_secs(duration_secs)
            .timeout_secs(timeout_secs)
            .build()
    }
}

/// Builder for `TestConfig` with sane defaults. Used for Rust-internal
/// construction (tests, `for_protocol_detection`) — not exposed to Python.
pub struct TestConfigBuilder {
    url: String,
    concurrency: usize,
    duration_secs: u64,
    timeout_secs: u64,
    grace_period_secs: u64,
    chaos: bool,
    chaos_rate: f32,
    test_seed: u64,
    scenario: Option<String>,
    no_progress: bool,
    method: String,
    body: Option<String>,
    form: Option<Vec<(String, String)>>,
    headers: Option<Vec<(String, String)>>,
    ws_mode: WsMode,
    ws_payload: Option<String>,
    ws_persistent: bool,
    ws_keepalive_secs: Option<u64>,
    ws_max_messages: Option<u64>,
    ws_role: Option<String>,
    ws_publish_interval_ms: Option<u64>,
    ws_subscribers: Option<usize>,
    grpc_service: Option<String>,
    grpc_method: Option<String>,
    grpc_payload: Option<String>,
    grpc_deadline_ms: Option<u64>,
    proto_path: Option<String>,
    grpc_use_reflection: bool,
    http3_enabled: bool,
    quic_zero_rtt: bool,
    quic_max_idle_timeout_ms: Option<u64>,
    sse_enabled: bool,
    sse_max_events: Option<u64>,
    graphql_query: Option<String>,
    graphql_variables: Option<String>,
    graphql_operation_name: Option<String>,
    output_dir: Option<String>,
    no_save: bool,
    sys_sample_interval: u64,
    ws_max_buffer_bytes: u64,
    ws_backpressure_warn_ratio: f32,
    grpc_h2_multiplex: bool,
    http3_migrate: bool,
    http3_migrate_every: u64,
    slo_p95_ms: Option<f64>,
    slo_p99_ms: Option<f64>,
    slo_error_rate: Option<f64>,
    slo_min_rps: Option<f64>,
    timeline_interval_ms: u64,
    soap_enabled: bool,
    soap_action: Option<String>,
    soap_version: SoapVersion,
    stomp_destination: Option<String>,
    stomp_message: Option<String>,
    stomp_mode: StompMode,
    stomp_ack: StompAck,
    stomp_receipt: bool,
    stomp_headers: Option<Vec<(String, String)>>,
    db_query: Option<String>,
    db_pool_size: Option<usize>,
    db_fetch: bool,
    db_max_rows: Option<u64>,
    db_params: Option<Vec<String>>,
}

impl Default for TestConfigBuilder {
    fn default() -> Self {
        Self {
            url: String::new(),
            concurrency: 10,
            duration_secs: 10,
            timeout_secs: 10,
            grace_period_secs: 5,
            chaos: false,
            chaos_rate: DEFAULT_CHAOS_RATE,
            test_seed: 0,
            scenario: None,
            no_progress: false,
            method: "GET".to_string(),
            body: None,
            form: None,
            headers: None,
            ws_mode: WsMode::Handshake,
            ws_payload: None,
            ws_persistent: false,
            ws_keepalive_secs: None,
            ws_max_messages: None,
            ws_role: None,
            ws_publish_interval_ms: None,
            ws_subscribers: None,
            grpc_service: None,
            grpc_method: None,
            grpc_payload: None,
            grpc_deadline_ms: None,
            proto_path: None,
            grpc_use_reflection: false,
            http3_enabled: false,
            quic_zero_rtt: false,
            quic_max_idle_timeout_ms: None,
            sse_enabled: false,
            sse_max_events: None,
            graphql_query: None,
            graphql_variables: None,
            graphql_operation_name: None,
            output_dir: None,
            no_save: false,
            sys_sample_interval: 1000,
            ws_max_buffer_bytes: 1_048_576,
            ws_backpressure_warn_ratio: 0.8,
            grpc_h2_multiplex: false,
            http3_migrate: false,
            http3_migrate_every: 50,
            slo_p95_ms: None,
            slo_p99_ms: None,
            slo_error_rate: None,
            slo_min_rps: None,
            timeline_interval_ms: 1000,
            soap_enabled: false,
            soap_action: None,
            soap_version: SoapVersion::Soap11,
            stomp_destination: None,
            stomp_message: None,
            stomp_mode: StompMode::Produce,
            stomp_ack: StompAck::Auto,
            stomp_receipt: false,
            stomp_headers: None,
            db_query: None,
            db_pool_size: None,
            db_fetch: false,
            db_max_rows: None,
            db_params: None,
        }
    }
}

impl TestConfigBuilder {
    pub fn new(url: String) -> Self {
        Self {
            url,
            ..Default::default()
        }
    }

    pub fn concurrency(mut self, v: usize) -> Self {
        self.concurrency = v;
        self
    }
    pub fn duration_secs(mut self, v: u64) -> Self {
        self.duration_secs = v;
        self
    }
    pub fn timeout_secs(mut self, v: u64) -> Self {
        self.timeout_secs = v;
        self
    }
    pub fn grace_period_secs(mut self, v: u64) -> Self {
        self.grace_period_secs = v;
        self
    }
    pub fn chaos(mut self, v: bool) -> Self {
        self.chaos = v;
        self
    }
    pub fn chaos_rate(mut self, v: f32) -> Self {
        self.chaos_rate = v;
        self
    }
    pub fn test_seed(mut self, v: u64) -> Self {
        self.test_seed = v;
        self
    }
    pub fn scenario(mut self, v: Option<String>) -> Self {
        self.scenario = v;
        self
    }
    pub fn no_progress(mut self, v: bool) -> Self {
        self.no_progress = v;
        self
    }
    pub fn method(mut self, v: &str) -> Self {
        self.method = v.to_string();
        self
    }
    pub fn body(mut self, v: Option<String>) -> Self {
        self.body = v;
        self
    }
    pub fn form(mut self, v: Option<Vec<(String, String)>>) -> Self {
        self.form = v;
        self
    }
    pub fn headers(mut self, v: Option<Vec<(String, String)>>) -> Self {
        self.headers = v;
        self
    }
    pub fn ws_mode(mut self, v: WsMode) -> Self {
        self.ws_mode = v;
        self
    }
    pub fn ws_payload(mut self, v: Option<String>) -> Self {
        self.ws_payload = v;
        self
    }
    pub fn ws_persistent(mut self, v: bool) -> Self {
        self.ws_persistent = v;
        self
    }
    pub fn ws_keepalive_secs(mut self, v: Option<u64>) -> Self {
        self.ws_keepalive_secs = v;
        self
    }
    pub fn ws_max_messages(mut self, v: Option<u64>) -> Self {
        self.ws_max_messages = v;
        self
    }
    pub fn ws_role(mut self, v: Option<String>) -> Self {
        self.ws_role = v;
        self
    }
    pub fn ws_publish_interval_ms(mut self, v: Option<u64>) -> Self {
        self.ws_publish_interval_ms = v;
        self
    }
    pub fn ws_subscribers(mut self, v: Option<usize>) -> Self {
        self.ws_subscribers = v;
        self
    }
    pub fn grpc_service(mut self, v: Option<String>) -> Self {
        self.grpc_service = v;
        self
    }
    pub fn grpc_method(mut self, v: Option<String>) -> Self {
        self.grpc_method = v;
        self
    }
    pub fn grpc_payload(mut self, v: Option<String>) -> Self {
        self.grpc_payload = v;
        self
    }
    pub fn grpc_deadline_ms(mut self, v: Option<u64>) -> Self {
        self.grpc_deadline_ms = v;
        self
    }
    pub fn proto_path(mut self, v: Option<String>) -> Self {
        self.proto_path = v;
        self
    }
    pub fn grpc_use_reflection(mut self, v: bool) -> Self {
        self.grpc_use_reflection = v;
        self
    }
    pub fn http3_enabled(mut self, v: bool) -> Self {
        self.http3_enabled = v;
        self
    }
    pub fn quic_zero_rtt(mut self, v: bool) -> Self {
        self.quic_zero_rtt = v;
        self
    }
    pub fn quic_max_idle_timeout_ms(mut self, v: Option<u64>) -> Self {
        self.quic_max_idle_timeout_ms = v;
        self
    }
    pub fn sse_enabled(mut self, v: bool) -> Self {
        self.sse_enabled = v;
        self
    }
    pub fn sse_max_events(mut self, v: Option<u64>) -> Self {
        self.sse_max_events = v;
        self
    }
    pub fn graphql_query(mut self, v: Option<String>) -> Self {
        self.graphql_query = v;
        self
    }
    pub fn graphql_variables(mut self, v: Option<String>) -> Self {
        self.graphql_variables = v;
        self
    }
    pub fn graphql_operation_name(mut self, v: Option<String>) -> Self {
        self.graphql_operation_name = v;
        self
    }
    pub fn soap_enabled(mut self, v: bool) -> Self {
        self.soap_enabled = v;
        self
    }
    pub fn soap_action(mut self, v: Option<String>) -> Self {
        self.soap_action = v;
        self
    }
    pub fn soap_version(mut self, v: SoapVersion) -> Self {
        self.soap_version = v;
        self
    }
    pub fn stomp_destination(mut self, v: Option<String>) -> Self {
        self.stomp_destination = v;
        self
    }
    pub fn stomp_message(mut self, v: Option<String>) -> Self {
        self.stomp_message = v;
        self
    }
    pub fn stomp_mode(mut self, v: StompMode) -> Self {
        self.stomp_mode = v;
        self
    }
    pub fn stomp_ack(mut self, v: StompAck) -> Self {
        self.stomp_ack = v;
        self
    }
    pub fn stomp_receipt(mut self, v: bool) -> Self {
        self.stomp_receipt = v;
        self
    }
    pub fn stomp_headers(mut self, v: Option<Vec<(String, String)>>) -> Self {
        self.stomp_headers = v;
        self
    }
    pub fn db_query(mut self, v: Option<String>) -> Self {
        self.db_query = v;
        self
    }
    pub fn db_pool_size(mut self, v: Option<usize>) -> Self {
        self.db_pool_size = v;
        self
    }
    pub fn db_fetch(mut self, v: bool) -> Self {
        self.db_fetch = v;
        self
    }
    pub fn db_max_rows(mut self, v: Option<u64>) -> Self {
        self.db_max_rows = v;
        self
    }
    pub fn db_params(mut self, v: Option<Vec<String>>) -> Self {
        self.db_params = v;
        self
    }
    pub fn output_dir(mut self, v: Option<String>) -> Self {
        self.output_dir = v;
        self
    }
    pub fn no_save(mut self, v: bool) -> Self {
        self.no_save = v;
        self
    }
    pub fn sys_sample_interval(mut self, v: u64) -> Self {
        self.sys_sample_interval = v;
        self
    }
    pub fn ws_max_buffer_bytes(mut self, v: u64) -> Self {
        self.ws_max_buffer_bytes = v;
        self
    }
    pub fn ws_backpressure_warn_ratio(mut self, v: f32) -> Self {
        self.ws_backpressure_warn_ratio = v;
        self
    }
    pub fn grpc_h2_multiplex(mut self, v: bool) -> Self {
        self.grpc_h2_multiplex = v;
        self
    }
    pub fn http3_migrate(mut self, v: bool) -> Self {
        self.http3_migrate = v;
        self
    }
    pub fn http3_migrate_every(mut self, v: u64) -> Self {
        self.http3_migrate_every = v;
        self
    }
    pub fn slo_p95_ms(mut self, v: Option<f64>) -> Self {
        self.slo_p95_ms = v;
        self
    }
    pub fn slo_p99_ms(mut self, v: Option<f64>) -> Self {
        self.slo_p99_ms = v;
        self
    }
    pub fn slo_error_rate(mut self, v: Option<f64>) -> Self {
        self.slo_error_rate = v;
        self
    }
    pub fn slo_min_rps(mut self, v: Option<f64>) -> Self {
        self.slo_min_rps = v;
        self
    }
    pub fn timeline_interval_ms(mut self, v: u64) -> Self {
        self.timeline_interval_ms = v;
        self
    }

    pub fn build(self) -> TestConfig {
        TestConfig {
            url: self.url,
            concurrency: self.concurrency,
            duration_secs: self.duration_secs,
            timeout_secs: self.timeout_secs,
            grace_period_secs: self.grace_period_secs,
            chaos: self.chaos,
            chaos_rate: self.chaos_rate,
            test_seed: self.test_seed,
            scenario: self.scenario,
            no_progress: self.no_progress,
            method: self.method,
            body: self.body,
            form: self.form,
            headers: self.headers,
            ws_mode: self.ws_mode,
            ws_payload: self.ws_payload,
            grpc_service: self.grpc_service,
            grpc_method: self.grpc_method,
            grpc_payload: self.grpc_payload,
            grpc_deadline_ms: self.grpc_deadline_ms,
            proto_path: self.proto_path,
            grpc_use_reflection: self.grpc_use_reflection,
            ws_persistent: self.ws_persistent,
            ws_keepalive_secs: self.ws_keepalive_secs,
            ws_max_messages: self.ws_max_messages,
            ws_role: self.ws_role,
            ws_publish_interval_ms: self.ws_publish_interval_ms,
            ws_subscribers: self.ws_subscribers,
            http3_enabled: self.http3_enabled,
            quic_zero_rtt: self.quic_zero_rtt,
            quic_max_idle_timeout_ms: self.quic_max_idle_timeout_ms,
            sse_enabled: self.sse_enabled,
            sse_max_events: self.sse_max_events,
            graphql_query: self.graphql_query,
            graphql_variables: self.graphql_variables,
            graphql_operation_name: self.graphql_operation_name,
            output_dir: self.output_dir,
            no_save: self.no_save,
            sys_sample_interval: self.sys_sample_interval,
            ws_max_buffer_bytes: self.ws_max_buffer_bytes,
            ws_backpressure_warn_ratio: self.ws_backpressure_warn_ratio,
            grpc_h2_multiplex: self.grpc_h2_multiplex,
            http3_migrate: self.http3_migrate,
            http3_migrate_every: self.http3_migrate_every,
            slo_p95_ms: self.slo_p95_ms,
            slo_p99_ms: self.slo_p99_ms,
            slo_error_rate: self.slo_error_rate,
            slo_min_rps: self.slo_min_rps,
            timeline_interval_ms: self.timeline_interval_ms,
            soap_enabled: self.soap_enabled,
            soap_action: self.soap_action,
            soap_version: self.soap_version,
            stomp_destination: self.stomp_destination,
            stomp_message: self.stomp_message,
            stomp_mode: self.stomp_mode,
            stomp_ack: self.stomp_ack,
            stomp_receipt: self.stomp_receipt,
            stomp_headers: self.stomp_headers,
            db_query: self.db_query,
            db_pool_size: self.db_pool_size,
            db_fetch: self.db_fetch,
            db_max_rows: self.db_max_rows,
            db_params: self.db_params,
        }
    }
}

#[derive(Debug, Clone)]
#[pyclass(from_py_object)]
pub enum LoadProfile {
    Constant {
        concurrency: usize,
        duration_secs: u64,
    },
    Ramp {
        start_concurrency: usize,
        target_concurrency: usize,
        ramp_secs: u64,
        hold_secs: u64,
    },
    Spike {
        baseline_concurrency: usize,
        peak_concurrency: usize,
        pre_spike_secs: u64,
        spike_secs: u64,
        post_spike_secs: u64,
    },
}

#[pymethods]
impl LoadProfile {
    #[staticmethod]
    #[pyo3(signature = (concurrency=10, duration_secs=10))]
    fn constant(concurrency: usize, duration_secs: u64) -> Self {
        LoadProfile::Constant {
            concurrency,
            duration_secs,
        }
    }

    #[staticmethod]
    fn ramp(
        start_concurrency: usize,
        target_concurrency: usize,
        ramp_secs: u64,
        hold_secs: u64,
    ) -> Self {
        LoadProfile::Ramp {
            start_concurrency,
            target_concurrency,
            ramp_secs,
            hold_secs,
        }
    }

    #[staticmethod]
    fn spike(
        baseline_concurrency: usize,
        peak_concurrency: usize,
        pre_spike_secs: u64,
        spike_secs: u64,
        post_spike_secs: u64,
    ) -> Self {
        LoadProfile::Spike {
            baseline_concurrency,
            peak_concurrency,
            pre_spike_secs,
            spike_secs,
            post_spike_secs,
        }
    }

    pub fn total_duration(&self) -> u64 {
        match self {
            LoadProfile::Constant { duration_secs, .. } => *duration_secs,
            LoadProfile::Ramp {
                ramp_secs,
                hold_secs,
                ..
            } => ramp_secs + hold_secs,
            LoadProfile::Spike {
                pre_spike_secs,
                spike_secs,
                post_spike_secs,
                ..
            } => pre_spike_secs + spike_secs + post_spike_secs,
        }
    }

    pub fn max_concurrency(&self) -> usize {
        match self {
            LoadProfile::Constant { concurrency, .. } => *concurrency,
            LoadProfile::Ramp {
                target_concurrency, ..
            } => *target_concurrency,
            LoadProfile::Spike {
                peak_concurrency, ..
            } => *peak_concurrency,
        }
    }

    pub fn target_concurrency(&self, elapsed: Duration) -> usize {
        let t = elapsed.as_secs();
        match self {
            LoadProfile::Constant { concurrency, .. } => *concurrency,
            LoadProfile::Ramp {
                start_concurrency,
                target_concurrency,
                ramp_secs,
                hold_secs: _,
            } => {
                if t < *ramp_secs {
                    if *ramp_secs == 0 {
                        return *target_concurrency;
                    }
                    let progress = t as f64 / *ramp_secs as f64;
                    let range = *target_concurrency as f64 - *start_concurrency as f64;
                    (*start_concurrency as f64 + range * progress).round() as usize
                } else {
                    *target_concurrency
                }
            }
            LoadProfile::Spike {
                baseline_concurrency,
                peak_concurrency,
                pre_spike_secs,
                spike_secs,
                ..
            } => {
                if t < *pre_spike_secs {
                    *baseline_concurrency
                } else if t < pre_spike_secs + spike_secs {
                    *peak_concurrency
                } else {
                    *baseline_concurrency
                }
            }
        }
    }
}

impl LoadProfile {
    /// Highest concurrency this profile can request at any point in time.
    ///
    /// Unlike [`LoadProfile::max_concurrency`], this also accounts for ramp
    /// starts above their target and spike baselines above their peak.
    pub fn concurrency_upper_bound(&self) -> usize {
        match self {
            LoadProfile::Constant { concurrency, .. } => *concurrency,
            LoadProfile::Ramp {
                start_concurrency,
                target_concurrency,
                ..
            } => (*start_concurrency).max(*target_concurrency),
            LoadProfile::Spike {
                baseline_concurrency,
                peak_concurrency,
                ..
            } => (*baseline_concurrency).max(*peak_concurrency),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_defaults() {
        let c = TestConfig::builder("http://127.0.0.1:8080".into()).build();
        assert_eq!(c.url, "http://127.0.0.1:8080");
        assert_eq!(c.concurrency, 10);
        assert_eq!(c.duration_secs, 10);
        assert_eq!(c.timeout_secs, 10);
        assert!(!c.chaos);
        assert_eq!(c.chaos_rate, DEFAULT_CHAOS_RATE);
        assert_eq!(c.test_seed, 0);
        assert_eq!(c.grace_period_secs, 5);
        assert_eq!(c.method, "GET");
        assert!(c.body.is_none());
        assert!(c.headers.is_none());
        assert_eq!(c.ws_mode, WsMode::Handshake);
        assert!(!c.ws_persistent);
        assert!(!c.http3_enabled);
        assert!(!c.no_save);
        assert_eq!(c.ws_max_buffer_bytes, 1_048_576);
        assert!((c.ws_backpressure_warn_ratio - 0.8).abs() < 1e-6);
        assert!(!c.grpc_h2_multiplex);
        assert!(!c.http3_migrate);
        assert_eq!(c.http3_migrate_every, 50);
    }

    #[test]
    fn builder_custom_overrides() {
        let c = TestConfig::builder("grpc://localhost:50051".into())
            .concurrency(50)
            .duration_secs(30)
            .timeout_secs(5)
            .chaos(true)
            .chaos_rate(0.25)
            .test_seed(42)
            .grace_period_secs(7)
            .method("POST")
            .ws_mode(WsMode::Stream)
            .ws_persistent(true)
            .ws_role(Some("publisher".into()))
            .grpc_service(Some("pkg.Svc".into()))
            .grpc_method(Some("Method".into()))
            .build();
        assert_eq!(c.url, "grpc://localhost:50051");
        assert_eq!(c.concurrency, 50);
        assert_eq!(c.duration_secs, 30);
        assert_eq!(c.timeout_secs, 5);
        assert!(c.chaos);
        assert_eq!(c.chaos_rate, 0.25);
        assert_eq!(c.test_seed, 42);
        assert_eq!(c.grace_period_secs, 7);
        assert_eq!(c.method, "POST");
        assert_eq!(c.ws_mode, WsMode::Stream);
        assert!(c.ws_persistent);
        assert_eq!(c.ws_role.as_deref(), Some("publisher"));
        assert_eq!(c.grpc_service.as_deref(), Some("pkg.Svc"));
        assert_eq!(c.grpc_method.as_deref(), Some("Method"));
    }

    #[test]
    fn for_protocol_detection_uses_builder() {
        let c = TestConfig::for_protocol_detection("grpc://localhost:50051".into(), 10, 30, 10);
        assert_eq!(c.url, "grpc://localhost:50051");
        assert_eq!(c.concurrency, 10);
        assert_eq!(c.duration_secs, 30);
        assert!(!c.ws_persistent);
        assert!(!c.chaos);
    }

    #[test]
    fn pyo3_new_with_defaults() {
        let c = TestConfig::new(
            "http://127.0.0.1:8080".into(),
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
        assert_eq!(c.url, "http://127.0.0.1:8080");
        assert_eq!(c.concurrency, 10);
        assert_eq!(c.test_seed, 0);
        assert_eq!(c.grace_period_secs, 5);
        assert!(!c.ws_persistent);
    }

    #[test]
    fn pyo3_new_with_custom_values() {
        let headers = vec![("X-Custom".to_string(), "value".to_string())];
        let c = TestConfig::new(
            "http://127.0.0.1:8080".into(),
            50,
            30,
            5,
            true,
            0.25,
            false,
            "POST",
            Some(r#"{"key":"val"}"#.into()),
            None,
            Some(headers),
            WsMode::PingPong,
            None,
            Some("mypackage.MyService".into()),
            Some("MyMethod".into()),
            Some("dGVzdA==".into()),
            Some(5000),
            None,
            false,
            true,
            Some(300),
            None,
            Some("publisher".into()),
            Some(100),
            Some(5),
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
            42,
            7,
            None,
        )
        .unwrap();
        assert_eq!(c.concurrency, 50);
        assert!(c.chaos);
        assert_eq!(c.test_seed, 42);
        assert_eq!(c.grace_period_secs, 7);
        assert_eq!(c.ws_mode, WsMode::PingPong);
        assert!(c.ws_persistent);
        assert_eq!(c.ws_keepalive_secs, Some(300));
        assert_eq!(c.ws_role.as_deref(), Some("publisher"));
    }

    // LoadProfile tests

    #[test]
    fn constant_total_duration() {
        let p = LoadProfile::Constant {
            concurrency: 10,
            duration_secs: 30,
        };
        assert_eq!(p.total_duration(), 30);
    }

    #[test]
    fn constant_max_concurrency() {
        let p = LoadProfile::Constant {
            concurrency: 50,
            duration_secs: 10,
        };
        assert_eq!(p.max_concurrency(), 50);
    }

    #[test]
    fn constant_target_concurrency() {
        let p = LoadProfile::Constant {
            concurrency: 25,
            duration_secs: 10,
        };
        assert_eq!(p.target_concurrency(Duration::from_secs(0)), 25);
        assert_eq!(p.target_concurrency(Duration::from_secs(5)), 25);
        assert_eq!(p.target_concurrency(Duration::from_secs(10)), 25);
    }

    #[test]
    fn ramp_total_duration() {
        let p = LoadProfile::Ramp {
            start_concurrency: 10,
            target_concurrency: 100,
            ramp_secs: 60,
            hold_secs: 30,
        };
        assert_eq!(p.total_duration(), 90);
    }

    #[test]
    fn ramp_max_concurrency() {
        let p = LoadProfile::Ramp {
            start_concurrency: 10,
            target_concurrency: 200,
            ramp_secs: 60,
            hold_secs: 30,
        };
        assert_eq!(p.max_concurrency(), 200);
    }

    #[test]
    fn ramp_target_concurrency_interpolation() {
        let p = LoadProfile::Ramp {
            start_concurrency: 10,
            target_concurrency: 100,
            ramp_secs: 90,
            hold_secs: 10,
        };
        assert_eq!(p.target_concurrency(Duration::from_secs(0)), 10);
        assert_eq!(p.target_concurrency(Duration::from_secs(45)), 55);
        assert_eq!(p.target_concurrency(Duration::from_secs(90)), 100);
        assert_eq!(p.target_concurrency(Duration::from_secs(100)), 100);
    }

    #[test]
    fn ramp_zero_duration() {
        let p = LoadProfile::Ramp {
            start_concurrency: 10,
            target_concurrency: 100,
            ramp_secs: 0,
            hold_secs: 10,
        };
        assert_eq!(p.target_concurrency(Duration::from_secs(0)), 100);
    }

    #[test]
    fn spike_total_duration() {
        let p = LoadProfile::Spike {
            baseline_concurrency: 5,
            peak_concurrency: 500,
            pre_spike_secs: 10,
            spike_secs: 20,
            post_spike_secs: 10,
        };
        assert_eq!(p.total_duration(), 40);
    }

    #[test]
    fn spike_max_concurrency() {
        let p = LoadProfile::Spike {
            baseline_concurrency: 5,
            peak_concurrency: 1000,
            pre_spike_secs: 5,
            spike_secs: 10,
            post_spike_secs: 5,
        };
        assert_eq!(p.max_concurrency(), 1000);
    }

    #[test]
    fn spike_target_concurrency_phases() {
        let p = LoadProfile::Spike {
            baseline_concurrency: 5,
            peak_concurrency: 500,
            pre_spike_secs: 10,
            spike_secs: 20,
            post_spike_secs: 10,
        };
        assert_eq!(p.target_concurrency(Duration::from_secs(0)), 5);
        assert_eq!(p.target_concurrency(Duration::from_secs(9)), 5);
        assert_eq!(p.target_concurrency(Duration::from_secs(10)), 500);
        assert_eq!(p.target_concurrency(Duration::from_secs(29)), 500);
        assert_eq!(p.target_concurrency(Duration::from_secs(30)), 5);
        assert_eq!(p.target_concurrency(Duration::from_secs(39)), 5);
    }

    #[test]
    fn upper_bound_constant_returns_concurrency() {
        let p = LoadProfile::Constant {
            concurrency: 50,
            duration_secs: 10,
        };
        assert_eq!(p.concurrency_upper_bound(), 50);
    }

    #[test]
    fn upper_bound_ramp_accounts_for_start_above_target() {
        let p = LoadProfile::Ramp {
            start_concurrency: 100,
            target_concurrency: 10,
            ramp_secs: 5,
            hold_secs: 5,
        };
        assert_eq!(p.concurrency_upper_bound(), 100);
        assert_eq!(p.max_concurrency(), 10);
    }

    #[test]
    fn upper_bound_spike_accounts_for_baseline_above_peak() {
        let p = LoadProfile::Spike {
            baseline_concurrency: 500,
            peak_concurrency: 50,
            pre_spike_secs: 5,
            spike_secs: 10,
            post_spike_secs: 5,
        };
        assert_eq!(p.concurrency_upper_bound(), 500);
        assert_eq!(p.max_concurrency(), 50);
    }
}
