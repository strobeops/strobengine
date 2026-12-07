use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

mod chaos;
mod config;
pub mod distributed;
mod logging;
mod metrics;
mod overrides;
mod progress;
pub mod protocols;
pub mod report;

use std::io::IsTerminal;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use http::Method;
use http::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use pyo3::prelude::*;
use tokio_util::sync::CancellationToken;

use crate::chaos::ChaosEngine;
use crate::config::{LoadProfile, MAX_CONCURRENCY, TestConfig};
use crate::metrics::{LiveCounters, RequestMetric};
use crate::overrides::{HttpOverrides, IterationCallback, IterationContext};
use crate::protocols::ProtocolEngine;
use crate::protocols::db::{self, DbRunInfo};
use crate::protocols::stomp::StompRunInfo;

/// Buffer capacity for the async MPSC channel streaming metrics from workers to the aggregator.
/// 8,192 (~8k) provides enough head room to prevent worker task backpressure during high RPS bursts
/// without allocating unnecessary heap memory (8,192 * std::mem::size_of::<RequestMetric>()).
const METRIC_CHANNEL_BUFFER: usize = 8192;

/// Client network configuration defaults.
const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 5;
const DEFAULT_H2_KEEPALIVE_INTERVAL_SECS: u64 = 10;
const DEFAULT_H2_KEEPALIVE_TIMEOUT_SECS: u64 = 5;

/// Supervisor loop poll rate in milliseconds.
const SUPERVISOR_TICK_MS: u64 = 200;

/// Represents the concurency model for the test run.
pub enum ConcurrencyStrategy {
    Constant {
        concurrency: usize,
        duration_secs: u64,
    },
    Dynamic {
        profile: LoadProfile,
    },
}

impl ConcurrencyStrategy {
    pub fn max_concurrency(&self) -> usize {
        match self {
            Self::Constant { concurrency, .. } => *concurrency,
            Self::Dynamic { profile } => profile.max_concurrency(),
        }
    }

    pub fn total_duration_secs(&self) -> u64 {
        match self {
            Self::Constant { duration_secs, .. } => *duration_secs,
            Self::Dynamic { profile } => profile.total_duration(),
        }
    }
}

fn ensure_http_iteration_target(config: &TestConfig) -> PyResult<()> {
    let url = &config.url;
    let plain_http = url.starts_with("http://") || url.starts_with("https://");
    let overrides_disabled = config.graphql_query.is_some()
        || config.soap_enabled
        || config.sse_enabled
        || config.http3_enabled
        || config.quic_zero_rtt
        || config.http3_migrate
        || protocols::is_protocol_url(url);

    if plain_http && !overrides_disabled {
        return Ok(());
    }

    Err(pyo3::exceptions::PyValueError::new_err(
        "on_iteration is only supported for plain HTTP/HTTPS targets",
    ))
}

fn parse_method(method_str: &str) -> PyResult<Method> {
    method_str.to_uppercase().parse().map_err(|_| {
        pyo3::exceptions::PyValueError::new_err(format!("Invalid HTTP method: {method_str}"))
    })
}

fn parse_body(body: Option<&str>) -> Option<bytes::Bytes> {
    body.map(|b| bytes::Bytes::copy_from_slice(b.as_bytes()))
}

pyo3::create_exception!(_strobengine, AbortedError, pyo3::exceptions::PyException);

/// Thread-safe abort signal for a running load test.
#[pyclass(from_py_object)]
#[derive(Clone)]
pub struct AbortHandle {
    token: CancellationToken,
    reason: Arc<OnceLock<String>>,
}

impl Default for AbortHandle {
    fn default() -> Self {
        Self {
            token: CancellationToken::new(),
            reason: Arc::new(OnceLock::new()),
        }
    }
}

impl AbortHandle {
    fn token(&self) -> CancellationToken {
        self.token.clone()
    }

    fn reason(&self) -> Option<String> {
        self.reason.get().cloned()
    }
}

#[pymethods]
impl AbortHandle {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[pyo3(signature = (reason=None))]
    fn abort(&self, reason: Option<String>) {
        if let Some(reason) = reason {
            let _ = self.reason.set(reason);
        }
        self.token.cancel();
    }

    fn is_aborted(&self) -> bool {
        self.token.is_cancelled()
    }

    #[pyo3(name = "reason")]
    fn reason_py(&self) -> Option<String> {
        self.reason()
    }
}

fn aborted_error(reason: Option<String>) -> pyo3::PyErr {
    let message = reason.map_or_else(
        || "run aborted".to_string(),
        |r| format!("run aborted: {r}"),
    );
    AbortedError::new_err(message)
}

#[derive(Clone, Default)]
struct StopController {
    graceful: CancellationToken,
    abort: AbortHandle,
    stop_reason: Arc<OnceLock<String>>,
}

impl StopController {
    fn new(abort: Option<AbortHandle>) -> Self {
        Self {
            graceful: CancellationToken::new(),
            abort: abort.unwrap_or_default(),
            stop_reason: Arc::new(OnceLock::new()),
        }
    }

    fn request_stop(&self, reason: &str) {
        let _ = self.stop_reason.set(reason.to_string());
        self.graceful.cancel();
    }

    fn request_abort(&self, reason: &str) {
        self.abort.abort(Some(reason.to_string()));
        self.graceful.cancel();
    }

    fn graceful_token(&self) -> CancellationToken {
        self.graceful.clone()
    }

    fn abort_token(&self) -> CancellationToken {
        self.abort.token()
    }

    fn is_aborted(&self) -> bool {
        self.abort.is_aborted()
    }

    fn abort_reason(&self) -> Option<String> {
        self.abort.reason()
    }

    fn stop_reason(&self) -> Option<String> {
        self.stop_reason.get().cloned()
    }
}

fn parse_form(form: Option<&[(String, String)]>) -> Option<bytes::Bytes> {
    form.map(|pairs| {
        let encoded: String = pairs
            .iter()
            .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
            .collect::<Vec<_>>()
            .join("&");
        bytes::Bytes::from(encoded)
    })
}

fn parse_headers(headers: Option<&[(String, String)]>) -> PyResult<HeaderMap> {
    let mut header_map = HeaderMap::new();

    if let Some(h) = headers {
        for (k, v) in h {
            let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!("Invalid header name '{k}': {e}"))
            })?;

            let val = HeaderValue::from_str(v).map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "Invalid header value for '{k}': {e}"
                ))
            })?;

            header_map.append(name, val);
        }
    }
    Ok(header_map)
}

fn build_client(
    concurrency: usize,
    timeout_secs: u64,
    header_map: HeaderMap,
) -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .pool_max_idle_per_host(concurrency)
        .timeout(Duration::from_secs(timeout_secs))
        .connect_timeout(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS))
        .tcp_nodelay(true)
        .http2_keep_alive_interval(Duration::from_secs(DEFAULT_H2_KEEPALIVE_INTERVAL_SECS))
        .http2_keep_alive_timeout(Duration::from_secs(DEFAULT_H2_KEEPALIVE_TIMEOUT_SECS))
        .default_headers(header_map)
        .build()
}

#[pyfunction]
fn init_logging(level: String, log_file: Option<String>) {
    logging::init_tracing(&level, log_file.as_deref());
}

/// RAII Guard that automatically decrements `active_workers` when dropped.
struct WorkerGuard(Arc<LiveCounters>);

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.0.active_workers.fetch_sub(1, Ordering::Relaxed);
    }
}

#[allow(clippy::large_enum_variant)]
enum IterationOutcome {
    Metric(RequestMetric),
    CallbackFailed(String),
}

/// Per-VU iteration state for callback-enabled runs.
struct IterationRuntime {
    vu_id: u64,
    counter: Arc<AtomicU64>,
    scenario: Option<Arc<str>>,
    callback: Arc<IterationCallback>,
    stop: StopController,
}

/// Spawn a single worker task that executes iterations for the given duration.
#[allow(clippy::too_many_arguments)]
fn spawn_worker(
    engine: Arc<dyn ProtocolEngine>,
    url: String,
    counters: Arc<LiveCounters>,
    tx: tokio::sync::mpsc::Sender<RequestMetric>,
    token: CancellationToken,
    abort: CancellationToken,
    duration: Duration,
    timeout_secs: u64,
    grace_period_secs: u64,
    iteration: Option<IterationRuntime>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let _guard = WorkerGuard(Arc::clone(&counters));
        counters.active_workers.fetch_add(1, Ordering::Relaxed);

        let timeout_dur = Duration::from_secs(if timeout_secs > 0 { timeout_secs } else { 5 });

        // Create worker-local context for persistent connections (with timeout).
        // Abort is checked here too so a hanging connect cannot delay it.
        let mut worker_ctx = tokio::select! {
            biased;
            _ = abort.cancelled() => {
                tracing::debug!("abort requested before worker context creation");
                return;
            }
            ctx = tokio::time::timeout(timeout_dur, engine.create_worker_context()) => {
                match ctx {
                    Ok(ctx) => ctx,
                    Err(_) => {
                        tracing::warn!(
                            ?timeout_dur,
                            "worker context creation timed out, falling back to stateless mode"
                        );
                        None
                    }
                }
            }
        };

        let start = Instant::now();
        let grace = Duration::from_secs(grace_period_secs);
        while start.elapsed() < duration && !token.is_cancelled() && !abort.is_cancelled() {
            counters.total_requests.fetch_add(1, Ordering::Relaxed);

            let iteration_future = async {
                let overrides = match &iteration {
                    Some(runtime) => {
                        let iter = runtime.counter.fetch_add(1, Ordering::Relaxed);
                        let context = IterationContext {
                            vu_id: runtime.vu_id,
                            iter,
                            scenario: runtime.scenario.as_deref().map(str::to_owned),
                        };
                        let callback = Arc::clone(&runtime.callback);
                        let result = tokio::time::timeout(
                            timeout_dur,
                            tokio::task::spawn_blocking(move || callback.call(context)),
                        )
                        .await;
                        match result {
                            Ok(Ok(Ok(overrides))) => overrides,
                            Ok(Ok(Err(reason))) => {
                                return IterationOutcome::CallbackFailed(format!(
                                    "vu {} iter {iter}: {reason}",
                                    runtime.vu_id
                                ));
                            }
                            Ok(Err(join_error)) => {
                                return IterationOutcome::CallbackFailed(format!(
                                    "vu {} iter {iter}: callback task failed: {join_error}",
                                    runtime.vu_id
                                ));
                            }
                            Err(_) => {
                                return IterationOutcome::CallbackFailed(format!(
                                    "vu {} iter {iter}: callback timed out after {timeout_dur:?}",
                                    runtime.vu_id
                                ));
                            }
                        }
                    }
                    None => None,
                };

                let metric = tokio::time::timeout(timeout_dur, async {
                    match (worker_ctx.as_deref_mut(), overrides.as_ref()) {
                        (Some(ctx), Some(overrides)) => {
                            engine
                                .execute_iteration_with_overrides(&url, ctx, overrides)
                                .await
                        }
                        (Some(ctx), None) => engine.execute_iteration_with_context(&url, ctx).await,
                        (None, Some(overrides)) => {
                            engine.execute_iteration_overridden(&url, overrides).await
                        }
                        (None, None) => engine.execute_iteration(&url).await,
                    }
                })
                .await;
                let metric = match metric {
                    Ok(metric) => metric,
                    Err(_) => {
                        tracing::debug!(?timeout_dur, "iteration exceeded deadline");
                        RequestMetric::error(timeout_dur.as_micros(), None)
                    }
                };
                IterationOutcome::Metric(metric)
            };
            tokio::pin!(iteration_future);

            let outcome = tokio::select! {
                biased;
                _ = abort.cancelled() => {
                    tracing::debug!("abort requested; dropping in-flight iteration");
                    break;
                }
                outcome = &mut iteration_future => outcome,
                _ = token.cancelled() => {
                    if grace.is_zero() {
                        tracing::debug!("stop requested with zero grace; dropping in-flight iteration");
                        break;
                    }
                    tracing::debug!(?grace, "stop requested; draining in-flight iteration");
                    let drained = tokio::select! {
                        biased;
                        _ = abort.cancelled() => {
                            tracing::debug!("abort requested during graceful drain; dropping in-flight iteration");
                            break;
                        }
                        result = tokio::time::timeout(grace, &mut iteration_future) => result,
                    };
                    match drained {
                        Ok(outcome) => outcome,
                        Err(_) => {
                            tracing::warn!(?grace, "grace period expired; dropping in-flight iteration");
                            break;
                        }
                    }
                }
            };

            let metric = match outcome {
                IterationOutcome::Metric(metric) => metric,
                IterationOutcome::CallbackFailed(reason) => {
                    tracing::error!(%reason, "on_iteration callback failed; aborting run");
                    if let Some(runtime) = &iteration {
                        runtime
                            .stop
                            .request_abort(&format!("on_iteration callback failed: {reason}"));
                    }
                    break;
                }
            };

            counters.completed_requests.fetch_add(1, Ordering::Relaxed);
            counters
                .bytes_received
                .fetch_add(metric.bytes_received, Ordering::Relaxed);
            counters
                .latency_sum_micros
                .fetch_add(metric.latency_micros as u64, Ordering::Relaxed);
            counters.latency_count.fetch_add(1, Ordering::Relaxed);

            if metric.is_error() {
                counters.errors.fetch_add(1, Ordering::Relaxed);
            }

            if tx.send(metric).await.is_err() {
                tracing::warn!("metrics receiver closed; stopping worker");
                break;
            }

            if token.is_cancelled() || abort.is_cancelled() {
                tracing::debug!("stop complete; stopping worker");
                break;
            }
        }

        // Clean up session via polymorphic shutdown (with timeout)
        if let Some(mut session) = worker_ctx
            && tokio::time::timeout(timeout_dur, session.shutdown())
                .await
                .is_err()
        {
            tracing::warn!(?timeout_dur, "worker session shutdown timed out");
        }
    })
}

#[allow(clippy::too_many_arguments)]
async fn execute_test(
    engine: Arc<dyn ProtocolEngine>,
    url: String,
    no_progress: bool,
    strategy: ConcurrencyStrategy,
    timeout_secs: u64,
    grace_period_secs: u64,
    sys_sample_interval: u64,
    graphql_operation_type: Option<&'static str>,
    soap_version: Option<&'static str>,
    stomp_info: Option<StompRunInfo>,
    db_info: Option<DbRunInfo>,
    timeline_interval_ms: u64,
    scenario: Option<Arc<str>>,
    iteration_callback: Option<Arc<IterationCallback>>,
    stop: StopController,
) -> PyResult<metrics::TestSummary> {
    tracing::debug!("protocol engine initialized");

    if stop.is_aborted() {
        return Err(aborted_error(stop.abort_reason()));
    }
    let abort_token = stop.abort_token();
    let cancel_token = stop.graceful_token();

    let counters = Arc::new(LiveCounters::new());
    let total_duration = Duration::from_secs(strategy.total_duration_secs());
    let workers = strategy.max_concurrency();
    let test_start = Instant::now();

    // First SIGINT drains, second aborts immediately.
    let signals = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!("received SIGINT, initiating graceful shutdown");
            signals.request_stop("SIGINT");

            if tokio::signal::ctrl_c().await.is_ok() {
                tracing::warn!("received second SIGINT, aborting immediately");
                signals.request_abort("second SIGINT");
            }
        }
    });

    let abort_watch = abort_token.clone();
    let graceful_watch = cancel_token.clone();
    tokio::spawn(async move {
        abort_watch.cancelled().await;
        graceful_watch.cancel();
    });

    // --- Metrics Aggregator Setup ---
    let (tx, rx) = tokio::sync::mpsc::channel::<RequestMetric>(METRIC_CHANNEL_BUFFER);

    // Spawn metric collection concurrently in the background
    let aggregator = tokio::spawn(metrics::finalize_metrics(rx, timeline_interval_ms));

    // Spawn resource monitor (if enabled)
    let (resource_handle, mut resource_rx) =
        match crate::metrics::system::start(sys_sample_interval) {
            Some((h, rx)) => (Some(h), Some(rx)),
            None => (None, None),
        };

    // Spawn progress render task (only on TTY when enabled)
    let use_progress = !no_progress && std::io::stderr().is_terminal();
    let pb = if use_progress {
        Some(progress::create_progress_bar())
    } else {
        None
    };
    let render_handle = pb.as_ref().map(|pb| {
        tokio::spawn(progress::render_loop(
            pb.clone(),
            Arc::clone(&counters),
            test_start,
            total_duration,
            cancel_token.clone(),
        ))
    });

    // --- Dynamic Strategy Dispatch ---
    match strategy {
        ConcurrencyStrategy::Constant {
            concurrency,
            duration_secs,
        } => {
            tracing::info!(
                url,
                concurrency,
                duration_secs,
                "starting constant load test"
            );
            let duration = Duration::from_secs(duration_secs);
            let mut handles = Vec::with_capacity(concurrency);

            for vu_id in 0..concurrency {
                let iteration = iteration_callback
                    .as_ref()
                    .map(|callback| IterationRuntime {
                        vu_id: vu_id as u64,
                        counter: Arc::new(AtomicU64::new(0)),
                        scenario: scenario.clone(),
                        callback: Arc::clone(callback),
                        stop: stop.clone(),
                    });
                handles.push(spawn_worker(
                    Arc::clone(&engine),
                    url.clone(),
                    Arc::clone(&counters),
                    tx.clone(),
                    cancel_token.clone(),
                    abort_token.clone(),
                    duration,
                    timeout_secs,
                    grace_period_secs,
                    iteration,
                ));
            }

            // Drop outer tx so only active worker clones hold senders
            drop(tx);

            tracing::debug!(workers = concurrency, "worker tasks spawned");

            for handle in handles {
                if let Err(e) = handle.await {
                    tracing::warn!(error = %e, "worker task panicked");
                }
            }
        }
        ConcurrencyStrategy::Dynamic { profile } => {
            let total_duration_secs = profile.total_duration();
            tracing::info!(url, total_duration_secs, "starting profile load test");

            let counters_clone = Arc::clone(&counters);
            let engine_clone = Arc::clone(&engine);
            let url_clone = url.clone();
            let cancel_clone = cancel_token.clone();
            let abort_clone = abort_token.clone();
            let tx_supervisor = tx.clone();
            let timeout_clone = timeout_secs;
            let grace_clone = grace_period_secs;
            let scenario_clone = scenario.clone();
            let iteration_clone = iteration_callback.clone();
            let stop_clone = stop.clone();

            // Drop outer tx so supervisor/children control sender lifetime
            drop(tx);

            let supervisor = tokio::spawn(async move {
                struct VuSlot {
                    id: u64,
                    counter: Arc<AtomicU64>,
                    token: Option<CancellationToken>,
                    handle: Option<tokio::task::JoinHandle<()>>,
                }

                let mut slots: Vec<VuSlot> = (0..workers)
                    .map(|id| VuSlot {
                        id: id as u64,
                        counter: Arc::new(AtomicU64::new(0)),
                        token: None,
                        handle: None,
                    })
                    .collect();
                let mut reaped_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
                let mut current_concurrency = 0usize;
                let start = Instant::now();

                loop {
                    let elapsed = start.elapsed();
                    if elapsed >= total_duration
                        || cancel_clone.is_cancelled()
                        || abort_clone.is_cancelled()
                    {
                        break;
                    }

                    let target = profile.target_concurrency(elapsed);

                    while current_concurrency < target {
                        let Some(index) = slots.iter().position(|slot| slot.token.is_none()) else {
                            break;
                        };
                        let vu_id = slots[index].id;
                        let counter = Arc::clone(&slots[index].counter);
                        let iteration = iteration_clone.as_ref().map(|callback| IterationRuntime {
                            vu_id,
                            counter,
                            scenario: scenario_clone.clone(),
                            callback: Arc::clone(callback),
                            stop: stop_clone.clone(),
                        });

                        let child_token = cancel_clone.child_token();
                        let remaining = total_duration.saturating_sub(elapsed);

                        let handle = spawn_worker(
                            Arc::clone(&engine_clone),
                            url_clone.clone(),
                            Arc::clone(&counters_clone),
                            tx_supervisor.clone(),
                            child_token.clone(),
                            abort_clone.clone(),
                            remaining,
                            timeout_clone,
                            grace_clone,
                            iteration,
                        );

                        slots[index].token = Some(child_token);
                        slots[index].handle = Some(handle);
                        current_concurrency += 1;
                    }

                    while current_concurrency > target {
                        let Some(index) = slots.iter().rposition(|slot| slot.token.is_some())
                        else {
                            break;
                        };
                        if let Some(token) = slots[index].token.take() {
                            token.cancel();
                        }
                        if let Some(handle) = slots[index].handle.take() {
                            reaped_handles.push(handle);
                        }
                        current_concurrency -= 1;
                    }

                    // Join reaped workers concurrently during scale down
                    for handle in reaped_handles.drain(..) {
                        if let Err(e) = handle.await {
                            tracing::debug!(error = %e, "cancelled worker panicked during scale down");
                        }
                    }

                    tracing::debug!(current_concurrency, target, "supervisor tick");
                    tokio::time::sleep(Duration::from_millis(SUPERVISOR_TICK_MS)).await;
                }

                // Clean up remaining workers when load profile completes or cancels
                for slot in &mut slots {
                    if let Some(token) = slot.token.take() {
                        token.cancel();
                    }
                }
                for slot in &mut slots {
                    if let Some(handle) = slot.handle.take()
                        && let Err(e) = handle.await
                    {
                        tracing::warn!(error = %e, "worker task panicked during final teardown");
                    }
                }
            });

            supervisor
                .await
                .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        }
    }

    // --- Shared Teardown & Aggregation ---

    // Wait for progress rendering task to finish
    if let Some(handle) = render_handle
        && let Err(e) = handle.await
    {
        tracing::debug!(error = %e, "render task panicked");
    }

    let total = counters.total_requests.load(Ordering::Relaxed);
    let errors = counters.errors.load(Ordering::Relaxed);
    let elapsed = test_start.elapsed().as_secs_f64();

    tracing::info!(total, errors, "load test completed");

    // Await background aggregator task and extract collected metrics
    let aggregated = aggregator
        .await
        .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;

    // Shut down resource monitor and collect final samples
    let resource_samples = if let Some(handle) = resource_handle {
        handle.cancel.cancel();
        let mut samples = Vec::new();
        if let Some(ref mut rx) = resource_rx {
            while let Some(s) = rx.recv().await {
                samples.push(s);
            }
        }
        samples
    } else {
        Vec::new()
    };

    if stop.is_aborted() {
        return Err(aborted_error(stop.abort_reason()));
    }

    // Stamp the run's GraphQL operation type (constant per run) onto the
    // aggregated section; the aggregator itself is protocol-agnostic.
    let mut graphql_metrics = aggregated.graphql_metrics;
    if let Some(m) = graphql_metrics.as_mut() {
        m.operation_type = graphql_operation_type.unwrap_or("query").to_string();
    }

    // Stamp the run's SOAP version (constant per run) onto the aggregated section.
    let mut soap_metrics = aggregated.soap_metrics;
    if let Some(m) = soap_metrics.as_mut() {
        m.soap_version = soap_version.unwrap_or("1.1").to_string();
    }

    // Stamp the run's STOMP constants (destination/mode/ack) onto the section.
    let mut stomp_metrics = aggregated.stomp_metrics;
    if let Some(m) = stomp_metrics.as_mut()
        && let Some(info) = stomp_info
    {
        m.destination = info.destination;
        m.mode = info.mode;
        m.ack_mode = info.ack_mode;
        m.receipts_enabled = info.receipts_enabled;
    }

    // Stamp the run's database constants (driver/pool/fetch) onto the section.
    let mut db_metrics = aggregated.db_metrics;
    if let Some(m) = db_metrics.as_mut()
        && let Some(info) = db_info
    {
        m.driver = info.driver;
        m.pool_max = info.pool_max;
        m.fetch_mode = info.fetch_mode;
    }

    let mut summary = metrics::calculate_summary(metrics::SummaryInput {
        url,
        total_requests: total,
        total_errors: errors,
        latency_histogram: aggregated.latency_histogram,
        total_bytes: aggregated.total_bytes,
        duration_secs: elapsed,
        workers,
        status_codes: aggregated.status_codes,
        e2e_latency_histogram: aggregated.e2e_latency_histogram,
        connection_latency_histogram: aggregated.connection_latency_histogram,
        quic_metrics: aggregated.quic_metrics,
        sse_metrics: aggregated.sse_metrics,
        ws_metrics: aggregated.ws_metrics,
        grpc_metrics: aggregated.grpc_metrics,
        http3_metrics: aggregated.http3_metrics,
        graphql_metrics,
        graphql_ws_metrics: aggregated.graphql_ws_metrics,
        soap_metrics,
        stomp_metrics,
        db_metrics,
        timeline: aggregated.timeline,
        chaos_injected_total: aggregated.chaos_injected_total,
        chaos_faults_by_type: aggregated.chaos_faults_by_type,
        resource_samples,
        total_sockets_created: aggregated.total_sockets_created,
        total_connections_reused: aggregated.total_connections_reused,
        dns_resolution_sum_us: aggregated.dns_resolution_sum_us,
        dns_resolution_count: aggregated.dns_resolution_count,
    });
    if let Some(reason) = stop.stop_reason() {
        summary.stopped = true;
        summary.stop_reason = Some(reason);
    }
    Ok(summary)
}

/// Build the appropriate protocol engine from config and chaos settings.
/// `pool_size` controls the HTTP client connection pool size.
fn build_engine(
    config: &TestConfig,
    chaos: ChaosEngine,
    pool_size: usize,
) -> PyResult<Arc<dyn ProtocolEngine>> {
    protocols::warn_reserved_options(config);
    let url = config.url.clone();

    // GraphQL over a ws(s):// URL is a subscription; over http(s):// it is a
    // regular query/mutation POST.
    if let Some(query) = config.graphql_query.as_deref() {
        if url.starts_with("ws://") || url.starts_with("wss://") {
            let payload = protocols::graphql_ws::SubscriptionPayload {
                query: query.to_string(),
                variables: config.graphql_variables.clone(),
                operation_name: config.graphql_operation_name.clone(),
            };
            let headers = config.headers.clone().unwrap_or_default();
            return Ok(Arc::new(protocols::graphql_ws::GraphqlWsEngine::new(
                payload,
                headers,
                chaos,
                config.timeout_secs,
            )));
        }

        let payload = protocols::graphql::build_payload(
            query,
            config.graphql_variables.as_deref(),
            config.graphql_operation_name.as_deref(),
        )
        .map_err(pyo3::exceptions::PyValueError::new_err)?;

        let mut header_map = parse_headers(config.headers.as_deref())?;
        header_map
            .entry(CONTENT_TYPE)
            .or_insert(HeaderValue::from_static("application/json"));

        let client = build_client(pool_size, config.timeout_secs, header_map)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        return Ok(Arc::new(protocols::graphql::GraphqlEngine::new(
            client, payload, chaos,
        )));
    }

    if config.soap_enabled {
        let body = config.body.as_deref().unwrap_or("");
        let soap_headers =
            protocols::soap::request_headers(config.soap_version, config.soap_action.as_deref());
        let mut header_map = parse_headers(config.headers.as_deref())?;
        if !header_map.contains_key(CONTENT_TYPE) {
            let value = HeaderValue::from_str(&soap_headers.content_type)
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
            header_map.insert(CONTENT_TYPE, value);
        }
        if let Some(action) = soap_headers.soap_action {
            let value = HeaderValue::from_str(&format!("\"{action}\""))
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
            header_map
                .entry(HeaderName::from_static("soapaction"))
                .or_insert(value);
        }
        let client = build_client(pool_size, config.timeout_secs, header_map)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        return Ok(Arc::new(protocols::soap::SoapEngine::new(
            client,
            bytes::Bytes::from(body.to_string()),
            chaos,
        )));
    }

    if protocols::is_protocol_url(&url) || config.sse_enabled {
        protocols::detect_protocol(&url, config, chaos)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
    } else {
        let method = parse_method(&config.method)?;
        let body = parse_body(config.body.as_deref());
        let form = parse_form(config.form.as_deref());
        let header_map = parse_headers(config.headers.as_deref())?;

        let is_form = form.is_some();
        let final_body = if form.is_some() {
            if body.is_some() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "Cannot specify both --body and --form simultaneously",
                ));
            }
            form
        } else {
            body
        };

        let mut header_map = header_map;
        if final_body.is_some() && !header_map.contains_key(CONTENT_TYPE) {
            let ct = if is_form {
                "application/x-www-form-urlencoded"
            } else {
                "application/json"
            };
            header_map.insert(CONTENT_TYPE, HeaderValue::from_static(ct));
        }

        let client = build_client(pool_size, config.timeout_secs, header_map.clone())
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        Ok(Arc::new(
            protocols::http::HttpEngine::new()
                .with_client(client)
                .with_headers(header_map)
                .with_method(method)
                .with_body(final_body)
                .with_chaos(chaos),
        ))
    }
}

fn ensure_concurrency_limit(concurrency: usize) -> PyResult<()> {
    if concurrency == 0 || concurrency > MAX_CONCURRENCY {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "concurrency must be between 1 and {MAX_CONCURRENCY}"
        )));
    }
    Ok(())
}

/// Capture per-run STOMP constants for stamping onto the report section.
fn stomp_run_info(config: &TestConfig) -> Option<StompRunInfo> {
    if config.url.starts_with("stomp://") || config.url.starts_with("stomps://") {
        Some(StompRunInfo {
            destination: config.stomp_destination.clone().unwrap_or_default(),
            mode: config.stomp_mode.as_str().to_string(),
            ack_mode: config.stomp_ack.as_str().to_string(),
            receipts_enabled: config.stomp_receipt,
        })
    } else {
        None
    }
}

/// Capture per-run database constants for stamping onto the report section.
fn db_run_info(config: &TestConfig) -> Option<DbRunInfo> {
    let pool_max = config.db_pool_size.unwrap_or(config.concurrency).max(1);
    db::run_info(&config.url, pool_max, config.db_fetch)
}

#[pyfunction]
#[pyo3(signature = (config, abort_handle=None, on_iteration=None))]
fn run_load_test(
    py: Python<'_>,
    config: TestConfig,
    abort_handle: Option<AbortHandle>,
    on_iteration: Option<Py<PyAny>>,
) -> PyResult<metrics::TestSummary> {
    if let Some(callback) = &on_iteration {
        if !callback.bind(py).is_callable() {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "on_iteration must be callable",
            ));
        }
        ensure_http_iteration_target(&config)?;
    }
    py.detach(move || {
        let stop = StopController::new(abort_handle);
        ensure_concurrency_limit(config.concurrency)?;
        let url = config.url.clone();
        let chaos = ChaosEngine::new(config.chaos, config.chaos_rate);
        let engine = build_engine(&config, chaos, config.concurrency)?;
        let scenario = config.scenario.clone().map(Arc::from);
        let iteration_callback =
            on_iteration.map(|callback| Arc::new(IterationCallback::new(callback)));

        let strategy = ConcurrencyStrategy::Constant {
            concurrency: config.concurrency,
            duration_secs: config.duration_secs,
        };
        let graphql_operation_type = config
            .graphql_query
            .as_deref()
            .map(protocols::graphql::parse_operation_type);
        let soap_version = if config.soap_enabled {
            Some(config.soap_version.as_str())
        } else {
            None
        };

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;

        rt.block_on(execute_test(
            engine,
            url,
            config.no_progress,
            strategy,
            config.timeout_secs,
            config.grace_period_secs,
            config.sys_sample_interval,
            graphql_operation_type,
            soap_version,
            stomp_run_info(&config),
            db_run_info(&config),
            config.timeline_interval_ms,
            scenario,
            iteration_callback,
            stop,
        ))
    })
}

#[pyfunction]
#[pyo3(signature = (config, profile, abort_handle=None, on_iteration=None))]
fn run_load_profiles(
    py: Python<'_>,
    config: TestConfig,
    profile: LoadProfile,
    abort_handle: Option<AbortHandle>,
    on_iteration: Option<Py<PyAny>>,
) -> PyResult<metrics::TestSummary> {
    if let Some(callback) = &on_iteration {
        if !callback.bind(py).is_callable() {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "on_iteration must be callable",
            ));
        }
        ensure_http_iteration_target(&config)?;
    }
    py.detach(move || {
        let stop = StopController::new(abort_handle);
        ensure_concurrency_limit(profile.concurrency_upper_bound())?;
        let url = config.url.clone();
        let chaos = ChaosEngine::new(config.chaos, config.chaos_rate);
        let engine = build_engine(&config, chaos, profile.max_concurrency())?;
        let scenario = config.scenario.clone().map(Arc::from);
        let iteration_callback =
            on_iteration.map(|callback| Arc::new(IterationCallback::new(callback)));

        let strategy = ConcurrencyStrategy::Dynamic { profile };
        let graphql_operation_type = config
            .graphql_query
            .as_deref()
            .map(protocols::graphql::parse_operation_type);
        let soap_version = if config.soap_enabled {
            Some(config.soap_version.as_str())
        } else {
            None
        };

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;

        rt.block_on(execute_test(
            engine,
            url,
            config.no_progress,
            strategy,
            config.timeout_secs,
            config.grace_period_secs,
            config.sys_sample_interval,
            graphql_operation_type,
            soap_version,
            stomp_run_info(&config),
            db_run_info(&config),
            config.timeline_interval_ms,
            scenario,
            iteration_callback,
            stop,
        ))
    })
}

#[pyfunction]
fn build_report_artifact_dict(
    py: Python<'_>,
    summary: &metrics::TestSummary,
    config: &config::TestConfig,
) -> PyResult<pyo3::Py<pyo3::types::PyDict>> {
    let artifact = report::schema::ReportArtifact::from_summary_and_config(summary, config);
    let json_str = serde_json::to_string(&artifact)
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(e.to_string()))?;
    let json_mod = py.import("json")?;
    let obj = json_mod.call_method1("loads", (&json_str,))?;
    let dict = obj.cast_into::<pyo3::types::PyDict>().map_err(|_| {
        PyErr::new::<pyo3::exceptions::PyTypeError, _>("Expected a dict from json.loads")
    })?;
    Ok(dict.unbind())
}

/// A Python module implemented in Rust.
#[pymodule]
fn _strobengine(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(init_logging, m)?)?;
    m.add_function(wrap_pyfunction!(run_load_test, m)?)?;
    m.add_function(wrap_pyfunction!(run_load_profiles, m)?)?;
    m.add_function(wrap_pyfunction!(build_report_artifact_dict, m)?)?;
    m.add_class::<AbortHandle>()?;
    m.add_class::<IterationContext>()?;
    m.add_class::<HttpOverrides>()?;
    m.add("AbortedError", m.py().get_type::<AbortedError>())?;
    m.add_class::<config::TestConfig>()?;
    m.add_class::<config::LoadProfile>()?;
    m.add_class::<config::WsMode>()?;
    m.add_class::<config::SoapVersion>()?;
    m.add_class::<config::StompMode>()?;
    m.add_class::<config::StompAck>()?;
    m.add_class::<metrics::TestSummary>()?;
    m.add_class::<metrics::QuicMetrics>()?;
    m.add_class::<metrics::SseMetrics>()?;
    m.add_class::<metrics::WebsocketMetrics>()?;
    m.add_class::<metrics::GrpcMetrics>()?;
    m.add_class::<metrics::Http3Metrics>()?;
    m.add_class::<metrics::GraphqlMetrics>()?;
    m.add_class::<metrics::GraphqlWsMetrics>()?;
    m.add_class::<metrics::SoapMetrics>()?;
    m.add_class::<metrics::StompMetrics>()?;
    m.add_class::<metrics::DatabaseMetrics>()?;
    m.add_class::<metrics::Timeline>()?;
    m.add_class::<metrics::TimelineSample>()?;
    m.add_class::<metrics::system::SystemMetrics>()?;
    m.add_class::<metrics::system::ResourceSample>()?;
    m.add("HISTOGRAM_BUCKET_ORDER", metrics::HISTOGRAM_BUCKET_ORDER)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use tokio::sync::Notify;

    use super::*;
    use crate::protocols::WorkerSession;

    /// Engine whose iterations never complete. Used to prove that
    /// `spawn_worker` bounds every iteration with `timeout_dur`.
    struct HangingEngine {
        with_context: bool,
    }

    #[async_trait::async_trait]
    impl ProtocolEngine for HangingEngine {
        async fn execute_iteration(&self, _target_url: &str) -> RequestMetric {
            std::future::pending::<()>().await;
            unreachable!()
        }

        async fn create_worker_context(&self) -> Option<Box<dyn WorkerSession>> {
            self.with_context
                .then(|| Box::new(HangSession) as Box<dyn WorkerSession>)
        }

        async fn execute_iteration_with_context(
            &self,
            _target_url: &str,
            _ctx: &mut dyn WorkerSession,
        ) -> RequestMetric {
            std::future::pending::<()>().await;
            unreachable!()
        }
    }

    struct HangSession;

    #[async_trait::async_trait]
    impl WorkerSession for HangSession {
        async fn shutdown(&mut self) {}

        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    /// Engine whose iterations complete immediately.
    struct ImmediateEngine;

    #[async_trait::async_trait]
    impl ProtocolEngine for ImmediateEngine {
        async fn execute_iteration(&self, _target_url: &str) -> RequestMetric {
            RequestMetric::builder(1, None).status(200).build()
        }
    }

    struct BlockingEngine {
        calls: AtomicUsize,
        started: Notify,
        release: Notify,
        completed: AtomicBool,
        dropped: AtomicBool,
    }

    impl BlockingEngine {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                started: Notify::new(),
                release: Notify::new(),
                completed: AtomicBool::new(false),
                dropped: AtomicBool::new(false),
            }
        }
    }

    struct DropSignal<'a> {
        completed: &'a AtomicBool,
        dropped: &'a AtomicBool,
    }

    impl Drop for DropSignal<'_> {
        fn drop(&mut self) {
            if !self.completed.load(Ordering::SeqCst) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }
    }

    #[async_trait::async_trait]
    impl ProtocolEngine for BlockingEngine {
        async fn execute_iteration(&self, _target_url: &str) -> RequestMetric {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let _drop = DropSignal {
                completed: &self.completed,
                dropped: &self.dropped,
            };
            self.started.notify_one();
            self.release.notified().await;
            self.completed.store(true, Ordering::SeqCst);
            RequestMetric::builder(1, None).status(200).build()
        }
    }

    /// Run a hanging worker for 2s with a 1s deadline and collect the metrics
    /// it produced. The 15s outer guard turns a regression (worker parked
    /// forever) into a failed assertion instead of a hung test suite.
    async fn run_hanging_worker(with_context: bool) -> Vec<RequestMetric> {
        let engine: Arc<dyn ProtocolEngine> = Arc::new(HangingEngine { with_context });
        let counters = Arc::new(LiveCounters::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let token = CancellationToken::new();

        let handle = spawn_worker(
            engine,
            "http://127.0.0.1:9/hang".to_string(),
            counters,
            tx,
            token,
            CancellationToken::new(),
            Duration::from_secs(2),
            1,
            1,
            None,
        );

        tokio::time::timeout(Duration::from_secs(15), handle)
            .await
            .expect("worker must finish within the deadline guard")
            .expect("worker task panicked");

        let mut metrics = Vec::new();
        while let Some(metric) = rx.recv().await {
            metrics.push(metric);
        }
        metrics
    }

    #[tokio::test]
    async fn stateless_iterations_are_bounded_by_timeout() {
        let metrics = run_hanging_worker(false).await;
        assert!(
            (1..=5).contains(&metrics.len()),
            "expected 1-5 timed-out iterations, got {}",
            metrics.len()
        );
        assert!(
            metrics.iter().all(|m| m.status_code == 0),
            "timed-out iterations must be recorded as errors"
        );
    }

    #[tokio::test]
    async fn contextual_iterations_are_bounded_by_timeout() {
        let metrics = run_hanging_worker(true).await;
        assert!(
            (1..=5).contains(&metrics.len()),
            "expected 1-5 timed-out iterations, got {}",
            metrics.len()
        );
        assert!(
            metrics.iter().all(|m| m.status_code == 0),
            "timed-out iterations must be recorded as errors"
        );
    }

    #[tokio::test]
    async fn worker_drains_in_flight_iteration_on_cancel() {
        let engine = Arc::new(BlockingEngine::new());
        let counters = Arc::new(LiveCounters::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let token = CancellationToken::new();
        let handle = spawn_worker(
            engine.clone(),
            "http://127.0.0.1:9/drain".to_string(),
            Arc::clone(&counters),
            tx,
            token.clone(),
            CancellationToken::new(),
            Duration::from_secs(30),
            1,
            5,
            None,
        );

        engine.started.notified().await;
        token.cancel();
        engine.release.notify_one();

        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("worker must drain and stop")
            .expect("worker task panicked");
        let metric = rx.recv().await.expect("drained iteration must be reported");
        assert_eq!(metric.status_code, 200);
        assert_eq!(counters.completed_requests.load(Ordering::Relaxed), 1);
        assert_eq!(engine.calls.load(Ordering::SeqCst), 1);
        assert!(engine.completed.load(Ordering::SeqCst));
        assert!(!engine.dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn worker_drops_iteration_when_grace_expires() {
        let engine = Arc::new(BlockingEngine::new());
        let counters = Arc::new(LiveCounters::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let token = CancellationToken::new();
        let handle = spawn_worker(
            engine.clone(),
            "http://127.0.0.1:9/expire".to_string(),
            Arc::clone(&counters),
            tx,
            token.clone(),
            CancellationToken::new(),
            Duration::from_secs(30),
            30,
            1,
            None,
        );

        engine.started.notified().await;
        token.cancel();

        tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("worker must stop after the grace period")
            .expect("worker task panicked");
        assert!(!engine.completed.load(Ordering::SeqCst));
        assert!(engine.dropped.load(Ordering::SeqCst));
        assert_eq!(counters.completed_requests.load(Ordering::Relaxed), 0);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn worker_zero_grace_aborts_immediately() {
        let engine = Arc::new(BlockingEngine::new());
        let counters = Arc::new(LiveCounters::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let token = CancellationToken::new();
        let handle = spawn_worker(
            engine.clone(),
            "http://127.0.0.1:9/zero-grace".to_string(),
            Arc::clone(&counters),
            tx,
            token.clone(),
            CancellationToken::new(),
            Duration::from_secs(30),
            1,
            0,
            None,
        );

        engine.started.notified().await;
        token.cancel();

        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("worker must stop immediately with zero grace")
            .expect("worker task panicked");
        assert!(!engine.completed.load(Ordering::SeqCst));
        assert!(engine.dropped.load(Ordering::SeqCst));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn stop_controller_tracks_graceful_and_abort() {
        let stop = StopController::new(None);
        assert!(!stop.is_aborted());

        stop.request_stop("SIGINT");
        assert!(stop.graceful_token().is_cancelled());
        assert_eq!(stop.stop_reason().as_deref(), Some("SIGINT"));
        assert!(!stop.is_aborted());

        stop.request_abort("second SIGINT");
        assert!(stop.is_aborted());
        assert_eq!(stop.abort_reason().as_deref(), Some("second SIGINT"));
    }

    #[tokio::test]
    async fn graceful_stop_returns_partial_summary() {
        let engine = Arc::new(BlockingEngine::new());
        let stop = StopController::new(None);
        let worker = {
            let engine = Arc::clone(&engine);
            let engine: Arc<dyn ProtocolEngine> = engine;
            let stop = stop.clone();
            tokio::spawn(async move {
                execute_test(
                    engine,
                    "http://127.0.0.1:9/graceful-stop".to_string(),
                    true,
                    ConcurrencyStrategy::Constant {
                        concurrency: 1,
                        duration_secs: 30,
                    },
                    1,
                    5,
                    0,
                    None,
                    None,
                    None,
                    None,
                    0,
                    None,
                    None,
                    stop,
                )
                .await
            })
        };

        engine.started.notified().await;
        stop.request_stop("SIGINT");
        engine.release.notify_one();

        let summary = tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("graceful stop must finish")
            .expect("execute_test task panicked")
            .expect("graceful stop should return a summary");
        assert!(summary.stopped);
        assert_eq!(summary.stop_reason.as_deref(), Some("SIGINT"));
        assert_eq!(summary.total_requests, 1);
        assert!(engine.completed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn second_stop_aborts_after_cleanup() {
        let engine = Arc::new(BlockingEngine::new());
        let stop = StopController::new(None);
        let worker = {
            let engine = Arc::clone(&engine);
            let engine: Arc<dyn ProtocolEngine> = engine;
            let stop = stop.clone();
            tokio::spawn(async move {
                execute_test(
                    engine,
                    "http://127.0.0.1:9/abort-stop".to_string(),
                    true,
                    ConcurrencyStrategy::Constant {
                        concurrency: 1,
                        duration_secs: 30,
                    },
                    1,
                    5,
                    0,
                    None,
                    None,
                    None,
                    None,
                    0,
                    None,
                    None,
                    stop,
                )
                .await
            })
        };

        engine.started.notified().await;
        stop.request_abort("second SIGINT");

        let result = tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("abort must finish")
            .expect("execute_test task panicked");
        assert!(result.is_err(), "abort should raise AbortedError");
        assert!(engine.dropped.load(Ordering::SeqCst));
        assert!(!engine.completed.load(Ordering::SeqCst));
    }

    #[test]
    fn abort_handle_records_first_reason() {
        let handle = AbortHandle::new();
        assert!(!handle.is_aborted());
        assert!(handle.reason().is_none());

        handle.abort(Some("watchdog".into()));
        handle.abort(Some("second".into()));

        assert!(handle.is_aborted());
        assert_eq!(handle.reason().as_deref(), Some("watchdog"));
    }

    #[tokio::test]
    async fn worker_aborts_in_flight_iteration_immediately() {
        let engine = Arc::new(BlockingEngine::new());
        let counters = Arc::new(LiveCounters::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let token = CancellationToken::new();
        let abort = CancellationToken::new();
        let handle = spawn_worker(
            engine.clone(),
            "http://127.0.0.1:9/abort".to_string(),
            Arc::clone(&counters),
            tx,
            token,
            abort.clone(),
            Duration::from_secs(30),
            1,
            5,
            None,
        );

        engine.started.notified().await;
        abort.cancel();

        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("worker must abort immediately")
            .expect("worker task panicked");
        assert!(!engine.completed.load(Ordering::SeqCst));
        assert!(engine.dropped.load(Ordering::SeqCst));
        assert_eq!(counters.completed_requests.load(Ordering::Relaxed), 0);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn worker_abort_interrupts_grace_drain() {
        let engine = Arc::new(BlockingEngine::new());
        let counters = Arc::new(LiveCounters::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let token = CancellationToken::new();
        let abort = CancellationToken::new();
        let handle = spawn_worker(
            engine.clone(),
            "http://127.0.0.1:9/abort-drain".to_string(),
            Arc::clone(&counters),
            tx,
            token.clone(),
            abort.clone(),
            Duration::from_secs(30),
            30,
            30,
            None,
        );

        engine.started.notified().await;
        token.cancel();
        tokio::time::sleep(Duration::from_millis(20)).await;
        abort.cancel();

        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("abort must interrupt the grace drain")
            .expect("worker task panicked");
        assert!(!engine.completed.load(Ordering::SeqCst));
        assert!(engine.dropped.load(Ordering::SeqCst));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn worker_stops_when_metrics_receiver_closes() {
        let counters = Arc::new(LiveCounters::new());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);

        let engine: Arc<dyn ProtocolEngine> = Arc::new(ImmediateEngine);
        let handle = spawn_worker(
            engine,
            "http://127.0.0.1:9/closed".to_string(),
            Arc::clone(&counters),
            tx,
            CancellationToken::new(),
            CancellationToken::new(),
            Duration::from_secs(30),
            1,
            1,
            None,
        );

        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("worker must stop when the metric receiver closes")
            .expect("worker task panicked");
        assert_eq!(counters.total_requests.load(Ordering::Relaxed), 1);
    }
}
