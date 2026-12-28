//! Traffic execution: turn a `TestConfiguration` into concurrent virtual users
//! driving the engine's HTTP client.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::chaos::ChaosEngine;
use crate::config::LoadProfile;
use crate::metrics::RequestMetric;
use crate::protocols::ProtocolEngine;
use crate::protocols::http::HttpEngine;

use super::error::{WorkerError, WorkerResult};
use super::proto::{RampShape, TestConfiguration};

/// Supervisor poll interval for dynamic profile scheduling.
const SUPERVISOR_TICK_MS: u64 = 200;

/// A resolved, engine-ready description of one distributed test run.
#[derive(Debug, Clone)]
pub struct ExecutionPlan {
    /// Target URLs, hit round-robin by the virtual users.
    pub targets: Vec<String>,
    /// HTTP method applied to every request.
    pub method: Method,
    /// Optional request body (first non-empty payload template).
    pub body: Option<Bytes>,
    /// Default headers applied to every request.
    pub headers: HeaderMap,
    /// Per-request timeout.
    pub timeout: Duration,
    /// Per-worker concurrency profile.
    pub profile: LoadProfile,
    /// Run duration; `None` means run until stopped.
    pub duration: Option<Duration>,
}

impl ExecutionPlan {
    /// Highest number of VU slots this plan can activate simultaneously.
    pub fn peak_vus(&self) -> usize {
        self.profile.concurrency_upper_bound()
    }

    /// Build a plan from a wire `TestConfiguration`, clamping VU counts to the
    /// worker's advertised ceiling.
    pub fn from_proto(
        config: &TestConfiguration,
        max_vus: u32,
        default_timeout: Duration,
    ) -> WorkerResult<Self> {
        let targets: Vec<String> = config
            .targets
            .iter()
            .map(|t| t.url.trim().to_string())
            .filter(|u| !u.is_empty())
            .collect();
        if targets.is_empty() {
            return Err(WorkerError::Config(
                "test configuration has no target endpoints".into(),
            ));
        }

        let method = if config.http_method.trim().is_empty() {
            Method::GET
        } else {
            Method::from_bytes(config.http_method.trim().as_bytes())
                .map_err(|e| WorkerError::Config(format!("invalid HTTP method: {e}")))?
        };

        let mut headers = HeaderMap::new();
        for header in &config.headers {
            let name = HeaderName::from_bytes(header.name.trim().as_bytes())
                .map_err(|e| WorkerError::Config(format!("invalid header name: {e}")))?;
            let value = HeaderValue::from_str(&header.value)
                .map_err(|e| WorkerError::Config(format!("invalid header value: {e}")))?;
            headers.append(name, value);
        }

        // First non-empty payload template provides the request body.
        let body = config
            .payloads
            .iter()
            .find(|p| !p.body.is_empty())
            .map(|p| {
                if !p.content_type.is_empty() {
                    headers
                        .entry(http::header::CONTENT_TYPE)
                        .or_insert_with(|| {
                            HeaderValue::from_str(&p.content_type)
                                .unwrap_or(HeaderValue::from_static("application/octet-stream"))
                        });
                }
                Bytes::from(p.body.clone())
            });

        let timeout = if config.request_timeout_ms > 0 {
            Duration::from_millis(config.request_timeout_ms as u64)
        } else {
            default_timeout
        };

        let configured_duration = config.duration.as_ref().and_then(|d| {
            let secs = d.seconds.max(0) as u64;
            let nanos = d.nanos.max(0) as u32;
            if secs == 0 && nanos == 0 {
                None
            } else {
                Some(Duration::new(secs, nanos))
            }
        });

        if config.ramp_up.is_some() && config.spike.is_some() {
            return Err(WorkerError::Config(
                "test configuration cannot set both ramp_up and spike schedules".into(),
            ));
        }

        let (profile, duration) = if let Some(ramp) = config.ramp_up.as_ref() {
            let shape = RampShape::try_from(ramp.shape)
                .map_err(|_| WorkerError::Config("invalid ramp shape".into()))?;
            if !matches!(shape, RampShape::Unspecified | RampShape::Linear) {
                return Err(WorkerError::Config(
                    "distributed ramp schedule supports only linear shape".into(),
                ));
            }
            if ramp.start_vus == 0 || ramp.target_vus == 0 {
                return Err(WorkerError::Config(
                    "ramp start_vus and target_vus must be greater than zero".into(),
                ));
            }
            let ramp_secs = proto_duration_secs("ramp_duration", ramp.ramp_duration.as_ref())?;
            let hold_secs = proto_duration_secs("hold_duration", ramp.hold_duration.as_ref())?;
            let total_secs = ramp_secs.saturating_add(hold_secs);
            if total_secs == 0 {
                return Err(WorkerError::Config(
                    "ramp schedule duration must be greater than zero".into(),
                ));
            }
            let expected = Duration::from_secs(total_secs);
            let duration = validate_profile_duration(configured_duration, expected)?;
            let ceiling = profile_ceiling(max_vus, ramp.start_vus.max(ramp.target_vus) as usize);
            let profile = LoadProfile::Ramp {
                start_concurrency: clamp_vus(ramp.start_vus, ceiling),
                target_concurrency: clamp_vus(ramp.target_vus, ceiling),
                ramp_secs,
                hold_secs,
            };
            (profile, Some(duration))
        } else if let Some(spike) = config.spike.as_ref() {
            if spike.baseline_vus == 0 || spike.peak_vus == 0 {
                return Err(WorkerError::Config(
                    "spike baseline_vus and peak_vus must be greater than zero".into(),
                ));
            }
            let pre = proto_duration_secs("pre_spike_duration", spike.pre_spike_duration.as_ref())?;
            let spike_secs = proto_duration_secs("spike_duration", spike.spike_duration.as_ref())?;
            let post =
                proto_duration_secs("post_spike_duration", spike.post_spike_duration.as_ref())?;
            let total_secs = pre.saturating_add(spike_secs).saturating_add(post);
            if total_secs == 0 {
                return Err(WorkerError::Config(
                    "spike schedule duration must be greater than zero".into(),
                ));
            }
            let expected = Duration::from_secs(total_secs);
            let duration = validate_profile_duration(configured_duration, expected)?;
            let ceiling = profile_ceiling(max_vus, spike.baseline_vus.max(spike.peak_vus) as usize);
            let profile = LoadProfile::Spike {
                baseline_concurrency: clamp_vus(spike.baseline_vus, ceiling),
                peak_concurrency: clamp_vus(spike.peak_vus, ceiling),
                pre_spike_secs: pre,
                spike_secs,
                post_spike_secs: post,
            };
            (profile, Some(duration))
        } else {
            let requested_vus = config.virtual_users.max(1) as usize;
            let ceiling = if max_vus == 0 {
                requested_vus
            } else {
                max_vus as usize
            };
            let concurrency = requested_vus.min(ceiling).max(1);
            let profile = LoadProfile::Constant {
                concurrency,
                duration_secs: configured_duration.map_or(0, |d| d.as_secs()),
            };
            (profile, configured_duration)
        };

        Ok(Self {
            targets,
            method,
            body,
            headers,
            timeout,
            profile,
            duration,
        })
    }

    /// Build the shared protocol engine for this plan.
    pub fn build_engine(&self) -> WorkerResult<Arc<dyn ProtocolEngine>> {
        let client = reqwest::Client::builder()
            .timeout(self.timeout)
            .default_headers(self.headers.clone())
            .build()
            .map_err(|e| WorkerError::Config(format!("failed to build HTTP client: {e}")))?;

        Ok(Arc::new(
            HttpEngine::new()
                .with_client(client)
                .with_method(self.method.clone())
                .with_body(self.body.clone())
                .with_chaos(ChaosEngine::default()),
        ))
    }
}

fn proto_duration_secs(name: &str, duration: Option<&prost_types::Duration>) -> WorkerResult<u64> {
    let Some(duration) = duration else {
        return Ok(0);
    };
    if duration.seconds < 0 || duration.nanos != 0 {
        return Err(WorkerError::Config(format!(
            "{name} must be non-negative whole seconds"
        )));
    }
    Ok(duration.seconds as u64)
}

fn validate_profile_duration(
    configured: Option<Duration>,
    expected: Duration,
) -> WorkerResult<Duration> {
    if let Some(actual) = configured
        && actual != expected
    {
        return Err(WorkerError::Config(format!(
            "test duration {:?} does not match profile duration {:?}",
            actual, expected
        )));
    }
    Ok(expected)
}

fn profile_ceiling(max_vus: u32, requested_peak: usize) -> usize {
    if max_vus == 0 {
        requested_peak.max(1)
    } else {
        (max_vus as usize).max(1)
    }
}

fn clamp_vus(value: u32, ceiling: usize) -> usize {
    (value as usize).min(ceiling).max(1)
}

struct SlotTask {
    token: CancellationToken,
    handle: JoinHandle<()>,
}

/// Run the plan's virtual users with dynamic profile scheduling until the
/// duration elapses or `shutdown` fires.
///
/// Slots are activated/deactivated as the profile target changes. Scale-down
/// cancels the highest active slot and drains its in-flight iteration before
/// the slot can be reused. Each iteration's [`RequestMetric`] is forwarded to
/// `metric_tx`; the sender is dropped when all VUs have finished, unblocking
/// the collector.
pub async fn run_virtual_users(
    plan: ExecutionPlan,
    shutdown: CancellationToken,
    metric_tx: mpsc::Sender<RequestMetric>,
    active_vus: Arc<AtomicU32>,
) -> WorkerResult<()> {
    let engine = plan.build_engine()?;
    let start = Instant::now();
    let profile = plan.profile.clone();
    let max_slots = profile.concurrency_upper_bound().max(1);
    let mut slots: Vec<Option<SlotTask>> = (0..max_slots).map(|_| None).collect();
    let mut active = 0usize;
    let mut ticker = tokio::time::interval(Duration::from_millis(SUPERVISOR_TICK_MS));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let elapsed = start.elapsed();
        if shutdown.is_cancelled() || plan.duration.is_some_and(|limit| elapsed >= limit) {
            break;
        }

        let target = profile.target_concurrency(elapsed).min(max_slots);

        while active < target {
            let Some(index) = slots.iter().position(Option::is_none) else {
                break;
            };
            let token = shutdown.child_token();
            let task_token = token.clone();
            let engine = Arc::clone(&engine);
            let targets = plan.targets.clone();
            let duration = plan.duration;
            let metric_tx = metric_tx.clone();
            let handle = tokio::spawn(async move {
                // Worker-local session lets the engine cache parsed target
                // URLs; distributed runs round-robin across multiple targets.
                let mut ctx = engine.create_worker_context().await;
                let mut index = index;
                loop {
                    if task_token.is_cancelled() {
                        break;
                    }
                    if let Some(limit) = duration
                        && start.elapsed() >= limit
                    {
                        break;
                    }
                    let url = &targets[index % targets.len()];
                    index = index.wrapping_add(1);
                    let metric = match ctx.as_deref_mut() {
                        Some(session) => engine.execute_iteration_with_context(url, session).await,
                        None => engine.execute_iteration(url).await,
                    };
                    if metric_tx.send(metric).await.is_err() {
                        break;
                    }
                }
                if let Some(mut session) = ctx {
                    session.shutdown().await;
                }
            });
            slots[index] = Some(SlotTask { token, handle });
            active += 1;
        }

        let mut reaped = Vec::new();
        while active > target {
            let Some(index) = slots.iter().rposition(Option::is_some) else {
                break;
            };
            if let Some(task) = slots[index].take() {
                task.token.cancel();
                reaped.push(task.handle);
            }
            active -= 1;
        }
        active_vus.store(active as u32, Ordering::Relaxed);
        for handle in reaped {
            if let Err(e) = handle.await {
                tracing::warn!(error = %e, "virtual user task panicked during scale down");
            }
        }

        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = ticker.tick() => {}
        }
    }

    let mut draining = Vec::new();
    for slot in &mut slots {
        if let Some(task) = slot.take() {
            task.token.cancel();
            draining.push(task.handle);
        }
    }
    for handle in draining {
        if let Err(e) = handle.await {
            tracing::warn!(error = %e, "virtual user task panicked during shutdown");
        }
    }
    active_vus.store(0, Ordering::Relaxed);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed::proto::{
        Header, PayloadTemplate, RampShape, RampUpSchedule, SpikeSchedule, TargetEndpoint,
    };

    fn proto_secs(seconds: i64) -> Option<prost_types::Duration> {
        Some(prost_types::Duration { seconds, nanos: 0 })
    }

    fn config() -> TestConfiguration {
        TestConfiguration {
            test_run_id: "run-1".into(),
            targets: vec![
                TargetEndpoint {
                    url: "http://127.0.0.1:1/a".into(),
                    ..Default::default()
                },
                TargetEndpoint {
                    url: "http://127.0.0.1:1/b".into(),
                    ..Default::default()
                },
            ],
            http_method: "POST".into(),
            headers: vec![Header {
                name: "X-Test".into(),
                value: "1".into(),
            }],
            payloads: vec![PayloadTemplate {
                content_type: "application/json".into(),
                body: b"{}".to_vec(),
                ..Default::default()
            }],
            virtual_users: 500,
            request_timeout_ms: 250,
            ..Default::default()
        }
    }

    #[test]
    fn builds_plan_and_clamps_vus() {
        let plan = ExecutionPlan::from_proto(&config(), 10, Duration::from_secs(5)).unwrap();
        assert_eq!(plan.targets.len(), 2);
        assert_eq!(plan.method, Method::POST);
        assert_eq!(plan.peak_vus(), 10); // clamped to ceiling
        assert_eq!(plan.timeout, Duration::from_millis(250));
        assert_eq!(plan.headers.get("X-Test").unwrap(), "1");
        assert_eq!(plan.body.as_deref(), Some(&b"{}"[..]));
        assert!(matches!(
            plan.profile,
            LoadProfile::Constant {
                concurrency: 10,
                ..
            }
        ));
    }

    #[test]
    fn parses_ramp_schedule_and_clamps_to_worker_ceiling() {
        let mut cfg = config();
        cfg.virtual_users = 99;
        cfg.duration = proto_secs(30);
        cfg.ramp_up = Some(RampUpSchedule {
            start_vus: 5,
            target_vus: 50,
            shape: RampShape::Linear as i32,
            ramp_duration: proto_secs(10),
            hold_duration: proto_secs(20),
        });

        let plan = ExecutionPlan::from_proto(&cfg, 10, Duration::from_secs(5)).unwrap();

        assert_eq!(plan.duration, Some(Duration::from_secs(30)));
        assert_eq!(plan.peak_vus(), 10);
        assert!(matches!(
            plan.profile,
            LoadProfile::Ramp {
                start_concurrency: 5,
                target_concurrency: 10,
                ramp_secs: 10,
                hold_secs: 20,
            }
        ));
        assert_eq!(plan.profile.target_concurrency(Duration::ZERO), 5);
        assert_eq!(plan.profile.target_concurrency(Duration::from_secs(10)), 10);
    }

    #[test]
    fn parses_spike_schedule_and_clamps_to_worker_ceiling() {
        let mut cfg = config();
        cfg.virtual_users = 99;
        cfg.duration = proto_secs(20);
        cfg.spike = Some(SpikeSchedule {
            baseline_vus: 2,
            peak_vus: 20,
            pre_spike_duration: proto_secs(5),
            spike_duration: proto_secs(10),
            post_spike_duration: proto_secs(5),
        });

        let plan = ExecutionPlan::from_proto(&cfg, 10, Duration::from_secs(5)).unwrap();

        assert_eq!(plan.duration, Some(Duration::from_secs(20)));
        assert_eq!(plan.peak_vus(), 10);
        assert!(matches!(
            plan.profile,
            LoadProfile::Spike {
                baseline_concurrency: 2,
                peak_concurrency: 10,
                pre_spike_secs: 5,
                spike_secs: 10,
                post_spike_secs: 5,
            }
        ));
        assert_eq!(plan.profile.target_concurrency(Duration::ZERO), 2);
        assert_eq!(plan.profile.target_concurrency(Duration::from_secs(5)), 10);
        assert_eq!(plan.profile.target_concurrency(Duration::from_secs(15)), 2);
    }

    #[test]
    fn rejects_conflicting_or_unsupported_schedules() {
        let mut both = config();
        both.ramp_up = Some(RampUpSchedule {
            start_vus: 1,
            target_vus: 2,
            shape: RampShape::Linear as i32,
            ramp_duration: proto_secs(1),
            ..Default::default()
        });
        both.spike = Some(SpikeSchedule {
            baseline_vus: 1,
            peak_vus: 2,
            spike_duration: proto_secs(1),
            ..Default::default()
        });
        assert!(ExecutionPlan::from_proto(&both, 10, Duration::from_secs(1)).is_err());

        let mut unsupported = config();
        unsupported.ramp_up = Some(RampUpSchedule {
            start_vus: 1,
            target_vus: 2,
            shape: RampShape::Step as i32,
            ramp_duration: proto_secs(1),
            ..Default::default()
        });
        assert!(ExecutionPlan::from_proto(&unsupported, 10, Duration::from_secs(1)).is_err());

        let mut mismatched = config();
        mismatched.duration = proto_secs(2);
        mismatched.ramp_up = Some(RampUpSchedule {
            start_vus: 1,
            target_vus: 2,
            shape: RampShape::Linear as i32,
            ramp_duration: proto_secs(3),
            ..Default::default()
        });
        assert!(ExecutionPlan::from_proto(&mismatched, 10, Duration::from_secs(1)).is_err());

        let mut zero_peak = config();
        zero_peak.spike = Some(SpikeSchedule {
            baseline_vus: 1,
            peak_vus: 0,
            spike_duration: proto_secs(1),
            ..Default::default()
        });
        assert!(ExecutionPlan::from_proto(&zero_peak, 10, Duration::from_secs(1)).is_err());
    }

    #[test]
    fn rejects_config_without_targets() {
        let mut cfg = config();
        cfg.targets.clear();
        let err = ExecutionPlan::from_proto(&cfg, 10, Duration::from_secs(1)).unwrap_err();
        assert!(matches!(err, WorkerError::Config(_)));
    }

    #[test]
    fn duration_none_when_zero() {
        let cfg = TestConfiguration {
            targets: vec![TargetEndpoint {
                url: "http://x".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let plan = ExecutionPlan::from_proto(&cfg, 10, Duration::from_secs(1)).unwrap();
        assert!(plan.duration.is_none());
        assert_eq!(plan.method, Method::GET);
    }

    #[tokio::test]
    async fn ramp_profile_updates_active_vus_and_clears_on_shutdown() {
        let (url, hits, http_cancel, http_task) =
            crate::distributed::test_support::spawn_http_target().await;
        let plan = ExecutionPlan {
            targets: vec![url],
            method: Method::GET,
            body: None,
            headers: HeaderMap::new(),
            timeout: Duration::from_millis(200),
            profile: LoadProfile::Ramp {
                start_concurrency: 1,
                target_concurrency: 2,
                ramp_secs: 1,
                hold_secs: 0,
            },
            duration: Some(Duration::from_secs(5)),
        };
        let (tx, mut rx) = mpsc::channel(256);
        let active = Arc::new(AtomicU32::new(0));
        let shutdown = CancellationToken::new();

        let task = tokio::spawn(run_virtual_users(
            plan,
            shutdown.clone(),
            tx,
            Arc::clone(&active),
        ));
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

        let deadline = Instant::now() + Duration::from_secs(3);
        while active.load(Ordering::Relaxed) != 2 {
            assert!(
                Instant::now() < deadline,
                "ramp did not reach target active VUs in time"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        shutdown.cancel();
        task.await.unwrap().unwrap();
        assert_eq!(active.load(Ordering::Relaxed), 0);
        drain.await.unwrap();
        assert!(hits.load(Ordering::SeqCst) > 0);

        http_cancel.cancel();
        let _ = http_task.await;
    }
}
