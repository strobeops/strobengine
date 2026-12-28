# Distributed Load Testing

strobengine can distribute a load test across multiple machines: a single
**Master controller** coordinates many **Worker daemons** that generate traffic
in parallel. Workers register with the master, report health via heartbeats,
receive a synchronized start command, and stream rolling telemetry back for
live dashboards and a unified final report.

This is separate from the single-process Python API and CLI. It uses two Rust
binaries — `strobengine-master` and `strobengine-worker` — that are built with
Cargo and are **not** part of the `pip` wheel.

## Architecture

```
                    control plane (gRPC over HTTP/2)
  ┌───────────────┐   RegisterWorker / Heartbeat / WatchCommands
  │    Master     │◀──────────────────────────────────────────────┐
  │  controller   │   StreamMetrics  (client streaming, MetricBatch)│
  └───────┬───────┘                                              │
          │  barrier → synchronized START (CommandRequest)        │
          ▼                                                      │
  ┌──────────┐   ┌──────────┐   ┌──────────┐                     │
  │ Worker 1 │   │ Worker 2 │   │ Worker 3 │  …                  │
  └────┬─────┘   └────┬─────┘   └────┬─────┘                     │
       └──────────────┼──────────────┘   HTTP load                │
                      ▼                                            │
                 ┌─────────┐
                 │ Target  │
                 └─────────┘
```

Two gRPC services are defined in `proto/loadtesting/v1/load_test_controller.proto`:

| Service | RPC | Direction | Purpose |
|---------|-----|-----------|---------|
| `MasterController` | `RegisterWorker` | worker → master | Register capabilities and receive cluster config |
| `MasterController` | `Heartbeat` | worker → master | Liveness, state, active VUs, resource usage |
| `MasterController` | `WatchCommands` | master → worker (stream) | Push `START`/`STOP`/`ABORT` lifecycle commands |
| `MasterController` | `AcknowledgeCommand` | worker → master | Acknowledge a received command |
| `TelemetryService` | `StreamMetrics` | worker → master (stream) | Stream rolling `MetricBatch` windows |

## Prerequisites & building

- A Rust toolchain (see `docs/install.md` for the pinned toolchain).
- Build the two binaries from the repository root:

```bash
cargo build --release --bin strobengine-master --bin strobengine-worker
# binaries land in target/release/
```

Both daemons log through `tracing`; set `RUST_LOG=info` (or `debug`, `trace`)
to control verbosity.

## Quick start (single machine)

This runs a master and two workers locally against one target.

```bash
# 1. Terminal A — master: serve and drive a single 30s run against the target.
strobengine-master \
  --bind 127.0.0.1 --port 50051 \
  --expected-workers 2 \
  --run-url http://127.0.0.1:8080/health \
  --run-vus 20 \
  --run-duration-secs 30 \
  --report report.json

# 2. Terminal B and C — start two workers pointing at the master.
strobengine-worker --master-endpoint http://127.0.0.1:50051 --worker-id worker-1
strobengine-worker --master-endpoint http://127.0.0.1:50051 --worker-id worker-2
```

When both workers are registered and report `READY`, the master's barrier is
satisfied, a synchronized `START` is broadcast, and the live dashboard shows
progress:

```
⠁ [00:00:12] [=================>--------------] 12s/30s | 4210 rps | 0.00% err | p50 2.1ms p95 6.4ms p99 11.8ms | 2 workers
```

When every worker's telemetry stream closes, the run finalizes, a summary is
printed, and the aggregated JSON report is written to `report.json`.

> The master only runs a test when a run spec is supplied (`--run-url` with a
> profile's flags). Without it, the master serves the control plane and waits —
> useful when you drive runs programmatically (see
> [Rust subscriber hook](#live-dashboard--rust-subscriber-hook)).

### Ramp and spike profiles

The master supports per-worker `ramp` and `spike` schedules in addition to the
default constant profile. All VU values are **per worker**, matching `--run-vus`,
and are clamped to each worker's advertised `--max-vus`.

```bash
# Ramp each worker from 5 to 100 VUs over 60s, then hold 100 for 30s.
strobengine-master --run-url http://127.0.0.1:8080/health \
  --run-profile ramp \
  --run-start-vus 5 --run-target-vus 100 \
  --run-ramp-secs 60 --run-hold-secs 30

# Each worker: 5 VUs baseline, jump to 500 for 10s, back to 5 for 30s.
strobengine-master --run-url http://127.0.0.1:8080/health \
  --run-profile spike \
  --run-baseline-vus 5 --run-peak-vus 500 \
  --run-pre-spike-secs 5 --run-spike-secs 10 --run-post-spike-secs 30
```

Workers add/remove VUs locally as the schedule progresses; scale-down drains
in-flight iterations before a slot is reused. The profile total duration drives
both the master completion deadline and worker stop time. Only the linear ramp
shape is supported in distributed mode.

> Mixed-version clusters: an older worker ignores the profile fields and falls
> back to fixed `virtual_users`. Keep master and workers on the same version
> when using ramp/spike schedules.

## Cluster deployment

Run one master on a coordinator node and a worker on each load-generator node.
Point every worker at the master's reachable address.

```bash
# Coordinator
strobengine-master --bind 0.0.0.0 --port 50051 --cluster-id prod --expected-workers 8

# Each load generator (worker id defaults to the hostname)
strobengine-worker \
  --master-endpoint http://10.0.0.5:50051 \
  --max-vus 2000 \
  --label zone=eu-west,pool=web
```

Notes:

- The master's `--heartbeat-interval-ms` is advertised to workers and **takes
  precedence** over a worker's own heartbeat interval.
- `--worker-timeout-ms 0` (the default) evicts a worker after three missed
  heartbeats; set an explicit value if your network is slow.
- Open the master port (default `50051`) to all worker nodes; workers dial out,
  so they need no inbound ports.

### TLS

Native TLS encrypts the gRPC control plane between master and workers. It is
off by default.

The master requires a PEM certificate (leaf plus any intermediates) and private
key when `--tls` is set. Plaintext clients are rejected:

```bash
strobengine-master \
  --bind 0.0.0.0 --port 50051 \
  --tls --tls-cert /etc/strobengine/master.crt \
  --tls-key /etc/strobengine/master.key
```

Workers verify the master certificate against the endpoint host by default, or
against a custom CA when `--tls-ca-cert` is supplied:

```bash
strobengine-worker \
  --master-endpoint https://master.internal:50051 \
  --tls --tls-ca-cert /etc/strobengine/ca.crt
```

- `--tls` (or an explicit `https://` endpoint) enables TLS on the worker.
  Combining `--tls` with an `http://` endpoint is rejected.
- Without `--tls-ca-cert`, workers trust the built-in webpki public roots.
  Supplying `--tls-ca-cert` replaces those roots with the given CA.
- Certificates are verified against the URL host. Use `--tls-domain NAME` to
  override SNI/certificate verification when connecting by IP or through an
  alias. Server certificates must contain a matching DNS or IP SAN.
- The private key should be readable only by the daemon user (for example mode
  `0600`). Certificates and keys are loaded at startup; restart both sides after
  rotating them.

#### Mutual TLS

One-way TLS encrypts traffic and authenticates the master, but does not
authenticate individual workers. To require worker client certificates, pass
`--tls-client-ca` to the master and give each worker its own client identity:

```bash
strobengine-master \
  --tls --tls-cert master.crt --tls-key master.key \
  --tls-client-ca worker-ca.crt

strobengine-worker \
  --master-endpoint https://master.internal:50051 \
  --tls --tls-ca-cert ca.crt \
  --tls-cert worker.crt --tls-key worker.key
```

`--tls-cert` and `--tls-key` must be supplied together. When client
authentication is enabled, connections without a certificate signed by the
configured client CA are rejected during the TLS handshake.

## Run lifecycle

1. **Register** — each worker calls `RegisterWorker` with its id, hostname, IP,
   VU ceiling, and hardware capacity; the master replies with cluster config.
2. **Heartbeat & health** — workers send periodic heartbeats (state, active VUs,
   resource usage). A background sweep marks a worker `DISCONNECTED` after the
   worker timeout and drops its command stream.
3. **Barrier** — the master waits until the expected number of workers are
   `READY` **and** have an open command stream, up to `--barrier-timeout-ms`.
   `--expected-workers 0` allocates every currently-ready worker.
4. **Synchronized START** — a single `START` (carrying the `TestConfiguration`)
   is broadcast to all allocated workers to eliminate ramp-up skew.
5. **Execution** — each worker runs its virtual users against the target,
   scaling its local VU slots according to the configured constant/ramp/spike
   profile, and buffers request outcomes into fixed time windows. Heartbeats and
   telemetry batches report the live active-VU count.
6. **Telemetry** — workers stream `MetricBatch` windows (one per second by
   default) via `StreamMetrics`; the master merges them in real time.
7. **Finalize** — when every worker's telemetry stream closes (or a
   duration-derived deadline passes), the master produces the final report.

## Master CLI reference

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--cluster-id` | `STROBENGINE_CLUSTER_ID` | `strobengine` | Cluster id handed to every worker |
| `--bind` | `STROBENGINE_BIND` | `0.0.0.0` | Address to bind the gRPC server to |
| `--port` | `STROBENGINE_PORT` | `50051` | Port to bind the gRPC server to |
| `--heartbeat-interval-ms` | `STROBENGINE_HEARTBEAT_INTERVAL_MS` | `2000` | Heartbeat cadence advertised to workers |
| `--metric-flush-interval-ms` | `STROBENGINE_METRIC_FLUSH_INTERVAL_MS` | `1000` | Telemetry flush interval advertised to workers (advisory) |
| `--worker-timeout-ms` | `STROBENGINE_WORKER_TIMEOUT_MS` | `0` | Evict a worker after this long without a heartbeat (`0` = 3× heartbeat) |
| `--sweep-interval-ms` | `STROBENGINE_SWEEP_INTERVAL_MS` | `1000` | Health-sweep cadence |
| `--expected-workers` | `STROBENGINE_EXPECTED_WORKERS` | `0` | Workers to wait for before starting (`0` = all ready) |
| `--barrier-timeout-ms` | `STROBENGINE_BARRIER_TIMEOUT_MS` | `30000` | Barrier timeout |
| `--histogram-bucket-count` | `STROBENGINE_HISTOGRAM_BUCKET_COUNT` | `10` | Latency histogram buckets (must match workers) |
| `--window-secs` | `STROBENGINE_WINDOW_SECS` | `5` | Live sliding-window length |
| `--no-live` | `STROBENGINE_NO_LIVE` | off | Disable the live terminal dashboard |
| `--tls` | `STROBENGINE_TLS` | off | Enable native TLS on the worker-facing gRPC server |
| `--tls-cert` | `STROBENGINE_TLS_CERT` | none | PEM server certificate (leaf plus optional chain) |
| `--tls-key` | `STROBENGINE_TLS_KEY` | none | PEM server private key |
| `--tls-client-ca` | `STROBENGINE_TLS_CLIENT_CA` | none | Client CA certificate for required mutual TLS |
| `--run-url` | `STROBENGINE_RUN_URL` | none | Target URL for the optional single run |
| `--run-profile` | `STROBENGINE_RUN_PROFILE` | `constant` | Profile: `constant`, `ramp`, or `spike` |
| `--run-vus` | `STROBENGINE_RUN_VUS` | `0` | VUs per worker for a constant run |
| `--run-duration-secs` | `STROBENGINE_RUN_DURATION_SECS` | `0` | Duration of a constant run, in seconds |
| `--run-start-vus` | `STROBENGINE_RUN_START_VUS` | `0` | Starting VUs per worker for a ramp run |
| `--run-target-vus` | `STROBENGINE_RUN_TARGET_VUS` | `0` | Target VUs per worker for a ramp run |
| `--run-ramp-secs` | `STROBENGINE_RUN_RAMP_SECS` | `0` | Ramp duration in seconds |
| `--run-hold-secs` | `STROBENGINE_RUN_HOLD_SECS` | `0` | Hold duration in seconds after ramp |
| `--run-baseline-vus` | `STROBENGINE_RUN_BASELINE_VUS` | `0` | Baseline VUs per worker for a spike run |
| `--run-peak-vus` | `STROBENGINE_RUN_PEAK_VUS` | `0` | Peak VUs per worker for a spike run |
| `--run-pre-spike-secs` | `STROBENGINE_RUN_PRE_SPIKE_SECS` | `0` | Pre-spike baseline duration |
| `--run-spike-secs` | `STROBENGINE_RUN_SPIKE_SECS` | `0` | Spike duration |
| `--run-post-spike-secs` | `STROBENGINE_RUN_POST_SPIKE_SECS` | `0` | Post-spike baseline duration |
| `--report` | `STROBENGINE_REPORT` | none | Report path (`-` for stdout) |

## Worker CLI reference

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--master-endpoint` | `STROBENGINE_MASTER_ENDPOINT` | *(required)* | Master gRPC endpoint, e.g. `http://127.0.0.1:50051` |
| `--worker-id` | `STROBENGINE_WORKER_ID` | hostname | Stable, cluster-unique worker id |
| `--hostname` | `STROBENGINE_HOSTNAME` | system host name | Reported host name |
| `--ip-address` | `STROBENGINE_IP_ADDRESS` | `127.0.0.1` | Reachable IP advertised to the master |
| `--max-vus` | `STROBENGINE_MAX_VUS` | `0` | VU ceiling (`0` = CPU cores × 100) |
| `--label` | `STROBENGINE_LABELS` | none | Operator tags `key=value` (repeatable or comma-separated) |
| `--heartbeat-interval-ms` | `STROBENGINE_HEARTBEAT_INTERVAL_MS` | `2000` | Heartbeat cadence (overridden by the master's value) |
| `--metric-window-ms` | `STROBENGINE_METRIC_WINDOW_MS` | `1000` | Telemetry aggregation window |
| `--request-timeout-ms` | `STROBENGINE_REQUEST_TIMEOUT_MS` | `10000` | Per-request timeout |
| `--tls` | `STROBENGINE_TLS` | off | Connect to the master over TLS |
| `--tls-ca-cert` | `STROBENGINE_TLS_CA_CERT` | none | Custom CA certificate for verifying the master |
| `--tls-domain` | `STROBENGINE_TLS_DOMAIN` | none | Override TLS SNI and certificate verification domain |
| `--tls-cert` | `STROBENGINE_TLS_CERT` | none | Client certificate for mutual TLS |
| `--tls-key` | `STROBENGINE_TLS_KEY` | none | Client private key for mutual TLS |

## Live dashboard & Rust subscriber hook

While a run is active the master CLI renders a live progress bar (elapsed,
cluster RPS, error rate, p50/p95/p99 latency, active workers), driven by a
broadcast channel of `LiveSnapshot`s. It is enabled by default on a TTY and can
be disabled with `--no-live`.

Any Rust consumer can subscribe to the same stream via `MasterHandle`:

```rust
use _strobengine::distributed::master::{MasterConfig, MasterHandle};

let handle = MasterHandle::new(MasterConfig::parse())?; // parse() from clap
let mut live = handle.subscribe_live();
while let Ok(snapshot) = live.recv().await {
    println!(
        "{:.0} rps | {:.2}% err | p50 {:.1}ms p95 {:.1}ms p99 {:.1}ms | {} workers",
        snapshot.rps,
        snapshot.error_rate_percent,
        snapshot.p50_ms,
        snapshot.p95_ms,
        snapshot.p99_ms,
        snapshot.active_workers,
    );
}
```

`LiveSnapshot` fields: `run_id`, `epoch_ms`, `elapsed_secs`, `window_secs`,
`rps`, `error_rate_percent`, `p50_ms`, `p90_ms`, `p95_ms`, `p99_ms`,
`total_requests`, `active_workers`. The channel is lossy under backpressure —
a slow subscriber drops old snapshots (`RecvError::Lagged`) instead of stalling
the pipeline.

## Report format

The final report is a single JSON document. Write it to a file with
`--report report.json`, to stdout with `--report -`, or omit it to skip
persistence.

```json
{
  "test_run_id": "run-1750000000000",
  "workers": ["worker-1", "worker-2"],
  "worker_count": 2,
  "batches": 60,
  "total_requests": 258140,
  "success_count": 258140,
  "failure_count": 0,
  "error_rate_percent": 0.0,
  "bytes_received": 5242880,
  "rps": 8604.7,
  "duration_secs": 30.0,
  "latency": {
    "p50_ms": 0.53, "p90_ms": 0.65, "p95_ms": 0.67, "p99_ms": 0.74,
    "min_ms": 0.24, "max_ms": 4.39, "sample_count": 258140,
    "bucket_counts": [1240, 180000, 60000, 16000, 700, 200, 0, 0, 0, 0]
  },
  "error_breakdown": [
    { "error_class": "Http5xx", "count": 0 }
  ],
  "timeline": [
    { "elapsed_secs": 0.0, "epoch_ms": 1750000000000, "rps": 8100.2,
      "error_rate_percent": 0.0, "p50_ms": 0.51, "p95_ms": 0.64, "p99_ms": 0.70 }
  ],
  "worker_shares": [
    { "worker_id": "worker-1", "total_requests": 129070, "success_count": 129070,
      "failure_count": 0, "error_rate_percent": 0.0, "rps": 4302.3,
      "share_percent": 50.0, "p95_ms": 0.66 }
  ]
}
```

Key sections:

- `latency` — merged percentiles and the fixed 10-bucket histogram
  (`<1, 1-5, 5-10, 10-25, 25-50, 50-100, 100-250, 250-500, 500-1000, >1000` ms).
- `error_breakdown` — failures by class (`Http4xx`, `Http5xx`, `Timeout`, …).
- `timeline` — one point per epoch (per-second RPS, error rate, p50/p95/p99).
- `worker_shares` — per-worker throughput, error rate, and percentage of the
  total (`share_percent`, sorted by request count).

## Lifecycle semantics

| Action | Local `StrobEngine` / CLI | Distributed |
|--------|---------------------------|-------------|
| Graceful stop | First SIGINT: stop scheduling, drain in-flight, return partial summary with `stopped=true`; CLI exits 130 | `STOP`: drain in-flight work, workers return to `READY` |
| Abort | Second SIGINT or `StrobEngine.abort(reason)`: immediate cancel, clean teardown; raises `AbortedError` | `ABORT` / master abort: immediate best-effort cancel; the active run is dropped and may not produce a finalized report |

Local partial summaries carry the stop reason (`SIGINT` or a caller-provided
reason). Distributed reports do not currently expose the local `stopped` flag.

## Limitations & notes

- **HTTP targets only** in this release; the distributed executor drives the
  HTTP engine.
- **Per-worker profiles** — ramp/spike VU values are per worker (matching
  `--run-vus`) and are clamped to each worker's `--max-vus`; cluster total is
  the sum of each worker's schedule. Only linear ramp interpolation is
  supported, and mixed-version master/worker clusters require the same version
  for profile scheduling.
- **One active run per master.** Starting a second run while one is in flight is
  rejected.
- **Cluster percentiles are approximate.** Workers ship fixed histogram buckets
  (not raw samples), so the master merges them element-wise and interpolates
  percentiles within the containing bucket.
- **Reconnection.** Workers reconnect to the master with exponential backoff and
  re-register after a dropped connection; a worker marked `DISCONNECTED` by the
  health sweep is re-added once it registers again.
- **No external dependencies.** Everything runs over gRPC on your own network;
  point `--run-url` at your target and workers dial the master.
