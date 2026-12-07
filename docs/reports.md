# Reporting & Visualizations

strobengine automatically persists execution reports as JSON artifacts
and optionally generates standalone HTML reports with interactive
Chart.js visualizations and historical baseline comparisons.

## Implicit Report Persistence

After every load test, strobengine writes a JSON report artifact
to disk by default.

| Property | Value |
|----------|-------|
| Default directory | `./.strobengine/reports/` |
| Filename pattern | `{timestamp}_{slug}.json` (e.g., `2026-08-28T10_00_00+00_00_localhost_8080.json`) |
| Atomic writes | Yes — tmp file + rename prevents corruption |
| `latest.json` pointer | Yes — tracks most recent report |

Reports are written by the Python reporter (`save_report`) inside
`StrobEngine.run()` with atomic writes and `latest.json` pointer management.

## Configuration Flags

These flags appear on all three subcommands (`load`, `stress`, `spike`):

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--output-dir <DIR>` | string | `.strobengine/reports/` | Override report storage directory |
| `--no-save` | flag | false | Disable disk persistence entirely |
| `--html <PATH>` | string | none | Generate standalone HTML report at filepath |
| `--compare-to <PATH>` | string | none | Baseline JSON report for comparison |

## JSON Artifact Schema

### Structure

| Section | Key Fields |
|---------|------------|
| `metadata` | `timestamp`, `duration_secs`, `target_url`, `stopped`, `stop_reason`, `cli_options`, `system_info` |
| `cli_options` | `method`, `concurrency`, `timeout_secs`, `chaos`, `chaos_rate`, `test_seed`, `scenario`, `body`, `headers` |
| `system_info` | `hostname`, `platform`, `version` |
| `summary` | `total_requests`, `successful_requests`, `failed_requests`, `rps`, `bytes_transferred` |
| `latency_percentiles` | `p50_us`, `p90_us`, `p95_us`, `p99_us`, `p99_99_us`, `min_us`, `max_us`, `mean_us`, `std_dev_us` |
| `latency_histogram` | Bucket distribution (e.g., `"<1ms": 1240`, `"1-5ms": 750`, ...) |
| `error_breakdown` | Status code string → count (e.g., `"200": 950, "500": 50`) |
| `avg_connection_latency_us` | Average connection establishment latency in microseconds |
| `quic` | `zero_rtt_accepted_count`, `retransmissions`, `avg_handshake_ms` *(HTTP/3 only)* |
| `sse` | `total_events_received`, `avg_ttfb_ms` *(SSE only)* |
| `websocket` | `pings_sent_total`, `pings_received_total`, `pongs_solicited_total`, `pongs_unsolicited_total`, `backpressure_max_bytes`, `backpressure_mean_bytes`, `backpressure_threshold_breaches` *(WebSocket runs with heartbeat/write activity only)* |
| `grpc` | `active_streams_peak`, `concurrency_utilization_peak`, `concurrency_utilization_mean`, `window_exhaustion_events_total`, `window_stall_duration_ms_total`, `send_capacity_min_bytes` *(multiplexed raw-h2 gRPC runs only)* |
| `http3` | `cwnd_bytes_current`, `cwnd_bytes_min`, `cwnd_bytes_max`, `cwnd_bytes_mean`, `migrations_attempted_total`, `migrations_successful_total`, `migration_success_rate` *(HTTP/3 runs; migration counters require `--http3-migrate`)* |
| `graphql` | `operations_total`, `error_responses_total`, `errors_total`, `operation_type` *(GraphQL runs over HTTP)* |
| `graphql_ws` | `operations_total`, `messages_total`, `errors_total`, `ttfm_*_ms`, `interval_*_ms` *(GraphQL subscriptions over WebSocket)* |
| `soap` | `operations_total`, `fault_responses_total`, `soap_version` *(SOAP runs only)* |
| `stomp` | `messages_sent_total`, `messages_received_total`, `bytes_sent_total`, `errors_total`, `reconnects_total`, `destination`, `mode`, `ack_mode`, `receipts_enabled`, `send_latency_*_ms`, `receive_interval_*_ms`, `ttfm_*_ms` *(STOMP/JMS messaging runs only)* |
| `database` | `driver`, `queries_total`, `rows_total`, `errors_total`, `pool_max`, `pool_size`, `fetch_mode`, `pool_acquire_*_ms`, `query_*_ms` *(SQL database runs only)* |
| `slo` | `passed`, `checks[]` (`name`, `observed`, `threshold`, `comparator`, `passed`) *(when SLO thresholds are configured)* |
| `timeline` | `interval_ms`, `samples[]` (`elapsed_sec`, `rps`, `error_rate`, `p50_us`, `p95_us`, `p99_us`) *(when `--timeline-interval > 0`)* |
| `chaos_faults` | `injected_total`, `by_type` *(chaos-enabled runs only)* |
| `system_metrics` | `summary` (peak/avg CPU, memory MB, threads), `samples` (time series) *(when `--sys-sample-interval > 0`)* |
| `connection_pool` | `socket_creation_rate`, `socket_reuse_rate`, `dns_lookup_ms` *(when requests > 0)* |

All latency values are stored in **microseconds**.

Optional sections listed above (`quic`, `sse`, `websocket`, `grpc`, `http3`,
`graphql`, `graphql_ws`, `soap`, `stomp`, `database`, `slo`, `timeline`,
`chaos_faults`, `system_metrics`, `connection_pool`, `avg_connection_latency_us`)
are **omitted entirely** when
they do not apply —
they are never written as `null`. Fields *inside* a section may still be
`null` (e.g. `cli_options.body` when no body was sent).

### Example

```json
{
  "metadata": {
    "timestamp": "2026-08-28T09:48:19Z",
    "duration_secs": 30.0,
    "target_url": "http://localhost:8080/api",
    "stopped": false,
    "stop_reason": null,
    "cli_options": { "method": "GET", "concurrency": 50, "chaos": false, "test_seed": 0 },
    "system_info": { "hostname": "ci-runner-01", "platform": "linux", "version": "0.5.0" }
  },
  "summary": { "total_requests": 1500, "successful_requests": 1485, "failed_requests": 15, "rps": 50.0, "bytes_transferred": 524288 },
  "latency_percentiles": { "p50_us": 1200.0, "p90_us": 3500.0, "p95_us": 5200.0, "p99_us": 9800.0, "min_us": 200.0, "max_us": 15000.0, "mean_us": 2800.0 },
  "error_breakdown": { "200": 1485, "500": 15 },
  "avg_connection_latency_us": 850.0,
  "chaos_faults": {
    "injected_total": 12,
    "by_type": {
      "ConnectionDrop": 5,
      "LatencySpike": 4,
      "CorruptedPayload": 3
    }
  },
  "system_metrics": {
    "summary": {
      "peak_cpu_percent": 45.2,
      "avg_cpu_percent": 18.1,
      "peak_memory_mb": 64.5,
      "avg_memory_mb": 52.3,
      "peak_threads": 32
    },
    "samples": [
      { "elapsed_sec": 1.0, "cpu_percent": 12.4, "memory_mb": 42.1, "threads": 16 },
      { "elapsed_sec": 2.0, "cpu_percent": 24.8, "memory_mb": 51.0, "threads": 28 }
    ]
  },
  "connection_pool": {
    "socket_creation_rate": 0.25,
    "socket_reuse_rate": 0.75,
    "dns_lookup_ms": 1.5
  }
}
```

## HTML Report Generation

### Dependencies

- **Chart.js** — bundled locally at `src/strobengine/reporting/assets/chart.min.js`
  (v4.5.1 UMD build, ~205KB, embedded inline in generated HTML — 100% offline, no
  CDN required; must stay UMD/classic-script — the ESM build breaks inline `<script>`)
- **Jinja2** — used for template rendering (`jinja2>=3.1`)

### CLI Usage

```bash
strobengine load http://localhost:8080/api -c 10 -d 30 --html report.html
```

### Features

- **Self-contained single-file HTML** — no external dependencies
- **Embedded Chart.js** — 100% offline, no internet required
- **Dark theme** — slate/navy color palette
- **SLO banner** — configurable PASS/FAIL badge at the top when SLO thresholds
  are set (`--slo-p95-ms`, `--slo-p99-ms`, `--slo-error-rate`, `--slo-min-rps`)
- **Bar chart**: Latency percentiles (P50, P90, P95, P99) in milliseconds
- **Doughnut chart**: Status code distribution (2xx, 4xx, 5xx, Other)
- **Timeline chart**: RPS (left axis) alongside P50/P95/P99 latency (right axis)
  over time, sampled every `--timeline-interval` ms
- **Latency summary table**: Min, Mean, P50, P90, P95, P99, P99.9, Max, Std Dev
- **Error breakdown**: failures classified as transport (status 0), 4xx, 5xx or
  other, with the failing status codes listed individually
- **Line chart**: Client resource footprint (CPU % + Memory RSS, dual-axis) when `--sys-sample-interval > 0`
- **Print to PDF**: a "Print to PDF" button plus print-friendly styles for
  archiving or attaching to pull requests
- **Metadata grid**: Target URL, method, concurrency, duration, RPS, error rate

### Python API

```python
from strobengine import StrobEngine
from strobengine.reporting.html_report import save_html_report

engine = StrobEngine(url="http://localhost:8080", concurrency=10, duration=30)
summary = engine.run()
filepath = save_html_report(summary, engine.get_config(), "report.html")
```

## Historical Baseline Comparison

### CLI Usage

```bash
# First run — generates baseline report
strobengine load http://localhost:8080/api -c 10 -d 30

# Second run — compare against baseline (terminal output)
strobengine load http://localhost:8080/api -c 10 -d 30 \
  --compare-to .strobengine/reports/report_baseline.json

# Second run — compare with HTML report
strobengine load http://localhost:8080/api -c 10 -d 30 \
  --html report.html --compare-to .strobengine/reports/report_baseline.json
```

### Terminal Output

`--compare-to` displays a Rich table comparing baseline vs current metrics,
even without `--html`. The table includes:

| Metric | Baseline | Current | Delta |
|--------|----------|---------|-------|
| RPS | 33.00 | 40.00 | +21.21% (green) |
| P95 Latency | 35.00 ms | 25.00 ms | -28.57% (green) |
| Error Rate | 10.00% | 5.00% | -5.00pp (green) |

Color coding:
- **Green**: Improvement (higher RPS, lower latency, fewer errors)
- **Red**: Regression (lower RPS, higher latency, more errors)
- **Gray**: No change (0% delta)

### HTML Output

When used with `--html`, the comparison section is embedded in the report
with the same color-coded deltas.

### Delta Calculation

| Metric | Formula | Unit |
|--------|---------|------|
| RPS | `((current - baseline) / baseline) * 100` | % (positive = improvement) |
| P95 Latency | `((current - baseline) / baseline) * 100` | % (negative = improvement) |
| Error Rate | `current_rate - baseline_rate` | pp (negative = improvement) |

## Limitations

- Baseline comparison assumes same target URL (cross-URL comparison not supported)
- Report schema version is not tracked (no migration support)
- `--compare-to` requires the baseline file to be a valid strobengine JSON artifact; malformed baselines are skipped with a warning and exports still complete without comparison
