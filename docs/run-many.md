# Concurrent Multi-Target Runs

`run_many` and `run_many_async` execute several independent `StrobEngine`
instances at once. Each engine keeps its own target, configuration, Tokio
runtime, and report output; the helper coordinates lifecycle and provides a
conservative aggregate view.

## Sync example

```python
from strobengine import RequestOptions, StrobEngine, run_many

engines = [
    StrobEngine.load_test(
        url="http://localhost:8080/api/health",
        concurrency=20,
        duration=30,
        options=RequestOptions(no_save=True),
    ),
    StrobEngine(
        url="http://localhost:8081/api/health",
        concurrency=20,
        duration=30,
        options=RequestOptions(no_save=True),
    ),
]

result = run_many(engines)

for run in result.runs:
    if run.error is not None:
        print(run.url, "failed:", run.error)
    else:
        print(run.url, run.summary.total_requests)

print(result.aggregate.total_requests, result.aggregate.requests_per_second)
```

## Async example

```python
from strobengine import run_many_async


async def main() -> None:
    result = await run_many_async(engines, max_concurrency=2)
```

`run_many` cannot be called from a running event loop; use
`await run_many_async(...)` there.

## CLI

The `load`, `stress`, and `spike` subcommands accept multiple positional URLs:

```bash
strobengine load http://a:8080/health http://b:8080/health -c 10 -d 30
```

All target URLs share the command's request options and profile. Total VUs are
per-target and therefore additive. `--max-parallel` caps how many target engines
run simultaneously; the CLI uses `run_many` internally. Multi-target output
prints a per-target table and aggregate metrics, and each target still writes
its own report. Advanced exporters and `--compare-to` remain single-target only.
See the [CLI Reference](cli.md#multiple-target-urls) for syntax and output details.

## Result objects

`RunManyResult.runs` contains one `EngineRun` per engine, in input order:

| Field | Meaning |
|-------|---------|
| `engine` | The `StrobEngine` instance |
| `summary` | `TestSummary` on success, otherwise `None` |
| `error` | Exception in collect mode, otherwise `None` |
| `started_at` / `finished_at` | Seconds relative to the batch start |
| `saved_report_path` | Per-engine report path, if one was written |

`result.summaries` returns only successful summaries. `result.errors` returns
only collected failures. `result.raise_for_errors()` re-raises a single error or
an `ExceptionGroup` when more than one failed.

## Aggregate summary

`result.aggregate` combines the successful runs:

- summed requests, errors, bytes, status codes, and latency buckets,
- batch wall-clock duration (not the sum of per-engine durations),
- aggregate requests/sec and error rate,
- request-weighted average latency,
- min/max latency across runs,
- worst-run p50/p90/p95/p99 latency,
- total configured worker slots,
- stopped state and stop reasons.

### Aggregate limitations

The aggregate deliberately does **not** report true merged latency percentiles.
Per-engine `TestSummary` objects only retain rounded latency buckets, not the raw
HDR histograms, so a combined percentile cannot be reconstructed exactly. Treat
the `worst_p*_latency_ms` fields as a worst-case view, and use the per-engine
summaries as the authoritative source for tail latency.

Protocol-specific metrics, system/resource samples, and timelines are also not
merged. Use each engine's summary or saved report for those details.

In `on_error="collect"` mode, failed runs do not contribute to the aggregate or
to `total_workers`.

## Failure and cancellation

The default `on_error="abort"` policy is fail-fast:

- the first failure aborts every sibling engine,
- the helper waits for native teardown to finish,
- the original exception is re-raised.

Use `on_error="collect"` to keep running the remaining engines and inspect each
outcome afterward:

```python
result = await run_many_async(engines, on_error="collect")
result.raise_for_errors()
```

Cancelling `run_many_async` aborts all engines, waits for teardown, and then
re-raises `CancelledError`.

Preflight validation rejects empty batches, duplicate engine instances, and
engines that are already running outside the batch. An engine that is already
running is left untouched.

## Concurrency and resources

- Each engine creates its own multi-thread Tokio runtime. Running many engines
  multiplies thread, socket, and memory usage.
- `max_concurrency` limits how many engines run simultaneously; it does not limit
  VUs. Total configured VUs are the sum of each engine's concurrency.
- `suppress_progress=True` (default) temporarily sets `no_progress` on each engine
  and restores it afterward, so concurrent progress bars do not collide.
- `on_iteration` callbacks still serialize across all engines through the GIL.
  For throughput-sensitive multi-target runs, use precomputed data or avoid
  callbacks.

## Reports

Each engine still writes its own report when `no_save=False`. `run_many` does not
write a combined aggregate artifact. If multiple engines write concurrently,
`latest.json` in the report directory is last-writer-wins.

## Relationship to `asyncio.gather`

You can run engines directly:

```python
summaries = await asyncio.gather(*(engine.run_async() for engine in engines))
```

That is fine for the happy path, but it does not abort sibling native runs on
failure or cancellation, can be capped by the default executor, and returns no
aggregate metadata. The helper exists to make those cases safe.
