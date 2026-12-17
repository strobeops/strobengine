# Pytest and pytest-xdist Integration

StrobEngine ships a small pytest plugin for running load tests in pytest and
for coordinating independent test processes with
[pytest-xdist](https://pytest-xdist.readthedocs.io/).

The plugin is auto-discovered when both `strobengine` and `pytest` are
installed. It does nothing unless you use its fixtures.

## Installation

```bash
pip install pytest pytest-xdist
```

For local development in this repository, `pytest`, `pytest-asyncio`, and
`pytest-xdist` are already in the dev dependency group.

Disable the plugin explicitly if needed:

```bash
pytest -p no:strobengine
```

## Running tests across processes

pytest-xdist runs different tests in separate worker processes:

```bash
pytest -n 2 tests/load
pytest -n 4 --dist loadscope tests/load
```

xdist does **not** run the same test function on multiple workers. Use it when
you have multiple independent test scenarios to execute concurrently. To split
one load profile across processes or machines, use the Rust
`strobengine-master` / `strobengine-worker` distributed mode instead.

## Fixtures

### `strobengine_worker`

Session-scoped `WorkerInfo` for the current pytest process:

| Attribute / method | Meaning |
|---|---|
| `worker_id` | `"master"` in single-process pytest, otherwise `"gw0"`, `"gw1"`, ... |
| `worker_index` | Numeric worker index (`0`, `1`, ...) |
| `worker_count` | Worker count from xdist metadata when available |
| `is_xdist_worker` | `True` inside an xdist worker process |
| `seed_for(base_seed)` | Stable 64-bit seed for this worker slot |
| `report_dir(base=None)` | Per-worker report directory |

Use `worker.seed_for()` for session-scoped fixture data that must differ by
worker process.

### `strobengine_runner`

Function-scoped `PytestRunner` bound to the current test:

| Attribute / method | Meaning |
|---|---|
| `nodeid` | Current pytest test node ID |
| `worker` | The session `WorkerInfo` |
| `report_dir` | Property returning the worker report directory |
| `seed_for(base_seed)` | Stable 64-bit seed derived from the test node ID |
| `run(engine)` | Run a `StrobEngine`, record its summary, return the summary |
| `run_async(engine)` | Async variant of `run()` |

`run()` and `run_async()` return the normal `TestSummary` and let exceptions
such as `AbortedError` propagate to pytest. They also record a compact result
row for the controller terminal summary.

## Example load test

```python
from strobengine import RequestOptions, StrobEngine


def test_checkout_load(strobengine_runner, target_url):
    engine = StrobEngine(
        url=f"{target_url}/checkout",
        concurrency=10,
        duration=5,
        options=RequestOptions(
            test_seed=strobengine_runner.seed_for(1234),
            output_dir=str(strobengine_runner.report_dir),
            no_progress=True,
        ),
    )
    summary = strobengine_runner.run(engine)
    assert summary.total_errors == 0
```

If a test uses `engine.run()` directly instead of `strobengine_runner.run()`,
the summary is not included in the controller table, though all normal pytest
assertions and saved reports still work. Use the fixtures when you want
xdist-aware isolation and controller reporting.

## Seeds and reproducibility

Two seed helpers are provided:

- `strobengine_worker.seed_for(base)` derives from the **worker slot**. Use it
  for session-scoped fixture data shared by tests in one worker.
- `strobengine_runner.seed_for(base)` derives from the **test node ID** using a
  stable BLAKE2b hash. It does not depend on which xdist worker runs the test,
  so test data stays stable when scheduling changes between runs.

Both return unsigned 64-bit seeds suitable for `RequestOptions(test_seed=...)`.
Pass the result to `rng_for()` or use it directly with the per-iteration
context.

## Report isolation

xdist workers run in separate processes and can otherwise race on shared
report files and `latest.json`.

- `strobengine_runner.report_dir` defaults to `.strobengine/reports` for a
  single-process run and `.strobengine/reports/<worker_id>` (for example
  `.strobengine/reports/gw0`) inside an xdist worker.
- Pass `output_dir=str(strobengine_runner.report_dir)` to
  `RequestOptions(...)` so each worker has its own report directory.
- `save_report()` uses unique temporary files and atomic renames, including
  for `latest.json`, so concurrent writers do not share a temp path. If
  multiple processes still write to the same directory, `latest.json` remains
  last-writer-wins.
- Report files still include the run timestamp and URL slug. Use
  `worker.report_dir(custom_base)` if you need a custom root per worker.

## Controller summary

At the end of a normal or xdist run, the plugin prints a compact table on the
controller for every test that used `strobengine_runner.run()` or `run_async()`:

```text
============================ StrobEngine load results ============================
test_checkout.py::test_checkout_load [gw0] http://localhost:8080/checkout requests=1000 errors=0 req/s=200.0 avg=12.50ms p95=25.00ms p99=40.00ms
```

Records are transported from xdist workers through `workeroutput`; the test
process does not send full `TestSummary` objects or timelines back to the
controller. Each test's returned summary and saved report remain the
authoritative full result.

The controller table is deliberately **not** a cross-test aggregate:

- Tests may be sequential or target different systems.
- A total RPS or merged percentile across unrelated tests would be misleading.
- The plugin reports each test row and leaves latency percentiles per test.

For multiple targets intentionally measured together, use `run_many()` or the
multi-URL CLI to get a supported `AggregateSummary`.

## Process-level load and performance

Each pytest worker is a separate Python process with its own GIL and its own
Tokio runtime. Therefore:

- Load is additive: two overlapping tests at `-c 20` and `-n 2` generate roughly
  40 VUs against the target(s).
- CPU and network use multiply with worker count. Do not use `-n auto` blindly
  for load generation; size workers against the target and the load generator.
- `RequestOptions.on_iteration` callbacks can run in parallel across worker
  processes because each process has a separate GIL. Within one process they
  still serialize. Total callback throughput and CPU cost both scale with the
  number of processes.
- Session-scoped local test servers must bind to ephemeral ports or otherwise
  avoid fixed-port collisions between worker processes.

## Failure, stop, and cancellation

- Exceptions raised by `engine.run()`/`run_async()` (including `AbortedError`)
  propagate normally to pytest and mark the test failed.
- A graceful summary with `stopped=True` is still recorded and displayed with
  its stop reason.
- In-process first SIGINT drains iterations with the configured `grace_period`;
  a second SIGINT aborts immediately. Under xdist, controller interruption may
  terminate worker processes, and forced process termination cannot guarantee
  Rust-side graceful drain. Use `AbortedError`, watchdog aborts, and sensible
  timeouts in tests where clean shutdown matters.
- If a worker crashes before session finish, its load-test records are not
  available on the controller; pytest still reports the worker failure.

## Recommended workflow

```bash
# Single-process functional load test
pytest -v tests/load/test_checkout.py

# Independent scenarios in separate processes
pytest -v -n 2 tests/load

# Keep slow load tests on the same worker group
pytest -v -n 2 --dist loadscope tests/load
```
