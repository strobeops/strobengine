# Testing

## Quick Start

```bash
# Rust unit tests
cargo test

# Python unit tests (e2e excluded by default)
uv run pytest -v

# Include e2e tests
uv run pytest -v --e2e
```

## Deterministic per-VU data

`--seed` (or `RequestOptions(test_seed=...)`) seeds Python-side fixture and
data generation. `rng_for(vu_id, iter)` returns a `random.Random` whose stream
is stable across runs and processes for the same Python version. `iter` is
zero-based, and every call returns an independent object.

```python
from strobengine import RequestOptions, StrobEngine

options = RequestOptions(test_seed=1234)
rng = options.rng_for(vu_id=7, iter=0)  # precompute / fixture data
user_id = rng.randrange(10_000)

engine = StrobEngine(url="http://localhost:8080", options=options)
rng = engine.rng_for(vu_id=7, iter=0)  # run-bound seed
```

Rust chaos remains driven by `fastrand` and is not affected by this seed.
CPython does not guarantee every higher-level `random.Random` method across
interpreter versions; pin the Python version when replaying exact streams.

## Per-iteration callbacks

`RequestOptions(on_iteration=...)` receives a `(vu_id, iter, scenario)` context
and can return HTTP request overrides. Use it for per-VU accounts or payloads;
prefer `rng_for` or precomputed tables when throughput matters. See
[Per-Iteration Context and HTTP Overrides](iteration-context.md).

## Pytest and xdist

The auto-loaded `strobengine.pytest_plugin` provides `strobengine_worker` and
`strobengine_runner` fixtures for worker-aware seeds, isolated report
directories, and controller result summaries. See
[Pytest and pytest-xdist Integration](pytest-xdist.md). The repository's
xdist integration tests spawn local worker processes only; they do not target
real URLs.

## Test Structure

| Directory | Scope | Description |
|-----------|-------|-------------|
| `tests/test_engine.py` | Unit | `StrobEngine` config, factory methods, run dispatch (mocked Rust layer) |
| `tests/test_cli.py` | Integration | CLI subcommands, multi-target execution, exports via `typer.testing.CliRunner` against `local_server` |
| `tests/test_logging.py` | Unit | Log level resolution (`_resolve_log_level`) |
| `tests/test_reporter.py` | Unit | `format_number`, `error_rate`, `print_summary`, rich fallback |
| `tests/test_pyi_fidelity.py` | Unit | `.pyi` stub vs Rust bindings: field mutability, `TestConfig` init signature |
| `tests/test_iteration_context.py` | Integration | Per-VU identity, HTTP overrides, callback failures, local echo server |
| `tests/test_run_many.py` | Integration | Concurrent engine orchestration, aggregate metrics, fail-fast and cancellation |
| `tests/test_pytest_plugin.py` | Integration | Worker-aware fixtures, report dirs, seed helpers, controller summary under `pytest-xdist` |
| `tests/test_report_boundaries.py` | Unit | Report boundary contracts: no `getattr` defaults, Protocol/TypedDict key parity |
| `tests/test_bench_report.py` | Unit | Criterion benchmark report parsing, thresholds, non-blocking vs gated exits |
| `tests/e2e/test_cli_cross_platform.py` | E2E | Installed executable smoke tests: help/version, safe report filenames, multi-URL, UTF-8 exports |
| `tests/e2e/` | E2E | Full stack: Rust engine -> aiohttp mock server -> `TestSummary` assertions |

## Running Tests

```bash
# All tests (e2e excluded by default)
uv run pytest -v

# All tests including e2e
uv run pytest -v --e2e

# Only e2e tests
uv run pytest -v --e2e -m e2e

# Specific e2e test class
uv run pytest -v --e2e tests/e2e/test_http_scenarios.py::TestHighConcurrency

# Rust tests only
cargo test
```

By default, tests under `tests/e2e/` are skipped. Pass `--e2e` to include them.
The `e2e` marker can be used with `-m e2e` to select only e2e tests.

## Aborting a Run

`StrobEngine.abort(reason)` is thread-safe and can be called from a watchdog
thread, signal handler, or async task while `run()`/`run_async()` is active.
Unlike SIGINT, abort requests immediate cancellation: in-flight iterations are
dropped and sessions are shut down cleanly. If no run is active, `abort()` is a
no-op. A first SIGINT instead drains in-flight work and returns a partial summary
with `TestSummary.stopped=true` and `stop_reason="SIGINT"`; the CLI prints it and
exits 130. A second SIGINT aborts immediately.

```python
import asyncio

from strobengine import AbortedError, StrobEngine


async def main() -> None:
    engine = StrobEngine(
        url="http://localhost:8080",
        concurrency=4,
        duration=30,
    )
    task = asyncio.create_task(engine.run_async())
    await asyncio.sleep(1.0)
    engine.abort("watchdog timeout")
    try:
        await task
    except AbortedError as exc:
        print(exc)


asyncio.run(main())
```

## Test Markers

| Marker | Description |
|--------|-------------|
| `e2e` | End-to-end tests requiring the mock server (auto-applied to `tests/e2e/`) |

```bash
# Run only e2e-marked tests
uv run pytest -v --e2e -m e2e

# Run all tests except e2e
uv run pytest -v -m "not e2e"
```

## E2E Test Server

`tests/e2e/mock_server.py` provides an aiohttp-based HTTP server with deterministic
endpoints for testing the Rust engine against real HTTP responses.

### Endpoints

| Endpoint | Behavior |
|----------|----------|
| `/status/{code}` | Returns requested HTTP status code |
| `/delay/{seconds}` | Sleeps N seconds before responding |
| `/echo` | Echoes back request method, headers (lowercased), and body |
| `/last-echo` | Returns the last request captured by `/echo` |
| `/flaky` | Alternates between 200 OK and 500 on consecutive requests |
| `/ws` | WebSocket echo server (returns sent message) |
| `/ws/broadcast` | WebSocket broadcast server (fans out to all connected clients) |

### Architecture

The server runs on a dynamic free port (`127.0.0.1:0`) in a background thread with
its own asyncio event loop. This avoids conflicts with the Rust engine's Tokio runtime
when it calls `asyncio.to_thread` internally.

The session-scoped `mock_server` fixture in `tests/e2e/conftest.py` manages the
server lifecycle -- it starts before the first test and shuts down after the last.

### Writing E2E Tests

```python
from strobengine.engine import RequestOptions, StrobEngine


async def test_example(self, mock_server: str):
    engine = StrobEngine.load_test(
        url=f"{mock_server}/status/200",
        concurrency=4,
        duration=3,
        options=RequestOptions(no_progress=True),
    )
    summary = await engine.run_async()

    assert summary.total_requests > 0
    assert summary.total_errors == 0
```

Use `concurrency=1` and `duration=2` for fast, deterministic tests. The
`no_progress=True` option suppresses the stderr progress bar during test runs.

## CI / Pre-Push Checks

Pre-commit hooks run automatically on `git push` (configured in
`.pre-commit-config.yaml`).

```bash
# Full check suite (same as make check)
pre-commit run --hook-stage pre-push --all-files

# Auto-fix formatting issues
make fix
```

### Hooks

| Hook | What it runs |
|------|-------------|
| `cargo-fmt` | `cargo fmt --check` |
| `cargo-clippy` | `cargo clippy --all-targets --all-features -- -D warnings` |
| `cargo-test` | `cargo test` |
| `ruff-check` | `uv run ruff check .` |
| `ruff-format` | `uv run ruff format --check .` |
| `pyright` | `uv run pyright` |
| `pytest` | `uv run pytest -v --e2e` |

## Cross-platform CLI Verification

`.github/workflows/ci-cli.yml` verifies the installed `strobengine` executable
on Linux, macOS, and Windows. It is label-gated on pull requests:

1. Add the `run-cli-ci` label to a PR.
2. The workflow runs on `ubuntu-24.04`, `macos-latest`, and `windows-latest`.
3. Further pushes to the labeled PR re-run it.

Run it manually at any time:

```bash
gh workflow run ci-cli.yml
```

The matrix builds the extension with `uv sync --locked`, runs:

```bash
uv run strobengine --version
uv run strobengine --help
uv run pytest -v tests/test_cli.py tests/test_reporting.py
uv run pytest -v --e2e \
  tests/e2e/test_cli_cross_platform.py \
  tests/e2e/test_cli_interface.py \
  tests/e2e/test_iteration_timeout.py \
  tests/e2e/test_persistence_e2e.py \
  tests/e2e/test_database_e2e.py::TestDatabaseCli \
  tests/e2e/test_stomp_e2e.py::TestStompCli
```

The regular `ci.yml` workflow remains the Ubuntu Rust/Python verification gate;
the CLI matrix is a separate, optional check focused on installed-entry-point,
path, filename, encoding, and subprocess behavior across operating systems. All
CLI matrix tests target local servers or local databases only.
