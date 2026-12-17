"""Pytest integration for StrobEngine, including pytest-xdist awareness.

The plugin is inert unless its fixtures are used. Worker detection does not
import pytest-xdist: it reads xdist's workerinput/config metadata and
environment variables, so the same code works in single-process pytest runs.
"""

from __future__ import annotations

import os
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pytest

from strobengine._strobengine import TestSummary
from strobengine.engine import StrobEngine
from strobengine.persistence import DEFAULT_REPORT_DIR
from strobengine.rng import _derive_test_seed, _derive_worker_seed

_RECORDS_KEY = "strobengine_results"
_WORKER_INDEX_RE = re.compile(r"^gw(\d+)$")
_UNSAFE_WORKER_ID_RE = re.compile(r"[^A-Za-z0-9_.-]")


@dataclass(frozen=True, slots=True)
class WorkerInfo:
    """Information about the current pytest process and xdist worker slot."""

    worker_id: str
    worker_index: int
    worker_count: int
    is_xdist_worker: bool

    def seed_for(self, base_seed: int) -> int:
        """Return a stable 64-bit seed for this worker slot.

        This is useful for session-scoped fixtures shared by all tests in a
        worker. For per-test data, prefer :meth:`PytestRunner.seed_for`, which
        depends on the test node id rather than worker scheduling.
        """
        return _derive_worker_seed(base_seed, self.worker_index)

    def report_dir(self, base: str | Path | None = None) -> Path:
        """Return this worker's report directory.

        xdist workers get a worker-id subdirectory so concurrent processes do
        not race on ``latest.json``. Single-process runs keep the base path.
        """
        root = Path(base) if base is not None else Path(DEFAULT_REPORT_DIR)
        if not self.is_xdist_worker:
            return root
        component = _UNSAFE_WORKER_ID_RE.sub("_", self.worker_id)
        if not component or component in {".", ".."}:
            component = f"worker-{self.worker_index}"
        return root / component


@dataclass(frozen=True, slots=True)
class RunRecord:
    """Compact load-test result sent from an xdist worker to the controller."""

    nodeid: str
    worker_id: str
    url: str
    total_requests: int
    total_errors: int
    duration_secs: float
    requests_per_second: float
    average_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    stopped: bool
    stop_reason: str | None
    saved_report_path: str | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunRecord:
        saved = data.get("saved_report_path")
        stop_reason = data.get("stop_reason")
        return cls(
            nodeid=str(data.get("nodeid", "")),
            worker_id=str(data.get("worker_id", "")),
            url=str(data.get("url", "")),
            total_requests=int(data.get("total_requests", 0)),
            total_errors=int(data.get("total_errors", 0)),
            duration_secs=float(data.get("duration_secs", 0.0)),
            requests_per_second=float(data.get("requests_per_second", 0.0)),
            average_latency_ms=float(data.get("average_latency_ms", 0.0)),
            p95_latency_ms=float(data.get("p95_latency_ms", 0.0)),
            p99_latency_ms=float(data.get("p99_latency_ms", 0.0)),
            stopped=bool(data.get("stopped", False)),
            stop_reason=str(stop_reason) if stop_reason is not None else None,
            saved_report_path=str(saved) if saved is not None else None,
        )


@dataclass(slots=True)
class _PluginState:
    worker: WorkerInfo
    records: list[RunRecord]


_STATE_KEY: pytest.StashKey[_PluginState] = pytest.StashKey()


def _detect_worker(config: pytest.Config) -> WorkerInfo:
    workerinput = getattr(config, "workerinput", None)
    env_worker_id = os.environ.get("PYTEST_XDIST_WORKER")
    is_worker = isinstance(workerinput, dict) or env_worker_id is not None

    worker_id = "master"
    worker_count = 1
    if isinstance(workerinput, dict):
        raw_id = workerinput.get("workerid")
        if isinstance(raw_id, str) and raw_id:
            worker_id = raw_id
        raw_count = workerinput.get("workercount")
        if isinstance(raw_count, int) and raw_count > 0:
            worker_count = raw_count
    elif is_worker and env_worker_id:
        worker_id = env_worker_id
        raw_count = os.environ.get("PYTEST_XDIST_WORKER_COUNT")
        if raw_count and raw_count.isdigit() and int(raw_count) > 0:
            worker_count = int(raw_count)

    match = _WORKER_INDEX_RE.match(worker_id)
    worker_index = int(match.group(1)) if match else 0
    return WorkerInfo(
        worker_id=worker_id,
        worker_index=worker_index,
        worker_count=worker_count,
        is_xdist_worker=is_worker,
    )


def _state(config: pytest.Config) -> _PluginState:
    return config.stash[_STATE_KEY]


def _state_or_none(config: object) -> _PluginState | None:
    if not isinstance(config, pytest.Config):
        return None
    return config.stash.get(_STATE_KEY, None)


class PytestRunner:
    """Test-scoped helper passed by the ``strobengine_runner`` fixture."""

    def __init__(
        self,
        *,
        nodeid: str,
        worker: WorkerInfo,
        state: _PluginState,
    ) -> None:
        self.nodeid = nodeid
        self.worker = worker
        self._state = state

    @property
    def report_dir(self) -> Path:
        """Per-worker report directory for this test process."""
        return self.worker.report_dir()

    def seed_for(self, base_seed: int) -> int:
        """Return a stable 64-bit seed for this test node id.

        Unlike a worker-slot seed, this remains the same if xdist schedules the
        test onto a different worker in a later run.
        """
        return _derive_test_seed(base_seed, self.nodeid)

    def run(self, engine: StrobEngine) -> TestSummary:
        """Run an engine, record its summary, and return the summary."""
        summary = engine.run()
        self._record(engine, summary)
        return summary

    async def run_async(self, engine: StrobEngine) -> TestSummary:
        """Async variant of :meth:`run`."""
        summary = await engine.run_async()
        self._record(engine, summary)
        return summary

    def _record(self, engine: StrobEngine, summary: TestSummary) -> None:
        duration = summary.duration_secs
        requests_per_second = summary.total_requests / duration if duration > 0 else 0.0
        self._state.records.append(
            RunRecord(
                nodeid=self.nodeid,
                worker_id=self.worker.worker_id,
                url=summary.url,
                total_requests=summary.total_requests,
                total_errors=summary.total_errors,
                duration_secs=duration,
                requests_per_second=requests_per_second,
                average_latency_ms=summary.average_latency_ms,
                p95_latency_ms=summary.p95_latency_ms,
                p99_latency_ms=summary.p99_latency_ms,
                stopped=summary.stopped,
                stop_reason=summary.stop_reason,
                saved_report_path=engine.saved_report_path,
            )
        )


@pytest.fixture(scope="session")
def strobengine_worker(pytestconfig: pytest.Config) -> WorkerInfo:
    """Return worker/controller identity for the current pytest process."""
    return _state(pytestconfig).worker


@pytest.fixture
def strobengine_runner(
    request: pytest.FixtureRequest,
    strobengine_worker: WorkerInfo,
) -> PytestRunner:
    """Return a test-bound runner that records results for the controller."""
    return PytestRunner(
        nodeid=request.node.nodeid,
        worker=strobengine_worker,
        state=_state(request.config),
    )


def pytest_configure(config: pytest.Config) -> None:
    if _STATE_KEY not in config.stash:
        config.stash[_STATE_KEY] = _PluginState(
            worker=_detect_worker(config),
            records=[],
        )


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    state = _state_or_none(session.config)
    if state is None or not state.worker.is_xdist_worker:
        return
    workeroutput = getattr(session.config, "workeroutput", None)
    if isinstance(workeroutput, dict):
        workeroutput[_RECORDS_KEY] = [asdict(record) for record in state.records]


def pytest_testnodedown(node: Any, error: Any) -> None:
    if error is not None:
        return
    config = getattr(node, "config", None)
    state = _state_or_none(config)
    if state is None:
        return
    workeroutput = getattr(node, "workeroutput", None)
    if not isinstance(workeroutput, dict):
        return
    entries = workeroutput.get(_RECORDS_KEY, [])
    if not isinstance(entries, list):
        return
    for entry in entries:
        if isinstance(entry, dict):
            state.records.append(RunRecord.from_dict(entry))


def pytest_terminal_summary(
    terminalreporter: Any,
    exitstatus: int,
    config: pytest.Config,
) -> None:
    state = _state_or_none(config)
    if state is None or state.worker.is_xdist_worker or not state.records:
        return

    terminalreporter.section("StrobEngine load results")
    ordered = sorted(
        state.records,
        key=lambda record: (record.nodeid, record.worker_id, record.url),
    )
    for record in ordered:
        stopped = f" stopped={record.stop_reason or 'yes'}" if record.stopped else ""
        terminalreporter.write_line(
            f"{record.nodeid} [{record.worker_id}] {record.url} "
            f"requests={record.total_requests} errors={record.total_errors} "
            f"req/s={record.requests_per_second:.1f} "
            f"avg={record.average_latency_ms:.2f}ms "
            f"p95={record.p95_latency_ms:.2f}ms "
            f"p99={record.p99_latency_ms:.2f}ms{stopped}"
        )
