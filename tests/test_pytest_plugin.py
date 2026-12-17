"""Tests for the optional pytest / pytest-xdist integration."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

from strobengine.persistence import DEFAULT_REPORT_DIR
from strobengine.pytest_plugin import (
    RunRecord,
    WorkerInfo,
    _detect_worker,
)
from strobengine.rng import _derive_test_seed, _derive_worker_seed

_FAKE_ENGINE = """
import asyncio
import json

from strobengine import TestSummary as RunSummary


class FakeEngine:
    saved_report_path = None

    def __init__(self, url: str) -> None:
        self.url = url

    def run(self) -> RunSummary:
        return RunSummary.from_json(
            json.dumps(
                {
                    "url": self.url,
                    "total_requests": 100,
                    "total_errors": 0,
                    "duration_secs": 2.0,
                    "average_latency_ms": 12.5,
                    "p95_latency_ms": 25.0,
                    "p99_latency_ms": 40.0,
                }
            )
        )

    async def run_async(self) -> RunSummary:
        return self.run()
"""


def _run_pytest(
    tmp_path: Path,
    source: str,
    *args: str,
) -> subprocess.CompletedProcess[str]:
    test_file = tmp_path / "test_plugin_sample.py"
    test_file.write_text(textwrap.dedent(source), encoding="utf-8")
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    for key in list(env):
        if key.startswith("PYTEST_XDIST"):
            env.pop(key)
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            *args,
            str(test_file),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


class TestWorkerInfo:
    def test_master_and_worker_report_dirs(self, tmp_path: Path) -> None:
        master = WorkerInfo("master", 0, 1, False)
        assert master.report_dir() == Path(DEFAULT_REPORT_DIR)
        assert master.report_dir(tmp_path) == tmp_path

        worker = WorkerInfo("gw3", 3, 4, True)
        assert worker.report_dir(tmp_path) == tmp_path / "gw3"

    def test_worker_ids_are_sanitized_for_report_paths(self, tmp_path: Path) -> None:
        worker = WorkerInfo("../../escape", 1, 2, True)
        target = worker.report_dir(tmp_path)
        assert target.parent == tmp_path
        assert "/" not in target.name

        fallback = WorkerInfo("..", 2, 3, True)
        assert fallback.report_dir(tmp_path) == tmp_path / "worker-2"

    def test_seed_helpers_match_rng_and_are_stable(self) -> None:
        worker = WorkerInfo("gw2", 2, 4, True)
        assert worker.seed_for(42) == _derive_worker_seed(42, 2)
        assert worker.seed_for(42) != WorkerInfo("gw3", 3, 4, True).seed_for(42)
        nodeid = "tests/test_plugin_sample.py::test_one"
        assert _derive_test_seed(42, nodeid) == _derive_test_seed(42, nodeid)
        assert _derive_test_seed(42, nodeid) != _derive_test_seed(
            42, "tests/test_plugin_sample.py::test_two"
        )

    def test_detect_worker_from_workerinput(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
        monkeypatch.delenv("PYTEST_XDIST_WORKER_COUNT", raising=False)
        config = SimpleNamespace(workerinput={"workerid": "gw12", "workercount": 16})
        worker = _detect_worker(config)  # type: ignore[arg-type]
        assert worker == WorkerInfo("gw12", 12, 16, True)

    def test_detect_worker_from_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw4")
        monkeypatch.setenv("PYTEST_XDIST_WORKER_COUNT", "8")
        worker = _detect_worker(SimpleNamespace())  # type: ignore[arg-type]
        assert worker == WorkerInfo("gw4", 4, 8, True)

    def test_detect_master_without_xdist(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
        monkeypatch.delenv("PYTEST_XDIST_WORKER_COUNT", raising=False)
        worker = _detect_worker(SimpleNamespace())  # type: ignore[arg-type]
        assert worker == WorkerInfo("master", 0, 1, False)

    def test_run_record_round_trip(self) -> None:
        raw = {
            "nodeid": "test_x.py::test_one",
            "worker_id": "gw1",
            "url": "http://local/one",
            "total_requests": 10,
            "total_errors": 1,
            "duration_secs": 2.0,
            "requests_per_second": 5.0,
            "average_latency_ms": 1.5,
            "p95_latency_ms": 2.5,
            "p99_latency_ms": 3.5,
            "stopped": True,
            "stop_reason": "SIGINT",
            "saved_report_path": "/tmp/report.json",
        }
        record = RunRecord.from_dict(raw)
        assert record == RunRecord(**raw)


class TestPluginFixtures:
    def test_single_process_runner_and_terminal_summary(self, tmp_path: Path) -> None:
        result = _run_pytest(
            tmp_path,
            _FAKE_ENGINE
            + """
def test_one(strobengine_runner):
    assert strobengine_runner.worker.worker_id == "master"
    assert not strobengine_runner.worker.is_xdist_worker
    summary = strobengine_runner.run(FakeEngine("http://local/one"))
    assert summary.total_requests == 100
    assert strobengine_runner.report_dir.name == "reports"


def test_async(strobengine_runner):
    summary = asyncio.run(
        strobengine_runner.run_async(FakeEngine("http://local/two"))
    )
    assert summary.total_errors == 0
""",
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert "StrobEngine load results" in result.stdout
        assert "test_one [master] http://local/one" in result.stdout
        assert "requests=100 errors=0" in result.stdout
        assert "p95=25.00ms" in result.stdout
        assert "test_async [master] http://local/two" in result.stdout
        assert result.stdout.count("StrobEngine load results") == 1

    def test_plugin_is_inert_without_fixtures(self, tmp_path: Path) -> None:
        result = _run_pytest(tmp_path, "def test_plain():\n    assert 1 + 1 == 2\n")
        assert result.returncode == 0, result.stdout + result.stderr
        assert "StrobEngine load results" not in result.stdout

    def test_xdist_collects_worker_results_on_controller(self, tmp_path: Path) -> None:
        result = _run_pytest(
            tmp_path,
            _FAKE_ENGINE
            + """
import time


def _run(strobengine_runner, name: str) -> None:
    assert strobengine_runner.worker.is_xdist_worker
    assert strobengine_runner.worker.worker_count == 2
    assert strobengine_runner.report_dir.name in {"gw0", "gw1"}
    assert strobengine_runner.report_dir.name == strobengine_runner.worker.worker_id
    assert strobengine_runner.seed_for(1234) != 0
    time.sleep(0.15)
    strobengine_runner.run(FakeEngine(f"http://local/{name}"))


def test_one(strobengine_runner):
    _run(strobengine_runner, "one")


def test_two(strobengine_runner):
    _run(strobengine_runner, "two")


def test_three(strobengine_runner):
    _run(strobengine_runner, "three")


def test_four(strobengine_runner):
    _run(strobengine_runner, "four")
""",
            "-n",
            "2",
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert result.stdout.count("StrobEngine load results") == 1
        for name in ("one", "two", "three", "four"):
            assert f"http://local/{name}" in result.stdout
        assert "[gw0]" in result.stdout
        assert "[gw1]" in result.stdout
        assert "requests=100 errors=0" in result.stdout

    def test_real_engine_against_local_server(self, tmp_path: Path) -> None:
        result = _run_pytest(
            tmp_path,
            """
import contextlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from strobengine import RequestOptions, StrobEngine


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            self.wfile.write(b'{"status": "ok"}')


def test_local_load(strobengine_runner):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address
        engine = StrobEngine(
            url=f"http://{host}:{port}/health",
            concurrency=1,
            duration=1,
            options=RequestOptions(no_progress=True, no_save=True),
        )
        summary = strobengine_runner.run(engine)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    assert summary.total_requests > 0
    assert summary.total_errors == 0
""",
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert "test_local_load [master]" in result.stdout
        assert "http://127.0.0.1:" in result.stdout
        assert "requests=" in result.stdout
