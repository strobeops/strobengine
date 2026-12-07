import json
import threading
import time
from collections import defaultdict
from collections.abc import Generator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar
from urllib.request import urlopen

import pytest

from strobengine import (
    AbortedError,
    HttpOverrides,
    IterationContext,
    TestSummary as RunSummary,
)
from strobengine._strobengine import build_report_artifact_dict
from strobengine.engine import RequestOptions, StrobEngine


class EchoHandler(BaseHTTPRequestHandler):
    last_request: ClassVar[dict[str, object]] = {}
    lock = threading.Lock()

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _record(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        request = {
            "method": self.command,
            "path": self.path,
            "headers": {key.lower(): value for key, value in self.headers.items()},
            "body": raw.decode("utf-8", errors="replace"),
        }
        with type(self).lock:
            type(self).last_request = request
        self._send_json({"status": "ok"})

    def _send_json(self, payload: dict[str, object]) -> None:
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/last-echo":
            with type(self).lock:
                self._send_json(type(self).last_request)
            return
        self._record()

    def do_POST(self) -> None:
        self._record()


@pytest.fixture(scope="module")
def echo_server() -> Generator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), EchoHandler)
    ip, port = server.server_address
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://{ip}:{port}"
    server.shutdown()
    server.server_close()


@pytest.fixture(autouse=True)
def _reset_echo() -> None:
    with EchoHandler.lock:
        EchoHandler.last_request = {}


def _last_echo(server: str) -> dict[str, object]:
    with urlopen(f"{server}/last-echo") as response:
        return json.loads(response.read())


def _run_quiet(engine: StrobEngine) -> RunSummary:
    return engine.run()


class TestIterationContext:
    def test_constant_profile_reports_stable_vu_and_iter(self, local_server: str):
        seen: list[tuple[int, int, str | None]] = []

        def callback(context: IterationContext) -> None:
            seen.append((context.vu_id, context.iter, context.scenario))

        engine = StrobEngine.load_test(
            url=local_server,
            concurrency=2,
            duration=1,
            options=RequestOptions(
                scenario="checkout",
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        summary = _run_quiet(engine)

        assert summary.total_requests == len(seen)
        assert {vu_id for vu_id, _, _ in seen} == {0, 1}
        assert {scenario for _, _, scenario in seen} == {"checkout"}

        by_vu: dict[int, list[int]] = defaultdict(list)
        for vu_id, iteration, _ in seen:
            by_vu[vu_id].append(iteration)

        for iterations in by_vu.values():
            assert sorted(iterations) == list(range(len(iterations)))

        artifact = build_report_artifact_dict(summary, engine.config)
        assert artifact["metadata"]["cli_options"]["scenario"] == "checkout"

    def test_dynamic_profile_uses_bounded_slots(self, local_server: str):
        seen: list[tuple[int, int, str | None]] = []

        def callback(context: IterationContext) -> None:
            seen.append((context.vu_id, context.iter, context.scenario))

        engine = StrobEngine.stress_test(
            url=local_server,
            start_concurrency=1,
            max_concurrency=3,
            ramp_duration=1,
            hold_duration=1,
            options=RequestOptions(
                scenario="ramp",
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        summary = _run_quiet(engine)

        assert summary.total_requests == len(seen)
        assert all(vu_id in {0, 1, 2} for vu_id, _, _ in seen)
        assert {scenario for _, _, scenario in seen} == {"ramp"}

        by_vu: dict[int, list[int]] = defaultdict(list)
        for vu_id, iteration, _ in seen:
            by_vu[vu_id].append(iteration)

        for iterations in by_vu.values():
            assert sorted(iterations) == list(range(len(iterations)))

    def test_dynamic_profile_does_not_increment_iters_across_slots(
        self, local_server: str
    ):
        seen: set[tuple[int, int]] = set()

        def callback(context: IterationContext) -> None:
            key = (context.vu_id, context.iter)
            assert key not in seen
            seen.add(key)

        engine = StrobEngine.spike_test(
            url=local_server,
            baseline=1,
            peak_concurrency=2,
            pre_spike_duration=1,
            spike_duration=1,
            post_spike_duration=1,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        summary = _run_quiet(engine)

        assert summary.total_requests == len(seen)
        assert all(vu_id in {0, 1} for vu_id, _ in seen)
        for vu_id in {vu_id for vu_id, _ in seen}:
            iterations = sorted(iter for vu, iter in seen if vu == vu_id)
            assert iterations == list(range(len(iterations)))


class TestHttpOverrides:
    def test_form_method_url_and_headers_are_applied(self, echo_server: str):
        def callback(context: IterationContext) -> HttpOverrides:
            return HttpOverrides(
                url=f"{echo_server}/echo?vu={context.vu_id}",
                method="POST",
                headers=[("X-Key", "dynamic")],
                form=[("iteration", str(context.iter)), ("name", "two words")],
            )

        engine = StrobEngine.load_test(
            url="http://127.0.0.1:1/ignored",
            concurrency=1,
            duration=1,
            options=RequestOptions(
                headers=[("X-Key", "static")],
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        summary = _run_quiet(engine)
        echo = _last_echo(echo_server)

        assert summary.total_errors == 0
        assert echo["method"] == "POST"
        assert echo["path"].startswith("/echo?vu=")
        assert echo["headers"]["x-key"] == "dynamic"
        assert echo["headers"]["content-type"] == "application/x-www-form-urlencoded"
        assert echo["body"].startswith("iteration=")
        assert echo["body"].endswith("&name=two%20words")

    def test_body_override_replaces_static_body(self, echo_server: str):
        def callback(context: IterationContext) -> HttpOverrides:
            return HttpOverrides(body=f'{{"iteration": {context.iter}}}')

        engine = StrobEngine.load_test(
            url=f"{echo_server}/echo",
            concurrency=1,
            duration=1,
            options=RequestOptions(
                method="POST",
                body='{"static": true}',
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        summary = _run_quiet(engine)
        echo = _last_echo(echo_server)

        assert summary.total_errors == 0
        assert echo["body"].startswith('{"iteration": ')
        assert echo["headers"]["content-type"] == "application/json"

    def test_none_override_keeps_static_request(self, echo_server: str):
        def callback(context: IterationContext) -> None:
            return None

        engine = StrobEngine.load_test(
            url=f"{echo_server}/echo",
            concurrency=1,
            duration=1,
            options=RequestOptions(
                method="POST",
                body='{"static": true}',
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        summary = _run_quiet(engine)
        echo = _last_echo(echo_server)

        assert summary.total_errors == 0
        assert echo["method"] == "POST"
        assert echo["body"] == '{"static": true}'


class TestIterationCallbackFailures:
    def test_python_exception_aborts_the_run(self, local_server: str):
        def callback(context: IterationContext) -> None:
            raise ValueError("boom")

        engine = StrobEngine.load_test(
            url=local_server,
            concurrency=1,
            duration=5,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )

        with pytest.raises(AbortedError, match="ValueError: boom"):
            engine.run()

    def test_wrong_return_type_aborts_the_run(self, local_server: str):
        def callback(context: IterationContext) -> object:
            return "not overrides"

        engine = StrobEngine.load_test(
            url=local_server,
            concurrency=1,
            duration=5,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )

        with pytest.raises(AbortedError, match="HttpOverrides or None"):
            engine.run()

    def test_invalid_override_aborts_the_run(self, local_server: str):
        def callback(context: IterationContext) -> HttpOverrides:
            return HttpOverrides(method="NOT A METHOD")

        engine = StrobEngine.load_test(
            url=local_server,
            concurrency=1,
            duration=5,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )

        with pytest.raises(AbortedError, match="invalid override HTTP method"):
            engine.run()

    def test_callback_timeout_aborts_the_run(self, local_server: str):
        def callback(context: IterationContext) -> None:
            time.sleep(1.5)

        engine = StrobEngine.load_test(
            url=local_server,
            concurrency=1,
            duration=5,
            options=RequestOptions(
                timeout=1,
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )

        started = time.monotonic()
        with pytest.raises(AbortedError, match="callback timed out"):
            engine.run()
        assert time.monotonic() - started < 5

    def test_non_http_targets_are_rejected(self):
        def callback(context: IterationContext) -> None:
            return None

        engine = StrobEngine(
            url="ws://127.0.0.1:1/socket",
            concurrency=1,
            duration=1,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )

        with pytest.raises(ValueError, match="plain HTTP/HTTPS"):
            engine.run()

    def test_graphql_targets_are_rejected(self, local_server: str):
        def callback(context: IterationContext) -> None:
            return None

        engine = StrobEngine.load_test(
            url=local_server,
            concurrency=1,
            duration=1,
            options=RequestOptions(
                graphql_query="query { viewer { id } }",
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )

        with pytest.raises(ValueError, match="plain HTTP/HTTPS"):
            engine.run()

    def test_callback_must_be_synchronous_callable(self):
        with pytest.raises(TypeError, match="on_iteration must be callable"):
            RequestOptions(on_iteration="nope")

        async def callback(context: IterationContext) -> None:
            return None

        with pytest.raises(TypeError, match="synchronous"):
            RequestOptions(on_iteration=callback)
