import asyncio
import threading
import time

import pytest

from strobengine import (
    AbortedError,
    RequestOptions,
    StrobEngine,
    run_many,
    run_many_async,
)
from strobengine._strobengine import HISTOGRAM_BUCKET_ORDER

from .factories import make_summary

_TRACKING_LOCK = threading.Lock()
_TRACKING_ACTIVE = 0
_TRACKING_PEAK = 0


class TrackingEngine(StrobEngine):
    def run(self):
        global _TRACKING_ACTIVE, _TRACKING_PEAK

        with _TRACKING_LOCK:
            _TRACKING_ACTIVE += 1
            _TRACKING_PEAK = max(_TRACKING_PEAK, _TRACKING_ACTIVE)
        try:
            time.sleep(0.15)
            return make_summary(url=self.config.url)
        finally:
            with _TRACKING_LOCK:
                _TRACKING_ACTIVE -= 1


def _options() -> RequestOptions:
    return RequestOptions(no_progress=True, no_save=True)


def _engine(
    url: str,
    *,
    concurrency: int = 1,
    duration: int = 1,
    options: RequestOptions | None = None,
) -> StrobEngine:
    return StrobEngine.load_test(
        url=url,
        concurrency=concurrency,
        duration=duration,
        options=options or _options(),
    )


class TestRunManyAsync:
    async def test_returns_per_engine_and_aggregate_results(self, local_server: str):
        engines = [
            _engine(f"{local_server}/one", concurrency=1),
            _engine(f"{local_server}/two", concurrency=2),
        ]

        result = await run_many_async(engines)

        assert [run.engine for run in result.runs] == engines
        assert [run.url for run in result.runs] == [
            f"{local_server}/one",
            f"{local_server}/two",
        ]
        assert len(result.summaries) == 2
        assert not result.errors

        aggregate = result.aggregate
        total_requests = sum(summary.total_requests for summary in result.summaries)
        total_errors = sum(summary.total_errors for summary in result.summaries)
        total_bytes = sum(summary.total_bytes_received for summary in result.summaries)

        assert aggregate.total_requests == total_requests
        assert aggregate.total_errors == total_errors
        assert aggregate.successful_requests == total_requests - total_errors
        assert aggregate.total_bytes_received == total_bytes
        assert aggregate.total_workers == sum(
            summary.workers for summary in result.summaries
        )
        assert aggregate.duration_secs > 0
        assert aggregate.requests_per_second == pytest.approx(
            total_requests / aggregate.duration_secs
        )
        assert aggregate.error_rate_percent == pytest.approx(
            total_errors / total_requests * 100.0
        )

        weighted = (
            sum(
                summary.average_latency_ms * summary.total_requests
                for summary in result.summaries
            )
            / total_requests
        )
        assert aggregate.average_latency_ms == pytest.approx(weighted)
        assert aggregate.worst_p95_latency_ms == max(
            summary.p95_latency_ms for summary in result.summaries
        )

        merged_codes: dict[int, int] = {}
        for summary in result.summaries:
            for code, count in summary.status_codes.items():
                merged_codes[code] = merged_codes.get(code, 0) + count
        assert aggregate.status_codes == merged_codes

        assert set(aggregate.latency_histogram) == set(HISTOGRAM_BUCKET_ORDER)
        for bucket in HISTOGRAM_BUCKET_ORDER:
            assert aggregate.latency_histogram[bucket] == sum(
                summary.latency_histogram.get(bucket, 0) for summary in result.summaries
            )

    async def test_empty_batch_and_duplicate_engine_are_rejected(
        self, local_server: str
    ):
        with pytest.raises(ValueError, match="at least one"):
            await run_many_async([])

        engine = _engine(local_server)
        with pytest.raises(ValueError, match="twice"):
            await run_many_async([engine, engine])

    async def test_fail_fast_aborts_siblings(self, local_server: str):
        def callback(context):
            raise ValueError("callback boom")

        failing = _engine(
            local_server,
            duration=5,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        sibling = _engine(local_server, duration=10)

        started = time.monotonic()
        with pytest.raises(AbortedError, match="callback boom"):
            await run_many_async([failing, sibling])

        assert time.monotonic() - started < 5
        assert not failing.is_running
        assert not sibling.is_running

    async def test_collect_mode_returns_errors_and_aggregates_successes(
        self, local_server: str
    ):
        def callback(context):
            raise ValueError("collect boom")

        failing = _engine(
            local_server,
            duration=5,
            options=RequestOptions(
                on_iteration=callback,
                no_progress=True,
                no_save=True,
            ),
        )
        sibling = _engine(local_server, duration=1)

        result = await run_many_async(
            [failing, sibling],
            on_error="collect",
        )

        assert len(result.runs) == 2
        assert len(result.errors) == 1
        assert isinstance(result.errors[0], AbortedError)
        assert len(result.summaries) == 1
        assert result.aggregate.total_requests == result.summaries[0].total_requests
        assert result.aggregate.total_errors == result.summaries[0].total_errors

        with pytest.raises(AbortedError, match="collect boom"):
            result.raise_for_errors()

    async def test_cancellation_aborts_all_engines(self, local_server: str):
        engines = [_engine(local_server, duration=10) for _ in range(2)]
        task = asyncio.create_task(run_many_async(engines))

        while not all(engine.is_running for engine in engines):
            await asyncio.sleep(0.01)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert all(not engine.is_running for engine in engines)

    async def test_running_engine_is_rejected_without_interrupting_it(
        self, local_server: str
    ):
        engine = _engine(local_server, duration=10)
        run_task = asyncio.create_task(engine.run_async())
        while not engine.is_running:
            await asyncio.sleep(0.01)

        with pytest.raises(ValueError, match="already running"):
            await run_many_async([engine])

        assert engine.is_running
        engine.abort("test cleanup")
        with pytest.raises(AbortedError):
            await run_task

    async def test_max_concurrency_limits_parallel_runs(self):
        global _TRACKING_PEAK

        with _TRACKING_LOCK:
            _TRACKING_PEAK = 0

        engines = [
            TrackingEngine(
                url=f"http://127.0.0.1:1/{index}",
                concurrency=1,
                duration=1,
            )
            for index in range(4)
        ]

        result = await run_many_async(engines, max_concurrency=2)

        assert len(result.summaries) == 4
        assert _TRACKING_PEAK == 2
        assert all(not engine.config.no_progress for engine in engines)

    async def test_run_many_rejects_a_running_event_loop(self, local_server: str):
        engine = _engine(local_server)
        with pytest.raises(RuntimeError, match="run_many_async"):
            run_many([engine])


def test_sync_run_many_returns_summary(local_server: str):
    engine = _engine(local_server)

    result = run_many([engine])

    assert len(result.summaries) == 1
    assert result.aggregate.total_requests == result.summaries[0].total_requests
    assert not result.errors
