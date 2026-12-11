"""Concurrent multi-engine runs with per-run and aggregate summaries.

``run_many`` / ``run_many_async`` execute several independent ``StrobEngine``
instances at once. Each engine keeps its own Tokio runtime and report output;
this module only coordinates lifecycle, failure handling, and a conservative
aggregate view of the results.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal

from strobengine._strobengine import HISTOGRAM_BUCKET_ORDER, TestSummary
from strobengine.engine import StrobEngine

ErrorPolicy = Literal["abort", "collect"]


@dataclass(frozen=True, slots=True)
class EngineRun:
    """Outcome for one engine in a ``run_many`` batch."""

    engine: StrobEngine = field(repr=False, compare=False)
    summary: TestSummary | None
    error: Exception | None
    started_at: float
    finished_at: float
    saved_report_path: str | None

    @property
    def duration_secs(self) -> float:
        """Wall-clock duration of this engine's run."""
        return self.finished_at - self.started_at

    @property
    def url(self) -> str:
        """Target URL from the engine's configuration."""
        return self.engine.config.url


@dataclass(frozen=True, slots=True)
class AggregateSummary:
    """Defensible aggregate metrics across the successful runs in a batch.

    Latency percentiles are deliberately *not* merged: the per-engine summaries
    only expose rounded histogram buckets, so the aggregate reports worst-run
    percentiles instead of inventing combined tail statistics.
    """

    total_requests: int
    total_errors: int
    successful_requests: int
    total_bytes_received: int
    duration_secs: float
    requests_per_second: float
    error_rate_percent: float
    average_latency_ms: float
    min_latency_ms: float
    max_latency_ms: float
    worst_p50_latency_ms: float
    worst_p90_latency_ms: float
    worst_p95_latency_ms: float
    worst_p99_latency_ms: float
    total_workers: int
    status_codes: dict[int, int]
    latency_histogram: dict[str, int]
    stopped: bool
    stop_reason: str | None
    timestamp: str


@dataclass(frozen=True, slots=True)
class RunManyResult:
    """Per-engine outcomes plus a conservative aggregate view."""

    runs: tuple[EngineRun, ...]
    aggregate: AggregateSummary

    @property
    def summaries(self) -> tuple[TestSummary, ...]:
        """Summaries from successful runs, in input order."""
        return tuple(run.summary for run in self.runs if run.summary is not None)

    @property
    def errors(self) -> tuple[Exception, ...]:
        """Failures collected in ``on_error="collect"`` mode."""
        return tuple(run.error for run in self.runs if run.error is not None)

    def raise_for_errors(self) -> None:
        """Re-raise collected failures, preserving a single original error."""
        errors = self.errors
        if not errors:
            return
        if len(errors) == 1:
            raise errors[0]
        raise ExceptionGroup("run_many completed with errors", list(errors))


def _validate_engines(engines: Sequence[StrobEngine]) -> tuple[StrobEngine, ...]:
    batch = tuple(engines)
    if not batch:
        raise ValueError("engines must contain at least one StrobEngine")

    seen: set[int] = set()
    for engine in batch:
        if not isinstance(engine, StrobEngine):
            raise TypeError(
                f"expected StrobEngine instances, got {type(engine).__name__}"
            )
        if engine.is_running:
            raise ValueError(f"engine is already running: {engine.config.url}")
        identifier = id(engine)
        if identifier in seen:
            raise ValueError(
                "the same StrobEngine cannot appear twice in one run_many batch"
            )
        seen.add(identifier)
    return batch


def _resolve_limit(max_concurrency: int | None, count: int) -> int:
    if max_concurrency is None:
        return count
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be at least 1")
    return min(max_concurrency, count)


def _validate_error_policy(on_error: str) -> None:
    if on_error not in ("abort", "collect"):
        raise ValueError("on_error must be 'abort' or 'collect'")


def _run_engine(
    engine: StrobEngine,
    suppress_progress: bool,
    batch_start: float,
) -> EngineRun:
    previous_progress = engine.config.no_progress
    if suppress_progress:
        engine.config.no_progress = True

    started_at = time.perf_counter() - batch_start
    summary: TestSummary | None
    error: Exception | None
    try:
        summary = engine.run()
        error = None
    except Exception as exc:
        summary = None
        error = exc
    finally:
        if suppress_progress:
            engine.config.no_progress = previous_progress

    finished_at = time.perf_counter() - batch_start
    return EngineRun(
        engine=engine,
        summary=summary,
        error=error,
        started_at=started_at,
        finished_at=finished_at,
        saved_report_path=(engine.saved_report_path if error is None else None),
    )


async def _run_one(
    loop: asyncio.AbstractEventLoop,
    pool: ThreadPoolExecutor,
    engine: StrobEngine,
    semaphore: asyncio.Semaphore,
    suppress_progress: bool,
    batch_start: float,
) -> EngineRun:
    async with semaphore:
        return await loop.run_in_executor(
            pool, _run_engine, engine, suppress_progress, batch_start
        )


async def _abort_and_wait(
    engines: Sequence[StrobEngine],
    tasks: Sequence[asyncio.Task[EngineRun]],
    reason: str,
) -> None:
    for engine in engines:
        engine.abort(reason)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def _wait_fail_fast(
    tasks: Sequence[asyncio.Task[EngineRun]],
) -> list[EngineRun]:
    pending = set(tasks)
    outcomes: dict[asyncio.Task[EngineRun], EngineRun] = {}

    while pending:
        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            outcome = task.result()
            outcomes[task] = outcome
            if outcome.error is not None:
                raise outcome.error

    return [outcomes[task] for task in tasks]


def _aggregate_summaries(
    runs: Sequence[EngineRun],
    duration_secs: float,
    timestamp: str,
) -> AggregateSummary:
    summaries = [run.summary for run in runs if run.summary is not None]
    total_requests = sum(summary.total_requests for summary in summaries)
    total_errors = sum(summary.total_errors for summary in summaries)
    total_bytes = sum(summary.total_bytes_received for summary in summaries)
    total_workers = sum(summary.workers for summary in summaries)

    with_requests = [summary for summary in summaries if summary.total_requests > 0]
    average_latency_ms = (
        sum(
            summary.average_latency_ms * summary.total_requests for summary in summaries
        )
        / total_requests
        if total_requests
        else 0.0
    )

    status_codes: dict[int, int] = {}
    for summary in summaries:
        for code, count in summary.status_codes.items():
            status_codes[code] = status_codes.get(code, 0) + count

    latency_histogram = {bucket: 0 for bucket in HISTOGRAM_BUCKET_ORDER}
    for summary in summaries:
        for bucket, count in summary.latency_histogram.items():
            latency_histogram[bucket] = latency_histogram.get(bucket, 0) + count

    stop_reasons = sorted(
        {summary.stop_reason for summary in summaries if summary.stop_reason}
    )
    successful_requests = max(total_requests - total_errors, 0)

    return AggregateSummary(
        total_requests=total_requests,
        total_errors=total_errors,
        successful_requests=successful_requests,
        total_bytes_received=total_bytes,
        duration_secs=duration_secs,
        requests_per_second=(
            total_requests / duration_secs if duration_secs > 0 else 0.0
        ),
        error_rate_percent=(
            total_errors / total_requests * 100.0 if total_requests else 0.0
        ),
        average_latency_ms=average_latency_ms,
        min_latency_ms=min(
            (summary.min_latency_ms for summary in with_requests), default=0.0
        ),
        max_latency_ms=max(
            (summary.max_latency_ms for summary in with_requests), default=0.0
        ),
        worst_p50_latency_ms=max(
            (summary.p50_latency_ms for summary in with_requests), default=0.0
        ),
        worst_p90_latency_ms=max(
            (summary.p90_latency_ms for summary in with_requests), default=0.0
        ),
        worst_p95_latency_ms=max(
            (summary.p95_latency_ms for summary in with_requests), default=0.0
        ),
        worst_p99_latency_ms=max(
            (summary.p99_latency_ms for summary in with_requests), default=0.0
        ),
        total_workers=total_workers,
        status_codes=status_codes,
        latency_histogram=latency_histogram,
        stopped=any(summary.stopped for summary in summaries),
        stop_reason="; ".join(stop_reasons) if stop_reasons else None,
        timestamp=timestamp,
    )


async def run_many_async(
    engines: Sequence[StrobEngine],
    *,
    max_concurrency: int | None = None,
    on_error: ErrorPolicy = "abort",
    suppress_progress: bool = True,
) -> RunManyResult:
    """Run several engines concurrently and return per-run and aggregate results.

    By default the first failure aborts every sibling engine and is re-raised.
    With ``on_error="collect"``, failures are recorded on the result and only
    successful summaries contribute to the aggregate.
    """
    batch = _validate_engines(engines)
    _validate_error_policy(on_error)
    limit = _resolve_limit(max_concurrency, len(batch))

    loop = asyncio.get_running_loop()
    batch_start = time.perf_counter()
    semaphore = asyncio.Semaphore(limit)
    pool = ThreadPoolExecutor(
        max_workers=limit, thread_name_prefix="strobengine-run-many"
    )
    tasks = [
        asyncio.create_task(
            _run_one(
                loop,
                pool,
                engine,
                semaphore,
                suppress_progress,
                batch_start,
            )
        )
        for engine in batch
    ]

    try:
        if on_error == "collect":
            completed = await asyncio.gather(*tasks, return_exceptions=True)
            runs: list[EngineRun] = []
            for outcome in completed:
                if isinstance(outcome, BaseException):
                    raise outcome
                runs.append(outcome)
        else:
            runs = await _wait_fail_fast(tasks)
    except asyncio.CancelledError:
        await _abort_and_wait(batch, tasks, "run_many cancelled")
        raise
    except BaseException:
        await _abort_and_wait(batch, tasks, "run_many sibling run failed")
        raise
    finally:
        pool.shutdown(wait=True, cancel_futures=True)

    aggregate = _aggregate_summaries(
        tuple(runs),
        time.perf_counter() - batch_start,
        datetime.now(UTC).isoformat(),
    )
    return RunManyResult(runs=tuple(runs), aggregate=aggregate)


def run_many(
    engines: Sequence[StrobEngine],
    *,
    max_concurrency: int | None = None,
    on_error: ErrorPolicy = "abort",
    suppress_progress: bool = True,
) -> RunManyResult:
    """Synchronous convenience wrapper around :func:`run_many_async`."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(
            run_many_async(
                engines,
                max_concurrency=max_concurrency,
                on_error=on_error,
                suppress_progress=suppress_progress,
            )
        )
    raise RuntimeError(
        "run_many() cannot be called from a running event loop; "
        "await run_many_async() instead"
    )
