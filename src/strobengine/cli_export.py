"""Report output and export pipeline shared by the load/stress/spike commands.

Extracted from ``cli.py`` so the terminal printing, baseline comparison, and
HTML/Markdown/JUnit/CSV generation live in one focused module. Import of the
heavy `reporting.*` generators stays lazy (inside the functions) so the base
CLI import remains light.
"""

from __future__ import annotations

import json
import sys
from dataclasses import asdict, dataclass
from typing import Any

from strobengine._strobengine import TestConfig, TestSummary
from strobengine.reporter import print_summary
from strobengine.runner import RunManyResult


@dataclass
class ExportOptions:
    """Options controlling report output and persistence."""

    output_dir: str | None = None
    no_save: bool = False
    html_output: str | None = None
    compare_to: str | None = None
    export_markdown: str | None = None
    export_junit: str | None = None
    export_csv: str | None = None
    json_output: bool = False


def _report_saved(filepath: str | None, exports: ExportOptions) -> None:
    """Print report path to stderr unless in JSON mode or saving is disabled."""
    if filepath and not exports.json_output and not exports.no_save:
        print(f"Report saved to {filepath}", file=sys.stderr)


def _many_payload(result: RunManyResult) -> dict[str, Any]:
    """Build the JSON envelope for a multi-target run."""
    return {
        "runs": [
            {
                "url": run.url,
                "summary": (run.summary.to_dict() if run.summary is not None else None),
                "error": str(run.error) if run.error is not None else None,
            }
            for run in result.runs
        ],
        "aggregate": asdict(result.aggregate),
    }


def _print_many_summary(result: RunManyResult) -> None:
    """Print a compact per-target table plus aggregate metrics."""
    print()
    print("Multi-Target Load Test Results")
    print()
    print(
        f"{'Target':<40} {'Requests':>10} {'Errors':>8} "
        f"{'Req/s':>10} {'Avg ms':>9} {'P95 ms':>9}"
    )

    for run in result.runs:
        summary = run.summary
        if summary is None:
            print(f"{run.url:<40} failed: {run.error}")
            continue
        rps = (
            summary.total_requests / summary.duration_secs
            if summary.duration_secs > 0
            else 0.0
        )
        print(
            f"{summary.url:<40} {summary.total_requests:>10,} "
            f"{summary.total_errors:>8,} {rps:>10.1f} "
            f"{summary.average_latency_ms:>9.2f} {summary.p95_latency_ms:>9.2f}"
        )

    aggregate = result.aggregate
    print()
    print("Aggregate:")
    print(
        f"  Requests: {aggregate.total_requests:,}  "
        f"Errors: {aggregate.total_errors:,}  "
        f"Req/s: {aggregate.requests_per_second:.1f}"
    )
    print(
        f"  Avg latency: {aggregate.average_latency_ms:.2f} ms  "
        f"Worst-run P95: {aggregate.worst_p95_latency_ms:.2f} ms  "
        f"Worst-run P99: {aggregate.worst_p99_latency_ms:.2f} ms"
    )
    print(f"  Total configured workers: {aggregate.total_workers}")
    print()


def _output_many_results(
    result: RunManyResult,
    exports: ExportOptions,
) -> None:
    """Emit multi-target results and per-engine report locations."""
    if exports.json_output:
        print(json.dumps(_many_payload(result), indent=2))
    else:
        _print_many_summary(result)
        for run in result.runs:
            _report_saved(run.saved_report_path, exports)


def _output_results(
    summary: TestSummary,
    config: TestConfig,
    exports: ExportOptions,
    saved_report_path: str | None = None,
) -> None:
    print_summary(summary, json_output=exports.json_output)
    _report_saved(saved_report_path, exports)

    # Compute comparison (runs for both --html and terminal display)
    comparison = None
    if exports.compare_to:
        from pathlib import Path

        from strobengine.reporter import build_artifact_dict
        from strobengine.reporting.baseline import (
            compute_comparison,
            load_baseline_artifact,
        )

        baseline = load_baseline_artifact(baseline_file=Path(exports.compare_to))
        if baseline:
            current = build_artifact_dict(summary, config)
            try:
                comparison = compute_comparison(current, baseline)
            except (ValueError, KeyError, TypeError) as e:
                print(f"[warning] Skipping comparison: {e}", file=sys.stderr)
                comparison = None
            if comparison is not None and not exports.json_output:
                from strobengine.reporting.baseline import print_cli_comparison

                print_cli_comparison(comparison)

    if exports.html_output:
        from strobengine.reporting.html_report import save_html_report

        save_html_report(summary, config, exports.html_output, comparison=comparison)
        _report_saved(exports.html_output, exports)

    # Export formats
    if exports.export_markdown:
        from strobengine.reporting.markdown_report import save_markdown_report

        save_markdown_report(summary, config, exports.export_markdown)
        _report_saved(exports.export_markdown, exports)

    if exports.export_junit:
        from strobengine.reporting.junit_report import save_junit_report

        save_junit_report(summary, config, exports.export_junit)
        _report_saved(exports.export_junit, exports)

    if exports.export_csv:
        from strobengine.reporting.csv_report import save_csv_report

        save_csv_report(summary, config, exports.export_csv)
        _report_saved(exports.export_csv, exports)
