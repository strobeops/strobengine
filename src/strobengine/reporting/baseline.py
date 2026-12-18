"""Baseline artifact loading and delta comparison for historical reporting."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any, TypedDict, cast

from strobengine.report_schema import ReportArtifactDict
from strobengine.reporting import us_to_ms


class ComparisonDict(TypedDict):
    """Delta metrics between a current run and a stored baseline artifact.

    Key set is pinned to :func:`compute_comparison` output by
    ``tests/test_report_boundaries.py``.
    """

    baseline_timestamp: str
    baseline_url: str
    latency_p95_delta: float
    rps_delta: float
    error_rate_delta: float
    baseline_rps: float
    baseline_p95_ms: float
    baseline_error_rate: float
    current_rps: float
    current_p95_ms: float
    current_error_rate: float


def load_baseline_artifact(
    report_dir: Path = Path(".strobengine/reports"),
    baseline_file: Path | None = None,
) -> ReportArtifactDict | None:
    """Load baseline artifact from explicit file or latest.json pointer.

    Returns None if no baseline is available or file is corrupt.
    """
    try:
        if baseline_file:
            if not baseline_file.exists():
                print(
                    f"[warning] Baseline file not found: {baseline_file}",
                    file=sys.stderr,
                )
                return None
            return cast(
                ReportArtifactDict,
                json.loads(baseline_file.read_text(encoding="utf-8")),
            )

        # Try latest.json pointer
        latest_path = report_dir / "latest.json"
        if latest_path.exists():
            pointer = json.loads(latest_path.read_text(encoding="utf-8"))
            report_path = report_dir / pointer["latest_report"]
            if report_path.exists():
                return cast(
                    ReportArtifactDict,
                    json.loads(report_path.read_text(encoding="utf-8")),
                )

        return None
    except (json.JSONDecodeError, KeyError, OSError) as e:
        print(f"[warning] Could not load baseline: {e}", file=sys.stderr)
        return None


def compute_comparison(
    current: Mapping[str, Any], baseline: Mapping[str, Any]
) -> ComparisonDict:
    """Compute delta metrics between current and baseline runs.

    Returns a dict with baseline metadata, current values, and percentage/point
    deltas for RPS, P95 latency, and error rate.

    Raises ValueError if either artifact is missing required keys or has
    malformed (non-dictionary) sections.
    """

    def pct_delta(curr_val: float, base_val: float) -> float:
        if base_val == 0:
            return 0.0 if curr_val == 0 else 100.0
        return round(((curr_val - base_val) / base_val) * 100, 2)

    # Validate required structure
    for label, artifact in [("current", current), ("baseline", baseline)]:
        if not isinstance(artifact, dict):
            raise ValueError(f"Invalid {label} artifact: expected a dictionary")
        for key in ["summary", "latency_percentiles", "metadata"]:
            if key not in artifact:
                raise ValueError(
                    f"Invalid {label} artifact: missing required key '{key}'"
                )
            if not isinstance(artifact[key], dict):
                raise ValueError(
                    f"Invalid {label} artifact: '{key}' must be a dictionary"
                )
        for subkey in ["rps", "total_requests", "failed_requests"]:
            if subkey not in artifact["summary"]:
                raise ValueError(
                    f"Invalid {label} artifact: missing 'summary.{subkey}'"
                )
        for subkey in ["p95_us"]:
            if subkey not in artifact["latency_percentiles"]:
                raise ValueError(
                    f"Invalid {label} artifact: missing 'latency_percentiles.{subkey}'"
                )
        for subkey in ["timestamp", "target_url"]:
            if subkey not in artifact["metadata"]:
                raise ValueError(
                    f"Invalid {label} artifact: missing 'metadata.{subkey}'"
                )

    curr_summary = current["summary"]
    base_summary = baseline["summary"]
    curr_lp = current["latency_percentiles"]
    base_lp = baseline["latency_percentiles"]

    curr_error_rate = (
        (curr_summary["failed_requests"] / curr_summary["total_requests"] * 100)
        if curr_summary["total_requests"] > 0
        else 0.0
    )
    base_error_rate = (
        (base_summary["failed_requests"] / base_summary["total_requests"] * 100)
        if base_summary["total_requests"] > 0
        else 0.0
    )

    return {
        "baseline_timestamp": baseline["metadata"]["timestamp"],
        "baseline_url": baseline["metadata"]["target_url"],
        "latency_p95_delta": pct_delta(curr_lp["p95_us"], base_lp["p95_us"]),
        "rps_delta": pct_delta(curr_summary["rps"], base_summary["rps"]),
        "error_rate_delta": round(curr_error_rate - base_error_rate, 2),
        "baseline_rps": base_summary["rps"],
        "baseline_p95_ms": us_to_ms(base_lp["p95_us"]),
        "baseline_error_rate": round(base_error_rate, 2),
        "current_rps": curr_summary["rps"],
        "current_p95_ms": us_to_ms(curr_lp["p95_us"]),
        "current_error_rate": round(curr_error_rate, 2),
    }


def print_cli_comparison(comparison: ComparisonDict) -> None:
    """Print baseline comparison table to terminal using Rich."""
    from rich.console import Console
    from rich.table import Table

    console = Console()
    table = Table(title="Historical Comparison", show_lines=True, padding=(0, 1))
    table.add_column("Metric", style="bold cyan", no_wrap=True)
    table.add_column("Baseline", justify="right")
    table.add_column("Current", justify="right")
    table.add_column("Delta", justify="right")

    # RPS — positive delta = improvement (more throughput)
    rps_color = (
        "green"
        if comparison["rps_delta"] > 0
        else "red"
        if comparison["rps_delta"] < 0
        else "white"
    )
    table.add_row(
        "RPS",
        f"{comparison['baseline_rps']:.2f}",
        f"{comparison['current_rps']:.2f}",
        f"[{rps_color}]{comparison['rps_delta']:+.2f}%[/{rps_color}]",
    )

    # P95 Latency — negative delta = improvement (lower latency)
    p95_color = (
        "green"
        if comparison["latency_p95_delta"] < 0
        else "red"
        if comparison["latency_p95_delta"] > 0
        else "white"
    )
    table.add_row(
        "P95 Latency",
        f"{comparison['baseline_p95_ms']:.2f} ms",
        f"{comparison['current_p95_ms']:.2f} ms",
        f"[{p95_color}]{comparison['latency_p95_delta']:+.2f}%[/{p95_color}]",
    )

    # Error Rate — negative delta = improvement (fewer errors)
    err_color = (
        "green"
        if comparison["error_rate_delta"] < 0
        else "red"
        if comparison["error_rate_delta"] > 0
        else "white"
    )
    table.add_row(
        "Error Rate",
        f"{comparison['baseline_error_rate']:.2f}%",
        f"{comparison['current_error_rate']:.2f}%",
        f"[{err_color}]{comparison['error_rate_delta']:+.2f}pp[/{err_color}]",
    )

    console.print()
    console.print(table)
    console.print()
