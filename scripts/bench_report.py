#!/usr/bin/env python3
"""Summarize Criterion benchmark results and optional baseline changes.

Criterion stores one directory per benchmark id. After a run, ``new/`` holds
the current estimates and, when a baseline was available, ``change/`` holds
relative changes with confidence intervals. This script reads those JSON files
instead of parsing Criterion's terminal output.

It is report-only by default: regressions still exit 0. Pass
``--fail-on-regression`` once the baseline is stable enough to gate on.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

BaselineMode = Literal["seed", "compare", "update"]
_STATUS_ORDER = ("regressed", "improved", "unchanged", "new")


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    benchmark: str
    current_mean_ns: float
    change_percent: float | None
    ci_lower_percent: float | None
    ci_upper_percent: float | None
    status: str


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"failed to read {path}: {exc}") from exc


def _format_duration(ns: float) -> str:
    if ns < 1_000:
        return f"{ns:.2f} ns"
    if ns < 1_000_000:
        return f"{ns / 1_000:.2f} us"
    if ns < 1_000_000_000:
        return f"{ns / 1_000_000:.2f} ms"
    return f"{ns / 1_000_000_000:.2f} s"


def _load_results(
    results_root: Path, threshold_percent: float
) -> list[BenchmarkResult]:
    if not results_root.is_dir():
        raise ValueError(f"Criterion results directory not found: {results_root}")

    benchmarks: list[BenchmarkResult] = []

    for benchmark_file in sorted(results_root.rglob("benchmark.json")):
        new_dir = benchmark_file.parent
        if new_dir.name != "new":
            continue

        benchmark_meta = _read_json(benchmark_file)
        if not isinstance(benchmark_meta, dict):
            raise ValueError(f"invalid benchmark metadata: {benchmark_file}")

        benchmark_dir = new_dir.parent
        relative_id = benchmark_dir.relative_to(results_root).as_posix()
        raw_id = benchmark_meta.get("full_id")
        benchmark_id = str(raw_id) if raw_id else relative_id

        estimates = _read_json(new_dir / "estimates.json")
        try:
            current_mean_ns = float(estimates["mean"]["point_estimate"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"invalid estimates in {new_dir}") from exc

        change_path = benchmark_dir / "change" / "estimates.json"
        change_percent: float | None = None
        ci_lower_percent: float | None = None
        ci_upper_percent: float | None = None
        status = "new"

        if change_path.exists():
            change = _read_json(change_path)
            try:
                mean = change["mean"]
                point = float(mean["point_estimate"]) * 100.0
                interval = mean["confidence_interval"]
                lower = float(interval["lower_bound"]) * 100.0
                upper = float(interval["upper_bound"]) * 100.0
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"invalid change estimates in {change_path}") from exc

            change_percent = point
            ci_lower_percent = lower
            ci_upper_percent = upper
            if lower > threshold_percent and upper > threshold_percent:
                status = "regressed"
            elif lower < -threshold_percent and upper < -threshold_percent:
                status = "improved"
            else:
                status = "unchanged"

        benchmarks.append(
            BenchmarkResult(
                benchmark=benchmark_id,
                current_mean_ns=current_mean_ns,
                change_percent=change_percent,
                ci_lower_percent=ci_lower_percent,
                ci_upper_percent=ci_upper_percent,
                status=status,
            )
        )

    if not benchmarks:
        raise ValueError(f"no Criterion benchmark results found under {results_root}")
    return sorted(benchmarks, key=lambda item: item.benchmark)


def _counts(results: list[BenchmarkResult]) -> dict[str, int]:
    counts = {status: 0 for status in _STATUS_ORDER}
    for result in results:
        counts[result.status] += 1
    counts["total"] = len(results)
    return counts


def _change_text(value: float | None, *, signed: bool = True) -> str:
    if value is None:
        return "—"
    return f"{value:+.2f}%" if signed else f"{value:.2f}%"


def _render_markdown(
    results: list[BenchmarkResult],
    *,
    baseline_mode: BaselineMode,
    baseline_key: str | None,
    threshold_percent: float,
) -> str:
    counts = _counts(results)
    lines = [
        "# Criterion Benchmark Report",
        "",
        f"- **Baseline mode:** `{baseline_mode}`",
        f"- **Baseline cache key:** `{baseline_key or 'none'}`",
        f"- **Regression threshold:** {threshold_percent:.2f}% (95% CI must clear threshold)",
        (
            f"- **Summary:** {counts['total']} benchmarks, "
            f"{counts['regressed']} regressed, {counts['improved']} improved, "
            f"{counts['unchanged']} unchanged, {counts['new']} new"
        ),
        "",
    ]

    if baseline_mode == "seed":
        lines.append(
            "**Baseline seeded.** No previous baseline was available for comparison."
        )
    elif counts["regressed"]:
        lines.append(
            f"**{counts['regressed']} regression candidate(s)** exceed the "
            f"{threshold_percent:.2f}% threshold. This run is report-only."
        )
    else:
        lines.append("No regression candidates exceeded the configured threshold.")

    lines.extend(
        [
            "",
            "| Benchmark | Current mean | Change | 95% CI | Status |",
            "|---|---:|---:|---|---|",
        ]
    )
    for result in results:
        if result.ci_lower_percent is None or result.ci_upper_percent is None:
            ci_text = "—"
        else:
            ci_text = (
                f"[{result.ci_lower_percent:+.2f}%, {result.ci_upper_percent:+.2f}%]"
            )
        benchmark = result.benchmark.replace("|", "\\|")
        lines.append(
            f"| {benchmark} | {_format_duration(result.current_mean_ns)} | "
            f"{_change_text(result.change_percent)} | {ci_text} | "
            f"{result.status} |"
        )
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--results-root",
        type=Path,
        default=Path("target/criterion"),
        help="Criterion output directory containing benchmark result folders",
    )
    parser.add_argument(
        "--threshold-percent",
        type=float,
        default=10.0,
        help="Minimum relative regression/improvement percent to flag",
    )
    parser.add_argument(
        "--baseline-mode",
        choices=("seed", "compare", "update"),
        default="compare",
        help="How this run related to the stored baseline",
    )
    parser.add_argument(
        "--baseline-key",
        default=None,
        help="Restored baseline cache key for report metadata",
    )
    parser.add_argument(
        "--markdown-output",
        type=Path,
        default=Path("bench-report.md"),
    )
    parser.add_argument(
        "--json-output",
        type=Path,
        default=Path("bench-report.json"),
    )
    parser.add_argument(
        "--fail-on-regression",
        action="store_true",
        help="Exit non-zero when any benchmark is classified as regressed",
    )
    args = parser.parse_args(argv)

    if args.threshold_percent < 0:
        parser.error("--threshold-percent must be non-negative")

    try:
        results = _load_results(args.results_root, args.threshold_percent)
    except ValueError as exc:
        print(f"bench report error: {exc}")
        return 1

    counts = _counts(results)
    markdown = _render_markdown(
        results,
        baseline_mode=args.baseline_mode,
        baseline_key=args.baseline_key,
        threshold_percent=args.threshold_percent,
    )
    args.markdown_output.parent.mkdir(parents=True, exist_ok=True)
    args.markdown_output.write_text(markdown, encoding="utf-8")

    payload = {
        "baseline_mode": args.baseline_mode,
        "baseline_key": args.baseline_key,
        "threshold_percent": args.threshold_percent,
        "summary": counts,
        "benchmarks": [asdict(result) for result in results],
    }
    args.json_output.parent.mkdir(parents=True, exist_ok=True)
    args.json_output.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    print(markdown)
    if args.fail_on_regression and counts["regressed"] > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
