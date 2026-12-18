"""Unit tests for the Criterion benchmark report script."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
_SCRIPT = _ROOT / "scripts" / "bench_report.py"


def _write_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def _add_benchmark(
    root: Path,
    benchmark: str,
    *,
    mean_ns: float,
    change_percent: tuple[float, float, float] | None = None,
) -> None:
    benchmark_dir = root / benchmark
    _write_json(
        benchmark_dir / "new" / "benchmark.json",
        {"full_id": benchmark, "group_id": benchmark, "directory_name": benchmark},
    )
    _write_json(
        benchmark_dir / "new" / "estimates.json",
        {"mean": {"point_estimate": mean_ns}},
    )
    if change_percent is not None:
        point, lower, upper = change_percent
        _write_json(
            benchmark_dir / "change" / "estimates.json",
            {
                "mean": {
                    "point_estimate": point / 100.0,
                    "confidence_interval": {
                        "confidence_level": 0.95,
                        "lower_bound": lower / 100.0,
                        "upper_bound": upper / 100.0,
                    },
                }
            },
        )


def _run_report(
    tmp_path: Path,
    results_root: Path,
    *extra_args: str,
) -> tuple[subprocess.CompletedProcess[str], Path, Path]:
    markdown = tmp_path / "bench-report.md"
    json_output = tmp_path / "bench-report.json"
    result = subprocess.run(
        [
            sys.executable,
            str(_SCRIPT),
            "--results-root",
            str(results_root),
            "--markdown-output",
            str(markdown),
            "--json-output",
            str(json_output),
            *extra_args,
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    return result, markdown, json_output


class TestBenchReport:
    def test_classifies_changes_and_writes_markdown_and_json(self, tmp_path: Path):
        results = tmp_path / "criterion"
        _add_benchmark(
            results,
            "regressed",
            mean_ns=115.0,
            change_percent=(15.0, 12.0, 18.0),
        )
        _add_benchmark(
            results,
            "improved",
            mean_ns=85.0,
            change_percent=(-15.0, -18.0, -12.0),
        )
        _add_benchmark(
            results,
            "unchanged",
            mean_ns=105.0,
            change_percent=(5.0, 1.0, 9.0),
        )
        _add_benchmark(
            results,
            "ci_overlaps_threshold",
            mean_ns=115.0,
            change_percent=(15.0, 2.0, 25.0),
        )
        _add_benchmark(results, "new_benchmark", mean_ns=50.0)

        result, markdown_path, json_path = _run_report(
            tmp_path,
            results,
            "--threshold-percent",
            "10",
            "--baseline-mode",
            "compare",
            "--baseline-key",
            "criterion-baseline-v1-linux-x64-123",
        )

        assert result.returncode == 0, result.stderr
        payload = json.loads(json_path.read_text(encoding="utf-8"))
        assert payload["baseline_mode"] == "compare"
        assert payload["baseline_key"] == "criterion-baseline-v1-linux-x64-123"
        assert payload["threshold_percent"] == 10.0
        assert payload["summary"] == {
            "regressed": 1,
            "improved": 1,
            "unchanged": 2,
            "new": 1,
            "total": 5,
        }
        statuses = {item["benchmark"]: item["status"] for item in payload["benchmarks"]}
        assert statuses == {
            "regressed": "regressed",
            "improved": "improved",
            "unchanged": "unchanged",
            "ci_overlaps_threshold": "unchanged",
            "new_benchmark": "new",
        }

        markdown = markdown_path.read_text(encoding="utf-8")
        assert "1 regression candidate" in markdown
        assert "| regressed |" in markdown
        assert "| new_benchmark |" in markdown
        assert "+15.00%" in markdown
        assert "115.00 ns" in markdown

    def test_regressions_are_non_blocking_unless_requested(self, tmp_path: Path):
        results = tmp_path / "criterion"
        _add_benchmark(
            results,
            "regressed",
            mean_ns=150.0,
            change_percent=(15.0, 12.0, 18.0),
        )

        report_only, _, _ = _run_report(tmp_path, results)
        assert report_only.returncode == 0, report_only.stderr

        gated, markdown_path, _ = _run_report(tmp_path, results, "--fail-on-regression")
        assert gated.returncode == 1
        assert markdown_path.exists()

    def test_seed_mode_without_comparisons(self, tmp_path: Path):
        results = tmp_path / "criterion"
        _add_benchmark(results, "first", mean_ns=10.0)

        result, markdown_path, json_path = _run_report(
            tmp_path, results, "--baseline-mode", "seed"
        )

        assert result.returncode == 0, result.stderr
        markdown = markdown_path.read_text(encoding="utf-8")
        assert "Baseline seeded" in markdown
        payload = json.loads(json_path.read_text(encoding="utf-8"))
        assert payload["summary"]["new"] == 1
        assert payload["summary"]["regressed"] == 0

    def test_missing_results_fail_tooling(self, tmp_path: Path):
        result, _, _ = _run_report(tmp_path, tmp_path / "does-not-exist")
        assert result.returncode == 1
        assert "results directory not found" in result.stdout
