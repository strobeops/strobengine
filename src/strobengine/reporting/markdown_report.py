"""Markdown report generator for CI/CD PR integration."""

from __future__ import annotations

from pathlib import Path

from strobengine._strobengine import TestConfig, TestSummary
from strobengine.artifact import build_artifact_dict
from strobengine.report_schema import ReportArtifactDict
from strobengine.reporting import us_to_ms


def generate_markdown_summary(artifact: ReportArtifactDict) -> str:
    """Generate a GitHub Actions / PR comment ready Markdown summary.

    Includes a status badge (PASS/FAIL), execution metadata, metrics table,
    and collapsible error details section when non-2xx responses exist.
    """
    meta = artifact["metadata"]
    s = artifact["summary"]
    lp = artifact["latency_percentiles"]
    errors = artifact["error_breakdown"]

    # Status badge — FAIL if any errors or zero requests
    total = s["total_requests"]
    failed = s["failed_requests"]
    error_rate = (failed / total * 100) if total > 0 else 0.0
    stopped = meta["stopped"]
    if stopped:
        status = "PARTIAL"
        badge_color = "yellow"
    else:
        status = "PASS" if failed == 0 and total > 0 else "FAIL"
        badge_color = "brightgreen" if status == "PASS" else "red"

    lines = [
        f"# Load Test Results ![status](https://img.shields.io/badge/status-{status}-{badge_color})",
        "",
        "## Execution",
        "",
        f"- **Target URL:** `{meta['target_url']}`",
        f"- **Duration:** {meta['duration_secs']:.1f}s",
        f"- **Concurrency:** {meta['cli_options']['concurrency']}",
        f"- **Method:** {meta['cli_options']['method']}",
    ]
    if stopped:
        reason = meta["stop_reason"] or "stop requested"
        lines.append(f"- **Stopped:** {reason} (results are partial)")
    lines.extend(
        [
            "",
            "## Metrics",
            "",
            "| Metric | Value |",
            "|--------|-------|",
            f"| Total Requests | {total:,} |",
            f"| Successful | {s['successful_requests']:,} |",
            f"| Failed | {failed:,} |",
            f"| Requests/sec | {s['rps']:.2f} |",
            f"| P50 Latency | {us_to_ms(lp['p50_us'])} ms |",
            f"| P90 Latency | {us_to_ms(lp['p90_us'])} ms |",
            f"| P95 Latency | {us_to_ms(lp['p95_us'])} ms |",
            f"| P99 Latency | {us_to_ms(lp['p99_us'])} ms |",
            f"| Error Rate | {error_rate:.2f}% |",
            "",
        ]
    )

    # Collapsible error details (only if non-2xx errors exist)
    error_codes = {
        code: count
        for code, count in errors.items()
        if str(code).isdigit() and int(code) >= 400
    }
    if error_codes:
        lines.extend(
            [
                "<details>",
                "<summary>Error Details</summary>",
                "",
                "| Status Code | Count |",
                "|-------------|-------|",
            ]
        )
        for code, count in sorted(
            error_codes.items(),
            key=lambda x: int(x[0]) if str(x[0]).isdigit() else 0,
        ):
            lines.append(f"| {code} | {count:,} |")
        lines.extend(["", "</details>", ""])

    return "\n".join(lines)


def save_markdown_report(
    summary: TestSummary, config: TestConfig, filepath: str
) -> str:
    """Render and write Markdown report to disk. Returns filepath."""
    filepath = str(Path(filepath).expanduser().resolve())
    artifact = build_artifact_dict(summary, config)
    md = generate_markdown_summary(artifact)
    Path(filepath).parent.mkdir(parents=True, exist_ok=True)
    Path(filepath).write_text(md, encoding="utf-8")
    return filepath
