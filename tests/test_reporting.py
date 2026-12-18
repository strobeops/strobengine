"""Unit tests for reporting modules (Markdown summary, export generators)."""

import json
import threading
from pathlib import Path
from unittest.mock import patch

import pytest
import typer

from strobengine._strobengine import TestConfig as _TestConfig
from strobengine.cli import _build_request_options, _parse_headers, _validate_method
from strobengine.reporter import _is_grpc_mapped, build_artifact_dict, save_report
from strobengine.reporting.baseline import compute_comparison, load_baseline_artifact
from strobengine.reporting.csv_report import generate_csv_report, save_csv_report
from strobengine.reporting.html_report import (
    _CHART_JS_SOURCE,
    render_html_report,
    save_html_report,
)
from strobengine.reporting.junit_report import generate_junit_report, save_junit_report
from strobengine.reporting.markdown_report import (
    generate_markdown_summary,
    save_markdown_report,
)

from .factories import make_summary as _make_summary


def _make_config(**kwargs):
    """Create a real TestConfig with sensible defaults."""
    defaults = {
        "url": "http://localhost:8080",
        "method": "GET",
        "concurrency": 10,
        "timeout_secs": 10,
        "chaos": False,
        "chaos_rate": 0.1,
        "body": None,
        "headers": None,
    }
    defaults.update(kwargs)
    return _TestConfig(**defaults)


class TestMarkdownSummary:
    """Tests for generate_markdown_summary."""

    def test_pass_badge_when_no_errors(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        md = generate_markdown_summary(artifact)
        assert "PASS" in md
        assert "brightgreen" in md

    def test_fail_badge_when_errors(self):
        artifact = build_artifact_dict(
            _make_summary(total_errors=5, status_codes={200: 95, 500: 5}),
            _make_config(),
        )
        md = generate_markdown_summary(artifact)
        assert "FAIL" in md
        assert "red" in md

    def test_has_metrics_table(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        md = generate_markdown_summary(artifact)
        assert "P95 Latency" in md
        assert "Requests/sec" in md
        assert "Total Requests" in md

    def test_error_details_collapsible(self):
        artifact = build_artifact_dict(
            _make_summary(total_errors=5, status_codes={200: 95, 500: 5}),
            _make_config(),
        )
        md = generate_markdown_summary(artifact)
        assert "<details>" in md
        assert "500" in md
        assert "</details>" in md

    def test_no_errors_no_details_section(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        md = generate_markdown_summary(artifact)
        assert "<details>" not in md

    def test_zero_requests_no_crash(self):
        artifact = build_artifact_dict(
            _make_summary(total_requests=0, total_errors=0, status_codes={}),
            _make_config(),
        )
        md = generate_markdown_summary(artifact)
        assert "FAIL" in md  # zero requests = FAIL
        assert "0.00%" in md


class TestStoppedRunReporting:
    def test_artifact_marks_partial_run(self):
        artifact = build_artifact_dict(
            _make_summary(stopped=True, stop_reason="SIGINT"),
            _make_config(),
        )
        assert artifact["metadata"]["stopped"] is True
        assert artifact["metadata"]["stop_reason"] == "SIGINT"

    def test_html_marks_partial_run(self):
        html = render_html_report(
            _make_summary(stopped=True, stop_reason="SIGINT"),
            _make_config(),
        )
        assert "PARTIAL RUN" in html
        assert "SIGINT" in html

    def test_markdown_marks_partial_run(self):
        artifact = build_artifact_dict(
            _make_summary(stopped=True, stop_reason="SIGINT"),
            _make_config(),
        )
        md = generate_markdown_summary(artifact)
        assert "PARTIAL" in md
        assert "SIGINT" in md

    def test_csv_marks_partial_run(self):
        artifact = build_artifact_dict(
            _make_summary(stopped=True, stop_reason="SIGINT"),
            _make_config(),
        )
        csv_output = generate_csv_report(artifact)
        assert "stopped,true" in csv_output
        assert "stop_reason,SIGINT" in csv_output

    def test_junit_marks_partial_run(self):
        artifact = build_artifact_dict(
            _make_summary(stopped=True, stop_reason="SIGINT"),
            _make_config(),
        )
        xml = generate_junit_report(artifact)
        assert 'name="stopped" value="true"' in xml
        assert 'name="stop_reason" value="SIGINT"' in xml


class TestBuildArtifactDict:
    """Tests for build_artifact_dict structure."""

    def test_chaos_faults_structure(self):
        summary = _make_summary(
            chaos_injected_total=5,
            chaos_faults_by_type={"ConnectionDrop": 3, "LatencySpike": 2},
        )
        artifact = build_artifact_dict(summary, _make_config())

        assert "chaos_faults" in artifact
        chaos = artifact["chaos_faults"]
        assert chaos["injected_total"] == 5
        assert chaos["by_type"]["ConnectionDrop"] == 3
        assert chaos["by_type"]["LatencySpike"] == 2

    def test_chaos_faults_zero_when_no_injections(self):
        # Mirrors schema.rs: chaos_faults is omitted entirely (not null) when
        # the run injected no faults.
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "chaos_faults" not in artifact


class TestArtifactSchemaConsistency:
    """Verify build_artifact_dict output matches Rust ReportArtifact schema.

    Optional top-level blocks must be *omitted* when absent, exactly like the
    Rust ``skip_serializing_if`` serialization on the production path.
    """

    def test_artifact_has_required_keys(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        required_keys = {
            "metadata",
            "summary",
            "latency_percentiles",
            "latency_histogram",
            "error_breakdown",
        }
        assert required_keys.issubset(artifact.keys())

    def test_optional_blocks_omitted_when_absent(self):
        # Baseline summary has no protocol metrics, no chaos, no system
        # sampling, and avg_connection_latency_us == 0 -> all omitted.
        artifact = build_artifact_dict(_make_summary(), _make_config())
        optional_keys = {
            "avg_connection_latency_us",
            "quic",
            "sse",
            "websocket",
            "grpc",
            "http3",
            "chaos_faults",
            "system_metrics",
        }
        assert optional_keys.isdisjoint(artifact.keys())

    def test_metadata_structure(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        metadata = artifact["metadata"]
        assert "timestamp" in metadata
        assert "duration_secs" in metadata
        assert "target_url" in metadata
        assert metadata["stopped"] is False
        assert metadata["stop_reason"] is None
        assert "cli_options" in metadata
        assert metadata["cli_options"]["test_seed"] == 0
        assert "system_info" in metadata

    def test_latency_percentiles_has_microsecond_fields(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        lp = artifact["latency_percentiles"]
        assert "p50_us" in lp
        assert "p90_us" in lp
        assert "p95_us" in lp
        assert "p99_us" in lp
        assert "p99_99_us" in lp
        assert "min_us" in lp
        assert "max_us" in lp
        assert "mean_us" in lp
        assert "std_dev_us" in lp

    def test_empty_status_codes(self):
        artifact = build_artifact_dict(_make_summary(status_codes={}), _make_config())
        assert artifact["error_breakdown"] == {}

    def test_optional_quic_metrics_absent_when_none(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "quic" not in artifact

    def test_optional_sse_metrics_absent_when_none(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "sse" not in artifact

    def test_optional_ws_metrics_absent_when_none(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "websocket" not in artifact

    def test_optional_grpc_metrics_absent_when_none(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "grpc" not in artifact

    def test_optional_http3_metrics_absent_when_none(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "http3" not in artifact

    def test_zero_duration_no_division_error(self):
        artifact = build_artifact_dict(_make_summary(duration_secs=0), _make_config())
        assert artifact["summary"]["rps"] == 0.0

    def test_latencies_converted_to_microseconds(self):
        summary = _make_summary(average_latency_ms=1.5, p95_latency_ms=3.0)
        artifact = build_artifact_dict(summary, _make_config())
        lp = artifact["latency_percentiles"]
        assert lp["mean_us"] == 1500.0
        assert lp["p95_us"] == 3000.0


class TestRustDictParity:
    """Verify the fallback path mirrors the Rust ReportArtifact schema.

    The Rust path (``build_report_artifact_dict``) needs a real ``TestSummary``
    (Rust #[pyclass], not constructible from Python), so cross-path parity with
    real objects is covered by ``test_rust_fallback_artifact_parity`` in
    ``tests/e2e/test_persistence_e2e.py``. These tests pin the fallback's key
    contract and full-precision numerics against ``report/schema.rs``.
    """

    def test_fallback_golden_key_set(self):
        # Exact top-level key set for the baseline scenario (no protocol
        # metrics, no chaos, no system sampling, avg_connection == 0). Must
        # stay in sync with ReportArtifactDict in strobengine.report_schema.
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert set(artifact) == {
            "metadata",
            "summary",
            "latency_percentiles",
            "latency_histogram",
            "error_breakdown",
            "connection_pool",
        }

    def test_fallback_rps_stored_at_full_precision(self):
        # schema.rs stores raw rps (full-precision stance, PR #161); the
        # fallback must not round.
        summary = _make_summary(total_requests=10, duration_secs=3)
        artifact = build_artifact_dict(summary, _make_config())
        assert artifact["summary"]["rps"] == 10 / 3

    def test_fallback_percentiles_stored_at_full_precision(self):
        summary = _make_summary(min_latency_ms=0.1)
        artifact = build_artifact_dict(summary, _make_config())
        lp = artifact["latency_percentiles"]
        assert lp["min_us"] == 0.1 * 1000.0
        assert lp["mean_us"] == 1.5 * 1000.0

    def test_fallback_chaos_faults_structure(self):
        summary = _make_summary(
            chaos_injected_total=5,
            chaos_faults_by_type={"ConnectionDrop": 3, "LatencySpike": 2},
        )
        artifact = build_artifact_dict(summary, _make_config())
        assert artifact["chaos_faults"]["injected_total"] == 5
        assert artifact["chaos_faults"]["by_type"]["ConnectionDrop"] == 3
        assert artifact["chaos_faults"]["by_type"]["LatencySpike"] == 2

    def test_fallback_includes_latency_histogram(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "latency_histogram" in artifact
        assert isinstance(artifact["latency_histogram"], dict)

    def test_fallback_zero_requests_no_crash(self):
        summary = _make_summary(
            total_requests=0,
            total_errors=0,
            status_codes={},
            latency_histogram={},
        )
        artifact = build_artifact_dict(summary, _make_config())
        assert artifact["summary"]["rps"] == 0.0
        assert artifact["error_breakdown"] == {}

    def test_connection_pool_report_serialization(self):
        summary = _make_summary(
            total_requests=100,
            connection_reuse_ratio=0.75,
            avg_dns_resolution_ms=1.234567,
        )
        artifact = build_artifact_dict(summary, _make_config())
        assert "connection_pool" in artifact
        cp = artifact["connection_pool"]
        assert cp["socket_creation_rate"] == 0.25
        assert cp["socket_reuse_rate"] == 0.75
        # Full precision like schema.rs (rounding to 3dp would give 1.235)
        assert cp["dns_lookup_ms"] == 1.234567

    def test_connection_pool_zero_requests(self):
        summary = _make_summary(total_requests=0)
        artifact = build_artifact_dict(summary, _make_config())
        assert artifact.get("connection_pool") is None

    def test_ws_report_serialization(self):
        summary = _make_summary(
            ws={
                "pings_sent_total": 8,
                "pings_received_total": 2,
                "pongs_solicited_total": 7,
                "pongs_unsolicited_total": 1,
                "backpressure_max_bytes": 2_097_152,
                "backpressure_mean_bytes": 786_432.55,
                "backpressure_threshold_breaches": 3,
            }
        )

        artifact = build_artifact_dict(summary, _make_config())
        ws = artifact["websocket"]
        assert ws is not None
        assert ws["pings_sent_total"] == 8
        assert ws["pings_received_total"] == 2
        assert ws["pongs_solicited_total"] == 7
        assert ws["pongs_unsolicited_total"] == 1
        assert ws["backpressure_max_bytes"] == 2_097_152
        # Full precision like schema.rs (round1 would give 786432.6)
        assert ws["backpressure_mean_bytes"] == 786_432.55
        assert ws["backpressure_threshold_breaches"] == 3

    def test_grpc_report_serialization(self):
        summary = _make_summary(
            grpc={
                "active_streams_peak": 6,
                "concurrency_utilization_peak": 0.06,
                "concurrency_utilization_mean": 0.0001234,
                "window_exhaustion_events_total": 3,
                "window_stall_duration_ms_total": 42.56,
                "send_capacity_min_bytes": 32768,
            }
        )

        artifact = build_artifact_dict(summary, _make_config())
        g = artifact["grpc"]
        assert g is not None
        assert g["active_streams_peak"] == 6
        assert g["concurrency_utilization_peak"] == 0.06
        # Full precision like schema.rs (round4 would give 0.0001)
        assert g["concurrency_utilization_mean"] == 0.0001234
        assert g["window_exhaustion_events_total"] == 3
        # Full precision like schema.rs (round1 would give 42.6)
        assert g["window_stall_duration_ms_total"] == 42.56
        assert g["send_capacity_min_bytes"] == 32768

    def test_http3_report_serialization(self):
        summary = _make_summary(
            http3={
                "cwnd_bytes_current": 4000,
                "cwnd_bytes_min": 1000,
                "cwnd_bytes_max": 8000,
                "cwnd_bytes_mean": 3500.55,
                "migrations_attempted_total": 4,
                "migrations_successful_total": 3,
                "migration_success_rate": 0.123456,
            }
        )

        artifact = build_artifact_dict(summary, _make_config())
        h = artifact["http3"]
        assert h is not None
        assert h["cwnd_bytes_current"] == 4000
        assert h["cwnd_bytes_min"] == 1000
        assert h["cwnd_bytes_max"] == 8000
        # Full precision like schema.rs (round1 would give 3500.5)
        assert h["cwnd_bytes_mean"] == 3500.55
        assert h["migrations_attempted_total"] == 4
        assert h["migrations_successful_total"] == 3
        # Full precision like schema.rs (round4 would give 0.1235)
        assert h["migration_success_rate"] == 0.123456


class TestMarkdownReportFile:
    """Tests for save_markdown_report file output."""

    def test_save_markdown_report(self, tmp_path):
        filepath = str(tmp_path / "report.md")
        result = save_markdown_report(_make_summary(), _make_config(), filepath)
        assert result == filepath
        assert (tmp_path / "report.md").exists()
        content = (tmp_path / "report.md").read_text(encoding="utf-8")
        assert "PASS" in content

    def test_save_markdown_report_expands_user(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setenv("USERPROFILE", str(tmp_path))
        result = save_markdown_report(
            _make_summary(), _make_config(), "~/test_report.md"
        )
        assert Path(result).parent == tmp_path.resolve()
        assert Path(result).name == "test_report.md"


class TestJUnitReport:
    """Tests for generate_junit_report."""

    def test_generate_junit_xml_structure(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        xml = generate_junit_report(artifact)
        assert "<testsuites>" in xml
        assert "<testsuite" in xml
        assert "<testcase" in xml

    def test_generate_junit_failure_when_errors(self):
        # 5 errors out of 100 = 5% > 1% threshold
        # Triggers failures on both load_test and error_rate_threshold testcases
        artifact = build_artifact_dict(
            _make_summary(total_errors=5, status_codes={200: 95, 500: 5}),
            _make_config(),
        )
        xml = generate_junit_report(artifact)
        assert 'failures="2"' in xml
        assert "performance_regression" in xml

    def test_generate_junit_no_failure_when_clean(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        xml = generate_junit_report(artifact)
        assert 'failures="0"' in xml
        assert "<failure" not in xml

    def test_generate_junit_error_rate_threshold(self):
        # 5 errors out of 100 = 5% > 1% threshold
        artifact = build_artifact_dict(
            _make_summary(total_errors=5, status_codes={200: 95, 500: 5}),
            _make_config(),
        )
        xml = generate_junit_report(artifact)
        assert "error_rate_threshold" in xml
        assert "threshold_breach" in xml

    def test_generate_junit_p95_threshold(self):
        # P95 = 150ms > 100ms threshold
        artifact = build_artifact_dict(
            _make_summary(p95_latency_ms=150.0),
            _make_config(),
        )
        xml = generate_junit_report(artifact)
        assert "p95_latency_threshold" in xml
        assert "threshold_breach" in xml


class TestCSVReport:
    """Tests for generate_csv_report."""

    def test_generate_csv_has_header(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        csv_output = generate_csv_report(artifact)
        first_line = csv_output.strip().split("\n")[0]
        assert first_line == "metric,value"

    def test_generate_csv_has_all_fields(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        csv_output = generate_csv_report(artifact)
        assert "timestamp" in csv_output
        assert "target_url" in csv_output
        assert "total_requests" in csv_output
        assert "rps" in csv_output
        assert "p50_us" in csv_output
        assert "p95_us" in csv_output
        assert "p99_us" in csv_output

    def test_generate_csv_microsecond_latencies(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        csv_output = generate_csv_report(artifact)
        # p50 = 1.0 ms = 1000 us
        assert "p50_us,1000" in csv_output
        # p95 = 3.0 ms = 3000 us
        assert "p95_us,3000" in csv_output

    def test_generate_csv_file_output(self, tmp_path):
        filepath = str(tmp_path / "report.csv")
        result = save_csv_report(_make_summary(), _make_config(), filepath)
        assert result == filepath
        assert (tmp_path / "report.csv").exists()
        content = (tmp_path / "report.csv").read_text(encoding="utf-8")
        assert "metric,value" in content


class TestBaselineArtifact:
    """Tests for load_baseline_artifact."""

    def test_load_baseline_from_file(self, tmp_path):
        import json

        artifact = {
            "metadata": {
                "timestamp": "2026-01-01T00:00:00Z",
                "target_url": "http://test",
            },
            "summary": {"rps": 10.0, "total_requests": 100, "failed_requests": 0},
            "latency_percentiles": {"p95_us": 5000.0},
        }
        filepath = tmp_path / "report.json"
        filepath.write_text(json.dumps(artifact))

        result = load_baseline_artifact(baseline_file=filepath)
        assert result is not None
        assert result["metadata"]["target_url"] == "http://test"

    def test_load_baseline_file_not_found(self, tmp_path):
        result = load_baseline_artifact(baseline_file=tmp_path / "nonexistent.json")
        assert result is None

    def test_load_baseline_corrupt_json(self, tmp_path):
        filepath = tmp_path / "corrupt.json"
        filepath.write_text("not valid json {{{")

        result = load_baseline_artifact(baseline_file=filepath)
        assert result is None

    def test_load_baseline_latest_pointer(self, tmp_path):
        import json

        artifact = {
            "metadata": {
                "timestamp": "2026-01-01T00:00:00Z",
                "target_url": "http://test",
            },
            "summary": {"rps": 10.0, "total_requests": 100, "failed_requests": 0},
            "latency_percentiles": {"p95_us": 5000.0},
        }
        report_file = tmp_path / "report_20260101_000000_test.json"
        report_file.write_text(json.dumps(artifact))

        latest = tmp_path / "latest.json"
        latest.write_text(json.dumps({"latest_report": report_file.name}))

        result = load_baseline_artifact(report_dir=tmp_path)
        assert result is not None
        assert result["summary"]["rps"] == 10.0

    def test_load_baseline_latest_missing_target(self, tmp_path):
        import json

        latest = tmp_path / "latest.json"
        latest.write_text(json.dumps({"latest_report": "nonexistent.json"}))

        result = load_baseline_artifact(report_dir=tmp_path)
        assert result is None

    def test_load_baseline_no_latest_file(self, tmp_path):
        result = load_baseline_artifact(report_dir=tmp_path)
        assert result is None


class TestComputeComparison:
    """Tests for compute_comparison."""

    def _make_artifact(self, rps, total_requests, failed_requests, p95_us):
        return {
            "metadata": {
                "timestamp": "2026-01-01T00:00:00Z",
                "target_url": "http://test",
            },
            "summary": {
                "total_requests": total_requests,
                "failed_requests": failed_requests,
                "rps": rps,
            },
            "latency_percentiles": {"p95_us": p95_us},
        }

    def test_compute_comparison_normal(self):
        current = self._make_artifact(
            rps=40.0, total_requests=200, failed_requests=10, p95_us=25000.0
        )
        baseline = self._make_artifact(
            rps=30.0, total_requests=150, failed_requests=5, p95_us=35000.0
        )

        result = compute_comparison(current, baseline)
        assert result["rps_delta"] == 33.33
        assert result["latency_p95_delta"] < 0  # improvement (lower latency)
        assert result["error_rate_delta"] > 0  # regression (more errors)

    def test_compute_comparison_improvement(self):
        current = self._make_artifact(
            rps=50.0, total_requests=500, failed_requests=0, p95_us=20000.0
        )
        baseline = self._make_artifact(
            rps=30.0, total_requests=300, failed_requests=30, p95_us=35000.0
        )

        result = compute_comparison(current, baseline)
        assert result["rps_delta"] > 0  # RPS improved
        assert result["latency_p95_delta"] < 0  # latency improved
        assert result["error_rate_delta"] < 0  # errors improved

    def test_compute_comparison_zero_baseline_rps(self):
        current = self._make_artifact(
            rps=10.0, total_requests=100, failed_requests=0, p95_us=5000.0
        )
        baseline = self._make_artifact(
            rps=0.0, total_requests=100, failed_requests=0, p95_us=5000.0
        )

        result = compute_comparison(current, baseline)
        assert result["rps_delta"] == 100.0  # base=0, curr>0 -> 100%

    def test_compute_comparison_zero_baseline_p95(self):
        current = self._make_artifact(
            rps=10.0, total_requests=100, failed_requests=0, p95_us=10000.0
        )
        baseline = self._make_artifact(
            rps=10.0, total_requests=100, failed_requests=0, p95_us=0.0
        )

        result = compute_comparison(current, baseline)
        assert result["latency_p95_delta"] == 100.0  # base=0, curr>0 -> 100%

    @pytest.mark.parametrize("subkey", ["timestamp", "target_url"])
    def test_compute_comparison_missing_metadata_subkey(self, subkey):
        current = self._make_artifact(
            rps=40.0, total_requests=200, failed_requests=10, p95_us=25000.0
        )
        baseline = self._make_artifact(
            rps=30.0, total_requests=150, failed_requests=5, p95_us=35000.0
        )
        del baseline["metadata"][subkey]

        with pytest.raises(ValueError, match=f"missing 'metadata.{subkey}'"):
            compute_comparison(current, baseline)

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("metadata", None),
            ("metadata", "2026-01-01"),
            ("summary", None),
            ("latency_percentiles", None),
        ],
    )
    def test_compute_comparison_non_dict_section(self, key, value):
        current = self._make_artifact(
            rps=40.0, total_requests=200, failed_requests=10, p95_us=25000.0
        )
        baseline = self._make_artifact(
            rps=30.0, total_requests=150, failed_requests=5, p95_us=35000.0
        )
        baseline[key] = value

        with pytest.raises(ValueError, match="must be a dictionary"):
            compute_comparison(current, baseline)

    def test_compute_comparison_non_dict_artifact(self):
        current = self._make_artifact(
            rps=40.0, total_requests=200, failed_requests=10, p95_us=25000.0
        )

        with pytest.raises(ValueError, match="expected a dictionary"):
            compute_comparison(current, ["not", "a", "dict"])


class TestHTMLReport:
    """Tests for render_html_report and save_html_report."""

    def test_render_html_contains_charts(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "<canvas" in html
        assert "Chart" in html

    def test_render_html_contains_metadata(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "http://localhost:8080" in html
        assert "10.0s" in html

    def test_render_html_with_comparison(self):
        comparison = {
            "baseline_timestamp": "2026-01-01T00:00:00Z",
            "rps_delta": 10.5,
            "latency_p95_delta": -5.2,
            "error_rate_delta": -1.0,
            "baseline_rps": 30.0,
            "baseline_p95_ms": 35.0,
            "baseline_error_rate": 5.0,
        }
        html = render_html_report(
            _make_summary(), _make_config(), comparison=comparison
        )
        assert "Historical Comparison" in html

    def test_render_html_without_comparison(self):
        html = render_html_report(_make_summary(), _make_config(), comparison=None)
        assert "Historical Comparison" not in html

    def test_render_html_status_grouping(self):
        summary = _make_summary(total_errors=10, status_codes={200: 90, 404: 5, 500: 5})
        html = render_html_report(summary, _make_config())
        assert "2xx" in html
        assert "4xx" in html
        assert "5xx" in html

    def test_render_html_latency_summary_table(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "Latency Summary" in html
        for stat in (
            "Min",
            "Mean",
            "P50",
            "P90",
            "P95",
            "P99",
            "P99.9",
            "Max",
            "Std Dev",
        ):
            assert stat in html

    def test_render_html_error_breakdown_card(self):
        summary = _make_summary(
            total_errors=10, status_codes={200: 90, 404: 5, 500: 3, 0: 2}
        )
        html = render_html_report(summary, _make_config())
        assert "Error Breakdown" in html
        assert "Transport (status 0)" in html
        assert "4xx Client" in html
        assert "5xx Server" in html
        # Failed codes are listed individually.
        assert "<td>404</td>" in html
        assert "<td>500</td>" in html

    def test_render_html_error_breakdown_no_failures(self):
        summary = _make_summary(total_errors=0, status_codes={200: 100})
        html = render_html_report(summary, _make_config())
        assert "No failed requests." in html

    def test_render_html_omits_websocket_section_when_absent(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "WebSocket Deep Metrics" not in html

    def test_render_html_contains_websocket_section(self):
        summary = _make_summary(
            ws={
                "pings_sent_total": 5,
                "pings_received_total": 2,
                "pongs_solicited_total": 5,
                "pongs_unsolicited_total": 0,
                "backpressure_max_bytes": 1_048_576,
                "backpressure_mean_bytes": 524_288.0,
                "backpressure_threshold_breaches": 1,
            }
        )

        html = render_html_report(summary, _make_config())
        assert "WebSocket Deep Metrics" in html
        assert "Pongs Solicited" in html
        assert "Backpressure Peak" in html

    def test_render_html_omits_grpc_section_when_absent(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "gRPC Stream Concurrency" not in html

    def test_render_html_contains_grpc_section(self):
        summary = _make_summary(
            grpc={
                "active_streams_peak": 6,
                "concurrency_utilization_peak": 0.06,
                "concurrency_utilization_mean": 0.05,
                "window_exhaustion_events_total": 3,
                "window_stall_duration_ms_total": 42.0,
                "send_capacity_min_bytes": 1_048_576,
            }
        )

        html = render_html_report(summary, _make_config())
        assert "gRPC Stream Concurrency" in html
        assert "Peak Active Streams" in html
        assert "Window Exhaustions" in html

    def test_render_html_omits_http3_section_when_absent(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "HTTP/3 Congestion Window" not in html

    def test_render_html_contains_http3_section(self):
        summary = _make_summary(
            http3={
                "cwnd_bytes_current": 4000,
                "cwnd_bytes_min": 1000,
                "cwnd_bytes_max": 8000,
                "cwnd_bytes_mean": 3500.55,
                "migrations_attempted_total": 4,
                "migrations_successful_total": 3,
                "migration_success_rate": 0.123456,
            }
        )

        html = render_html_report(summary, _make_config())
        assert "HTTP/3 Congestion Window" in html
        assert "cwnd Max" in html
        assert "HTTP/3 Connection Migration" in html

    def test_save_html_report_file_output(self, tmp_path):
        filepath = str(tmp_path / "report.html")
        result = save_html_report(_make_summary(), _make_config(), filepath)
        assert result == filepath
        assert (tmp_path / "report.html").exists()
        content = (tmp_path / "report.html").read_text(encoding="utf-8")
        assert "<html" in content

    def test_render_html_escapes_hostile_target_url(self):
        url = "http://evil/</title><script>alert(1)</script>"
        summary = _make_summary(url=url)
        html = render_html_report(summary, _make_config(url=url))
        escaped = "http://evil/&lt;/title&gt;&lt;script&gt;alert(1)&lt;/script&gt;"
        assert escaped in html
        assert "</title><script>alert(1)</script>" not in html

    def test_render_html_escapes_hostile_baseline_timestamp(self):
        comparison = {
            "baseline_timestamp": "<img src=x onerror=alert(1)>",
            "rps_delta": 10.5,
            "latency_p95_delta": -5.2,
            "error_rate_delta": -1.0,
            "baseline_rps": 30.0,
            "baseline_p95_ms": 35.0,
            "baseline_error_rate": 5.0,
        }
        html = render_html_report(
            _make_summary(), _make_config(), comparison=comparison
        )
        assert "&lt;img src=x onerror=alert(1)&gt;" in html
        assert "<img src=x onerror=alert(1)>" not in html

    def test_render_html_keeps_chart_js_verbatim(self):
        html = render_html_report(_make_summary(), _make_config())
        assert _CHART_JS_SOURCE in html

    def test_chart_asset_is_classic_script_safe(self):
        """chart.min.js must be a UMD build, not an ES module.

        An ESM bundle inlined in a classic <script> tag throws
        "Cannot use import statement outside a module", kills Chart, and
        leaves every canvas blank (regression from d73569b).
        """
        for marker in ("import{", "export{", 'from"./chunks'):
            assert marker not in _CHART_JS_SOURCE, (
                f"{marker!r} found in bundled chart.min.js — inline the "
                "official chart.umd.js build, not chart.esm.js/+esm output"
            )
        assert "!function" in _CHART_JS_SOURCE[:600], (
            "bundled chart.min.js lost its UMD wrapper"
        )


class TestCLIHelpers:
    """Tests for cli.py helper functions."""

    def test_parse_headers_valid(self):
        result = _parse_headers(["X-Custom: value"])
        assert result == [("X-Custom", "value")]

    def test_parse_headers_invalid(self):
        with pytest.raises(typer.BadParameter):
            _parse_headers(["NoColonHere"])

    def test_validate_method_uppercase(self):
        assert _validate_method("get") == "GET"
        assert _validate_method("post") == "POST"

    def test_validate_method_invalid(self):
        with pytest.raises(typer.BadParameter):
            _validate_method("INVALID")

    def test_build_request_options_normalizes_method(self):
        base = {
            "timeout": 10,
            "body": None,
            "chaos": False,
            "no_progress": True,
        }
        opts = _build_request_options(**base, method="get")
        assert opts.method == "GET"

    def test_build_request_options_rejects_invalid_method(self):
        base = {
            "timeout": 10,
            "body": None,
            "chaos": False,
            "no_progress": True,
        }
        with pytest.raises(typer.BadParameter):
            _build_request_options(**base, method="NOPE")


class TestSaveReportAtomicity:
    """Verify save_report cleans up its temp file on failure/interrupt/success."""

    def test_cleanup_on_write_failure(self, tmp_path):
        out_dir = tmp_path / "reports"
        with (
            patch(
                "strobengine.persistence.build_artifact_dict",
                return_value={"metadata": {}},
            ),
            patch("os.replace", side_effect=OSError("disk full")),
            pytest.raises(OSError),
        ):
            save_report(_make_summary(), _make_config(), output_dir=str(out_dir))
        # temp file unlinked, no report written, dir left empty
        assert list(out_dir.iterdir()) == []

    def test_cleanup_on_interrupt(self, tmp_path):
        out_dir = tmp_path / "reports"
        with (
            patch(
                "strobengine.persistence.build_artifact_dict",
                return_value={"metadata": {}},
            ),
            patch("json.dump", side_effect=KeyboardInterrupt()),
            pytest.raises(KeyboardInterrupt),
        ):
            save_report(_make_summary(), _make_config(), output_dir=str(out_dir))
        # KeyboardInterrupt propagates AND temp file is cleaned up
        assert list(out_dir.iterdir()) == []

    def test_success_leaves_no_temp(self, tmp_path):
        out_dir = tmp_path / "reports"
        with patch(
            "strobengine.persistence.build_artifact_dict", return_value={"metadata": {}}
        ):
            result = save_report(
                _make_summary(), _make_config(), output_dir=str(out_dir)
            )
        assert result is not None
        assert (out_dir / Path(result).name).exists()
        assert not any(p.suffix == ".tmp" for p in out_dir.iterdir()), (
            "stray temp file left behind"
        )

    def test_concurrent_saves_use_unique_latest_temp_files(self, tmp_path):
        out_dir = tmp_path / "reports"
        barrier = threading.Barrier(4)
        errors: list[BaseException] = []

        def save(index: int) -> None:
            summary = _make_summary(
                url=f"http://127.0.0.1/{index}",
                timestamp=f"2026-01-01T00:00:0{index}Z",
            )
            barrier.wait()
            try:
                save_report(summary, _make_config(), output_dir=str(out_dir))
            except BaseException as exc:  # pragma: no cover - assertion reports it
                errors.append(exc)

        threads = [threading.Thread(target=save, args=(index,)) for index in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        assert errors == []
        latest = json.loads((out_dir / "latest.json").read_text(encoding="utf-8"))
        assert latest["latest_report"].endswith(".json")
        assert not list(out_dir.glob(".tmp_latest.*"))
        assert not list(out_dir.glob(".tmp*"))

    def test_report_filename_is_cross_platform_safe(self, tmp_path):
        out_dir = tmp_path / "reports"
        result = save_report(
            _make_summary(timestamp="2026-12-18T12:34:56.789012+00:00"),
            _make_config(),
            output_dir=str(out_dir),
        )
        assert result is not None
        filename = Path(result).name
        assert not any(char in filename for char in '<>:"/\\|?*')
        latest = json.loads((out_dir / "latest.json").read_text(encoding="utf-8"))
        assert latest["latest_report"] == filename

    def test_reports_are_written_as_utf8(self, tmp_path):
        url = "http://localhost/café"
        summary = _make_summary(url=url)
        config = _make_config(url=url)

        html_path = tmp_path / "report.html"
        md_path = tmp_path / "report.md"
        junit_path = tmp_path / "report.xml"
        csv_path = tmp_path / "report.csv"
        save_html_report(summary, config, str(html_path))
        save_markdown_report(summary, config, str(md_path))
        save_junit_report(summary, config, str(junit_path))
        save_csv_report(summary, config, str(csv_path))

        for path in (html_path, md_path, junit_path, csv_path):
            text = path.read_bytes().decode("utf-8")
            assert "café" in text


def test_is_grpc_mapped():
    assert _is_grpc_mapped({499: 1})
    assert _is_grpc_mapped({504: 2})
    assert _is_grpc_mapped({499: 1, 200: 5})
    assert not _is_grpc_mapped({200: 1, 500: 1})
    assert not _is_grpc_mapped({})


class TestSlo:
    def test_artifact_includes_slo_when_configured(self):
        config = _make_config(slo_p95_ms=1000.0, slo_error_rate=5.0)
        artifact = build_artifact_dict(_make_summary(), config)
        assert "slo" in artifact
        assert artifact["slo"]["passed"] is True
        assert {c["name"] for c in artifact["slo"]["checks"]} == {
            "p95_latency_ms",
            "error_rate_percent",
        }

    def test_artifact_omits_slo_without_thresholds(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "slo" not in artifact

    def test_artifact_slo_fails_when_violated(self):
        config = _make_config(slo_p95_ms=1.0)  # baseline p95 is 3.0 ms
        artifact = build_artifact_dict(_make_summary(), config)
        assert artifact["slo"]["passed"] is False
        check = artifact["slo"]["checks"][0]
        assert check["name"] == "p95_latency_ms"
        assert check["comparator"] == "<="
        assert check["passed"] is False

    def test_slo_recorded_in_metadata_cli_options(self):
        config = _make_config(slo_p99_ms=250.0)
        artifact = build_artifact_dict(_make_summary(), config)
        assert artifact["metadata"]["cli_options"]["slo_p99_ms"] == 250.0
        assert artifact["metadata"]["cli_options"]["slo_p95_ms"] is None

    def test_html_slo_badge_pass(self):
        html = render_html_report(_make_summary(), _make_config(slo_p95_ms=1000.0))
        assert "slo-pass" in html
        assert ">PASS<" in html

    def test_html_slo_badge_fail(self):
        html = render_html_report(_make_summary(), _make_config(slo_p95_ms=1.0))
        assert "slo-fail" in html
        assert ">FAIL<" in html

    def test_html_no_slo_banner_without_thresholds(self):
        html = render_html_report(_make_summary(), _make_config())
        assert 'class="slo-banner' not in html


class TestTimeline:
    def test_artifact_omits_timeline_when_absent(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "timeline" not in artifact

    def test_artifact_includes_timeline_when_present(self):
        summary = _make_summary(
            timeline={
                "interval_ms": 1000,
                "samples": [
                    {
                        "elapsed_sec": 1.0,
                        "rps": 120.5,
                        "error_rate": 0.0,
                        "p50_us": 1000.0,
                        "p95_us": 2500.0,
                        "p99_us": 4000.0,
                    }
                ],
            }
        )

        result = build_artifact_dict(summary, _make_config())
        assert result["timeline"] == {
            "interval_ms": 1000,
            "samples": [
                {
                    "elapsed_sec": 1.0,
                    "rps": 120.5,
                    "error_rate": 0.0,
                    "p50_us": 1000.0,
                    "p95_us": 2500.0,
                    "p99_us": 4000.0,
                }
            ],
        }

    def test_html_renders_timeline_chart(self):
        summary = _make_summary(
            timeline={
                "interval_ms": 1000,
                "samples": [
                    {
                        "elapsed_sec": 1.0,
                        "rps": 120.5,
                        "error_rate": 0.0,
                        "p50_us": 1000.0,
                        "p95_us": 2500.0,
                        "p99_us": 4000.0,
                    }
                ],
            }
        )

        html = render_html_report(summary, _make_config())
        assert "Throughput &amp; Latency Over Time" in html
        assert "timelineChart" in html
        assert "yRps" in html
        assert "yLat" in html

    def test_html_omits_timeline_chart_when_absent(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "timelineChart" not in html


class TestPrintErgonomics:
    def test_render_html_has_print_styles_and_button(self):
        html = render_html_report(_make_summary(), _make_config())
        assert "@media print" in html
        assert "window.print()" in html
        assert "Print to PDF" in html
        assert "no-print" in html


class TestSoapArtifact:
    def test_artifact_omits_soap_when_absent(self):
        artifact = build_artifact_dict(_make_summary(), _make_config())
        assert "soap" not in artifact

    def test_artifact_includes_soap_when_present(self):
        summary = _make_summary(
            soap={
                "operations_total": 10,
                "fault_responses_total": 2,
                "soap_version": "1.2",
            }
        )

        result = build_artifact_dict(summary, _make_config())
        assert result["soap"] == {
            "operations_total": 10,
            "fault_responses_total": 2,
            "soap_version": "1.2",
        }
