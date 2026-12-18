import json
import re
import subprocess
from pathlib import Path

import pytest


def _run_cli(
    cli_bin: str, args: list[str], timeout: int = 30
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [cli_bin, *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


class TestSubcommands:
    @pytest.mark.parametrize(
        ("subcommand", "args"),
        [
            ("load", ["-c", "2", "-d", "2"]),
            ("stress", ["--from", "2", "--to", "4", "--ramp", "1", "--hold", "1"]),
            ("spike", ["--baseline", "2", "--peak", "4", "--spike-duration", "1"]),
        ],
    )
    def test_subcommands_run(
        self, cli_bin: str, mock_server: str, subcommand: str, args: list[str]
    ):
        full_args = [subcommand, f"{mock_server}/status/200", *args, "--no-progress"]
        result = _run_cli(cli_bin, full_args)
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"


class TestExitCodes:
    @pytest.mark.parametrize(
        ("arg_name", "arg_val"),
        [
            ("-c", "0"),
            ("-d", "0"),
            ("--method", "INVALID"),
            ("--header", "NoColonHere"),
        ],
    )
    def test_invalid_arguments_fail(
        self, cli_bin: str, mock_server: str, arg_name: str, arg_val: str
    ):
        result = _run_cli(
            cli_bin,
            ["load", f"{mock_server}/status/200", arg_name, arg_val],
        )
        assert result.returncode != 0, f"Expected failure for {arg_name}={arg_val}"


class TestJsonOutput:
    def test_load_json_schema(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "2",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0

        data = json.loads(result.stdout)
        expected_keys = {
            "url",
            "total_requests",
            "total_errors",
            "average_latency_ms",
            "p95_latency_ms",
            "p99_latency_ms",
        }

        assert expected_keys.issubset(data.keys())
        assert data["url"] == f"{mock_server}/status/200"
        assert isinstance(data["total_requests"], int)
        assert isinstance(data["total_errors"], int)

    def test_stress_json_schema(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "stress",
                f"{mock_server}/status/200",
                "--from",
                "2",
                "--to",
                "4",
                "--ramp",
                "1",
                "--hold",
                "1",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0

        data = json.loads(result.stdout)
        assert "total_requests" in data
        assert data["url"] == f"{mock_server}/status/200"

    def test_spike_json_schema(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "spike",
                f"{mock_server}/status/200",
                "--baseline",
                "2",
                "--peak",
                "4",
                "--spike-duration",
                "1",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0

        data = json.loads(result.stdout)
        assert "total_requests" in data
        assert data["url"] == f"{mock_server}/status/200"

    def test_json_is_valid_no_extra_output(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "2",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0
        assert json.loads(result.stdout)
        assert not result.stderr.strip(), f"Unexpected stderr output:\n{result.stderr}"


class TestHtmlReport:
    def test_system_panel_present(self, cli_bin: str, mock_server: str, tmp_path: Path):
        report = tmp_path / "report.html"
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "3",
                "--no-progress",
                "--html",
                str(report),
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        html = report.read_text(encoding="utf-8")
        # All three live inside the Jinja probe
        # `{% if system_metrics and system_metrics.samples %}`, so they prove the
        # Rust artifact path feeds the template the documented display shape.
        assert "Client Resource Footprint" in html
        assert "resourceChart" in html
        # At least one chart tick label from a non-empty samples[] array
        # (default --sys-sample-interval=1000 over -d 3 => samples at ~1.0s, ~2.0s).
        assert re.search(r"'\d+\.\d+s'", html)
        # Deep-dive diagnostics: latency summary table + error breakdown card.
        assert "Latency Summary" in html
        assert "P99.9" in html
        assert "Error Breakdown" in html


class TestTimelineCli:
    def test_timeline_json_export(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "3",
                "--timeline-interval",
                "500",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        data = json.loads(result.stdout)
        assert data["timeline"]["interval_ms"] == 500
        assert len(data["timeline"]["samples"]) > 0
        sample = data["timeline"]["samples"][0]
        assert sample["rps"] >= 0
        assert sample["p95_us"] >= 0

    def test_timeline_chart_present(
        self, cli_bin: str, mock_server: str, tmp_path: Path
    ):
        report = tmp_path / "timeline.html"
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "3",
                "--timeline-interval",
                "500",
                "--no-progress",
                "--html",
                str(report),
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        html = report.read_text(encoding="utf-8")
        assert "Throughput &amp; Latency Over Time" in html
        assert "timelineChart" in html

    def test_timeline_disabled(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "2",
                "--timeline-interval",
                "0",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        data = json.loads(result.stdout)
        assert data["timeline"] is None


class TestSloCli:
    def test_slo_pass_badge(self, cli_bin: str, mock_server: str, tmp_path: Path):
        report = tmp_path / "pass.html"
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "2",
                "--slo-p95-ms",
                "100000",
                "--no-progress",
                "--html",
                str(report),
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        html = report.read_text(encoding="utf-8")
        assert 'class="slo-banner slo-pass"' in html
        assert ">PASS<" in html

    def test_slo_fail_badge(self, cli_bin: str, mock_server: str, tmp_path: Path):
        report = tmp_path / "fail.html"
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "2",
                "-d",
                "2",
                "--slo-p95-ms",
                "0.0001",
                "--no-progress",
                "--html",
                str(report),
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        html = report.read_text(encoding="utf-8")
        assert 'class="slo-banner slo-fail"' in html
        assert ">FAIL<" in html


class TestGraphqlCli:
    def test_graphql_query_json_output(self, cli_bin: str, mock_server: str):
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/graphql",
                "-c",
                "2",
                "-d",
                "2",
                "--graphql-query",
                "{ hero { name } }",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        data = json.loads(result.stdout)
        assert data["graphql"]["operations_total"] > 0
        assert data["graphql"]["operation_type"] == "query"
        assert data["total_errors"] == 0

    def test_graphql_subscription_json_output(self, cli_bin: str, mock_server: str):
        ws_url = mock_server.replace("http://", "ws://") + "/graphql/ws"
        result = _run_cli(
            cli_bin,
            [
                "load",
                ws_url,
                "-c",
                "2",
                "-d",
                "2",
                "--graphql-query",
                "subscription { ticks }",
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        data = json.loads(result.stdout)
        assert data["graphql_ws"]["operations_total"] > 0
        assert data["graphql_ws"]["messages_total"] > 0
        assert data["total_errors"] == 0


class TestSoapCli:
    def test_soap_json_output(self, cli_bin: str, mock_server: str):
        envelope = (
            '<?xml version="1.0"?>'
            '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
            "<soap:Body><Add/></soap:Body></soap:Envelope>"
        )
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/soap",
                "-c",
                "2",
                "-d",
                "2",
                "--soap",
                "--soap-action",
                "Add",
                "--body",
                envelope,
                "--json",
                "--no-progress",
            ],
        )
        assert result.returncode == 0, f"Process failed with stderr:\n{result.stderr}"
        data = json.loads(result.stdout)
        assert data["soap"]["operations_total"] > 0
        assert data["soap"]["soap_version"] == "1.1"
        assert data["total_errors"] == 0
