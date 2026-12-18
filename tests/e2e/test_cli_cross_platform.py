"""Cross-platform smoke coverage for the installed CLI executable."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest


def _run_cli(
    cli_bin: str,
    args: list[str],
    *,
    cwd: Path | None = None,
    timeout: int = 60,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [cli_bin, *args],
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        cwd=cwd,
    )


class TestInstalledCli:
    def test_version_and_help(self, cli_bin: str):
        version = _run_cli(cli_bin, ["--version"])
        assert version.returncode == 0, version.stderr
        assert "strobengine" in version.stdout.lower()

        help_result = _run_cli(cli_bin, ["--help"])
        assert help_result.returncode == 0, help_result.stderr
        assert "load" in help_result.stdout

    def test_default_report_filename_is_cross_platform_safe(
        self, cli_bin: str, mock_server: str, tmp_path: Path
    ):
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "1",
                "-d",
                "1",
                "--json",
                "--no-progress",
            ],
            cwd=tmp_path,
        )
        assert result.returncode == 0, result.stderr
        summary = json.loads(result.stdout)
        assert summary["total_requests"] > 0

        reports_dir = tmp_path / ".strobengine" / "reports"
        report_files = [
            path for path in reports_dir.glob("*.json") if path.name != "latest.json"
        ]
        assert len(report_files) == 1
        report_name = report_files[0].name
        assert not any(char in report_name for char in '<>:"/\\|?*')

        latest = json.loads((reports_dir / "latest.json").read_text(encoding="utf-8"))
        assert latest["latest_report"] == report_name
        payload = json.loads(report_files[0].read_text(encoding="utf-8"))
        assert payload["metadata"]["target_url"] == f"{mock_server}/status/200"

    def test_multi_url_json_via_executable(self, cli_bin: str, mock_server: str):
        urls = [f"{mock_server}/status/200", f"{mock_server}/echo"]
        result = _run_cli(
            cli_bin,
            [
                "load",
                *urls,
                "-c",
                "1",
                "-d",
                "1",
                "--max-parallel",
                "2",
                "--json",
                "--no-progress",
                "--no-save",
            ],
        )
        assert result.returncode == 0, result.stderr
        data = json.loads(result.stdout)
        assert [run["url"] for run in data["runs"]] == urls
        assert data["aggregate"]["total_requests"] == sum(
            run["summary"]["total_requests"] for run in data["runs"]
        )

    @pytest.mark.parametrize(
        ("flag", "suffix"),
        [
            ("--html", ".html"),
            ("--markdown", ".md"),
            ("--junit", ".xml"),
            ("--csv", ".csv"),
        ],
    )
    def test_export_files_are_written_as_utf8(
        self,
        cli_bin: str,
        mock_server: str,
        tmp_path: Path,
        flag: str,
        suffix: str,
    ):
        output = tmp_path / f"report{suffix}"
        result = _run_cli(
            cli_bin,
            [
                "load",
                f"{mock_server}/status/200",
                "-c",
                "1",
                "-d",
                "1",
                "--no-progress",
                "--no-save",
                flag,
                str(output),
            ],
        )
        assert result.returncode == 0, result.stderr
        assert output.exists()
        assert output.read_bytes().decode("utf-8")
