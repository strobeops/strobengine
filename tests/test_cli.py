import json
import re
from pathlib import Path
from typing import ClassVar
from unittest import mock

import pytest
from typer.main import get_command
from typer.testing import CliRunner

from strobengine import AbortedError
from strobengine.cli import app, main
from strobengine.runner import run_many as _run_many

from .factories import make_summary

runner = CliRunner()


class TestCLILoadSubcommand:
    def test_load_default(self, local_server: str) -> None:
        result = runner.invoke(app, ["load", local_server, "-c", "2", "-d", "1"])
        assert result.exit_code == 0

    def test_load_custom_flags(self, local_server: str) -> None:
        result = runner.invoke(
            app, ["load", local_server, "-c", "5", "-d", "2", "-t", "3"]
        )
        assert result.exit_code == 0


class TestCLIStressSubcommand:
    def test_stress_default(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "stress",
                local_server,
                "--from",
                "2",
                "--to",
                "5",
                "--ramp",
                "1",
                "--hold",
                "1",
            ],
        )
        assert result.exit_code == 0

    def test_stress_custom_flags(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "stress",
                local_server,
                "--from",
                "3",
                "--to",
                "10",
                "--ramp",
                "2",
                "--hold",
                "1",
                "-t",
                "3",
            ],
        )
        assert result.exit_code == 0


class TestCLISpikeSubcommand:
    def test_spike_default(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "spike",
                local_server,
                "--baseline",
                "1",
                "--peak",
                "3",
                "--spike-duration",
                "1",
            ],
        )
        assert result.exit_code == 0

    def test_spike_custom_flags(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "spike",
                local_server,
                "--baseline",
                "2",
                "--peak",
                "5",
                "--pre-spike",
                "1",
                "--spike-duration",
                "2",
                "--post-spike",
                "1",
                "-t",
                "3",
            ],
        )
        assert result.exit_code == 0


class TestCLIValidation:
    def test_load_invalid_concurrency(self) -> None:
        result = runner.invoke(app, ["load", "http://unused", "-c", "0"])
        assert result.exit_code != 0

    def test_load_invalid_duration(self) -> None:
        result = runner.invoke(app, ["load", "http://unused", "-d", "0"])
        assert result.exit_code != 0

    def test_stress_invalid_from(self) -> None:
        result = runner.invoke(app, ["stress", "http://unused", "--from", "0"])
        assert result.exit_code != 0

    def test_stress_invalid_to(self) -> None:
        result = runner.invoke(app, ["stress", "http://unused", "--to", "0"])
        assert result.exit_code != 0

    def test_spike_invalid_baseline(self) -> None:
        result = runner.invoke(app, ["spike", "http://unused", "--baseline", "0"])
        assert result.exit_code != 0

    def test_spike_invalid_peak(self) -> None:
        result = runner.invoke(app, ["spike", "http://unused", "--peak", "0"])
        assert result.exit_code != 0

    def test_load_concurrency_above_limit(self) -> None:
        result = runner.invoke(
            app, ["load", "http://unused", "-c", "10001", "-d", "1", "--no-save"]
        )
        assert result.exit_code != 0

    def test_stress_concurrency_above_limit(self) -> None:
        result = runner.invoke(
            app,
            [
                "stress",
                "http://unused",
                "--to",
                "10001",
                "--ramp",
                "1",
                "--hold",
                "1",
                "--no-save",
            ],
        )
        assert result.exit_code != 0

    def test_spike_concurrency_above_limit(self) -> None:
        result = runner.invoke(
            app,
            [
                "spike",
                "http://unused",
                "--peak",
                "10001",
                "--pre-spike",
                "0",
                "--spike-duration",
                "1",
                "--post-spike",
                "0",
                "--no-save",
            ],
        )
        assert result.exit_code != 0


class TestCompareToBaseline:
    """Malformed --compare-to baselines must warn and still write exports."""

    @pytest.mark.parametrize(
        "baseline_content",
        [
            pytest.param(
                {
                    "metadata": {},
                    "summary": {
                        "rps": 1.0,
                        "total_requests": 10,
                        "failed_requests": 0,
                    },
                    "latency_percentiles": {"p95_us": 1000.0},
                },
                id="missing-metadata-subkey",
            ),
            pytest.param(
                {
                    "metadata": {
                        "timestamp": "2026-01-01T00:00:00Z",
                        "target_url": "http://unused",
                    },
                },
                id="missing-summary",
            ),
            pytest.param(
                {
                    "metadata": {
                        "timestamp": "2026-01-01T00:00:00Z",
                        "target_url": "http://unused",
                    },
                    "summary": {
                        "rps": "fast",
                        "total_requests": 10,
                        "failed_requests": 0,
                    },
                    "latency_percentiles": {"p95_us": 1000.0},
                },
                id="string-rps",
            ),
        ],
    )
    def test_malformed_baseline_skips_comparison_but_writes_exports(
        self, local_server: str, tmp_path: Path, baseline_content: dict[str, object]
    ) -> None:
        baseline_file = tmp_path / "baseline.json"
        baseline_file.write_text(json.dumps(baseline_content))
        html_path = tmp_path / "report.html"
        md_path = tmp_path / "report.md"

        result = runner.invoke(
            app,
            [
                "load",
                local_server,
                "-c",
                "2",
                "-d",
                "1",
                "--no-progress",
                "--no-save",
                "--compare-to",
                str(baseline_file),
                "--html",
                str(html_path),
                "--markdown",
                str(md_path),
            ],
        )

        assert result.exit_code == 0, result.output
        assert "Skipping comparison" in result.output
        assert "Skipping comparison" in result.stderr
        assert "Traceback" not in result.output
        assert html_path.exists()
        assert md_path.exists()


class TestCLIJsonOutput:
    def test_json_load(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            ["load", local_server, "-c", "2", "-d", "1", "--json", "--no-progress"],
        )
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert "total_requests" in data
        assert "average_latency_ms" in data
        assert data["url"] == local_server

    def test_json_stress(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "stress",
                local_server,
                "--from",
                "2",
                "--to",
                "5",
                "--ramp",
                "1",
                "--hold",
                "1",
                "--json",
                "--no-progress",
            ],
        )
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert "total_requests" in data

    def test_json_spike(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "spike",
                local_server,
                "--baseline",
                "1",
                "--peak",
                "3",
                "--spike-duration",
                "1",
                "--json",
                "--no-progress",
            ],
        )
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert "total_requests" in data


class TestCLIBackwardCompat:
    def test_raw_url_defaults_to_load(self, local_server: str) -> None:
        with pytest.raises(SystemExit) as exc_info:
            main([local_server, "-c", "2", "-d", "1"])
        assert exc_info.value.code == 0

    def test_flags_before_url(self, local_server: str) -> None:
        with pytest.raises(SystemExit) as exc_info:
            main(["-c", "2", "-d", "1", local_server])
        assert exc_info.value.code == 0


class TestMultiTargetCLI:
    def _urls(self, local_server: str) -> list[str]:
        return [f"{local_server}/one", f"{local_server}/two"]

    def test_load_multiple_urls_json(self, local_server: str) -> None:
        urls = self._urls(local_server)
        result = runner.invoke(
            app,
            [
                "load",
                *urls,
                "-c",
                "1",
                "-d",
                "1",
                "--json",
                "--no-progress",
                "--no-save",
            ],
        )

        assert result.exit_code == 0, result.output
        data = json.loads(result.output)
        assert set(data) == {"runs", "aggregate"}
        assert [run["url"] for run in data["runs"]] == urls
        assert all(run["error"] is None for run in data["runs"])
        assert data["aggregate"]["total_requests"] == sum(
            run["summary"]["total_requests"] for run in data["runs"]
        )
        assert data["aggregate"]["requests_per_second"] > 0
        assert "p95_latency_ms" not in data["aggregate"]
        assert "worst_p95_latency_ms" in data["aggregate"]

    def test_load_multiple_urls_text(self, local_server: str) -> None:
        urls = self._urls(local_server)
        result = runner.invoke(
            app,
            [
                "load",
                *urls,
                "-c",
                "1",
                "-d",
                "1",
                "--no-progress",
                "--no-save",
            ],
        )

        assert result.exit_code == 0, result.output
        assert "Multi-Target Load Test Results" in result.output
        assert "Aggregate:" in result.output
        assert urls[0] in result.output
        assert urls[1] in result.output

    def test_stress_and_spike_accept_multiple_urls(self, local_server: str) -> None:
        urls = self._urls(local_server)

        stress = runner.invoke(
            app,
            [
                "stress",
                *urls,
                "--from",
                "1",
                "--to",
                "2",
                "--ramp",
                "1",
                "--hold",
                "1",
                "--json",
                "--no-progress",
                "--no-save",
            ],
        )
        assert stress.exit_code == 0, stress.output
        assert len(json.loads(stress.output)["runs"]) == 2

        spike = runner.invoke(
            app,
            [
                "spike",
                *urls,
                "--baseline",
                "1",
                "--peak",
                "2",
                "--pre-spike",
                "0",
                "--spike-duration",
                "1",
                "--post-spike",
                "0",
                "--json",
                "--no-progress",
                "--no-save",
            ],
        )
        assert spike.exit_code == 0, spike.output
        assert len(json.loads(spike.output)["runs"]) == 2

    def test_raw_multiple_urls_default_to_load(self, local_server: str) -> None:
        urls = self._urls(local_server)
        with pytest.raises(SystemExit) as exc_info:
            main(
                [
                    *urls,
                    "-c",
                    "1",
                    "-d",
                    "1",
                    "--json",
                    "--no-progress",
                    "--no-save",
                ]
            )
        assert exc_info.value.code == 0

    def test_short_options_interspersed_between_urls(self, local_server: str) -> None:
        urls = self._urls(local_server)
        result = runner.invoke(
            app,
            [
                "load",
                urls[0],
                "-c",
                "1",
                urls[1],
                "-d",
                "1",
                "--json",
                "--no-progress",
                "--no-save",
            ],
        )

        assert result.exit_code == 0, result.output
        assert len(json.loads(result.output)["runs"]) == 2

    def test_max_parallel_is_exposed_and_forwarded(self, local_server: str) -> None:
        urls = self._urls(local_server)
        help_result = runner.invoke(app, ["load", "--help"])
        assert help_result.exit_code == 0
        assert "--max-parallel" in help_result.output

        with mock.patch("strobengine.cli.run_many", wraps=_run_many) as run_many_mock:
            result = runner.invoke(
                app,
                [
                    "load",
                    *urls,
                    "-c",
                    "1",
                    "-d",
                    "1",
                    "--max-parallel",
                    "1",
                    "--json",
                    "--no-progress",
                    "--no-save",
                ],
            )

        assert result.exit_code == 0, result.output
        assert run_many_mock.call_args.kwargs["max_concurrency"] == 1

    @pytest.mark.parametrize(
        ("flag", "value"),
        [
            ("--html", "report.html"),
            ("--markdown", "report.md"),
            ("--junit", "report.xml"),
            ("--csv", "report.csv"),
        ],
    )
    def test_multi_target_advanced_exports_are_rejected(
        self, local_server: str, flag: str, value: str
    ) -> None:
        urls = self._urls(local_server)
        result = runner.invoke(
            app,
            ["load", *urls, flag, value, "-c", "1", "-d", "1", "--no-progress"],
        )
        assert result.exit_code != 0
        assert "single target URL" in result.output

    def test_compare_to_is_rejected_for_multiple_targets(
        self, local_server: str
    ) -> None:
        urls = self._urls(local_server)
        result = runner.invoke(
            app,
            [
                "load",
                *urls,
                "--compare-to",
                "baseline.json",
                "-c",
                "1",
                "-d",
                "1",
                "--no-progress",
            ],
        )
        assert result.exit_code != 0
        assert "single target URL" in result.output

    def test_mixed_protocol_families_are_rejected(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "load",
                f"{local_server}/one",
                "grpc://127.0.0.1:1",
                "-c",
                "1",
                "-d",
                "1",
                "--no-progress",
            ],
        )
        assert result.exit_code != 0
        assert "same protocol family" in result.output

    def test_single_url_json_remains_a_summary(self, local_server: str) -> None:
        result = runner.invoke(
            app,
            [
                "load",
                local_server,
                "-c",
                "1",
                "-d",
                "1",
                "--json",
                "--no-progress",
                "--no-save",
            ],
        )
        assert result.exit_code == 0, result.output
        data = json.loads(result.output)
        assert "total_requests" in data
        assert "runs" not in data


class TestCLIVersion:
    def test_version_long_flag(self) -> None:
        result = runner.invoke(app, ["--version"])
        assert result.exit_code == 0
        assert "strobengine" in result.output

    def test_version_short_flag(self) -> None:
        result = runner.invoke(app, ["-V"])
        assert result.exit_code == 0
        assert "strobengine" in result.output


class TestCLIVerbosity:
    def test_verbose_flag(self, local_server: str) -> None:
        with mock.patch("strobengine.cli._configure_logging") as cfg:
            result = runner.invoke(
                app, ["load", "-v", local_server, "-c", "2", "-d", "1"]
            )
        assert result.exit_code == 0
        assert cfg.call_args.args[0] == "info"

    def test_double_verbose(self, local_server: str) -> None:
        with mock.patch("strobengine.cli._configure_logging") as cfg:
            result = runner.invoke(
                app, ["load", "-vv", local_server, "-c", "2", "-d", "1"]
            )
        assert result.exit_code == 0
        assert cfg.call_args.args[0] == "debug"

    def test_triple_verbose(self, local_server: str) -> None:
        with mock.patch("strobengine.cli._configure_logging") as cfg:
            result = runner.invoke(
                app, ["load", "-vvv", local_server, "-c", "2", "-d", "1"]
            )
        assert result.exit_code == 0
        assert cfg.call_args.args[0] == "trace"

    def test_quiet_flag(self, local_server: str) -> None:
        with mock.patch("strobengine.cli._configure_logging") as cfg:
            result = runner.invoke(
                app, ["load", "-q", local_server, "-c", "2", "-d", "1"]
            )
        assert result.exit_code == 0
        assert cfg.call_args.args[0] == "off"

    def test_no_progress_keeps_default_log_level(self, local_server: str) -> None:
        # --no-progress is a display flag, not a verbosity flag: it must not
        # raise the log level (True == 1 previously resolved to "info").
        with mock.patch("strobengine.cli._configure_logging") as cfg:
            result = runner.invoke(
                app, ["load", "--no-progress", local_server, "-c", "2", "-d", "1"]
            )
        assert result.exit_code == 0
        assert cfg.call_args.args[0] == "warn"

    def test_json_output_overrides_verbosity(self, local_server: str) -> None:
        with mock.patch("strobengine.cli._configure_logging") as cfg:
            result = runner.invoke(
                app, ["load", "--json", "-v", local_server, "-c", "2", "-d", "1"]
            )
        assert result.exit_code == 0
        assert cfg.call_args.args[0] == "off"

    def test_log_file_flag(self, local_server: str, tmp_path: Path) -> None:
        log_file = str(tmp_path / "test.log")
        result = runner.invoke(
            app,
            ["load", "-v", "--log-file", log_file, local_server, "-c", "2", "-d", "1"],
        )
        assert result.exit_code == 0
        assert Path(log_file).exists()


class TestCLIErrorHandling:
    def test_body_and_form_conflict_friendly_error(self) -> None:
        # --body and --form are mutually exclusive; the Rust build_engine
        # raises ValueError. The CLI must surface a friendly message and a
        # non-zero exit code instead of a raw Python traceback.
        result = runner.invoke(
            app,
            [
                "load",
                "http://unused",
                "-c",
                "1",
                "-d",
                "1",
                "--body",
                "x",
                "--form",
                "a=b",
            ],
        )
        assert result.exit_code == 1
        assert "Error:" in result.output
        assert "Traceback" not in result.output

    def test_unexpected_errors_surface(self) -> None:
        with mock.patch(
            "strobengine.cli.StrobEngine.load_test",
            side_effect=TypeError("boom"),
        ):
            result = runner.invoke(app, ["load", "http://unused", "-c", "1", "-d", "1"])
        assert isinstance(result.exception, TypeError)
        assert "Error:" not in result.output

    def test_verbose_reraises_expected_errors(self) -> None:
        with mock.patch(
            "strobengine.cli.StrobEngine.load_test",
            side_effect=ValueError("bad config"),
        ):
            result = runner.invoke(
                app, ["load", "-v", "http://unused", "-c", "1", "-d", "1"]
            )
        assert isinstance(result.exception, ValueError)


class TestCLIOptionDefaults:
    """CLI and builder defaults must not drift from their single sources.

    constants.py -> RequestOptions dataclass -> _build_request_options /
    typer signatures. The parse-layer params keep literal ``None`` defaults
    because they carry pre-parse types (str form, WsRole enum) or convert
    None into a concrete value downstream (ws_mode -> handshake).
    """

    _PARSE_LAYER: ClassVar[set[str]] = {
        "ws_mode",
        "form",
        "ws_role",
        "header",
        "chaos_rate",
    }

    def test_request_options_defaults_come_from_constants(self):
        from strobengine.constants import (
            DEFAULT_HTTP3_MIGRATE_EVERY,
            DEFAULT_METHOD,
            DEFAULT_SYS_SAMPLE_INTERVAL_MS,
            DEFAULT_TIMEOUT_SECS,
            DEFAULT_WS_BACKPRESSURE_WARN_RATIO,
            DEFAULT_WS_MAX_BUFFER_BYTES,
        )
        from strobengine.engine import RequestOptions

        assert RequestOptions.timeout == DEFAULT_TIMEOUT_SECS
        assert RequestOptions.method == DEFAULT_METHOD
        assert RequestOptions.sys_sample_interval == DEFAULT_SYS_SAMPLE_INTERVAL_MS
        assert RequestOptions.ws_max_buffer_bytes == DEFAULT_WS_MAX_BUFFER_BYTES
        assert (
            RequestOptions.ws_backpressure_warn_ratio
            == DEFAULT_WS_BACKPRESSURE_WARN_RATIO
        )
        assert RequestOptions.http3_migrate_every == DEFAULT_HTTP3_MIGRATE_EVERY

    def test_builder_defaults_match_request_options(self):
        import dataclasses
        import inspect

        from strobengine.cli_options import _build_request_options
        from strobengine.engine import RequestOptions

        ro_defaults = {
            f.name: f.default
            for f in dataclasses.fields(RequestOptions)
            if f.default is not dataclasses.MISSING
        }
        params = inspect.signature(_build_request_options).parameters
        for name, default in ro_defaults.items():
            if name in self._PARSE_LAYER or name not in params:
                continue
            assert params[name].default == default, (
                f"_build_request_options.{name} default {params[name].default!r} "
                f"!= RequestOptions.{name} {default!r}"
            )

    def test_command_defaults_match_single_source(self):
        import dataclasses
        import inspect

        from strobengine.cli import load, spike, stress
        from strobengine.constants import (
            DEFAULT_BASELINE,
            DEFAULT_CONCURRENCY,
            DEFAULT_DURATION_SECS,
            DEFAULT_HOLD_SECS,
            DEFAULT_MAX_CONCURRENCY,
            DEFAULT_PEAK_CONCURRENCY,
            DEFAULT_POST_SPIKE_SECS,
            DEFAULT_PRE_SPIKE_SECS,
            DEFAULT_RAMP_SECS,
            DEFAULT_SPIKE_SECS,
            DEFAULT_START_CONCURRENCY,
        )
        from strobengine.engine import RequestOptions

        ro_defaults = {
            f.name: f.default
            for f in dataclasses.fields(RequestOptions)
            if f.default is not dataclasses.MISSING
        }
        profile_defaults = {
            "concurrency": DEFAULT_CONCURRENCY,
            "duration": DEFAULT_DURATION_SECS,
            "start": DEFAULT_START_CONCURRENCY,
            "target": DEFAULT_MAX_CONCURRENCY,
            "ramp": DEFAULT_RAMP_SECS,
            "hold": DEFAULT_HOLD_SECS,
            "baseline": DEFAULT_BASELINE,
            "peak": DEFAULT_PEAK_CONCURRENCY,
            "pre_spike": DEFAULT_PRE_SPIKE_SECS,
            "spike_duration": DEFAULT_SPIKE_SECS,
            "post_spike": DEFAULT_POST_SPIKE_SECS,
        }
        for cmd in (load, stress, spike):
            params = inspect.signature(cmd).parameters
            for name, default in profile_defaults.items():
                if name in params:
                    assert params[name].default == default, (
                        f"{cmd.__name__}.{name} default {params[name].default!r} "
                        f"!= constant {default!r}"
                    )
            for name, param in params.items():
                if name in ro_defaults and name not in self._PARSE_LAYER:
                    assert param.default == ro_defaults[name], (
                        f"{cmd.__name__}.{name} default {param.default!r} "
                        f"!= RequestOptions.{name} {ro_defaults[name]!r}"
                    )


class TestRequestFieldAllowlist:
    """The shared CLI option block must stay in lock-step with RequestOptions.

    Each subcommand receives the block via ``with_command_options`` and forwards
    it to ``_build_request_options``; keep the declarative specs and
    ``_REQUEST_FIELDS`` aligned so a renamed/new option is not dropped.
    """

    def test_allowlist_derives_from_request_options(self):
        import dataclasses

        from strobengine.cli_options import (
            _HIDDEN_CLI_FIELDS,
            _REQUEST_FIELDS,
            _build_request_options,
        )
        from strobengine.engine import RequestOptions

        ro_fields = {field.name for field in dataclasses.fields(RequestOptions)}
        # Every non-hidden option is routed through the allowlist...
        assert ro_fields - _HIDDEN_CLI_FIELDS <= _REQUEST_FIELDS
        # ...and the renamed CLI flags replace their dataclass counterparts.
        assert {"header", "stomp_header", "db_param"} <= _REQUEST_FIELDS
        assert not ({"headers", "stomp_headers", "db_params"} & _REQUEST_FIELDS)

        # Feeding the dataclass defaults back through the builder must be a
        # no-op, proving every allowlisted field maps onto RequestOptions.
        defaults = {
            name: getattr(RequestOptions, name)
            for name in _REQUEST_FIELDS
            if hasattr(RequestOptions, name)
        }
        assert _build_request_options(**defaults) == RequestOptions()

    def test_builder_defaults_match_request_options(self):
        from strobengine.cli_options import _build_request_options
        from strobengine.engine import RequestOptions

        assert _build_request_options() == RequestOptions()

    def test_every_command_exposes_allowlisted_fields(self):
        import inspect

        from strobengine.cli import load, spike, stress
        from strobengine.cli_options import _REQUEST_FIELDS

        allowlist = set(_REQUEST_FIELDS)
        for cmd in (load, stress, spike):
            cmd_params = set(inspect.signature(cmd).parameters)
            missing = allowlist - cmd_params
            assert not missing, (
                f"{cmd.__name__} dropped allowlisted option(s) {missing}; the "
                "shared option block would silently fall back to defaults"
            )

    def test_commands_share_common_option_block(self):
        import inspect

        from strobengine.cli import load, spike, stress
        from strobengine.cli_options import (
            COMMON_OPTION_SPECS,
            LOAD_OPTION_SPECS,
            SPIKE_OPTION_SPECS,
            STRESS_OPTION_SPECS,
        )

        common = [(name, default) for name, _, default in COMMON_OPTION_SPECS]
        profiles = {
            load: {name for name, _, _ in LOAD_OPTION_SPECS},
            stress: {name for name, _, _ in STRESS_OPTION_SPECS},
            spike: {name for name, _, _ in SPIKE_OPTION_SPECS},
        }
        for cmd, profile in profiles.items():
            params = inspect.signature(cmd).parameters
            for name, default in common:
                assert params[name].default == default
            expected = {"urls", *profile, *(name for name, _ in common)}
            assert set(params) == expected

    def test_commands_expose_export_flags(self):
        import inspect

        from strobengine.cli import load, spike, stress
        from strobengine.cli_options import _EXPORT_OPTION_NAMES

        for cmd in (load, stress, spike):
            params = set(inspect.signature(cmd).parameters)
            assert set(_EXPORT_OPTION_NAMES) <= params


_ANSI = re.compile(r"\x1b\[[0-9;]*m")


class TestStoppedRunCLI:
    def test_stopped_summary_exits_130(self, local_server: str) -> None:
        summary = make_summary(stopped=True, stop_reason="SIGINT")
        with mock.patch("strobengine.engine.StrobEngine.run", return_value=summary):
            result = runner.invoke(
                app,
                [
                    "load",
                    local_server,
                    "-c",
                    "1",
                    "-d",
                    "1",
                    "--no-save",
                    "--no-progress",
                ],
            )
        assert result.exit_code == 130
        assert "partial" in result.output.lower()

    def test_aborted_run_exits_130(self, local_server: str) -> None:
        with mock.patch(
            "strobengine.engine.StrobEngine.run",
            side_effect=AbortedError("watchdog"),
        ):
            result = runner.invoke(app, ["load", local_server, "-c", "1", "-d", "1"])
        assert result.exit_code == 130
        assert "watchdog" in result.output


class TestSeedOption:
    def test_seed_is_visible_and_forwarded(self) -> None:
        from strobengine.cli_options import _build_request_options

        result = runner.invoke(app, ["load", "--help"])
        assert result.exit_code == 0
        assert "--seed" in result.output
        assert _build_request_options(test_seed=42).test_seed == 42


class TestScenarioOption:
    def test_scenario_is_visible_and_forwarded(self) -> None:
        from strobengine.cli_options import _build_request_options

        result = runner.invoke(app, ["load", "--help"])
        assert result.exit_code == 0
        assert "--scenario" in result.output
        assert _build_request_options(scenario="checkout").scenario == "checkout"


class TestGracePeriodOption:
    def test_grace_period_is_visible_and_forwarded(self) -> None:
        from strobengine.cli_options import _build_request_options

        result = runner.invoke(app, ["load", "--help"])
        assert result.exit_code == 0
        assert "--grace-period" in result.output
        assert _build_request_options(grace_period=3).grace_period == 3


class TestReservedOptions:
    @pytest.mark.parametrize("command", ["load", "stress", "spike"])
    @pytest.mark.parametrize(
        "option", ["--ws-subscribers", "--grpc-use-reflection", "--http3"]
    )
    def test_hidden_from_command(self, command: str, option: str) -> None:
        params = get_command(app).commands[command].params
        param = next(p for p in params if option in p.opts)
        assert param.hidden is True

    @pytest.mark.parametrize("command", ["load", "stress", "spike"])
    def test_hidden_from_help(self, command: str) -> None:
        result = runner.invoke(app, [command, "--help"])
        assert result.exit_code == 0
        out = _ANSI.sub("", result.output)
        assert "--ws-subscribers" not in out
        assert "--grpc-use-reflection" not in out
        assert "--http3-migrate" in out

    @pytest.mark.parametrize("command", ["load", "stress", "spike"])
    def test_still_parse(self, command: str) -> None:
        result = runner.invoke(
            app,
            [
                command,
                "http://127.0.0.1:1",
                "--ws-subscribers",
                "2",
                "--grpc-use-reflection",
                "--http3",
                "--help",
            ],
        )
        assert result.exit_code == 0
