from __future__ import annotations

import sys
from collections.abc import Callable, Sequence
from typing import Annotated, Any

import typer
from typer.core import TyperGroup, TyperOption
from typer.main import get_command

from strobengine._strobengine import AbortedError, init_logging
from strobengine.engine import RequestOptions, StrobEngine
from strobengine.runner import RunManyResult, run_many

from .cli_export import ExportOptions, _output_many_results, _output_results
from .cli_options import (
    _REQUEST_FIELDS,
    LOAD_OPTION_SPECS,
    SPIKE_OPTION_SPECS,
    STRESS_OPTION_SPECS,
    UrlsArg,
    _build_request_options,
    _parse_headers,
    _validate_method,
    export_option_kwargs,
    with_command_options,
)

# Typer option aliases + request-building helpers now live in cli_options.
# Re-export the request-parsing helpers so the historical public surface
# `from strobengine.cli import _build_request_options, _parse_headers,
# _validate_method` keeps resolving (they are otherwise only used in tests).
__all__ = [
    "_build_request_options",
    "_parse_headers",
    "_validate_method",
    "app",
    "main",
]


def _get_version() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("strobengine")
    except PackageNotFoundError:
        return "0.0.0-dev"


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"strobengine {_get_version()}")
        raise typer.Exit()


def _resolve_log_level(verbose_count: int, quiet: bool) -> str:
    if quiet:
        return "off"
    return {0: "warn", 1: "info", 2: "debug"}.get(verbose_count, "trace")


def _configure_logging(level: str, log_file: str | None = None) -> None:
    import logging

    TRACE = 5
    logging.addLevelName(TRACE, "TRACE")

    python_level = {
        "off": logging.CRITICAL + 1,
        "warn": logging.WARNING,
        "info": logging.INFO,
        "debug": logging.DEBUG,
        "trace": TRACE,
    }.get(level, logging.WARNING)

    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stderr)]
    if log_file:
        handlers.append(logging.FileHandler(log_file))

    logging.basicConfig(
        level=python_level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=handlers,
        force=True,
    )
    init_logging(level, log_file)


def _collect_value_flags(app: typer.Typer) -> set[str]:
    """Build the set of flags that consume the next argument."""
    root = get_command(app)
    flags: set[str] = set()
    if not isinstance(root, TyperGroup):
        return flags
    for cmd in root.commands.values():
        for param in cmd.params:
            if isinstance(param, TyperOption) and not param.is_flag and not param.count:
                flags.update(param.opts)
    return flags


app = typer.Typer(
    name="strobengine",
    help="High-performance load testing engine powered by Rust.",
    no_args_is_help=True,
)

KNOWN_SUBCOMMANDS = {"load", "stress", "spike"}
HELP_FLAGS = {"-h", "--help"}
VERSION_FLAGS = {"-V", "--version"}


@app.callback()
def _global_options(
    version: Annotated[
        bool,
        typer.Option(
            "-V",
            "--version",
            help="Show version and exit",
            is_eager=True,
            callback=_version_callback,
        ),
    ] = False,
) -> None:
    pass


# Errors expected at the CLI boundary: Python/Rust validation, runtime/FFI
# failures, and report/file I/O. Anything else is a programming error.
_USER_FACING_ERRORS = (ValueError, RuntimeError, OSError)

_PROTOCOL_FAMILIES: dict[str, str] = {
    "http": "http",
    "https": "http",
    "ws": "ws",
    "wss": "ws",
    "grpc": "grpc",
    "grpcs": "grpc",
    "http3": "http3",
    "stomp": "stomp",
    "stomps": "stomp",
    "postgres": "db",
    "postgresql": "db",
    "mysql": "db",
    "mariadb": "db",
    "sqlite": "db",
}


def _protocol_family(url: str) -> str:
    scheme = url.split(":", 1)[0].lower()
    return _PROTOCOL_FAMILIES.get(scheme, scheme)


def _validate_target_urls(urls: Sequence[str]) -> None:
    if not urls:
        raise typer.BadParameter("at least one target URL is required")
    if any(not url.strip() for url in urls):
        raise typer.BadParameter("target URLs must not be empty")

    families = {_protocol_family(url) for url in urls}
    if len(families) > 1:
        raise typer.BadParameter("all target URLs must use the same protocol family")


def _validate_multi_target_options(
    urls: Sequence[str],
    *,
    compare_to: str | None,
    html_output: str | None,
    export_markdown: str | None,
    export_junit: str | None,
    export_csv: str | None,
) -> None:
    if len(urls) < 2:
        return
    if compare_to:
        raise typer.BadParameter(
            "--compare-to is only supported for a single target URL"
        )

    unsupported = [
        flag
        for flag, value in (
            ("--html", html_output),
            ("--markdown", export_markdown),
            ("--junit", export_junit),
            ("--csv", export_csv),
        )
        if value
    ]
    if unsupported:
        raise typer.BadParameter(
            f"{', '.join(unsupported)} exports are only supported for a single target URL"
        )


def _run_load_test(
    urls: Sequence[str],
    options: RequestOptions,
    engine_factory: Callable[..., StrobEngine],
    json_output: bool = False,
    log_file: str | None = None,
    verbose: int = 0,
    quiet: bool = False,
    html_output: str | None = None,
    compare_to: str | None = None,
    export_markdown: str | None = None,
    export_junit: str | None = None,
    export_csv: str | None = None,
    max_parallel: int | None = None,
) -> None:
    """Consolidated runner across load, stress, and spike subcommands."""
    url_list = list(urls)
    _validate_target_urls(url_list)
    _validate_multi_target_options(
        url_list,
        compare_to=compare_to,
        html_output=html_output,
        export_markdown=export_markdown,
        export_junit=export_junit,
        export_csv=export_csv,
    )

    # Suppress logging when JSON output is requested
    if json_output:
        _configure_logging("off", log_file)
    else:
        _configure_logging(_resolve_log_level(verbose, quiet), log_file)

    # engine_factory may raise config-validation errors and engine.run() may
    # surface FFI errors as ValueError/RuntimeError; present expected failures
    # cleanly instead of a raw traceback. Programming errors and
    # KeyboardInterrupt propagate.
    engine: StrobEngine | None = None
    summary = None
    many: RunManyResult | None = None
    try:
        if len(url_list) == 1:
            engine = engine_factory(url=url_list[0], options=options)
            summary = engine.run()
        else:
            engines = [engine_factory(url=url, options=options) for url in url_list]
            many = run_many(engines, max_concurrency=max_parallel)
    except typer.Exit:
        raise
    except AbortedError as e:
        if verbose:
            raise
        typer.echo(f"Error: load test aborted: {e}", err=True)
        raise typer.Exit(130) from None
    except _USER_FACING_ERRORS as e:
        if verbose:
            raise
        typer.echo(f"Error: load test failed: {e}", err=True)
        raise typer.Exit(1) from None

    exports = ExportOptions(
        output_dir=options.output_dir,
        no_save=options.no_save,
        html_output=html_output,
        compare_to=compare_to,
        export_markdown=export_markdown,
        export_junit=export_junit,
        export_csv=export_csv,
        json_output=json_output,
    )
    try:
        if many is not None:
            _output_many_results(many, exports)
        else:
            if engine is None or summary is None:
                raise RuntimeError("single-target run state missing")
            _output_results(
                summary,
                engine.get_config(),
                exports,
                saved_report_path=engine.saved_report_path,
            )
    except typer.Exit:
        raise
    except _USER_FACING_ERRORS as e:
        if verbose:
            raise
        typer.echo(f"Error: report generation failed: {e}", err=True)
        raise typer.Exit(1) from None

    if many is not None:
        stopped = many.aggregate.stopped
        stop_reason = many.aggregate.stop_reason
    else:
        if summary is None:
            raise RuntimeError("single-target run state missing")
        stopped = summary.stopped
        stop_reason = summary.stop_reason

    if stopped:
        reason = stop_reason or "stop requested"
        typer.echo(
            f"Run stopped before completion ({reason}); results are partial.",
            err=True,
        )
        raise typer.Exit(130)


@app.command(context_settings={"allow_interspersed_args": True})
@with_command_options(*LOAD_OPTION_SPECS)
def load(urls: UrlsArg, **opts: Any) -> None:
    options = _build_request_options(
        **{key: value for key, value in opts.items() if key in _REQUEST_FIELDS}
    )
    _run_load_test(
        urls=urls,
        options=options,
        engine_factory=lambda **kw: StrobEngine.load_test(
            concurrency=opts["concurrency"], duration=opts["duration"], **kw
        ),
        max_parallel=opts["max_parallel"],
        **export_option_kwargs(opts),
    )


@app.command(context_settings={"allow_interspersed_args": True})
@with_command_options(*STRESS_OPTION_SPECS)
def stress(urls: UrlsArg, **opts: Any) -> None:
    options = _build_request_options(
        **{key: value for key, value in opts.items() if key in _REQUEST_FIELDS}
    )
    _run_load_test(
        urls=urls,
        options=options,
        engine_factory=lambda **kw: StrobEngine.stress_test(
            start_concurrency=opts["start"],
            max_concurrency=opts["target"],
            ramp_duration=opts["ramp"],
            hold_duration=opts["hold"],
            **kw,
        ),
        max_parallel=opts["max_parallel"],
        **export_option_kwargs(opts),
    )


@app.command(context_settings={"allow_interspersed_args": True})
@with_command_options(*SPIKE_OPTION_SPECS)
def spike(urls: UrlsArg, **opts: Any) -> None:
    options = _build_request_options(
        **{key: value for key, value in opts.items() if key in _REQUEST_FIELDS}
    )
    _run_load_test(
        urls=urls,
        options=options,
        engine_factory=lambda **kw: StrobEngine.spike_test(
            baseline=opts["baseline"],
            peak_concurrency=opts["peak"],
            pre_spike_duration=opts["pre_spike"],
            spike_duration=opts["spike_duration"],
            post_spike_duration=opts["post_spike"],
            **kw,
        ),
        max_parallel=opts["max_parallel"],
        **export_option_kwargs(opts),
    )


_VALUE_FLAGS: set[str] = _collect_value_flags(app)


def _first_positional(argv: list[str]) -> str | None:
    skip_next = False
    for arg in argv:
        if skip_next:
            skip_next = False
            continue
        if arg.startswith("-"):
            if arg in _VALUE_FLAGS:
                skip_next = True
            continue
        return arg
    return None


def main(argv: list[str] | None = None) -> None:
    if argv is None:
        argv = sys.argv[1:]

    if argv and set(argv) & (HELP_FLAGS | VERSION_FLAGS):
        app(args=argv)
        return

    first = _first_positional(argv)
    if first is not None and first not in KNOWN_SUBCOMMANDS:
        argv = ["load", *argv]

    try:
        app(args=argv)
    except SystemExit as e:
        # Re-raise to prevent KeyboardInterrupt handler from catching typer exits
        raise e
    except KeyboardInterrupt:
        typer.echo("\nInterrupted.", err=True)
        raise SystemExit(130) from None


if __name__ == "__main__":
    main()
