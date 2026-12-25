"""Command line parsing."""

from __future__ import annotations

import argparse
import datetime as dt

import pytest

from strata import cli
from strata.config import TASK_ORDER


def test_parse_hours() -> None:
    assert cli.parse_hours("15,16") == (15, 16)
    assert cli.parse_hours("0-23") == tuple(range(24))
    assert cli.parse_hours("22-23,0,0") == (0, 22, 23)
    for bad in ("24", "-1", "a", "", "5-"):
        with pytest.raises(argparse.ArgumentTypeError):
            cli.parse_hours(bad)


def test_parse_day() -> None:
    assert cli.parse_day("2025-09-10") == dt.date(2025, 9, 10)
    with pytest.raises(argparse.ArgumentTypeError):
        cli.parse_day("10/09/2025")


def test_every_task_has_a_subcommand() -> None:
    parser = cli.build_parser()
    commands = next(
        action.choices
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    assert {task.replace("_", "-") for task in TASK_ORDER} <= set(commands)
    assert {"run-day", "backfill", "source-health", "export"} <= set(commands)


def test_run_day_arguments() -> None:
    args = cli.build_parser().parse_args(["run-day", "--date", "2025-09-10", "--hours", "15,16"])
    assert (args.date, args.hours, args.force) == (dt.date(2025, 9, 10), (15, 16), False)


def test_demo_sample_is_the_one_in_the_spec() -> None:
    assert (
        (dt.date(2025, 9, 10), (15, 16)),
        (dt.date(2026, 12, 21), tuple(range(24))),
    ) == cli.DEMO_SAMPLE


def test_backfill_does_not_keep_raw_files_by_default() -> None:
    parser = cli.build_parser()
    args = parser.parse_args(["backfill", "--start", "2025-08-01", "--end", "2025-08-30"])
    assert (args.start, args.end) == (dt.date(2025, 8, 1), dt.date(2025, 8, 30))
    assert args.keep_downloads is False
    assert parser.parse_args(
        ["backfill", "--start", "2025-08-01", "--end", "2025-08-02", "--keep-downloads"]
    ).keep_downloads
