"""Command line interface: ``strata <command>``.

Thin layer over ``strata.tasks``. The Airflow DAG calls the same functions, so
anything the scheduler does can be reproduced by hand with one command.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
import time
from collections.abc import Callable

import httpx

from strata import export, source_health, tasks
from strata.config import Settings
from strata.context import RunContext, new_run_id
from strata.ingest import ALL_HOURS
from strata.runlog import task_run

log = logging.getLogger("strata")

# What ``make demo`` processes: two busy hours of 2025 and a full day of the
# collapsed 2026 feed. About 320 MB of downloads, kept for later runs.
DEMO_SAMPLE: tuple[tuple[dt.date, tuple[int, ...]], ...] = (
    (dt.date(2025, 9, 10), (15, 16)),
    (dt.date(2026, 12, 21), ALL_HOURS),
)


def parse_day(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {value!r}") from exc


def parse_hours(value: str) -> tuple[int, ...]:
    """``"15,16"``, ``"0-23"`` or a mix of both."""
    hours: set[int] = set()
    try:
        for part in value.split(","):
            if "-" in part:
                low, high = part.split("-", 1)
                hours.update(range(int(low), int(high) + 1))
            else:
                hours.add(int(part))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid hours {value!r}") from exc
    if not hours or min(hours) < 0 or max(hours) > 23:
        raise argparse.ArgumentTypeError(f"hours must be within 0..23, got {value!r}")
    return tuple(sorted(hours))


def wait_for_services(settings: Settings, timeout_s: float = 90.0) -> None:
    """Block until the local MinIO and REST catalog answer (no-op elsewhere)."""
    if settings.env != "local":
        return
    endpoints = {
        "object store": f"{settings.s3_endpoint}/minio/health/live",
        "iceberg catalog": f"{settings.catalog_uri}/v1/config",
    }
    deadline = time.monotonic() + timeout_s
    pending = dict(endpoints)
    while pending:
        for name, url in list(pending.items()):
            try:
                if httpx.get(url, timeout=3.0).status_code == 200:
                    del pending[name]
            except httpx.HTTPError:
                pass
        if pending and time.monotonic() > deadline:
            raise SystemExit(
                f"Not reachable after {timeout_s:.0f}s: {', '.join(pending)}. "
                "Start the stack with `make up`."
            )
        if pending:
            time.sleep(1.0)


def print_status(ctx: RunContext) -> list[dict]:
    """Per day reconciliation of the layers, straight from the lake."""
    rows = [row.asDict() for row in ctx.spark.sql(export.DAYS_SQL).collect()]
    header = (
        f"{'day':<12}{'hours':>6}{'bronze_lines':>14}{'silver_rows':>13}{'quarantine':>12}"
        f"{'duplicates':>12}{'gold_events':>13}{'bronze_MB':>11}{'silver_MB':>11}  reconciled"
    )
    print(header)
    for row in rows:
        accounted = row["silver_rows"] + row["quarantine_rows"] + row["duplicates_removed"]
        row["reconciled"] = accounted == row["bronze_lines"]
        print(
            f"{row['day']!s:<12}{row['hours_ingested']:>6}{row['bronze_lines']:>14,}"
            f"{row['silver_rows']:>13,}{row['quarantine_rows']:>12,}"
            f"{row['duplicates_removed']:>12,}{row['gold_events']:>13,}"
            f"{row['bronze_bytes'] / 1e6:>11.1f}{row['silver_bytes'] / 1e6:>11.1f}"
            f"  {'yes' if row['reconciled'] else 'NO'}"
        )
    return rows


def _emit(result: object) -> None:
    print(json.dumps(result, indent=2, default=str))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="strata", description="Batch lakehouse over GH Archive (see docs/SPEC.md)."
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    parser.add_argument("--run-id", help="run identifier recorded in ops.pipeline_runs")
    sub = parser.add_subparsers(dest="command", required=True)

    def add(name: str, help_text: str, handler: Callable) -> argparse.ArgumentParser:
        command = sub.add_parser(name, help=help_text, description=help_text)
        command.set_defaults(handler=handler)
        return command

    def with_day(command: argparse.ArgumentParser, *, hours: bool = False) -> None:
        command.add_argument("--date", type=parse_day, required=True, help="UTC day, YYYY-MM-DD")
        if hours:
            command.add_argument(
                "--hours", type=parse_hours, default=ALL_HOURS, help='e.g. "15,16" (default 0-23)'
            )

    add("init", "Wait for the services, create the bucket and the tables.", _cmd_init)

    run_day = add("run-day", "Run the whole chain for one day.", _cmd_run_day)
    with_day(run_day, hours=True)
    run_day.add_argument("--force", action="store_true", help="download again even if complete")

    backfill = add("backfill", "Run the whole chain for a range of days.", _cmd_backfill)
    backfill.add_argument("--start", type=parse_day, required=True)
    backfill.add_argument("--end", type=parse_day, required=True, help="inclusive")
    backfill.add_argument("--hours", type=parse_hours, default=ALL_HOURS)
    backfill.add_argument("--force", action="store_true")
    backfill.add_argument(
        "--keep-downloads",
        action="store_true",
        help="keep the raw files under data/work (about 2 GB per 2025 day; off by default)",
    )

    health = add(
        "source-health",
        "Sample file sizes at the source (HEAD only) and rebuild gold.source_health.",
        _cmd_source_health,
    )
    health.add_argument("--start", type=parse_day, help="default 2024-01-01")
    health.add_argument("--end", type=parse_day, help="default today")
    health.add_argument("--all-hours", action="store_true", help="24 hours a day, not only 15h")
    health.add_argument("--force", action="store_true", help="probe again what is already known")

    add("export", "Write the Parquet and JSON exports.", _cmd_export)
    add("status", "Show the reconciliation of the layers, day by day.", _cmd_status)
    add("demo", "Run the demo sample (what `make demo` does).", _cmd_demo)

    discover = add("discover", "Task: list what the source has for the day.", _cmd_discover)
    with_day(discover, hours=True)
    ingest = add("ingest-bronze", "Task: land the raw files in bronze.", _cmd_ingest)
    with_day(ingest, hours=True)
    ingest.add_argument("--force", action="store_true")
    with_day(add("bronze-to-silver", "Task: build silver for the day.", _cmd_silver))
    with_day(add("dq-silver", "Task: quality gate on silver.", _cmd_dq_silver))
    with_day(add("build-gold", "Task: build gold for the day.", _cmd_gold))
    with_day(add("dq-gold", "Task: quality gate on gold and DuckDB cross-check.", _cmd_dq_gold))
    serving = add("export-serving", "Task: same as export, recorded as a task.", _cmd_export)
    serving.add_argument("--date", type=parse_day)
    retention = add(
        "retention", "Task: purge bronze, expire snapshots, enforce the budget.", _cmd_retention
    )
    retention.add_argument("--date", type=parse_day, help="day whose bronze can be purged")
    return parser


def _cmd_init(ctx: RunContext, args: argparse.Namespace) -> object:
    _ = ctx.spark  # creates the bucket, the namespaces and the tables
    return {"env": ctx.settings.env, "warehouse": ctx.settings.warehouse, "status": "ready"}


def _cmd_run_day(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.run_day(ctx, args.date, args.hours, force=args.force)


def _cmd_backfill(ctx: RunContext, args: argparse.Namespace) -> object:
    if args.end < args.start:
        raise SystemExit("--end is before --start")
    # A range of days is where the local copies add up: drop each day's raw
    # files once it is safely in silver, unless asked otherwise.
    settings = ctx.settings.with_overrides(keep_downloads=args.keep_downloads)
    summary = {}
    day = args.start
    while day <= args.end:
        day_ctx = RunContext(settings, run_id=new_run_id(f"backfill_{day.isoformat()}"))
        started = time.perf_counter()
        result = tasks.run_day(day_ctx, day, args.hours, force=args.force)
        summary[day.isoformat()] = {
            "seconds": round(time.perf_counter() - started, 1),
            "silver_rows": result["bronze_to_silver"]["silver_rows"],
        }
        log.info("backfill %s done: %s", day, summary[day.isoformat()])
        day += dt.timedelta(days=1)
    return summary


def _cmd_source_health(ctx: RunContext, args: argparse.Namespace) -> object:
    with task_run(ctx, "source_health", None) as record:
        sampling = source_health.refresh_probes(
            ctx, args.start, args.end, all_hours=args.all_hours, force=args.force
        )
        rows = source_health.build_source_health(ctx.spark)
        record.rows_in, record.rows_out = sampling.probed, rows
        record.metrics = sampling.as_metrics()
    return {**sampling.as_metrics(), "source_health_rows": rows}


def _cmd_export(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.export_serving(ctx, getattr(args, "date", None))


def _cmd_status(ctx: RunContext, args: argparse.Namespace) -> object:
    rows = print_status(ctx)
    if not all(row["reconciled"] for row in rows):
        raise SystemExit("At least one day does not reconcile.")
    return None


def _cmd_demo(ctx: RunContext, args: argparse.Namespace) -> object:
    for day, hours in DEMO_SAMPLE:
        day_ctx = RunContext(ctx.settings, run_id=new_run_id(f"demo_{day.isoformat()}"))
        tasks.run_day(day_ctx, day, hours)
    return _cmd_status(ctx, args)


def _cmd_discover(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.discover(ctx, args.date, args.hours)


def _cmd_ingest(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.ingest_bronze(ctx, args.date, args.hours, force=args.force)


def _cmd_silver(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.bronze_to_silver(ctx, args.date)


def _cmd_dq_silver(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.dq_silver(ctx, args.date)


def _cmd_gold(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.build_gold(ctx, args.date)


def _cmd_dq_gold(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.dq_gold(ctx, args.date)


def _cmd_retention(ctx: RunContext, args: argparse.Namespace) -> object:
    return tasks.run_retention(ctx, args.date)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stderr,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("py4j").setLevel(logging.WARNING)

    settings = Settings.from_env()
    wait_for_services(settings)
    ctx = RunContext(settings, run_id=args.run_id or new_run_id())
    result = args.handler(ctx, args)
    if result is not None:
        _emit(result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
