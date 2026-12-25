"""Task entry points.

One function per pipeline task. The CLI and the Airflow DAG both call these:
there is a single implementation. Each task records itself in
``ops.pipeline_runs`` and returns a small dict of metrics.
"""

from __future__ import annotations

import datetime as dt
import logging

from strata import dq, export, gold, ingest, retention, silver, source_health
from strata.config import TASK_ORDER
from strata.context import RunContext
from strata.ingest import ALL_HOURS
from strata.runlog import task_run

log = logging.getLogger(__name__)


def discover(
    ctx: RunContext,
    day: dt.date,
    hours: tuple[int, ...] = ALL_HOURS,
    *,
    sample_source: bool = True,
) -> dict[str, int]:
    """Ask the source what exists for ``day`` and refresh the source health sample."""
    with task_run(ctx, "discover", day) as record:
        probes = ingest.discover(ctx, day, hours)
        available = [p for p in probes if p.available]
        metrics = {
            "hours_requested": len(probes),
            "hours_available": len(available),
            "bytes_available": sum(p.file_bytes or 0 for p in available),
        }
        if sample_source:
            sampling = source_health.refresh_probes(ctx)
            metrics["source_hours_probed"] = sampling.probed
        record.rows_in, record.rows_out = len(probes), len(available)
        record.metrics = metrics
        return metrics


def ingest_bronze(
    ctx: RunContext,
    day: dt.date,
    hours: tuple[int, ...] = ALL_HOURS,
    *,
    force: bool = False,
) -> dict[str, int]:
    """Land the raw hourly files of ``day`` in bronze."""
    with task_run(ctx, "ingest_bronze", day) as record:
        result = ingest.ingest_day(ctx, day, hours, force=force)
        record.rows_in, record.rows_out = len(hours), result.lines
        record.metrics = result.as_metrics()
        return record.metrics


def bronze_to_silver(ctx: RunContext, day: dt.date) -> dict[str, int]:
    """Parse, validate and deduplicate ``day`` into ``silver.events``."""
    with task_run(ctx, "bronze_to_silver", day) as record:
        files = ingest.stage_day(ctx, day)
        stats = silver.build_silver_day(ctx.spark, day, files)
        record.rows_in, record.rows_out = stats.lines_read, stats.silver_rows
        record.metrics = {"files": len(files), **stats.as_metrics()}
        return record.metrics


def _run_checks(ctx: RunContext, task: str, day: dt.date, results: list[dq.CheckResult]) -> dict:
    dq.record(ctx, day, results)
    metrics = {
        "checks": len(results),
        "failed_critical": sum(1 for r in results if r.severity == dq.CRITICAL and not r.passed),
        "failed_warning": sum(1 for r in results if r.severity == dq.WARNING and not r.passed),
    }
    log.info("%s: %s", task, metrics)
    return metrics


def dq_silver(ctx: RunContext, day: dt.date) -> dict[str, int]:
    """Quality gate on silver. Raises ``DataQualityError`` on a critical failure."""
    with task_run(ctx, "dq_silver", day) as record:
        results = dq.silver_checks(ctx.spark, day)
        record.metrics = _run_checks(ctx, "dq_silver", day, results)
        record.rows_in = record.rows_out = len(results)
        dq.enforce(results)
        return record.metrics


def build_gold(ctx: RunContext, day: dt.date) -> dict[str, int]:
    """Rebuild the gold aggregates of ``day`` and the source health table."""
    with task_run(ctx, "build_gold", day) as record:
        written = gold.build_gold_day(ctx.spark, day)
        written["gold.source_health"] = source_health.build_source_health(ctx.spark)
        record.rows_in = silver.count_day(ctx.spark, silver.EVENTS_TABLE, day)
        record.rows_out = sum(written.values())
        record.metrics = {table.split(".")[1]: rows for table, rows in written.items()}
        return record.metrics


def dq_gold(ctx: RunContext, day: dt.date) -> dict[str, int]:
    """Quality gate on gold, including the DuckDB cross-check."""
    with task_run(ctx, "dq_gold", day) as record:
        results = dq.gold_checks(ctx.spark, ctx.settings, day)
        record.metrics = _run_checks(ctx, "dq_gold", day, results)
        record.rows_in = record.rows_out = len(results)
        dq.enforce(results)
        return record.metrics


def export_serving(ctx: RunContext, day: dt.date | None = None) -> dict[str, int]:
    """Write the Parquet and JSON exports the dashboard reads."""
    with task_run(ctx, "export_serving", day) as record:
        metrics = export.export_all(ctx)
        record.rows_out = metrics["files"]
        record.metrics = metrics
        return metrics


def run_retention(ctx: RunContext, day: dt.date | None = None) -> dict[str, int]:
    """Purge bronze, expire snapshots, enforce the storage budget."""
    with task_run(ctx, "retention", day) as record:
        record.metrics = retention.run_retention(ctx, day)
    # Storage changed and this task is now in the run log: refresh the two
    # exports that report on them.
    export.export_pipeline_state(ctx)
    return record.metrics


def run_day(
    ctx: RunContext,
    day: dt.date,
    hours: tuple[int, ...] = ALL_HOURS,
    *,
    force: bool = False,
    sample_source: bool = True,
) -> dict[str, dict[str, int]]:
    """The whole chain for one day, in ``TASK_ORDER``."""
    results = {
        "discover": discover(ctx, day, hours, sample_source=sample_source),
        "ingest_bronze": ingest_bronze(ctx, day, hours, force=force),
        "bronze_to_silver": bronze_to_silver(ctx, day),
        "dq_silver": dq_silver(ctx, day),
        "build_gold": build_gold(ctx, day),
        "dq_gold": dq_gold(ctx, day),
        "export_serving": export_serving(ctx, day),
        "retention": run_retention(ctx, day),
    }
    assert tuple(results) == TASK_ORDER
    return results
