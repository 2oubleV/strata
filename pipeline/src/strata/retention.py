"""Retention and table maintenance under a hard storage budget.

The lake has to fit in a free tier (10 GB), so the pipeline polices its own
footprint at the end of every run:

1. Bronze is transient. Once a day is in silver and its checks passed, the raw
   files of that day are deleted from the object store.
2. Small append only tables (ops) are compacted, and snapshots older than
   ``snapshot_retention_hours`` are expired, which physically removes the data
   files of overwritten partitions.
3. If the lake is still above ``STRATA_STORAGE_BUDGET_GB``, the oldest silver
   partitions are dropped until it fits. Gold is never dropped: aggregates
   outlive the detail they were computed from.

Sizes come from two places on purpose. Iceberg metadata (``files``,
``partitions``, ``snapshots`` tables) says what each table and partition
weighs, which is what decides what to drop. The object store listing says
what is physically stored, including metadata and not yet expired snapshots,
which is what the budget is about.
"""

from __future__ import annotations

import datetime as dt
import logging
import shutil
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from strata import tables
from strata.config import CATALOG
from strata.context import RunContext
from strata.dq import DQ_TABLE
from strata.ingest import mark_purged

log = logging.getLogger(__name__)

GB = 1_000_000_000

# Append only tables that receive one small file per task run.
COMPACTED_TABLES = ("ops.pipeline_runs", "ops.dq_results", "ops.source_probes")


@dataclass(frozen=True)
class TableSize:
    table: str
    rows: int
    data_files: int
    data_bytes: int
    snapshots: int


@dataclass(frozen=True)
class PartitionSize:
    day: dt.date
    rows: int
    data_bytes: int


@dataclass(frozen=True)
class PhysicalUsage:
    bronze_bytes: int
    warehouse_bytes: int

    @property
    def total_bytes(self) -> int:
        return self.bronze_bytes + self.warehouse_bytes


def table_size(spark: SparkSession, table: str) -> TableSize:
    """Live size of a table (current snapshot), read from Iceberg metadata only."""
    files = spark.sql(
        f"""
        SELECT COALESCE(SUM(record_count), 0), COUNT(*), COALESCE(SUM(file_size_in_bytes), 0)
        FROM {table}.files
        """
    ).first()
    snapshots = spark.sql(f"SELECT COUNT(*) FROM {table}.snapshots").first()[0]
    return TableSize(table, int(files[0]), int(files[1]), int(files[2]), int(snapshots))


def table_sizes(spark: SparkSession) -> list[TableSize]:
    return [table_size(spark, table) for table in tables.ALL_TABLES]


def silver_partitions(spark: SparkSession) -> list[PartitionSize]:
    """Day partitions of ``silver.events``, oldest first."""
    rows = spark.sql(
        """
        SELECT partition.created_at_day AS day, record_count, total_data_file_size_in_bytes
        FROM silver.events.partitions
        WHERE record_count > 0
        ORDER BY day
        """
    ).collect()
    return [PartitionSize(row[0], int(row[1]), int(row[2])) for row in rows]


def _directory_bytes(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) if path.is_dir() else 0


def physical_usage(ctx: RunContext) -> PhysicalUsage:
    """Bytes actually stored: raw files, and everything Iceberg keeps."""
    settings = ctx.settings
    bronze = ctx.store.total_bytes(settings.bronze_prefix)
    if settings.is_object_store_s3:
        # The warehouse lives in the same bucket: everything that is not bronze.
        return PhysicalUsage(bronze, ctx.store.total_bytes("") - bronze)
    return PhysicalUsage(bronze, _directory_bytes(Path(settings.warehouse)))


def checks_passed(spark: SparkSession, day: dt.date) -> bool:
    """True when the latest result of every critical check of ``day`` passed."""
    row = spark.sql(
        f"""
        WITH latest AS (
            SELECT check_name, severity, passed,
                   ROW_NUMBER() OVER (PARTITION BY check_name ORDER BY checked_at DESC) AS position
            FROM {DQ_TABLE}
            WHERE day = DATE '{day.isoformat()}'
        )
        SELECT
            COUNT_IF(severity = 'critical' AND NOT passed)  AS failed,
            COUNT_IF(check_name = 'reconciliation')         AS reconciled
        FROM latest
        WHERE position = 1
        """
    ).first()
    return int(row["failed"]) == 0 and int(row["reconciled"]) == 1


def purge_bronze(ctx: RunContext, day: dt.date) -> int:
    """Delete the raw files of ``day`` from bronze. Returns the objects removed."""
    prefix = f"{ctx.settings.bronze_prefix}/dt={day.isoformat()}"
    removed = ctx.store.delete_prefix(prefix)
    mark_purged(ctx.spark, day)
    if not ctx.settings.keep_downloads:
        shutil.rmtree(ctx.settings.work_dir / f"dt={day.isoformat()}", ignore_errors=True)
    return removed


def compact(spark: SparkSession, table: str) -> int:
    """Merge small data files. Returns the number of files rewritten."""
    row = spark.sql(
        f"""
        CALL {CATALOG}.system.rewrite_data_files(
            table => '{table}',
            options => map('min-input-files', '8')
        )
        """
    ).first()
    return int(row["rewritten_data_files_count"])


def expire_snapshots(spark: SparkSession, table: str, older_than: dt.datetime) -> int:
    """Expire snapshots older than ``older_than`` (the current one always stays).

    Returns the number of data files physically deleted.
    """
    cutoff_ms = int(older_than.timestamp() * 1000)
    expirable = spark.sql(
        f"""
        SELECT COUNT(*) FROM {table}.snapshots
        WHERE CAST(unix_millis(committed_at) AS BIGINT) < {cutoff_ms}
        """
    ).first()[0]
    # The procedure plans a Spark job even when there is nothing to do: skip it then.
    if int(expirable) <= 1:
        return 0
    row = spark.sql(
        f"""
        CALL {CATALOG}.system.expire_snapshots(
            table => '{table}',
            older_than => TIMESTAMP '{older_than:%Y-%m-%d %H:%M:%S}+00',
            retain_last => 1
        )
        """
    ).first()
    return int(row["deleted_data_files_count"])


def partitions_to_drop(
    partitions: list[PartitionSize], used_bytes: int, budget_bytes: int
) -> list[PartitionSize]:
    """Oldest partitions to drop so that ``used_bytes`` fits in the budget.

    The newest partition is never dropped: a lake that only holds the day it
    just loaded is still more useful than an empty one.
    """
    dropped: list[PartitionSize] = []
    remaining = used_bytes
    for partition in sorted(partitions, key=lambda p: p.day)[:-1]:
        if remaining <= budget_bytes:
            break
        dropped.append(partition)
        remaining -= partition.data_bytes
    return dropped


def enforce_budget(ctx: RunContext) -> dict[str, int]:
    """Drop the oldest silver partitions if the lake is above its budget."""
    spark = ctx.spark
    budget = int(ctx.settings.storage_budget_gb * GB)
    used = physical_usage(ctx).total_bytes
    dropped = partitions_to_drop(silver_partitions(spark), used, budget)
    if dropped:
        cutoff = max(p.day for p in dropped) + dt.timedelta(days=1)
        log.warning(
            "lake uses %.2f GB for a budget of %.2f GB: dropping silver days before %s",
            used / GB,
            budget / GB,
            cutoff,
        )
        # Whole partitions: Iceberg removes them in metadata, no file is rewritten.
        spark.sql(
            f"""
            DELETE FROM silver.events
            WHERE created_at < TIMESTAMP '{cutoff.isoformat()} 00:00:00+00'
            """
        )
        # The space only comes back when the snapshots that still reference the
        # dropped files are gone, so time travel on silver is given up here.
        expire_snapshots(spark, "silver.events", dt.datetime.now(dt.UTC))
        used = physical_usage(ctx).total_bytes
    return {
        "budget_bytes": budget,
        "silver_days_dropped": len(dropped),
        "silver_rows_dropped": sum(p.rows for p in dropped),
        "over_budget": int(used > budget),
    }


def run_retention(ctx: RunContext, day: dt.date | None) -> dict[str, int]:
    """Full retention pass. ``day`` is the day just processed, if any."""
    spark = ctx.spark
    before = physical_usage(ctx)
    metrics: dict[str, int] = {"physical_bytes_before": before.total_bytes}

    if day is not None:
        if checks_passed(spark, day):
            metrics["bronze_objects_deleted"] = purge_bronze(ctx, day)
        else:
            log.warning("checks of %s did not pass: bronze is kept for a replay", day)
            metrics["bronze_objects_deleted"] = 0

    metrics["files_compacted"] = sum(compact(spark, table) for table in COMPACTED_TABLES)

    cutoff = dt.datetime.now(dt.UTC) - dt.timedelta(hours=ctx.settings.snapshot_retention_hours)
    metrics["data_files_expired"] = sum(
        expire_snapshots(spark, table, cutoff) for table in tables.ALL_TABLES
    )

    metrics.update(enforce_budget(ctx))

    after = physical_usage(ctx)
    metrics["bronze_bytes"] = after.bronze_bytes
    metrics["warehouse_bytes"] = after.warehouse_bytes
    metrics["physical_bytes_after"] = after.total_bytes
    return metrics
