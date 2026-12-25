"""Retention: what gets dropped under the storage budget, and what never does."""

from __future__ import annotations

import datetime as dt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from strata import gold, retention
from strata.context import RunContext
from strata.retention import PartitionSize

from .conftest import event_row, utc, write_silver_day

D1, D2, D3 = dt.date(2031, 1, 1), dt.date(2031, 1, 2), dt.date(2031, 1, 3)
PARTITIONS = [PartitionSize(D1, 10, 400), PartitionSize(D2, 10, 300), PartitionSize(D3, 10, 300)]


def test_nothing_is_dropped_under_budget() -> None:
    assert retention.partitions_to_drop(PARTITIONS, used_bytes=1000, budget_bytes=1000) == []


def test_oldest_days_go_first_until_it_fits() -> None:
    assert retention.partitions_to_drop(PARTITIONS, 1000, 900) == [PARTITIONS[0]]
    assert retention.partitions_to_drop(PARTITIONS, 1000, 500) == PARTITIONS[:2]


def test_the_newest_day_is_never_dropped() -> None:
    assert retention.partitions_to_drop(PARTITIONS, 1000, 0) == PARTITIONS[:2]
    assert retention.partitions_to_drop(PARTITIONS[:1], 1000, 0) == []


def seed(spark: SparkSession) -> None:
    for day in (D1, D2, D3):
        rows = [
            event_row(f"{day}-{i}", utc(day.year, day.month, day.day, 12), repo_name=f"o/r{i % 3}")
            for i in range(30)
        ]
        write_silver_day(spark, day, rows)
        gold.build_gold_day(spark, day)


def silver_days(spark: SparkSession) -> list[dt.date]:
    rows = (
        spark.table("silver.events").select(F.to_date("created_at").alias("d")).distinct().collect()
    )
    return sorted(r["d"] for r in rows)


def test_sizes_come_from_iceberg_metadata(spark: SparkSession, clean_lake: None) -> None:
    seed(spark)
    size = retention.table_size(spark, "silver.events")
    assert (size.rows, size.data_files, size.snapshots) == (90, 3, 3)
    assert size.data_bytes > 0
    partitions = retention.silver_partitions(spark)
    assert [(p.day, p.rows) for p in partitions] == [(D1, 30), (D2, 30), (D3, 30)]
    assert sum(p.data_bytes for p in partitions) == size.data_bytes


def test_budget_drops_old_silver_and_keeps_gold(
    spark: SparkSession, ctx: RunContext, clean_lake: None
) -> None:
    seed(spark)
    gold_before = spark.table("gold.daily_activity").count()
    usage = retention.physical_usage(ctx)
    assert usage.warehouse_bytes > 0 and usage.bronze_bytes == 0

    roomy = RunContext(ctx.settings.with_overrides(storage_budget_gb=1.0), "roomy", _spark=spark)
    assert retention.enforce_budget(roomy)["silver_days_dropped"] == 0
    assert silver_days(spark) == [D1, D2, D3]

    # A budget of one byte: everything droppable goes, the newest day stays.
    tight = RunContext(ctx.settings.with_overrides(storage_budget_gb=1e-9), "tight", _spark=spark)
    metrics = retention.enforce_budget(tight)
    assert metrics["silver_days_dropped"] == 2
    assert metrics["silver_rows_dropped"] == 60
    assert metrics["over_budget"] == 1, "still above one byte, and it says so"
    assert silver_days(spark) == [D3]
    assert spark.table("gold.daily_activity").count() == gold_before, "gold is never dropped"
    assert sorted(
        r["day"] for r in spark.table("gold.daily_activity").select("day").distinct().collect()
    ) == [D1, D2, D3]
    # The dropped data files are physically gone, not only unreferenced.
    assert retention.physical_usage(ctx).warehouse_bytes < usage.warehouse_bytes


def test_expiring_snapshots_removes_overwritten_files(
    spark: SparkSession, ctx: RunContext, clean_lake: None
) -> None:
    rows = [event_row(f"e{i}", utc(2031, 1, 1, 12)) for i in range(20)]
    for _ in range(3):  # the same day written three times: three snapshots, one live file
        write_silver_day(spark, D1, rows)
    assert retention.table_size(spark, "silver.events").snapshots == 3
    all_files = spark.sql("SELECT COUNT(*) FROM silver.events.all_data_files").first()[0]
    assert all_files == 3

    # Nothing is old enough yet.
    yesterday = dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
    assert retention.expire_snapshots(spark, "silver.events", yesterday) == 0
    assert retention.table_size(spark, "silver.events").snapshots == 3

    deleted = retention.expire_snapshots(
        spark, "silver.events", dt.datetime.now(dt.UTC) + dt.timedelta(minutes=1)
    )
    assert deleted == 2
    size = retention.table_size(spark, "silver.events")
    assert (size.snapshots, size.rows, size.data_files) == (1, 20, 1)
