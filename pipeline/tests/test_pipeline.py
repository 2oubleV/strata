"""The whole chain on fixtures: reconciliation, idempotency, gates, retention.

"GH Archive" is a local HTTP server, so discovery and download run for real,
without the internet. Hour 15 is the real 2025-09 fixture. Hour 16 is built to
be dirty: duplicates of hour 15, broken lines, a line from another day.
"""

from __future__ import annotations

import datetime as dt
import json
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from strata import dq, export, ingest, retention, silver, tasks
from strata.config import TASK_ORDER, Settings
from strata.context import RunContext

from .conftest import fixture_lines, reset_lake, serve_directory, write_gz

DAY = dt.date(2025, 9, 10)
HOURS = (15, 16, 17)  # nothing is published for 17: the source answers 404

HOUR_15_LINES = 98
FRESH_IN_16 = 5
DUPLICATES_IN_16 = 10
BAD_IN_16 = 4
EXPECTED_SILVER = HOUR_15_LINES + FRESH_IN_16
EXPECTED_LINES = HOUR_15_LINES + FRESH_IN_16 + DUPLICATES_IN_16 + BAD_IN_16


def dirty_hour_16() -> list[str]:
    hour_15 = fixture_lines("2025-09")
    fresh = []
    for line in fixture_lines("2025-11")[:FRESH_IN_16]:
        event = json.loads(line)
        event["created_at"] = "2025-09-10T16:20:00Z"
        fresh.append(json.dumps(event))
    return [
        *fresh,
        *hour_15[:DUPLICATES_IN_16],
        hour_15[0][:150],  # truncated
        "",  # empty line
        "garbage",
        fixture_lines("2026-12")[0],  # valid event of another day
    ]


@dataclass
class Lake:
    settings: Settings
    spark: SparkSession
    archive_dir: Path

    def ctx(self, run_id: str) -> RunContext:
        return RunContext(self.settings, run_id=run_id, _spark=self.spark)

    def snapshot(self) -> dict[str, list[tuple]]:
        """Every row of the data tables for DAY, sorted: what a rerun must reproduce."""
        frames = {
            "silver.events": self.spark.table("silver.events").filter(
                silver.in_day(F.col("created_at"), DAY)
            ),
            "silver.quarantine": self.spark.table("silver.quarantine")
            .filter(F.col("day") == F.lit(DAY))
            .drop("quarantined_at"),
            **{
                table: self.spark.table(table).filter(F.col("day") == F.lit(DAY))
                for table in ("gold.daily_activity", "gold.hourly_heatmap",
                              "gold.top_repos_daily", "gold.pr_flow")
            },
        }  # fmt: skip
        return {
            name: sorted((tuple(row) for row in frame.collect()), key=repr)
            for name, frame in frames.items()
        }


@pytest.fixture(scope="module")
def lake(
    settings: Settings,
    spark: SparkSession,
    tmp_path_factory: pytest.TempPathFactory,
    duckdb_iceberg: None,
) -> Iterator[Lake]:
    served = tmp_path_factory.mktemp("archive")
    write_gz(served / "2025-09-10-15.json.gz", fixture_lines("2025-09"))
    write_gz(served / "2025-09-10-16.json.gz", dirty_hour_16())
    reset_lake(settings, spark)
    with serve_directory(served) as base_url:
        yield Lake(settings.with_overrides(gharchive_base_url=base_url), spark, served)
    reset_lake(settings, spark)


@pytest.fixture(scope="module")
def first_run(lake: Lake) -> dict[str, dict[str, int]]:
    return tasks.run_day(lake.ctx("run-1"), DAY, HOURS, sample_source=False)


def test_tasks_run_in_the_documented_order(first_run: dict, lake: Lake) -> None:
    assert tuple(first_run) == TASK_ORDER
    recorded = (
        lake.spark.table("ops.pipeline_runs")
        .filter("run_id = 'run-1'")
        .orderBy("started_at")
        .select("task", "status")
        .collect()
    )
    assert [(r["task"], r["status"]) for r in recorded] == [(t, "success") for t in TASK_ORDER]


def test_ingest_lands_what_exists(first_run: dict) -> None:
    assert first_run["discover"] == {
        "hours_requested": 3,
        "hours_available": 2,
        "bytes_available": first_run["ingest_bronze"]["bytes"],
    }
    metrics = first_run["ingest_bronze"]
    assert (metrics["files_complete"], metrics["files_missing"], metrics["downloaded"]) == (2, 1, 2)
    assert metrics["lines"] == EXPECTED_LINES


def test_reconciliation_holds(first_run: dict, lake: Lake) -> None:
    """bronze lines = silver rows + quarantine rows + duplicates removed."""
    metrics = first_run["bronze_to_silver"]
    assert metrics["lines_read"] == EXPECTED_LINES
    assert metrics["silver_rows"] == EXPECTED_SILVER
    assert metrics["quarantine_rows"] == BAD_IN_16
    assert metrics["duplicates_removed"] == DUPLICATES_IN_16
    assert (
        ingest.bronze_line_count(lake.spark, DAY)
        == metrics["silver_rows"] + metrics["quarantine_rows"] + metrics["duplicates_removed"]
    )

    reasons = Counter(
        r["reason"]
        for r in lake.spark.table("silver.quarantine").filter(F.col("day") == F.lit(DAY)).collect()
    )
    assert reasons == {
        silver.REASON_MALFORMED: 2,
        silver.REASON_EMPTY: 1,
        silver.REASON_OUTSIDE_DAY: 1,
    }


def test_checks_are_recorded(first_run: dict, lake: Lake) -> None:
    results = {
        r["check_name"]: r
        for r in lake.spark.table("ops.dq_results").filter("run_id = 'run-1'").collect()
    }
    critical = {name for name, r in results.items() if r["severity"] == dq.CRITICAL}
    assert critical == {
        "reconciliation",
        "event_id_unique",
        "required_not_null",
        "daily_activity_matches_silver",
        "hourly_heatmap_matches_silver",
        "pr_flow_matches_silver",
        "top_repos_rank_valid",
        "duckdb_crosscheck",
    }
    assert all(results[name]["passed"] for name in critical)
    assert (
        results["reconciliation"]["observed"]
        == results["reconciliation"]["expected"]
        == EXPECTED_LINES
    )

    # Warnings are recorded without failing the run: hour 17 is missing, and
    # 4 bad lines out of 117 is far above the tolerated quarantine rate.
    assert results["hours_present"]["passed"] is False
    assert (results["hours_present"]["observed"], results["hours_present"]["expected"]) == (
        2.0,
        3.0,
    )
    assert results["quarantine_rate"]["passed"] is False
    assert results["known_event_types"]["passed"] is True
    assert first_run["dq_silver"]["failed_critical"] == 0
    assert first_run["dq_silver"]["failed_warning"] >= 2


def test_duckdb_reads_what_spark_wrote(first_run: dict, lake: Lake) -> None:
    row = (
        lake.spark.table("ops.dq_results")
        .filter("run_id = 'run-1' AND check_name = 'duckdb_crosscheck'")
        .first()
    )
    values = json.loads(row["details"])["values"]
    assert values["silver.events:rows"] == {"spark": EXPECTED_SILVER, "duckdb": EXPECTED_SILVER}
    assert len(values) == 11
    assert all(v["spark"] == v["duckdb"] for v in values.values())


def test_gold_adds_up_to_silver(first_run: dict, lake: Lake) -> None:
    for table in ("gold.daily_activity", "gold.hourly_heatmap"):
        total = (
            lake.spark.table(table)
            .filter(F.col("day") == F.lit(DAY))
            .agg(F.sum("events"))
            .first()[0]
        )
        assert total == EXPECTED_SILVER
    hours = {
        r["hour_utc"]: r["events"]
        for r in lake.spark.table("gold.hourly_heatmap")
        .filter(F.col("day") == F.lit(DAY))
        .collect()
    }
    assert hours == {15: HOUR_15_LINES, 16: FRESH_IN_16}


def test_exports_are_complete(first_run: dict, lake: Lake) -> None:
    out = lake.settings.exports_dir
    for name in export.JSON_FILES:
        document = json.loads((out / name).read_text())
        assert document["generated_at"].endswith("Z"), name
    for name in (*export.TABLE_EXPORTS, "storage"):
        assert pq.read_metadata(out / "parquet" / f"{name}.parquet").num_rows >= 0

    meta = json.loads((out / "meta.json").read_text())
    assert meta["days_present"] == [DAY.isoformat()]
    assert meta["row_counts"]["bronze_lines"] == EXPECTED_LINES
    assert meta["row_counts"]["silver_events"] == EXPECTED_SILVER
    assert meta["row_counts"]["quarantine"] == BAD_IN_16
    assert meta["row_counts"]["duplicates_removed"] == DUPLICATES_IN_16

    overview = json.loads((out / "overview.json").read_text())
    assert overview["totals"]["events"] == EXPECTED_SILVER
    assert sum(t["events"] for t in overview["by_event_type"]) == EXPECTED_SILVER

    health = json.loads((out / "source_health.json").read_text())
    assert health["ingested_days"] == [
        {
            "day": DAY.isoformat(),
            "hours": 2,
            "file_bytes": sum(h["file_bytes"] for h in health["ingested"]),
            "events": EXPECTED_SILVER,
            "events_per_hour": round(EXPECTED_SILVER / 2),
            "gz_bytes_per_event": health["ingested_days"][0]["gz_bytes_per_event"],
            # Nothing was sampled at the source in this test: no baseline, no ratio.
            "hours_with_baseline": 0,
            "completeness_ratio": None,
        }
    ]
    assert [h["events"] for h in health["ingested"]] == [HOUR_15_LINES, FRESH_IN_16]

    pipeline = json.loads((out / "pipeline.json").read_text())
    run = next(r for r in pipeline["runs"] if r["run_id"] == "run-1")
    assert [t["task"] for t in run["tasks"]] == list(TASK_ORDER)
    assert run["status"] == "success"
    assert {c["check_name"] for c in run["dq"]} >= {"reconciliation", "duckdb_crosscheck"}
    assert pipeline["storage"]["used_bytes"] > 0


def test_bronze_is_purged_once_the_day_is_safe(first_run: dict, lake: Lake) -> None:
    ctx = lake.ctx("inspect")
    assert first_run["retention"]["bronze_objects_deleted"] == 2
    assert ctx.store.list(lake.settings.bronze_prefix) == []
    statuses = {hour: row["status"] for hour, row in ingest.manifest_rows(lake.spark, DAY).items()}
    assert statuses == {15: "purged", 16: "purged", 17: "missing"}
    # The line counts survive the purge: the reconciliation can still be shown.
    assert ingest.bronze_line_count(lake.spark, DAY) == EXPECTED_LINES


def test_second_run_changes_nothing(first_run: dict, lake: Lake) -> None:
    """Idempotency: same rows in every table, and nothing downloaded twice."""
    before = lake.snapshot()
    assert len(before["silver.events"]) == EXPECTED_SILVER

    second = tasks.run_day(lake.ctx("run-2"), DAY, HOURS, sample_source=False)

    assert lake.snapshot() == before
    assert second["bronze_to_silver"] == first_run["bronze_to_silver"]
    assert second["build_gold"] == first_run["build_gold"]
    # Bronze was purged by the first run: the verified local copies are put back.
    assert second["ingest_bronze"]["downloaded"] == 0
    assert second["ingest_bronze"]["restored_from_local"] == 2
    assert second["ingest_bronze"]["lines"] == EXPECTED_LINES


def test_force_downloads_again(first_run: dict, lake: Lake) -> None:
    metrics = tasks.ingest_bronze(lake.ctx("run-force"), DAY, HOURS, force=True)
    assert metrics["downloaded"] == 2
    assert metrics["lines"] == EXPECTED_LINES


def test_a_failed_critical_check_stops_the_run_and_keeps_bronze(lake: Lake) -> None:
    """Lose rows in silver: the gate raises, retention leaves the raw files alone."""
    ctx = lake.ctx("run-broken")
    tasks.ingest_bronze(ctx, DAY, HOURS)
    tasks.bronze_to_silver(ctx, DAY)
    lake.spark.sql("DELETE FROM silver.events WHERE type = 'WatchEvent'")

    with pytest.raises(dq.DataQualityError, match="reconciliation"):
        tasks.dq_silver(ctx, DAY)

    failed = (
        lake.spark.table("ops.dq_results")
        .filter("run_id = 'run-broken' AND check_name = 'reconciliation'")
        .first()
    )
    assert failed["passed"] is False
    assert failed["observed"] < failed["expected"] == EXPECTED_LINES
    run = lake.spark.table("ops.pipeline_runs").filter(
        "run_id = 'run-broken' AND task = 'dq_silver'"
    )
    assert run.first()["status"] == "failed"

    assert retention.checks_passed(lake.spark, DAY) is False
    metrics = tasks.run_retention(ctx, DAY)
    assert metrics["bronze_objects_deleted"] == 0
    assert len(ctx.store.list(lake.settings.bronze_prefix)) == 2
