"""Source health: sampling plan, baseline and completeness ratio."""

from __future__ import annotations

import datetime as dt

from pyspark.sql import SparkSession

from strata import dq, ingest, source_health
from strata.config import MIN_BASELINE_SAMPLES
from strata.context import RunContext
from strata.source import Probe

NOW = dt.datetime(2026, 12, 24, 16, 30, tzinfo=dt.UTC)


def probe(day: str, hour: int, size: int | None, status: int = 200) -> Probe:
    ts = dt.datetime.fromisoformat(f"{day}T{hour:02d}:00:00+00:00")
    return Probe(ts, f"https://example.invalid/{day}-{hour}.json.gz", status, size, None, None, NOW)


def test_default_sampling_is_one_hour_per_day() -> None:
    hours = source_health.sample_hours(dt.date(2024, 1, 1), dt.date(2024, 1, 10), now=NOW)
    assert len(hours) == 10
    assert {hour for _, hour in hours} == {15}


def test_all_hours_sampling() -> None:
    hours = source_health.sample_hours(
        dt.date(2024, 1, 1), dt.date(2024, 1, 2), all_hours=True, now=NOW
    )
    assert len(hours) == 48


def test_unpublished_hours_are_not_sampled() -> None:
    """At 16:30 the file of 15h is not guaranteed to be out yet; 13h is."""
    today = NOW.date()
    hours = source_health.sample_hours(today, today, all_hours=True, now=NOW)
    assert [hour for _, hour in hours] == list(range(14))
    assert source_health.sample_hours(today, today, now=NOW) == []


def test_old_hours_are_probed_once_recent_ones_again() -> None:
    old, recent, never = (
        (dt.date(2025, 1, 1), 15),
        (dt.date(2026, 12, 23), 15),
        (dt.date(2025, 1, 2), 15),
    )
    known = {
        dt.datetime(2025, 1, 1, 15, tzinfo=dt.UTC): NOW - dt.timedelta(days=1),
        # Probed one hour after publication: the file could still have changed.
        dt.datetime(2026, 12, 23, 15, tzinfo=dt.UTC): dt.datetime(2026, 12, 23, 17, tzinfo=dt.UTC),
    }
    wanted = [old, recent, never]
    assert source_health.pending_hours(wanted, known, now=NOW) == [recent, never]
    assert source_health.pending_hours(wanted, known, force=True, now=NOW) == wanted


def healthy_month(median: int = 200) -> list[Probe]:
    """31 healthy files of hour 15 (2025-03-01 to 2025-03-31) with a known median."""
    return [probe(f"2025-03-{day:02d}", 15, median - 16 + day) for day in range(1, 32)]


def health_rows(spark: SparkSession) -> dict:
    return {
        (r["hour"], r["hod"]): r
        for r in spark.sql(
            """
            SELECT CAST(hour_ts AS DATE) AS hour, HOUR(hour_ts) AS hod, file_bytes, is_missing,
                   events, baseline_bytes, completeness_ratio
            FROM gold.source_health
            """
        ).collect()
    }


def test_baseline_and_ratio(spark: SparkSession, ctx: RunContext, clean_lake: None) -> None:
    ingest.record_probes(
        spark,
        [
            *healthy_month(),  # sizes 185 to 215: median 200
            probe("2025-04-01", 15, None, status=404),  # a missing file is not a sample
            # Outside the healthy period: never part of the baseline.
            probe("2024-06-01", 15, 5000),
            probe("2026-12-21", 15, 20),
            probe("2026-12-22", 15, None, status=404),
            # Another hour of day: one healthy file is not a baseline.
            probe("2025-03-01", 16, 180),
            probe("2026-12-21", 16, 30),
        ],
    )
    spark.sql("INSERT INTO gold.hourly_heatmap VALUES (DATE '2026-12-21', 15, 4196)")

    assert source_health.build_source_health(spark) == 37
    rows = health_rows(spark)

    healthy = rows[(dt.date(2025, 3, 16), 15)]
    assert (healthy["file_bytes"], healthy["baseline_bytes"]) == (200, 200)
    assert healthy["completeness_ratio"] == 1.0
    assert rows[(dt.date(2024, 6, 1), 15)]["completeness_ratio"] == 25.0

    decayed = rows[(dt.date(2026, 12, 21), 15)]
    assert (decayed["file_bytes"], decayed["completeness_ratio"]) == (20, 0.1)
    assert decayed["events"] == 4196

    gone = rows[(dt.date(2026, 12, 22), 15)]
    assert (gone["file_bytes"], gone["is_missing"], gone["completeness_ratio"]) == (0, True, 0.0)
    assert gone["events"] is None, "an hour that was not ingested has no event count"

    for day in (dt.date(2025, 3, 1), dt.date(2026, 12, 21)):
        no_baseline = rows[(day, 16)]
        assert no_baseline["baseline_bytes"] is None
        assert no_baseline["completeness_ratio"] is None

    # Probing again replaces the observation instead of adding a second one.
    ingest.record_probes(spark, [probe("2026-12-21", 15, 40)])
    assert spark.table("ops.source_probes").count() == 37
    assert source_health.build_source_health(spark) == 37
    assert health_rows(spark)[(dt.date(2026, 12, 21), 15)]["completeness_ratio"] == 0.2


def test_a_baseline_needs_enough_samples(
    spark: SparkSession, ctx: RunContext, clean_lake: None
) -> None:
    assert MIN_BASELINE_SAMPLES == 30
    ingest.record_probes(spark, healthy_month()[:29])
    source_health.build_source_health(spark)
    assert all(row["baseline_bytes"] is None for row in health_rows(spark).values())

    ingest.record_probes(spark, healthy_month()[:30])
    source_health.build_source_health(spark)
    assert {row["baseline_bytes"] for row in health_rows(spark).values()} == {199}


def test_completeness_check_fires_on_a_decayed_day(
    spark: SparkSession, ctx: RunContext, clean_lake: None
) -> None:
    day, healthy_day = dt.date(2026, 12, 21), dt.date(2024, 6, 5)
    ingest.record_probes(
        spark,
        [
            *healthy_month(),
            probe("2024-06-05", 15, 190),  # before the baseline period: compared, not a sample
            probe("2026-12-21", 15, 11),
            probe("2026-12-21", 16, 999),  # no baseline for 16h: left out of the ratio
        ],
    )
    for d, hours in ((day, (15, 16)), (healthy_day, (15,))):
        spark.sql(
            "INSERT INTO ops.ingest_manifest VALUES "
            + ", ".join(
                f"(DATE '{d}', {h}, 'u', 'k', 'complete', 1, 'x', NULL, 1, NULL, now())"
                for h in hours
            )
        )

    decayed = dq.completeness_check(spark, day)
    assert decayed.severity == dq.WARNING
    assert (decayed.passed, decayed.observed, decayed.expected) == (False, 0.055, 0.8)
    assert '"hours_compared": [15]' in decayed.details

    healthy = dq.completeness_check(spark, healthy_day)
    assert (healthy.passed, healthy.observed) == (True, 0.95)

    unknown = dq.completeness_check(spark, dt.date(2026, 1, 1))
    assert unknown.passed is False and unknown.observed is None
