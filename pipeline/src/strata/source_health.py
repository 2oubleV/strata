"""Source health: how complete is GH Archive, hour by hour?

The pipeline measures the decay of its own source with HTTP HEAD requests
(file size only, nothing is downloaded). Raw observations go to
``ops.source_probes``; ``gold.source_health`` is derived from them.

Formula::

    baseline_bytes(h)      = median size of the files of hour of day h that
                             existed between BASELINE_START and BASELINE_END
                             (2025-01-01 to 2025-09-30, when the feed was healthy),
                             defined only with at least MIN_BASELINE_SAMPLES files
    completeness_ratio(t)  = file_bytes(t) / baseline_bytes(hour_of_day(t))

A file the source does not have (HTTP 404) counts as 0 bytes, ratio 0. The
baseline is per hour of day because GitHub activity has a strong daily cycle.
By default one hour per day is sampled (15h UTC), so only that hour of day has
a baseline; ``all_hours`` samples the 24 hours. Hours without a baseline keep
their size and a null ratio: no number is better than a made up one.
"""

from __future__ import annotations

import datetime as dt
import logging
from dataclasses import asdict, dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from strata.config import (
    BASELINE_END,
    BASELINE_START,
    MIN_BASELINE_SAMPLES,
    SOURCE_HEALTH_SAMPLE_HOUR,
    SOURCE_HEALTH_START,
)
from strata.context import RunContext
from strata.ingest import PROBES_TABLE, record_probes
from strata.source import hour_start, probe_hours

log = logging.getLogger(__name__)

SOURCE_HEALTH_TABLE = "gold.source_health"

# A file is published a few minutes after its hour ends. Hours younger than
# this are not probed; hours younger than REPROBE_WINDOW are probed again on
# the next run because a late file can still appear.
PUBLICATION_DELAY = dt.timedelta(hours=2)
REPROBE_WINDOW = dt.timedelta(days=3)
_BATCH = 400

# Median size per hour of day over the healthy period, from files that existed.
BASELINE_SQL = f"""
    SELECT
        HOUR(hour_ts)                                   AS hour_utc,
        CAST(percentile(file_bytes, 0.5) AS BIGINT)     AS baseline_bytes,
        COUNT(*)                                        AS baseline_samples
    FROM {PROBES_TABLE}
    WHERE http_status = 200
      AND hour_ts >= TIMESTAMP '{BASELINE_START} 00:00:00'
      AND hour_ts <  TIMESTAMP '{BASELINE_END} 00:00:00' + INTERVAL 1 DAY
    GROUP BY HOUR(hour_ts)
    HAVING COUNT(*) >= {MIN_BASELINE_SAMPLES}
"""

SOURCE_HEALTH_SQL = f"""
    WITH probes AS (
        SELECT
            hour_ts,
            http_status = 404                                       AS is_missing,
            CASE WHEN http_status = 404 THEN 0 ELSE file_bytes END  AS file_bytes
        FROM {PROBES_TABLE}
        WHERE http_status IN (200, 404)
    ),
    baseline AS ({BASELINE_SQL}),
    ingested AS (
        SELECT CAST(day AS TIMESTAMP) + make_dt_interval(0, hour_utc) AS hour_ts, events
        FROM gold.hourly_heatmap
    )
    SELECT
        p.hour_ts,
        p.file_bytes,
        p.is_missing,
        i.events,
        b.baseline_bytes,
        CASE WHEN b.baseline_bytes > 0
             THEN ROUND(p.file_bytes / b.baseline_bytes, 4) END     AS completeness_ratio
    FROM probes p
    LEFT JOIN baseline b ON HOUR(p.hour_ts) = b.hour_utc
    LEFT JOIN ingested i ON p.hour_ts = i.hour_ts
"""


@dataclass(frozen=True)
class SamplingResult:
    wanted: int
    already_known: int
    probed: int
    found: int
    missing: int

    def as_metrics(self) -> dict[str, int]:
        return asdict(self)


def sample_hours(
    start: dt.date,
    end: dt.date,
    *,
    all_hours: bool = False,
    now: dt.datetime | None = None,
) -> list[tuple[dt.date, int]]:
    """``(day, hour)`` pairs to sample between two dates, skipping unpublished hours."""
    now = now or dt.datetime.now(dt.UTC)
    hours = range(24) if all_hours else (SOURCE_HEALTH_SAMPLE_HOUR,)
    out: list[tuple[dt.date, int]] = []
    day = start
    while day <= end:
        for hour in hours:
            if hour_start(day, hour) + dt.timedelta(hours=1) + PUBLICATION_DELAY <= now:
                out.append((day, hour))
        day += dt.timedelta(days=1)
    return out


def pending_hours(
    wanted: list[tuple[dt.date, int]],
    known: dict[dt.datetime, dt.datetime],
    *,
    force: bool = False,
    now: dt.datetime | None = None,
) -> list[tuple[dt.date, int]]:
    """Hours that still need a HEAD request.

    ``known`` maps a probed hour to the time it was probed. Old files never
    change: an hour is final once it has been probed at an age of at least
    ``REPROBE_WINDOW``. Younger observations are refreshed, because a late
    file can still appear.
    """
    if force:
        return list(wanted)
    now = now or dt.datetime.now(dt.UTC)
    todo = []
    for day, hour in wanted:
        ts = hour_start(day, hour)
        probed_at = known.get(ts)
        if probed_at is None or probed_at - ts < REPROBE_WINDOW:
            todo.append((day, hour))
    return todo


def known_probes(spark: SparkSession) -> dict[dt.datetime, dt.datetime]:
    """Probed hour -> time of the probe, both UTC.

    Timestamps are read as epoch seconds: collecting a Spark timestamp gives a
    naive datetime in the local zone of the Python process, which is easy to
    misread as UTC.
    """
    rows = (
        spark.table(PROBES_TABLE)
        .select(F.col("hour_ts").cast("long"), F.col("probed_at").cast("long"))
        .collect()
    )
    return {
        dt.datetime.fromtimestamp(hour, dt.UTC): dt.datetime.fromtimestamp(probed, dt.UTC)
        for hour, probed in rows
    }


def refresh_probes(
    ctx: RunContext,
    start: dt.date | None = None,
    end: dt.date | None = None,
    *,
    all_hours: bool = False,
    force: bool = False,
) -> SamplingResult:
    """Sample the source between ``start`` and ``end`` and store what is new.

    Incremental: the first run issues about 1,100 HEAD requests (one hour per
    day since 2024-01-01), later runs only the hours that appeared since.
    """
    start = start or dt.date.fromisoformat(SOURCE_HEALTH_START)
    end = end or dt.datetime.now(dt.UTC).date()
    wanted = sample_hours(start, end, all_hours=all_hours)
    todo = pending_hours(wanted, known_probes(ctx.spark), force=force)
    log.info("source health: %d hours wanted, %d to probe", len(wanted), len(todo))

    found = missing = 0
    for offset in range(0, len(todo), _BATCH):
        probes = probe_hours(ctx.settings, todo[offset : offset + _BATCH])
        record_probes(ctx.spark, probes)
        found += sum(1 for p in probes if p.http_status == 200)
        missing += sum(1 for p in probes if p.http_status == 404)
    return SamplingResult(
        wanted=len(wanted),
        already_known=len(wanted) - len(todo),
        probed=len(todo),
        found=found,
        missing=missing,
    )


def build_source_health(spark: SparkSession) -> int:
    """Rebuild ``gold.source_health`` from the probes. Returns the row count."""
    spark.sql(SOURCE_HEALTH_SQL).coalesce(1).writeTo(SOURCE_HEALTH_TABLE).overwrite(F.lit(True))
    return spark.table(SOURCE_HEALTH_TABLE).count()
