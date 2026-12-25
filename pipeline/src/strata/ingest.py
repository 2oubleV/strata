"""Discovery and bronze ingestion.

``discover`` asks the source which hourly files exist and how big they are
(HEAD only). ``ingest_day`` lands the raw files in the bronze store and keeps
``ops.ingest_manifest`` up to date; the manifest is what makes a rerun cheap
(nothing complete is downloaded twice) and what the reconciliation check
compares silver against (``line_count`` is measured here, independently of
Spark).
"""

from __future__ import annotations

import datetime as dt
import logging
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from strata.config import Settings
from strata.context import RunContext
from strata.source import (
    Probe,
    bronze_key,
    download_hours,
    hour_url,
    probe_hours,
    sha256_file,
)

log = logging.getLogger(__name__)

MANIFEST_TABLE = "ops.ingest_manifest"
PROBES_TABLE = "ops.source_probes"

ALL_HOURS = tuple(range(24))

_PROBE_SCHEMA = StructType(
    [
        StructField("hour_ts", TimestampType(), False),
        StructField("url", StringType(), False),
        StructField("http_status", IntegerType(), False),
        StructField("file_bytes", LongType()),
        StructField("etag", StringType()),
        StructField("last_modified", TimestampType()),
        StructField("probed_at", TimestampType(), False),
    ]
)

_MANIFEST_SCHEMA = StructType(
    [
        StructField("day", DateType(), False),
        StructField("hour", IntegerType(), False),
        StructField("url", StringType(), False),
        StructField("bronze_key", StringType(), False),
        StructField("status", StringType(), False),
        StructField("bytes", LongType()),
        StructField("sha256", StringType()),
        StructField("etag", StringType()),
        StructField("line_count", LongType()),
        StructField("downloaded_at", TimestampType()),
        StructField("updated_at", TimestampType(), False),
    ]
)


@dataclass(frozen=True)
class IngestResult:
    files_complete: int
    files_missing: int
    downloaded: int
    already_in_bronze: int
    restored_from_local: int
    bytes: int
    lines: int

    def as_metrics(self) -> dict[str, int]:
        return asdict(self)


def work_path(settings: Settings, day: dt.date, hour: int) -> Path:
    """Local copy of a raw file: download target and what Spark reads."""
    return settings.work_dir / f"dt={day.isoformat()}" / f"{hour}.json.gz"


def record_probes(spark: SparkSession, probes: list[Probe]) -> None:
    """Upsert HEAD results into ``ops.source_probes`` (one row per hour)."""
    if not probes:
        return
    rows = [
        (p.hour_ts, p.url, p.http_status, p.file_bytes, p.etag, p.last_modified, p.probed_at)
        for p in probes
    ]
    spark.createDataFrame(rows, _PROBE_SCHEMA).createOrReplaceTempView("new_probes")
    spark.sql(
        f"""
        MERGE INTO {PROBES_TABLE} AS target
        USING new_probes AS source
        ON target.hour_ts = source.hour_ts
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    spark.catalog.dropTempView("new_probes")


def discover(ctx: RunContext, day: dt.date, hours: tuple[int, ...] = ALL_HOURS) -> list[Probe]:
    """HEAD the hourly files of ``day`` and store their sizes."""
    probes = probe_hours(ctx.settings, [(day, hour) for hour in hours])
    record_probes(ctx.spark, probes)
    return probes


def manifest_rows(spark: SparkSession, day: dt.date) -> dict[int, Row]:
    rows = spark.table(MANIFEST_TABLE).filter(F.col("day") == F.lit(day)).collect()
    return {row["hour"]: row for row in rows}


def _merge_manifest(spark: SparkSession, rows: list[tuple]) -> None:
    if not rows:
        return
    spark.createDataFrame(rows, _MANIFEST_SCHEMA).createOrReplaceTempView("new_manifest")
    spark.sql(
        f"""
        MERGE INTO {MANIFEST_TABLE} AS target
        USING new_manifest AS source
        ON target.day = source.day AND target.hour = source.hour
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    spark.catalog.dropTempView("new_manifest")


def _local_copy_is_valid(path: Path, size: int | None, sha256: str | None) -> bool:
    return (
        sha256 is not None
        and path.is_file()
        and path.stat().st_size == size
        and sha256_file(path) == sha256
    )


def ingest_day(
    ctx: RunContext,
    day: dt.date,
    hours: tuple[int, ...] = ALL_HOURS,
    *,
    force: bool = False,
) -> IngestResult:
    """Land the raw files of ``day`` in bronze. Safe to run again.

    For each hour, in order of preference: keep the bronze object the manifest
    already describes; re-upload a verified local copy (bronze is purged by
    retention, the local copy may still be there); download from the source.
    ``force`` downloads again whatever the state.
    """
    settings, store, spark = ctx.settings, ctx.store, ctx.spark
    known = manifest_rows(spark, day)
    now = dt.datetime.now(dt.UTC)

    updates: list[tuple] = []
    to_download: list[tuple[dt.date, int, Path]] = []
    already, restored = 0, 0

    for hour in hours:
        key = bronze_key(settings.bronze_prefix, day, hour)
        local = work_path(settings, day, hour)
        row = known.get(hour)
        if force or row is None:
            to_download.append((day, hour, local))
        elif row["status"] == "complete" and store.size(key) == row["bytes"]:
            already += 1
        elif row["status"] in ("complete", "purged") and _local_copy_is_valid(
            local, row["bytes"], row["sha256"]
        ):
            store.put_file(local, key)
            restored += 1
            updates.append(
                (day, hour, row["url"], key, "complete", row["bytes"], row["sha256"],
                 row["etag"], row["line_count"], row["downloaded_at"], now)
            )  # fmt: skip
        else:
            to_download.append((day, hour, local))

    downloaded = 0
    for result in download_hours(settings, to_download):
        key = bronze_key(settings.bronze_prefix, result.day, result.hour)
        if result.status == "complete" and result.path is not None:
            store.put_file(result.path, key)
            downloaded += 1
            updates.append(
                (day, result.hour, result.url, key, "complete", result.size, result.sha256,
                 result.etag, result.line_count, result.downloaded_at, now)
            )  # fmt: skip
        else:
            log.warning("no file at %s", result.url)
            updates.append(
                (day, result.hour, hour_url(settings.gharchive_base_url, day, result.hour), key,
                 "missing", None, None, None, None, None, now)
            )  # fmt: skip

    _merge_manifest(spark, updates)

    current = manifest_rows(spark, day)
    wanted = [current[hour] for hour in hours if hour in current]
    complete = [row for row in wanted if row["status"] == "complete"]
    return IngestResult(
        files_complete=len(complete),
        files_missing=sum(1 for row in wanted if row["status"] == "missing"),
        downloaded=downloaded,
        already_in_bronze=already,
        restored_from_local=restored,
        bytes=sum(row["bytes"] or 0 for row in complete),
        lines=sum(row["line_count"] or 0 for row in complete),
    )


def stage_day(ctx: RunContext, day: dt.date) -> list[Path]:
    """Local, verified copies of every complete bronze file of ``day``.

    Spark runs in local mode on the same machine, so it reads the files from
    local disk. A copy left by the download step is reused when its SHA-256
    matches the manifest; otherwise the file is fetched from the bronze store.
    """
    staged: list[Path] = []
    rows = sorted(manifest_rows(ctx.spark, day).values(), key=lambda row: row["hour"])
    for row in rows:
        if row["status"] != "complete":
            continue
        local = work_path(ctx.settings, day, row["hour"])
        if not _local_copy_is_valid(local, row["bytes"], row["sha256"]):
            ctx.store.get_file(row["bronze_key"], local)
            if not _local_copy_is_valid(local, row["bytes"], row["sha256"]):
                raise RuntimeError(f"{row['bronze_key']} does not match its manifest checksum")
        staged.append(local)
    return staged


def bronze_line_count(spark: SparkSession, day: dt.date) -> int:
    """Lines landed for ``day`` according to the manifest (kept after bronze is purged)."""
    total = (
        spark.table(MANIFEST_TABLE)
        .filter((F.col("day") == F.lit(day)) & F.col("status").isin("complete", "purged"))
        .agg(F.coalesce(F.sum("line_count"), F.lit(0)))
        .first()[0]
    )
    return int(total)


def mark_purged(spark: SparkSession, day: dt.date) -> None:
    spark.sql(
        f"""
        UPDATE {MANIFEST_TABLE}
        SET status = 'purged', updated_at = current_timestamp()
        WHERE day = DATE '{day.isoformat()}' AND status = 'complete'
        """
    )
