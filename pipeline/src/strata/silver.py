"""Bronze to silver: parse, validate, deduplicate.

The transform functions are pure (DataFrame in, DataFrame out) so they can be
tested on a few fixture lines. ``build_silver_day`` wires them to the Iceberg
tables and returns the counts the reconciliation check needs.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from strata.schema import (
    BOT_LOGIN_SUFFIX,
    CORRUPT_COLUMN,
    KNOWN_BOT_LOGINS,
    RAW_EVENT_SCHEMA,
    SILVER_COLUMNS,
)

EVENTS_TABLE = "silver.events"
QUARANTINE_TABLE = "silver.quarantine"

REASON_EMPTY = "empty_line"
REASON_MALFORMED = "malformed_json"
REASON_SCHEMA = "schema_mismatch"
REASON_MISSING = "missing_required_key"
REASON_BAD_TIMESTAMP = "invalid_created_at"
REASON_OUTSIDE_DAY = "created_at_outside_day"

PULL_REQUEST_TYPES = ("PullRequestEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent")
ISSUE_TYPES = ("IssuesEvent", "IssueCommentEvent")
REF_TYPES = ("PushEvent", "CreateEvent", "DeleteEvent")


@dataclass(frozen=True)
class SilverStats:
    """Counts measured while transforming one day."""

    lines_read: int
    quarantined: int
    valid: int
    duplicates_removed: int
    silver_rows: int
    quarantine_rows: int

    def as_metrics(self) -> dict[str, int]:
        return asdict(self)


def is_bot(login: Column) -> Column:
    """True for GitHub App logins (``[bot]`` suffix) and known automation accounts."""
    return login.endswith(BOT_LOGIN_SUFFIX) | login.isin(sorted(KNOWN_BOT_LOGINS))


def read_raw_lines(spark: SparkSession, files: list[Path]) -> DataFrame:
    """One row per line of the given ``.json.gz`` files, with its bronze key.

    gzip is not splittable: each file is one task and is streamed, so memory use
    does not depend on file size.
    """
    if not files:
        return spark.createDataFrame([], "value string, source_file string")
    # Plain paths, not file:// URIs: Path.as_uri() percent-encodes the "=" of
    # "dt=2025-09-10" and Hadoop then looks for a directory that does not exist.
    paths = [str(Path(f).resolve()) for f in files]
    return spark.read.text(paths).select(
        F.col("value"),
        # dt=YYYY-MM-DD/H.json.gz, the key of the file in the bronze store.
        F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+/[^/]+)$", 1).alias("source_file"),
    )


def _first_missing_key(raw: Column) -> Column:
    """Name of the first required source key that is null, or null if all are set."""
    checks = [
        ("id", raw["id"]),
        ("type", raw["type"]),
        ("created_at", raw["created_at"]),
        ("actor.id", raw["actor"]["id"]),
        ("actor.login", raw["actor"]["login"]),
        ("repo.id", raw["repo"]["id"]),
        ("repo.name", raw["repo"]["name"]),
    ]
    expr = F.lit(None).cast("string")
    for name, column in reversed(checks):
        expr = F.when(column.isNull(), F.lit(name)).otherwise(expr)
    return expr


def parse_events(lines: DataFrame, day: dt.date) -> DataFrame:
    """Parse raw lines into silver columns and classify the rows that do not fit.

    Input columns: ``value`` (the raw line) and ``source_file``.
    Output: the silver columns, plus ``source_file``, ``reject_reason`` (null for
    a valid row) and ``raw_line`` (kept only for rejected rows, so that valid
    rows stay narrow through the shuffle).
    """
    raw = F.from_json(
        F.col("value"),
        RAW_EVENT_SCHEMA,
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_COLUMN},
    )
    df = lines.withColumn("raw", raw)
    raw = F.col("raw")
    payload = raw["payload"]
    event_type = raw["type"]
    action = payload["action"]
    created_at = F.try_to_timestamp(raw["created_at"])

    # Two encodings of "merged": the flag on the pull request object (payloads up
    # to 2025-09) and a dedicated action (trimmed payloads). Only a closing event
    # counts: an "opened" event can carry merged=true when GitHub rendered the
    # payload after the merge.
    merged = (action == "merged") | (
        (action == "closed") & F.coalesce(payload["pull_request"]["merged"], F.lit(False))
    )

    missing_key = _first_missing_key(raw)
    not_parsed = raw.isNull() | raw[CORRUPT_COLUMN].isNotNull()
    reject_reason = (
        F.when(F.col("value").isNull() | (F.trim(F.col("value")) == ""), F.lit(REASON_EMPTY))
        .when(
            not_parsed,
            # Valid JSON that does not fit the schema (wrong type, not an object) is a
            # different problem from a broken line: keep them apart.
            F.when(F.try_parse_json(F.col("value")).isNull(), F.lit(REASON_MALFORMED)).otherwise(
                F.lit(REASON_SCHEMA)
            ),
        )
        .when(missing_key.isNotNull(), F.concat(F.lit(REASON_MISSING + ":"), missing_key))
        .when(created_at.isNull(), F.lit(REASON_BAD_TIMESTAMP))
        .when(F.to_date(created_at) != F.lit(day), F.lit(REASON_OUTSIDE_DAY))
    )

    out = df.select(
        raw["id"].alias("event_id"),
        event_type.alias("type"),
        created_at.alias("created_at"),
        raw["actor"]["id"].alias("actor_id"),
        raw["actor"]["login"].alias("actor_login"),
        F.coalesce(is_bot(raw["actor"]["login"]), F.lit(False)).alias("is_bot"),
        raw["repo"]["id"].alias("repo_id"),
        raw["repo"]["name"].alias("repo_name"),
        raw["org"]["login"].alias("org_login"),
        action.alias("action"),
        F.when(event_type.isin(*REF_TYPES), payload["ref"]).alias("ref"),
        F.when(event_type.isin("CreateEvent", "DeleteEvent"), payload["ref_type"]).alias(
            "ref_type"
        ),
        F.when(
            event_type.isin(*PULL_REQUEST_TYPES),
            F.coalesce(payload["number"], payload["pull_request"]["number"]),
        ).alias("pr_number"),
        F.when(event_type == "PullRequestEvent", F.coalesce(merged, F.lit(False))).alias(
            "pr_merged"
        ),
        F.when(event_type.isin(*ISSUE_TYPES), payload["issue"]["number"]).alias("issue_number"),
        F.when(event_type == "PushEvent", payload["size"].try_cast("int")).alias("push_size"),
        F.when(event_type == "PushEvent", payload["distinct_size"].try_cast("int")).alias(
            "push_distinct_size"
        ),
        F.when(event_type == "ReleaseEvent", payload["release"]["tag_name"]).alias("release_tag"),
        F.col("source_file"),
        reject_reason.alias("reject_reason"),
        F.col("value"),
    )
    return out.withColumn(
        "raw_line", F.when(F.col("reject_reason").isNotNull(), F.col("value"))
    ).drop("value")


def valid_events(parsed: DataFrame) -> DataFrame:
    return parsed.filter(F.col("reject_reason").isNull())


def rejected_events(parsed: DataFrame, day: dt.date) -> DataFrame:
    """Rows for ``silver.quarantine``."""
    return parsed.filter(F.col("reject_reason").isNotNull()).select(
        F.lit(day).alias("day"),
        F.col("source_file"),
        F.col("reject_reason").alias("reason"),
        F.col("raw_line"),
        F.current_timestamp().alias("quarantined_at"),
    )


def deduplicate(valid: DataFrame) -> DataFrame:
    """Keep one row per ``event_id``.

    The survivor is chosen with a total order (earliest ``created_at``, then
    file, then a hash of the content) so that a rerun keeps the same row even
    if two copies of an id differ.
    """
    order = Window.partitionBy("event_id").orderBy(
        F.col("created_at"), F.col("source_file"), F.xxhash64(*SILVER_COLUMNS)
    )
    return (
        valid.withColumn("_rank", F.row_number().over(order))
        .filter(F.col("_rank") == 1)
        .select(*SILVER_COLUMNS)
    )


def day_bounds(day: dt.date) -> tuple[Column, Column]:
    """Half open ``[start, end)`` timestamps of a UTC day."""
    start = F.lit(day.isoformat()).cast("timestamp")
    end = F.lit((day + dt.timedelta(days=1)).isoformat()).cast("timestamp")
    return start, end


def in_day(column: Column, day: dt.date) -> Column:
    start, end = day_bounds(day)
    return (column >= start) & (column < end)


def count_day(spark: SparkSession, table: str, day: dt.date) -> int:
    if table == EVENTS_TABLE:
        return spark.table(table).filter(in_day(F.col("created_at"), day)).count()
    return spark.table(table).filter(F.col("day") == F.lit(day)).count()


def build_silver_day(spark: SparkSession, day: dt.date, files: list[Path]) -> SilverStats:
    """Transform one day of raw files and overwrite that day in silver.

    The day is replaced atomically with an Iceberg overwrite scoped to its
    partition, so running it again leaves the same rows. With no file at all
    (the source had nothing for that day) the day is written empty.
    """
    parsed = parse_events(read_raw_lines(spark, files), day).persist(StorageLevel.DISK_ONLY)
    try:
        is_valid = F.col("reject_reason").isNull()
        counts = parsed.agg(
            F.count(F.lit(1)).alias("lines_read"),
            F.count(F.when(~is_valid, 1)).alias("quarantined"),
            F.count(F.when(is_valid, 1)).alias("valid"),
            F.count_distinct(F.when(is_valid, F.col("event_id"))).alias("distinct_ids"),
        ).first()

        rejected_events(parsed, day).coalesce(1).writeTo(QUARANTINE_TABLE).overwrite(
            F.col("day") == F.lit(day)
        )
        deduplicate(valid_events(parsed)).writeTo(EVENTS_TABLE).overwrite(
            in_day(F.col("created_at"), day)
        )
    finally:
        parsed.unpersist()

    return SilverStats(
        lines_read=counts["lines_read"],
        quarantined=counts["quarantined"],
        valid=counts["valid"],
        duplicates_removed=counts["valid"] - counts["distinct_ids"],
        # Read back from the tables: these are what the reconciliation compares.
        silver_rows=count_day(spark, EVENTS_TABLE, day),
        quarantine_rows=count_day(spark, QUARANTINE_TABLE, day),
    )
