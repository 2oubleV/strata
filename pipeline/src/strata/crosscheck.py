"""Second engine cross-check: DuckDB reads the Iceberg tables Spark wrote.

DuckDB opens each table from its current ``metadata.json`` (the location comes
from the catalog, through Spark's ``metadata_log_entries`` metadata table) and
reads manifests and Parquet files itself. If both engines return the same
numbers, the tables are valid Iceberg for a reader that shares no code with
the writer.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from urllib.parse import urlparse

import duckdb
from pyspark.sql import SparkSession

from strata.config import Settings


@dataclass(frozen=True)
class Comparison:
    table: str
    metric: str
    spark: int
    duckdb: int

    @property
    def matches(self) -> bool:
        return self.spark == self.duckdb


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    """In memory DuckDB with the Iceberg extension and, if needed, S3 credentials.

    Extensions are downloaded once from the official DuckDB repository into the
    project's data directory, not into the user's home.
    """
    settings.duckdb_extension_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET extension_directory = '{settings.duckdb_extension_dir}'")
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    if settings.is_object_store_s3:
        endpoint = urlparse(str(settings.s3_endpoint))
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
        con.execute(
            f"""
            CREATE OR REPLACE SECRET strata_object_store (
                TYPE s3,
                KEY_ID '{settings.s3_access_key_id}',
                SECRET '{settings.s3_secret_access_key}',
                ENDPOINT '{endpoint.netloc}',
                REGION '{settings.s3_region}',
                URL_STYLE 'path',
                USE_SSL {"true" if endpoint.scheme == "https" else "false"}
            )
            """
        )
    return con


def metadata_location(spark: SparkSession, table: str) -> str:
    """Location of the current ``metadata.json`` of ``table``."""
    row = spark.sql(
        f"SELECT file FROM {table}.metadata_log_entries ORDER BY timestamp DESC LIMIT 1"
    ).first()
    if row is None:
        raise RuntimeError(f"{table} has no metadata file")
    location: str = row["file"]
    # DuckDB wants a plain path for local files.
    return location.removeprefix("file://").removeprefix("file:")


def scan(spark: SparkSession, table: str) -> str:
    """DuckDB table function reading ``table`` at its current snapshot."""
    return f"iceberg_scan('{metadata_location(spark, table)}')"


def _one(con: duckdb.DuckDBPyConnection, sql: str) -> tuple[int, ...]:
    row = con.execute(sql).fetchone()
    return tuple(int(value or 0) for value in row)


def compare_day(
    spark: SparkSession, con: duckdb.DuckDBPyConnection, day: dt.date
) -> list[Comparison]:
    """Row counts and totals of the day, computed by both engines."""
    start = f"{day.isoformat()} 00:00:00+00"
    end = f"{(day + dt.timedelta(days=1)).isoformat()} 00:00:00+00"
    out: list[Comparison] = []

    spark_events = spark.sql(
        f"""
        SELECT COUNT(*), COUNT(DISTINCT event_id), COUNT_IF(is_bot)
        FROM silver.events
        WHERE created_at >= TIMESTAMP '{start}' AND created_at < TIMESTAMP '{end}'
        """
    ).first()
    duck_events = _one(
        con,
        f"""
        SELECT count(*), count(DISTINCT event_id), count(*) FILTER (WHERE is_bot)
        FROM {scan(spark, "silver.events")}
        WHERE created_at >= TIMESTAMPTZ '{start}' AND created_at < TIMESTAMPTZ '{end}'
        """,
    )
    for metric, s, d in zip(
        ("rows", "distinct_event_ids", "bot_rows"), spark_events, duck_events, strict=True
    ):
        out.append(Comparison("silver.events", metric, int(s or 0), d))

    totals = {
        "gold.daily_activity": "events",
        "gold.hourly_heatmap": "events",
        "gold.top_repos_daily": "stars",
        "gold.pr_flow": "prs_opened + prs_closed + prs_merged",
    }
    for table, total in totals.items():
        where = f"WHERE day = DATE '{day.isoformat()}'"
        s = spark.sql(f"SELECT COUNT(*), COALESCE(SUM({total}), 0) FROM {table} {where}").first()
        d = _one(
            con, f"SELECT count(*), coalesce(sum({total}), 0) FROM {scan(spark, table)} {where}"
        )
        out.append(Comparison(table, "rows", int(s[0]), d[0]))
        out.append(Comparison(table, "total", int(s[1]), d[1]))
    return out
