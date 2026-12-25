"""Iceberg table definitions.

All DDL lives here. Tables are created with ``CREATE TABLE IF NOT EXISTS`` so
that any task can run first on an empty warehouse.

Layout choices:

* ``silver.events`` is partitioned by ``days(created_at)``: a day is the unit of
  ingestion, of idempotent overwrite and of retention.
* daily gold tables are partitioned by ``day`` for the same reason: rebuilding
  a day is one atomic partition overwrite.
* ops tables and ``gold.source_health`` are small and unpartitioned.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

NAMESPACES = ("silver", "gold", "ops")

# Iceberg keeps one metadata.json per commit. Capping the history keeps the
# metadata footprint flat, which matters under a 10 GB storage budget.
_COMMON_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "10",
}


def _properties(extra: dict[str, str] | None = None) -> str:
    merged = {**_COMMON_PROPERTIES, **(extra or {})}
    return ", ".join(f"'{key}' = '{value}'" for key, value in merged.items())


TABLES: dict[str, str] = {
    "silver.events": f"""
        CREATE TABLE IF NOT EXISTS silver.events (
            event_id            STRING    NOT NULL COMMENT 'GitHub event id',
            type                STRING    NOT NULL COMMENT 'GitHub event type',
            created_at          TIMESTAMP NOT NULL COMMENT 'Event time, UTC',
            actor_id            BIGINT    NOT NULL,
            actor_login         STRING    NOT NULL,
            is_bot              BOOLEAN   NOT NULL COMMENT 'GitHub App or known automation',
            repo_id             BIGINT    NOT NULL,
            repo_name           STRING    NOT NULL COMMENT 'owner/name',
            org_login           STRING,
            action              STRING    COMMENT 'payload.action, as sent by GitHub',
            ref                 STRING    COMMENT 'Push, Create and Delete events',
            ref_type            STRING    COMMENT 'Create and Delete events',
            pr_number           BIGINT    COMMENT 'Pull request events',
            pr_merged           BOOLEAN   COMMENT 'PullRequestEvent only: this event merged it',
            issue_number        BIGINT    COMMENT 'Issue events',
            push_size           INT       COMMENT 'PushEvent, null on trimmed payloads',
            push_distinct_size  INT       COMMENT 'PushEvent, null on trimmed payloads',
            release_tag         STRING    COMMENT 'ReleaseEvent'
        )
        USING iceberg
        PARTITIONED BY (days(created_at))
        TBLPROPERTIES ({_properties()})
    """,
    "silver.quarantine": f"""
        CREATE TABLE IF NOT EXISTS silver.quarantine (
            day             DATE      NOT NULL COMMENT 'Day of the raw file the line came from',
            source_file     STRING    NOT NULL,
            reason          STRING    NOT NULL,
            raw_line        STRING    COMMENT 'The line as received',
            quarantined_at  TIMESTAMP NOT NULL
        )
        USING iceberg
        PARTITIONED BY (day)
        TBLPROPERTIES ({_properties()})
    """,
    "gold.daily_activity": f"""
        CREATE TABLE IF NOT EXISTS gold.daily_activity (
            day              DATE    NOT NULL,
            event_type       STRING  NOT NULL,
            is_bot           BOOLEAN NOT NULL,
            events           BIGINT  NOT NULL,
            distinct_actors  BIGINT  NOT NULL,
            distinct_repos   BIGINT  NOT NULL
        )
        USING iceberg
        PARTITIONED BY (day)
        TBLPROPERTIES ({_properties()})
    """,
    "gold.hourly_heatmap": f"""
        CREATE TABLE IF NOT EXISTS gold.hourly_heatmap (
            day       DATE   NOT NULL,
            hour_utc  INT    NOT NULL,
            events    BIGINT NOT NULL
        )
        USING iceberg
        PARTITIONED BY (day)
        TBLPROPERTIES ({_properties()})
    """,
    "gold.top_repos_daily": f"""
        CREATE TABLE IF NOT EXISTS gold.top_repos_daily (
            day         DATE   NOT NULL,
            repo_name   STRING NOT NULL,
            stars       BIGINT NOT NULL COMMENT 'WatchEvent count',
            forks       BIGINT NOT NULL,
            prs_opened  BIGINT NOT NULL,
            pushes      BIGINT NOT NULL,
            rank        INT    NOT NULL COMMENT '1 = most stars gained that day'
        )
        USING iceberg
        PARTITIONED BY (day)
        TBLPROPERTIES ({_properties()})
    """,
    "gold.pr_flow": f"""
        CREATE TABLE IF NOT EXISTS gold.pr_flow (
            day         DATE    NOT NULL,
            is_bot      BOOLEAN NOT NULL,
            prs_opened  BIGINT  NOT NULL,
            prs_closed  BIGINT  NOT NULL COMMENT 'Closed without merge',
            prs_merged  BIGINT  NOT NULL
        )
        USING iceberg
        PARTITIONED BY (day)
        TBLPROPERTIES ({_properties()})
    """,
    "gold.source_health": f"""
        CREATE TABLE IF NOT EXISTS gold.source_health (
            hour_ts             TIMESTAMP NOT NULL COMMENT 'Start of the hour, UTC',
            file_bytes          BIGINT    COMMENT 'Hourly file size (HTTP HEAD), 0 if absent',
            is_missing          BOOLEAN   NOT NULL COMMENT 'The source returned 404 for this hour',
            events              BIGINT    COMMENT 'Events ingested, null if the hour was not',
            baseline_bytes      BIGINT    COMMENT 'Median size for this hour of day when healthy',
            completeness_ratio  DOUBLE    COMMENT 'file_bytes / baseline_bytes'
        )
        USING iceberg
        TBLPROPERTIES ({_properties()})
    """,
    "ops.source_probes": f"""
        CREATE TABLE IF NOT EXISTS ops.source_probes (
            hour_ts        TIMESTAMP NOT NULL,
            url            STRING    NOT NULL,
            http_status    INT       NOT NULL,
            file_bytes     BIGINT,
            etag           STRING,
            last_modified  TIMESTAMP,
            probed_at      TIMESTAMP NOT NULL
        )
        USING iceberg
        TBLPROPERTIES ({_properties()})
    """,
    "ops.ingest_manifest": f"""
        CREATE TABLE IF NOT EXISTS ops.ingest_manifest (
            day            DATE      NOT NULL,
            hour           INT       NOT NULL,
            url            STRING    NOT NULL,
            bronze_key     STRING    NOT NULL,
            status         STRING    NOT NULL COMMENT 'complete, missing or purged',
            bytes          BIGINT,
            sha256         STRING,
            etag           STRING,
            line_count     BIGINT,
            downloaded_at  TIMESTAMP,
            updated_at     TIMESTAMP NOT NULL
        )
        USING iceberg
        TBLPROPERTIES ({_properties()})
    """,
    "ops.pipeline_runs": f"""
        CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
            run_id       STRING    NOT NULL,
            day          DATE      COMMENT 'Day of data processed, null for tasks without one',
            task         STRING    NOT NULL,
            started_at   TIMESTAMP NOT NULL,
            finished_at  TIMESTAMP NOT NULL,
            duration_s   DOUBLE    NOT NULL,
            rows_in      BIGINT,
            rows_out     BIGINT,
            status       STRING    NOT NULL COMMENT 'success or failed',
            metrics      MAP<STRING, BIGINT>,
            error        STRING
        )
        USING iceberg
        TBLPROPERTIES ({_properties()})
    """,
    "ops.dq_results": f"""
        CREATE TABLE IF NOT EXISTS ops.dq_results (
            run_id      STRING    NOT NULL,
            day         DATE      NOT NULL,
            check_name  STRING    NOT NULL,
            severity    STRING    NOT NULL COMMENT 'critical or warning',
            passed      BOOLEAN   NOT NULL,
            observed    DOUBLE,
            expected    DOUBLE,
            comparison  STRING    NOT NULL COMMENT 'observed vs expected: eq, gte or lte',
            details     STRING,
            checked_at  TIMESTAMP NOT NULL
        )
        USING iceberg
        TBLPROPERTIES ({_properties()})
    """,
}

DAILY_GOLD_TABLES = (
    "gold.daily_activity",
    "gold.hourly_heatmap",
    "gold.top_repos_daily",
    "gold.pr_flow",
)
GOLD_TABLES = (*DAILY_GOLD_TABLES, "gold.source_health")
ALL_TABLES = tuple(TABLES)


def create_all(spark: SparkSession) -> None:
    """Create namespaces and tables that do not exist yet."""
    for namespace in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    for ddl in TABLES.values():
        spark.sql(ddl)
