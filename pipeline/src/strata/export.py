"""Serving exports: the contract between the pipeline and the dashboard.

Two steps, two engines:

1. Spark copies the gold and ops tables (plus two small derived frames) to
   single Parquet files under ``exports/parquet/``.
2. DuckDB reads only those Parquet files and shapes the compact JSON documents
   the dashboard loads. Nothing in step 2 touches the lake.

The exact shape of every file is documented in ``docs/EXPORTS.md``.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq
from pyspark.sql import DataFrame

from strata import __version__, retention
from strata.config import (
    BASELINE_END,
    BASELINE_START,
    COMPLETENESS_WARN_RATIO,
    MIN_BASELINE_SAMPLES,
    REFERENCE_WINDOW,
    SOURCE_HEALTH_SAMPLE_HOUR,
)
from strata.context import RunContext

log = logging.getLogger(__name__)

RECENT_RUNS = 30
TOP_REPOS_PER_DAY = 20
TOP_REPOS_WINDOW = 50

# Per day view of every layer. Row counts and sizes of silver come from Iceberg
# partition metadata, not from a scan.
DAYS_SQL = """
    WITH manifest AS (
        -- "landed" = the file was ingested, whether or not bronze still holds it
        SELECT
            day,
            COUNT_IF(landed)                                  AS hours_ingested,
            COUNT_IF(status = 'missing')                      AS hours_missing,
            COUNT_IF(status = 'complete')                     AS bronze_files_retained,
            COALESCE(SUM(CASE WHEN landed THEN bytes END), 0)       AS bronze_bytes,
            COALESCE(SUM(CASE WHEN landed THEN line_count END), 0)  AS bronze_lines
        FROM (SELECT *, status IN ('complete', 'purged') AS landed FROM ops.ingest_manifest)
        GROUP BY day
    ),
    silver AS (
        SELECT partition.created_at_day AS day,
               record_count AS silver_rows,
               total_data_file_size_in_bytes AS silver_bytes
        FROM silver.events.partitions
    ),
    quarantine AS (
        SELECT partition.day AS day, record_count AS quarantine_rows
        FROM silver.quarantine.partitions
    ),
    transforms AS (
        SELECT day, metrics['duplicates_removed'] AS duplicates_removed,
               ROW_NUMBER() OVER (PARTITION BY day ORDER BY finished_at DESC) AS position
        FROM ops.pipeline_runs
        WHERE task = 'bronze_to_silver' AND status = 'success'
    ),
    gold AS (
        SELECT day, SUM(events) AS gold_events FROM gold.daily_activity GROUP BY day
    )
    SELECT
        m.day,
        CAST(m.hours_ingested AS INT)          AS hours_ingested,
        CAST(m.hours_missing AS INT)           AS hours_missing,
        CAST(m.bronze_files_retained AS INT)   AS bronze_files_retained,
        m.bronze_bytes,
        m.bronze_lines,
        COALESCE(s.silver_rows, 0)             AS silver_rows,
        COALESCE(s.silver_bytes, 0)            AS silver_bytes,
        COALESCE(q.quarantine_rows, 0)         AS quarantine_rows,
        COALESCE(t.duplicates_removed, 0)      AS duplicates_removed,
        COALESCE(g.gold_events, 0)             AS gold_events
    FROM manifest m
    LEFT JOIN silver s ON s.day = m.day
    LEFT JOIN quarantine q ON q.day = m.day
    LEFT JOIN transforms t ON t.day = m.day AND t.position = 1
    LEFT JOIN gold g ON g.day = m.day
    ORDER BY m.day
"""

TABLE_EXPORTS: dict[str, str] = {
    "daily_activity": "SELECT * FROM gold.daily_activity ORDER BY day, event_type, is_bot",
    "hourly_heatmap": "SELECT * FROM gold.hourly_heatmap ORDER BY day, hour_utc",
    "top_repos_daily": "SELECT * FROM gold.top_repos_daily ORDER BY day, rank",
    "pr_flow": "SELECT * FROM gold.pr_flow ORDER BY day, is_bot",
    "source_health": "SELECT * FROM gold.source_health ORDER BY hour_ts",
    "pipeline_runs": "SELECT * FROM ops.pipeline_runs ORDER BY started_at, task",
    "dq_results": "SELECT * FROM ops.dq_results ORDER BY checked_at, check_name",
    "days": DAYS_SQL,
}
STATE_EXPORTS = ("pipeline_runs", "dq_results", "days")

JSON_FILES = (
    "meta.json",
    "overview.json",
    "daily_activity.json",
    "hourly_heatmap.json",
    "top_repos.json",
    "pr_flow.json",
    "source_health.json",
    "pipeline.json",
)


# --------------------------------------------------------------------------- #
# Step 1: Spark -> Parquet
# --------------------------------------------------------------------------- #


def _write_parquet(frame: DataFrame, path: Path) -> int:
    table = frame.toArrow()
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".part")
    pq.write_table(table, partial, compression="zstd")
    partial.replace(path)
    return table.num_rows


def _storage_frame(ctx: RunContext) -> DataFrame:
    """Table sizes (Iceberg metadata) and physical usage (object store listing)."""
    usage = retention.physical_usage(ctx)
    rows = [
        ("physical", "bronze", None, None, usage.bronze_bytes, None),
        ("physical", "warehouse", None, None, usage.warehouse_bytes, None),
    ]
    rows += [
        ("table", size.table, size.rows, size.data_files, size.data_bytes, size.snapshots)
        for size in retention.table_sizes(ctx.spark)
    ]
    return ctx.spark.createDataFrame(
        rows, "kind string, name string, rows long, data_files int, bytes long, snapshots int"
    )


def export_parquet(ctx: RunContext, names: tuple[str, ...] | None = None) -> dict[str, int]:
    """Write the Parquet copies. Returns rows per file."""
    target = ctx.settings.exports_dir / "parquet"
    written: dict[str, int] = {}
    for name in names or tuple(TABLE_EXPORTS):
        written[name] = _write_parquet(
            ctx.spark.sql(TABLE_EXPORTS[name]), target / f"{name}.parquet"
        )
    written["storage"] = _write_parquet(_storage_frame(ctx), target / "storage.parquet")
    return written


# --------------------------------------------------------------------------- #
# Step 2: DuckDB (Parquet only) -> JSON
# --------------------------------------------------------------------------- #


def _jsonable(value: Any) -> Any:
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(v) for v in value]
    return value


class _Serving:
    """DuckDB session over the exported Parquet files."""

    def __init__(self, parquet_dir: Path) -> None:
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone = 'UTC'")
        for path in sorted(parquet_dir.glob("*.parquet")):
            self.con.execute(
                f"CREATE VIEW {path.stem} AS SELECT * FROM read_parquet('{path.as_posix()}')"
            )

    def rows(self, sql: str) -> list[dict[str, Any]]:
        cursor = self.con.execute(sql)
        columns = [column[0] for column in cursor.description]
        return [dict(zip(columns, map(_jsonable, row), strict=True)) for row in cursor.fetchall()]

    def one(self, sql: str) -> dict[str, Any]:
        return self.rows(sql)[0]

    def close(self) -> None:
        self.con.close()


def _iso(column: str) -> str:
    """SQL expression formatting a timestamp as ISO 8601 (the session zone is UTC)."""
    return f"strftime({column}, '%Y-%m-%dT%H:%M:%SZ')"


def _meta(db: _Serving, generated_at: str, env: str) -> dict[str, Any]:
    days = db.rows("SELECT * FROM days ORDER BY day")
    gold = {
        name: db.one(f"SELECT count(*) AS n FROM {name}")["n"]
        for name in (
            "daily_activity",
            "hourly_heatmap",
            "top_repos_daily",
            "pr_flow",
            "source_health",
        )
    }
    start, end = REFERENCE_WINDOW
    return {
        "generated_at": generated_at,
        "pipeline_version": __version__,
        "environment": env,
        "source": {"name": "GH Archive", "url": "https://www.gharchive.org/"},
        "reference_window": {
            "start": start,
            "end": end,
            "days": (dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days + 1,
        },
        "days_present": [d["day"] for d in days if d["gold_events"] > 0],
        "row_counts": {
            "bronze_lines": sum(d["bronze_lines"] for d in days),
            "silver_events": sum(d["silver_rows"] for d in days),
            "quarantine": sum(d["quarantine_rows"] for d in days),
            "duplicates_removed": sum(d["duplicates_removed"] for d in days),
            "gold": gold,
        },
        "days": days,
    }


def _overview(db: _Serving) -> dict[str, Any]:
    totals = db.one(
        """
        SELECT
            coalesce(sum(events), 0)::BIGINT                                AS events,
            coalesce(sum(events) FILTER (WHERE is_bot), 0)::BIGINT          AS bot_events,
            count(DISTINCT event_type)                                      AS event_types,
            count(DISTINCT day)                                             AS days,
            min(day)                                                        AS first_day,
            max(day)                                                        AS last_day
        FROM daily_activity
        """
    )
    prs = db.one(
        """
        SELECT coalesce(sum(prs_opened), 0)::BIGINT AS prs_opened,
               coalesce(sum(prs_closed), 0)::BIGINT AS prs_closed,
               coalesce(sum(prs_merged), 0)::BIGINT AS prs_merged
        FROM pr_flow
        """
    )
    events = totals["events"]
    return {
        "window": {
            "first_day": totals["first_day"],
            "last_day": totals["last_day"],
            "days": totals["days"],
        },
        "totals": {
            "events": events,
            "bot_events": totals["bot_events"],
            "bot_share": round(totals["bot_events"] / events, 4) if events else None,
            "event_types": totals["event_types"],
            **prs,
        },
        "by_event_type": db.rows(
            """
            SELECT
                event_type,
                sum(events)::BIGINT                              AS events,
                coalesce(sum(events) FILTER (WHERE is_bot), 0)::BIGINT AS bot_events,
                round(sum(events) / sum(sum(events)) OVER (), 4) AS share
            FROM daily_activity
            GROUP BY event_type
            ORDER BY events DESC, event_type
            """
        ),
        "by_day": db.rows(
            """
            SELECT
                day,
                sum(events)::BIGINT                                           AS events,
                coalesce(sum(events) FILTER (WHERE is_bot), 0)::BIGINT        AS bot_events,
                coalesce(sum(events) FILTER (WHERE NOT is_bot), 0)::BIGINT    AS human_events,
                arg_max(event_type, events)                                   AS top_event_type
            FROM (
                SELECT day, event_type, is_bot, events FROM daily_activity
            )
            GROUP BY day
            ORDER BY day
            """
        ),
    }


def _top_repos(db: _Serving) -> dict[str, Any]:
    by_day: dict[str, list[dict[str, Any]]] = {}
    for row in db.rows(
        f"""
        SELECT day, rank, repo_name, stars, forks, prs_opened, pushes
        FROM top_repos_daily
        WHERE rank <= {TOP_REPOS_PER_DAY}
        ORDER BY day, rank
        """
    ):
        by_day.setdefault(row.pop("day"), []).append(row)
    return {
        "per_day_limit": TOP_REPOS_PER_DAY,
        "window_limit": TOP_REPOS_WINDOW,
        "window": db.rows(
            f"""
            SELECT
                repo_name,
                sum(stars)::BIGINT       AS stars,
                sum(forks)::BIGINT       AS forks,
                sum(prs_opened)::BIGINT  AS prs_opened,
                sum(pushes)::BIGINT      AS pushes,
                count(*)                 AS days_in_top
            FROM top_repos_daily
            GROUP BY repo_name
            ORDER BY stars DESC, repo_name
            LIMIT {TOP_REPOS_WINDOW}
            """
        ),
        "by_day": by_day,
    }


def _pr_flow(db: _Serving) -> dict[str, Any]:
    totals = db.rows(
        """
        SELECT
            is_bot,
            sum(prs_opened)::BIGINT AS prs_opened,
            sum(prs_closed)::BIGINT AS prs_closed,
            sum(prs_merged)::BIGINT AS prs_merged,
            round(sum(prs_merged) / nullif(sum(prs_merged) + sum(prs_closed), 0), 4) AS merge_rate
        FROM pr_flow
        GROUP BY is_bot
        ORDER BY is_bot
        """
    )
    return {
        "definitions": {
            "prs_opened": "PullRequestEvent with action opened",
            "prs_closed": "pull requests closed without being merged",
            "prs_merged": "pull requests merged",
            "merge_rate": "prs_merged / (prs_merged + prs_closed)",
        },
        "totals": totals,
        "rows": db.rows(
            """
            SELECT day, is_bot, prs_opened, prs_closed, prs_merged
            FROM pr_flow ORDER BY day, is_bot
            """
        ),
    }


def _source_health(db: _Serving) -> dict[str, Any]:
    hour = _iso("hour_ts")
    sample_filter = f"hour(hour_ts) = {SOURCE_HEALTH_SAMPLE_HOUR}"
    # The long term curve is the sample hour only: other hours are in the table
    # when a day was ingested, but they have no baseline in the default mode.
    summary = db.one(
        f"""
        SELECT
            count(*)                                      AS hours_sampled,
            count(*) FILTER (WHERE is_missing)            AS hours_missing,
            {_iso("min(hour_ts)")}                        AS first_hour,
            {_iso("max(hour_ts)")}                        AS last_hour,
            arg_max(completeness_ratio, hour_ts)          AS latest_ratio,
            arg_max(file_bytes, hour_ts)                  AS latest_file_bytes,
            (SELECT count(*) FROM source_health)          AS hours_in_table
        FROM source_health
        WHERE {sample_filter}
        """
    )
    return {
        "formula": "completeness_ratio = file_bytes / baseline_bytes(hour of day)",
        "baseline": {
            "definition": "median file size per hour of day over the period, files that existed",
            "period": {"start": BASELINE_START, "end": BASELINE_END},
            "min_samples": MIN_BASELINE_SAMPLES,
            "by_hour": db.rows(
                f"""
                SELECT
                    hour(hour_ts)  AS hour_utc,
                    any_value(baseline_bytes)         AS baseline_bytes,
                    count(*) FILTER (
                        WHERE NOT is_missing
                          AND hour_ts >= TIMESTAMPTZ '{BASELINE_START} 00:00:00+00'
                          AND hour_ts <  TIMESTAMPTZ '{BASELINE_END} 00:00:00+00' + INTERVAL 1 DAY
                    )                                  AS samples
                FROM source_health
                WHERE baseline_bytes IS NOT NULL
                GROUP BY 1
                ORDER BY 1
                """
            ),
        },
        "warn_below_ratio": COMPLETENESS_WARN_RATIO,
        "sample_hour_utc": SOURCE_HEALTH_SAMPLE_HOUR,
        "summary": summary,
        # One point per day at the sample hour: the long term curve.
        "series": db.rows(
            f"""
            SELECT {hour} AS hour, file_bytes, is_missing, completeness_ratio
            FROM source_health
            WHERE {sample_filter}
            ORDER BY hour_ts
            """
        ),
        # Same hour of day, by month: the curve without the daily noise.
        "monthly": db.rows(
            f"""
            SELECT
                strftime(date_trunc('month', hour_ts), '%Y-%m')  AS month,
                count(*)                                         AS hours_sampled,
                count(*) FILTER (WHERE is_missing)               AS hours_missing,
                median(file_bytes)::BIGINT                       AS median_file_bytes,
                round(median(completeness_ratio), 4)             AS median_ratio,
                round(min(completeness_ratio), 4)                AS min_ratio
            FROM source_health
            WHERE {sample_filter}
            GROUP BY 1
            ORDER BY 1
            """
        ),
        # Days the pipeline actually ingested: this is where the two periods meet.
        "ingested_days": db.rows(
            """
            SELECT
                hour_ts::DATE                                         AS day,
                count(*)                                              AS hours,
                sum(file_bytes)::BIGINT                               AS file_bytes,
                sum(events)::BIGINT                                   AS events,
                round(sum(events) / count(*))::BIGINT                 AS events_per_hour,
                round(sum(file_bytes) / sum(events), 1)               AS gz_bytes_per_event,
                count(baseline_bytes)                                 AS hours_with_baseline,
                round(sum(file_bytes) FILTER (WHERE baseline_bytes IS NOT NULL)
                      / sum(baseline_bytes), 4)                       AS completeness_ratio
            FROM source_health
            WHERE events IS NOT NULL
            GROUP BY 1
            ORDER BY 1
            """
        ),
        # Hours the pipeline actually ingested: size against content.
        "ingested": db.rows(
            f"""
            SELECT
                {hour} AS hour, file_bytes, events, baseline_bytes, completeness_ratio,
                round(file_bytes / nullif(events, 0), 1) AS gz_bytes_per_event
            FROM source_health
            WHERE events IS NOT NULL
            ORDER BY hour_ts
            """
        ),
    }


def _pipeline(db: _Serving, budget_bytes: int) -> dict[str, Any]:
    physical = {
        row["name"]: row["bytes"]
        for row in db.rows("SELECT name, bytes FROM storage WHERE kind = 'physical'")
    }
    used = sum(physical.values())
    runs = db.rows(
        f"""
        SELECT
            run_id,
            any_value(day)                               AS day,
            {_iso("min(started_at)")}                    AS started_at,
            {_iso("max(finished_at)")}                   AS finished_at,
            round(sum(duration_s), 3)                    AS task_seconds,
            CASE WHEN bool_and(status = 'success') THEN 'success' ELSE 'failed' END AS status,
            count(*)                                     AS tasks_recorded
        FROM pipeline_runs
        GROUP BY run_id
        ORDER BY min(started_at) DESC
        LIMIT {RECENT_RUNS}
        """
    )
    for run in runs:
        run_id = run["run_id"].replace("'", "''")
        run["tasks"] = db.rows(
            f"""
            SELECT task, {_iso("started_at")} AS started_at, duration_s, rows_in, rows_out,
                   status, metrics, error
            FROM pipeline_runs
            WHERE run_id = '{run_id}'
            ORDER BY pipeline_runs.started_at
            """
        )
        checks = db.rows(
            f"""
            SELECT check_name, severity, passed, observed, expected, comparison, details
            FROM dq_results
            WHERE run_id = '{run_id}'
            ORDER BY checked_at, check_name
            """
        )
        for check in checks:
            check["details"] = json.loads(check["details"]) if check["details"] else {}
        run["dq"] = checks
    return {
        "storage": {
            "budget_bytes": budget_bytes,
            "used_bytes": used,
            "used_ratio": round(used / budget_bytes, 4) if budget_bytes else None,
            "bronze_bytes": physical.get("bronze", 0),
            "warehouse_bytes": physical.get("warehouse", 0),
            "tables": db.rows(
                """
                SELECT name AS table, rows, data_files, bytes AS data_bytes, snapshots
                FROM storage WHERE kind = 'table' ORDER BY name
                """
            ),
        },
        "dq_summary": db.one(
            """
            SELECT
                count(*)                                                  AS results,
                count(*) FILTER (WHERE passed)                            AS passed,
                count(*) FILTER (WHERE NOT passed AND severity = 'critical') AS failed_critical,
                count(*) FILTER (WHERE NOT passed AND severity = 'warning')  AS failed_warning
            FROM dq_results
            """
        ),
        "runs": runs,
    }


def _write_json(path: Path, document: dict[str, Any]) -> None:
    partial = path.with_name(path.name + ".part")
    partial.write_text(json.dumps(document, separators=(",", ":"), ensure_ascii=False) + "\n")
    partial.replace(path)


def export_json(ctx: RunContext, names: tuple[str, ...] = JSON_FILES) -> list[str]:
    """Build the JSON documents from the Parquet exports."""
    out = ctx.settings.exports_dir
    generated_at = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    budget = int(ctx.settings.storage_budget_gb * retention.GB)
    db = _Serving(out / "parquet")
    try:
        builders = {
            "meta.json": lambda: _meta(db, generated_at, ctx.settings.env),
            "overview.json": lambda: _overview(db),
            "daily_activity.json": lambda: {
                "rows": db.rows(
                    """
                    SELECT day, event_type, is_bot, events, distinct_actors, distinct_repos
                    FROM daily_activity ORDER BY day, event_type, is_bot
                    """
                )
            },
            "hourly_heatmap.json": lambda: {
                "rows": db.rows(
                    "SELECT day, hour_utc, events FROM hourly_heatmap ORDER BY day, hour_utc"
                )
            },
            "top_repos.json": lambda: _top_repos(db),
            "pr_flow.json": lambda: _pr_flow(db),
            "source_health.json": lambda: _source_health(db),
            "pipeline.json": lambda: _pipeline(db, budget),
        }
        for name in names:
            _write_json(out / name, {"generated_at": generated_at, **builders[name]()})
    finally:
        db.close()
    return list(names)


def export_all(ctx: RunContext) -> dict[str, int]:
    """Parquet copies, then every JSON document."""
    parquet = export_parquet(ctx)
    written = export_json(ctx)
    return {
        "files": len(parquet) + len(written),
        "parquet_files": len(parquet),
        "json_files": len(written),
        "parquet_rows": sum(parquet.values()),
    }


def export_pipeline_state(ctx: RunContext) -> None:
    """Refresh what depends on the run log and on storage (cheap, no gold scan)."""
    export_parquet(ctx, STATE_EXPORTS)
    export_json(ctx, ("meta.json", "pipeline.json"))
