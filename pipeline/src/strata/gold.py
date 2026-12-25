"""Gold layer: daily aggregates in Spark SQL.

Every daily table is rebuilt for one day and written with a partition scoped
overwrite, so a rerun replaces the day instead of adding to it. The queries
only read the day's silver partition (the predicate on ``created_at`` prunes
on the ``days(created_at)`` partition).
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TOP_REPOS_LIMIT = 200

_DAY_FILTER = "created_at >= :day_start AND created_at < :day_end"

DAILY_ACTIVITY_SQL = f"""
    SELECT
        CAST(created_at AS DATE)   AS day,
        type                       AS event_type,
        is_bot,
        COUNT(*)                   AS events,
        COUNT(DISTINCT actor_id)   AS distinct_actors,
        COUNT(DISTINCT repo_id)    AS distinct_repos
    FROM silver.events
    WHERE {_DAY_FILTER}
    GROUP BY CAST(created_at AS DATE), type, is_bot
"""

HOURLY_HEATMAP_SQL = f"""
    SELECT
        CAST(created_at AS DATE)  AS day,
        HOUR(created_at)          AS hour_utc,
        COUNT(*)                  AS events
    FROM silver.events
    WHERE {_DAY_FILTER}
    GROUP BY CAST(created_at AS DATE), HOUR(created_at)
"""

# Top repositories by stars gained in the day. Ties are broken by name so the
# ranking is deterministic. Repositories without a star that day are not ranked.
TOP_REPOS_SQL = f"""
    WITH per_repo AS (
        SELECT
            CAST(created_at AS DATE)                                     AS day,
            repo_name,
            COUNT_IF(type = 'WatchEvent')                                AS stars,
            COUNT_IF(type = 'ForkEvent')                                 AS forks,
            COUNT_IF(type = 'PullRequestEvent' AND action = 'opened')    AS prs_opened,
            COUNT_IF(type = 'PushEvent')                                 AS pushes
        FROM silver.events
        WHERE {_DAY_FILTER}
        GROUP BY CAST(created_at AS DATE), repo_name
    ),
    ranked AS (
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY day ORDER BY stars DESC, repo_name ASC) AS position
        FROM per_repo
        WHERE stars > 0
    )
    SELECT day, repo_name, stars, forks, prs_opened, pushes, CAST(position AS INT) AS rank
    FROM ranked
    WHERE position <= {TOP_REPOS_LIMIT}
"""

# prs_closed counts closures without merge, prs_merged the merges, so
# merged / (merged + closed) is the merge rate whatever the payload generation.
PR_FLOW_SQL = f"""
    SELECT
        CAST(created_at AS DATE)                      AS day,
        is_bot,
        COUNT_IF(action = 'opened')                   AS prs_opened,
        COUNT_IF(action = 'closed' AND NOT pr_merged) AS prs_closed,
        COUNT_IF(pr_merged)                           AS prs_merged
    FROM silver.events
    WHERE type = 'PullRequestEvent' AND {_DAY_FILTER}
    GROUP BY CAST(created_at AS DATE), is_bot
"""

DAILY_QUERIES: dict[str, str] = {
    "gold.daily_activity": DAILY_ACTIVITY_SQL,
    "gold.hourly_heatmap": HOURLY_HEATMAP_SQL,
    "gold.top_repos_daily": TOP_REPOS_SQL,
    "gold.pr_flow": PR_FLOW_SQL,
}


def _day_args(day: dt.date) -> dict[str, dt.datetime]:
    start = dt.datetime(day.year, day.month, day.day, tzinfo=dt.UTC)
    return {"day_start": start, "day_end": start + dt.timedelta(days=1)}


def daily_frame(spark: SparkSession, table: str, day: dt.date) -> DataFrame:
    """Result of the gold query of ``table`` for ``day`` (not written)."""
    return spark.sql(DAILY_QUERIES[table], args=_day_args(day))


def build_gold_day(spark: SparkSession, day: dt.date) -> dict[str, int]:
    """Rebuild the four daily gold tables for ``day``. Returns rows written per table."""
    written: dict[str, int] = {}
    for table in DAILY_QUERIES:
        frame = daily_frame(spark, table, day).coalesce(1)
        frame.writeTo(table).overwrite(F.col("day") == F.lit(day))
        written[table] = spark.table(table).filter(F.col("day") == F.lit(day)).count()
    return written
