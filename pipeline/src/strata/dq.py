"""Data quality gates.

Every check produces one row in ``ops.dq_results``. A failed ``critical``
check fails the run (the task raises after all results are recorded); a failed
``warning`` is recorded and shown, nothing more.

Each check is expressed as ``observed <comparison> expected`` so that results
are uniform and can be charted.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from strata import crosscheck
from strata.config import COMPLETENESS_WARN_RATIO, Settings
from strata.context import RunContext
from strata.gold import TOP_REPOS_LIMIT
from strata.ingest import MANIFEST_TABLE, PROBES_TABLE, bronze_line_count
from strata.runlog import RUNS_TABLE
from strata.schema import KNOWN_EVENT_TYPES, REQUIRED_SILVER_COLUMNS
from strata.source_health import BASELINE_SQL

log = logging.getLogger(__name__)

DQ_TABLE = "ops.dq_results"

CRITICAL = "critical"
WARNING = "warning"

FRESHNESS_MAX_LAG_MINUTES = 15.0
QUARANTINE_MAX_RATE = 0.001

_RESULT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("day", DateType(), False),
        StructField("check_name", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("passed", BooleanType(), False),
        StructField("observed", DoubleType()),
        StructField("expected", DoubleType()),
        StructField("comparison", StringType(), False),
        StructField("details", StringType()),
        StructField("checked_at", TimestampType(), False),
    ]
)


class DataQualityError(RuntimeError):
    """At least one critical check failed."""


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: str
    passed: bool
    observed: float | None
    expected: float | None
    comparison: str
    details: str


def evaluate(
    name: str,
    severity: str,
    observed: float | None,
    comparison: str,
    expected: float | None,
    details: dict | None = None,
) -> CheckResult:
    """Build a result. A check whose observed value is missing does not pass."""
    if observed is None or expected is None:
        passed = False
    elif comparison == "eq":
        passed = observed == expected
    elif comparison == "gte":
        passed = observed >= expected
    elif comparison == "lte":
        passed = observed <= expected
    else:
        raise ValueError(f"Unknown comparison {comparison!r}")
    return CheckResult(
        name=name,
        severity=severity,
        passed=passed,
        observed=None if observed is None else float(observed),
        expected=None if expected is None else float(expected),
        comparison=comparison,
        details=json.dumps(details or {}, sort_keys=True, default=str),
    )


def _day_predicate(day: dt.date, column: str = "created_at") -> str:
    start = f"{day.isoformat()} 00:00:00+00"
    end = f"{(day + dt.timedelta(days=1)).isoformat()} 00:00:00+00"
    return f"{column} >= TIMESTAMP '{start}' AND {column} < TIMESTAMP '{end}'"


def _latest_silver_metrics(spark: SparkSession, day: dt.date) -> dict[str, int] | None:
    row = spark.sql(
        f"""
        SELECT metrics
        FROM {RUNS_TABLE}
        WHERE task = 'bronze_to_silver' AND status = 'success' AND day = DATE '{day.isoformat()}'
        ORDER BY finished_at DESC
        LIMIT 1
        """
    ).first()
    return dict(row["metrics"]) if row and row["metrics"] is not None else None


def silver_checks(spark: SparkSession, day: dt.date) -> list[CheckResult]:
    """Checks on ``silver.events`` and ``silver.quarantine`` for one day."""
    results: list[CheckResult] = []
    required_null = " OR ".join(f"{column} IS NULL" for column in REQUIRED_SILVER_COLUMNS)
    known = ", ".join(f"'{name}'" for name in sorted(KNOWN_EVENT_TYPES))
    stats = spark.sql(
        f"""
        SELECT
            COUNT(*)                              AS silver_rows,
            COUNT(DISTINCT event_id)              AS distinct_ids,
            COUNT_IF({required_null})             AS rows_with_null_key,
            COUNT_IF(type NOT IN ({known}))       AS unknown_type_rows,
            CAST(MAX(created_at) AS BIGINT)       AS max_created_epoch
        FROM silver.events
        WHERE {_day_predicate(day)}
        """
    ).first()
    silver_rows = int(stats["silver_rows"])
    quarantine_rows = int(
        spark.sql(
            f"SELECT COUNT(*) FROM silver.quarantine WHERE day = DATE '{day.isoformat()}'"
        ).first()[0]
    )

    # 1. Reconciliation: every line landed in bronze is accounted for. The four
    # numbers come from different places: the manifest (lines counted in Python
    # at download time), the two tables (read back), and the duplicate count
    # measured by the transform.
    bronze_lines = bronze_line_count(spark, day)
    metrics = _latest_silver_metrics(spark, day)
    duplicates = None if metrics is None else int(metrics.get("duplicates_removed", 0))
    accounted = None if duplicates is None else silver_rows + quarantine_rows + duplicates
    results.append(
        evaluate(
            "reconciliation",
            CRITICAL,
            accounted,
            "eq",
            bronze_lines,
            {
                "bronze_lines": bronze_lines,
                "silver_rows": silver_rows,
                "quarantine_rows": quarantine_rows,
                "duplicates_removed": duplicates,
                "formula": "silver_rows + quarantine_rows + duplicates_removed = bronze_lines",
            },
        )
    )

    # 2. Uniqueness of event_id within the day.
    results.append(
        evaluate(
            "event_id_unique",
            CRITICAL,
            silver_rows - int(stats["distinct_ids"]),
            "eq",
            0,
            {"silver_rows": silver_rows, "distinct_event_ids": int(stats["distinct_ids"])},
        )
    )

    # 3. Required keys.
    results.append(
        evaluate(
            "required_not_null",
            CRITICAL,
            int(stats["rows_with_null_key"]),
            "eq",
            0,
            {"columns": REQUIRED_SILVER_COLUMNS},
        )
    )

    # 4. Event types. GitHub can add types, so this only warns.
    unknown: dict[str, int] = {}
    if int(stats["unknown_type_rows"]) > 0:
        unknown = {
            row["type"]: row["n"]
            for row in spark.sql(
                f"""
                SELECT type, COUNT(*) AS n FROM silver.events
                WHERE {_day_predicate(day)} AND type NOT IN ({known})
                GROUP BY type ORDER BY n DESC LIMIT 20
                """
            ).collect()
        }
    results.append(
        evaluate(
            "known_event_types",
            WARNING,
            int(stats["unknown_type_rows"]),
            "eq",
            0,
            {"unknown_types": unknown},
        )
    )

    # 5. Quarantine rate.
    rate = None if bronze_lines == 0 else round(quarantine_rows / bronze_lines, 6)
    results.append(
        evaluate(
            "quarantine_rate",
            WARNING,
            rate,
            "lte",
            QUARANTINE_MAX_RATE,
            {"quarantine_rows": quarantine_rows, "bronze_lines": bronze_lines},
        )
    )

    # 6. Hours present: files found against files asked for.
    hours = spark.sql(
        f"""
        SELECT
            COUNT_IF(status IN ('complete', 'purged'))  AS present,
            COUNT(*)                                    AS requested,
            MAX(CASE WHEN status IN ('complete', 'purged') THEN hour END) AS last_hour
        FROM {MANIFEST_TABLE}
        WHERE day = DATE '{day.isoformat()}'
        """
    ).first()
    results.append(
        evaluate(
            "hours_present",
            WARNING,
            int(hours["present"]),
            "eq",
            int(hours["requested"]),
            {"note": "hourly files found at the source against hours requested"},
        )
    )

    # 7. Freshness: the last event should be close to the end of the last file.
    lag_minutes = None
    if hours["last_hour"] is not None and stats["max_created_epoch"] is not None:
        window_end = dt.datetime(day.year, day.month, day.day, tzinfo=dt.UTC) + dt.timedelta(
            hours=int(hours["last_hour"]) + 1
        )
        lag_minutes = round((window_end.timestamp() - int(stats["max_created_epoch"])) / 60, 2)
    results.append(
        evaluate(
            "freshness",
            WARNING,
            lag_minutes,
            "lte",
            FRESHNESS_MAX_LAG_MINUTES,
            {"unit": "minutes between the last event and the end of the last hourly file"},
        )
    )

    # 8. Completeness against the healthy baseline, on the hours that have one.
    results.append(completeness_check(spark, day))
    return results


def completeness_check(spark: SparkSession, day: dt.date) -> CheckResult:
    """Bytes published for the day against the baseline of the same hours.

    This is the check that fires on 2026 data: the files exist, but they hold a
    few percent of what the same hours held when the feed was healthy.
    """
    row = spark.sql(
        f"""
        WITH baseline AS ({BASELINE_SQL})
        SELECT
            SUM(CASE WHEN p.http_status = 404 THEN 0 ELSE p.file_bytes END) AS file_bytes,
            SUM(b.baseline_bytes)                                           AS baseline_bytes,
            SORT_ARRAY(COLLECT_LIST(HOUR(p.hour_ts)))                       AS hours
        FROM {PROBES_TABLE} p
        JOIN {MANIFEST_TABLE} m
          ON m.day = CAST(p.hour_ts AS DATE) AND m.hour = HOUR(p.hour_ts)
        JOIN baseline b ON HOUR(p.hour_ts) = b.hour_utc
        WHERE {_day_predicate(day, "p.hour_ts")} AND p.http_status IN (200, 404)
        """
    ).first()
    hours = list(row["hours"] or [])
    if not hours or not row["baseline_bytes"]:
        return evaluate(
            "completeness_vs_baseline",
            WARNING,
            None,
            "gte",
            COMPLETENESS_WARN_RATIO,
            {"note": "no baseline for the hours of this day: run `strata source-health`"},
        )
    ratio = round(int(row["file_bytes"]) / int(row["baseline_bytes"]), 4)
    return evaluate(
        "completeness_vs_baseline",
        WARNING,
        ratio,
        "gte",
        COMPLETENESS_WARN_RATIO,
        {
            "file_bytes": int(row["file_bytes"]),
            "baseline_bytes": int(row["baseline_bytes"]),
            "hours_compared": hours,
            "formula": "sum(file_bytes) / sum(median bytes of the same hours, 2025-01 to 2025-09)",
        },
    )


def gold_checks(spark: SparkSession, settings: Settings, day: dt.date) -> list[CheckResult]:
    """Consistency of gold with silver, and the DuckDB cross-check."""
    results: list[CheckResult] = []
    where_day = f"day = DATE '{day.isoformat()}'"
    silver = spark.sql(
        f"""
        SELECT
            COUNT(*) AS silver_rows,
            COUNT_IF(type = 'PullRequestEvent'
                     AND (action IN ('opened', 'closed') OR pr_merged)) AS pr_transitions
        FROM silver.events WHERE {_day_predicate(day)}
        """
    ).first()
    silver_rows = int(silver["silver_rows"])

    for table in ("gold.daily_activity", "gold.hourly_heatmap"):
        total = spark.sql(
            f"SELECT COALESCE(SUM(events), 0) FROM {table} WHERE {where_day}"
        ).first()[0]
        results.append(
            evaluate(
                f"{table.split('.')[1]}_matches_silver",
                CRITICAL,
                int(total),
                "eq",
                silver_rows,
                {"formula": f"sum({table}.events) = count(silver.events)"},
            )
        )

    pr_total = spark.sql(
        f"""
        SELECT COALESCE(SUM(prs_opened + prs_closed + prs_merged), 0)
        FROM gold.pr_flow WHERE {where_day}
        """
    ).first()[0]
    results.append(
        evaluate(
            "pr_flow_matches_silver",
            CRITICAL,
            int(pr_total),
            "eq",
            int(silver["pr_transitions"]),
            {"formula": "opened + closed + merged = pull request transitions in silver"},
        )
    )

    ranks = spark.sql(
        f"""
        SELECT COUNT(*) AS n, COUNT(DISTINCT rank) AS distinct_ranks,
               COALESCE(MAX(rank), 0) AS max_rank, COUNT(DISTINCT repo_name) AS repos
        FROM gold.top_repos_daily WHERE {where_day}
        """
    ).first()
    violations = sum(
        [
            ranks["n"] > TOP_REPOS_LIMIT,
            ranks["distinct_ranks"] != ranks["n"],
            ranks["max_rank"] != ranks["n"],
            ranks["repos"] != ranks["n"],
        ]
    )
    results.append(
        evaluate(
            "top_repos_rank_valid",
            CRITICAL,
            violations,
            "eq",
            0,
            {
                "rows": int(ranks["n"]),
                "rule": f"ranks are 1..n, n <= {TOP_REPOS_LIMIT}, one row per repo",
            },
        )
    )

    results.append(duckdb_crosscheck(spark, settings, day))
    return results


def duckdb_crosscheck(spark: SparkSession, settings: Settings, day: dt.date) -> CheckResult:
    """A second engine reads what Spark wrote and must get the same numbers."""
    try:
        con = crosscheck.connect(settings)
        try:
            comparisons = crosscheck.compare_day(spark, con, day)
        finally:
            con.close()
    except Exception as exc:
        log.exception("DuckDB cross-check could not run")
        return evaluate(
            "duckdb_crosscheck", CRITICAL, None, "eq", 0, {"error": f"{type(exc).__name__}: {exc}"}
        )
    mismatches = [c for c in comparisons if not c.matches]
    return evaluate(
        "duckdb_crosscheck",
        CRITICAL,
        len(mismatches),
        "eq",
        0,
        {
            "engine": "DuckDB iceberg_scan on the tables' current metadata.json",
            "comparisons": len(comparisons),
            "values": {
                f"{c.table}:{c.metric}": {"spark": c.spark, "duckdb": c.duckdb} for c in comparisons
            },
        },
    )


def record(ctx: RunContext, day: dt.date, results: list[CheckResult]) -> None:
    now = dt.datetime.now(dt.UTC)
    rows = [
        (ctx.run_id, day, r.name, r.severity, r.passed, r.observed, r.expected, r.comparison,
         r.details, now)
        for r in results
    ]  # fmt: skip
    ctx.spark.createDataFrame(rows, _RESULT_SCHEMA).coalesce(1).writeTo(DQ_TABLE).append()
    for r in results:
        level = logging.INFO if r.passed else logging.WARNING
        log.log(
            level,
            "dq %-28s %-8s %s observed=%s %s expected=%s",
            r.name,
            r.severity,
            "PASS" if r.passed else "FAIL",
            r.observed,
            r.comparison,
            r.expected,
        )


def enforce(results: list[CheckResult]) -> None:
    """Raise if a critical check failed."""
    failed = [r for r in results if r.severity == CRITICAL and not r.passed]
    if failed:
        summary = "; ".join(
            f"{r.name} (observed {r.observed}, expected {r.expected})" for r in failed
        )
        raise DataQualityError(f"Critical data quality checks failed: {summary}")
