"""gharchive_daily: one day of GH Archive through the Strata lakehouse.

```
discover >> ingest_bronze >> bronze_to_silver >> dq_silver
         >> build_gold >> dq_gold >> export_serving >> retention
```

Every task calls the function of the same name in `strata.tasks`, which is
also what the `strata` CLI calls: there is one implementation.

Which day is processed: the run's logical date (UTC). With the timetable below
the run that starts at 04:00 on day D+1 has logical date D, so it loads day D
once GH Archive has published all of it. `airflow dags test gharchive_daily
2026-12-21` loads 2026-12-21. The `day` param overrides both.

The two quality gates (`dq_silver`, `dq_gold`) raise on a failed critical
check. Downstream tasks then do not run: nothing is exported, and `retention`
does not delete the raw files, so the day can be replayed.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from airflow.sdk import CronDataIntervalTimetable, Param, chain, dag, get_current_context, task

# strata.config only imports the standard library: DAG parsing stays light.
from strata.config import TASK_ORDER, as_date

NETWORK_RETRIES = {"retries": 2, "retry_delay": dt.timedelta(minutes=1)}


def resolve_day(
    day_param: str | None, logical_date: dt.datetime | None, now: dt.datetime | None = None
) -> dt.date:
    """The UTC day a run loads: the ``day`` param, else the logical date, else yesterday."""
    if day_param:
        return dt.date.fromisoformat(day_param)
    if logical_date is not None:
        # Airflow gives a pendulum datetime: keep a plain date for PySpark.
        return as_date(logical_date.astimezone(dt.UTC).date())
    # Triggered without a logical date: load the last complete UTC day.
    return (now or dt.datetime.now(dt.UTC)).astimezone(dt.UTC).date() - dt.timedelta(days=1)


def _run(task_name: str) -> dict[str, Any]:
    """Resolve the run parameters and call the matching Strata task."""
    # Heavy imports (PySpark, DuckDB) stay out of DAG parsing.
    from strata import tasks
    from strata.cli import parse_hours
    from strata.context import RunContext

    context = get_current_context()
    params = context["params"]
    day = resolve_day(params.get("day"), context.get("logical_date"))
    hours = parse_hours(params["hours"])
    ctx = RunContext.from_env(run_id=context["run_id"])

    if task_name == "discover":
        return tasks.discover(ctx, day, hours)
    if task_name == "ingest_bronze":
        return tasks.ingest_bronze(ctx, day, hours, force=bool(params["force"]))
    if task_name == "bronze_to_silver":
        return tasks.bronze_to_silver(ctx, day)
    if task_name == "dq_silver":
        return tasks.dq_silver(ctx, day)
    if task_name == "build_gold":
        return tasks.build_gold(ctx, day)
    if task_name == "dq_gold":
        return tasks.dq_gold(ctx, day)
    if task_name == "export_serving":
        return tasks.export_serving(ctx, day)
    if task_name == "retention":
        return tasks.run_retention(ctx, day)
    raise ValueError(f"Unknown task {task_name!r}")


@dag(
    dag_id="gharchive_daily",
    description="GH Archive daily batch: bronze, silver, gold, checks, exports, retention",
    schedule=CronDataIntervalTimetable("0 4 * * *", timezone="UTC"),
    start_date=dt.datetime(2025, 8, 1, tzinfo=dt.UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "strata", "retries": 0},
    params={
        "day": Param(None, type=["null", "string"], description="UTC day to load, YYYY-MM-DD"),
        "hours": Param("0-23", type="string", description='Hours to load, e.g. "15,16"'),
        "force": Param(False, type="boolean", description="Download again what is complete"),
    },
    tags=["strata", "lakehouse", "iceberg"],
    doc_md=__doc__,
)
def gharchive_daily() -> None:
    @task(**NETWORK_RETRIES)
    def discover() -> dict[str, Any]:
        """HEAD the hourly files of the day, refresh the source health sample."""
        return _run("discover")

    @task(**NETWORK_RETRIES)
    def ingest_bronze() -> dict[str, Any]:
        """Download what is missing into bronze, update the manifest."""
        return _run("ingest_bronze")

    @task
    def bronze_to_silver() -> dict[str, Any]:
        """PySpark: parse, validate, deduplicate, overwrite the day in silver.events."""
        return _run("bronze_to_silver")

    @task
    def dq_silver() -> dict[str, Any]:
        """Reconciliation, uniqueness, required keys, completeness."""
        return _run("dq_silver")

    @task
    def build_gold() -> dict[str, Any]:
        """Spark SQL aggregates and gold.source_health."""
        return _run("build_gold")

    @task
    def dq_gold() -> dict[str, Any]:
        """Gold against silver, and DuckDB against Spark."""
        return _run("dq_gold")

    @task
    def export_serving() -> dict[str, Any]:
        """Parquet copies and JSON documents for the dashboard."""
        return _run("export_serving")

    @task
    def retention() -> dict[str, Any]:
        """Purge bronze, expire snapshots, enforce the storage budget."""
        return _run("retention")

    steps = {
        "discover": discover(),
        "ingest_bronze": ingest_bronze(),
        "bronze_to_silver": bronze_to_silver(),
        "dq_silver": dq_silver(),
        "build_gold": build_gold(),
        "dq_gold": dq_gold(),
        "export_serving": export_serving(),
        "retention": retention(),
    }
    chain(*(steps[name] for name in TASK_ORDER))


# Module level name so tests (and `python gharchive_daily.py`) can reach the DAG.
DAG_OBJECT = gharchive_daily()
