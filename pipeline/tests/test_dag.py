"""The Airflow DAG: it imports, and its tasks are chained in the documented order."""

from __future__ import annotations

import datetime as dt
import importlib.util
import itertools
from pathlib import Path

import pendulum
import pytest

from strata import tasks
from strata.config import TASK_ORDER
from strata.runlog import task_run

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "gharchive_daily.py"


@pytest.fixture(scope="module")
def dag_module():
    spec = importlib.util.spec_from_file_location("gharchive_daily", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dag(dag_module):
    return dag_module.DAG_OBJECT


def test_dag_imports(dag) -> None:
    assert dag.dag_id == "gharchive_daily"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert {"day", "hours", "force"} <= set(dag.params)
    assert dag.params["hours"] == "0-23"


def test_task_ids_match_the_cli_tasks(dag) -> None:
    assert set(dag.task_ids) == set(TASK_ORDER)
    assert len(dag.task_ids) == 8


def test_tasks_are_a_single_chain_in_order(dag) -> None:
    assert tuple(task.task_id for task in dag.topological_sort()) == TASK_ORDER
    for current, following in itertools.pairwise(TASK_ORDER):
        assert dag.get_task(current).downstream_task_ids == {following}
    assert dag.get_task(TASK_ORDER[0]).upstream_task_ids == set()
    assert dag.get_task(TASK_ORDER[-1]).downstream_task_ids == set()


def test_every_dag_task_has_one_implementation() -> None:
    """Each task id maps to a function of strata.tasks: the CLI runs the same code."""
    names = {"retention": "run_retention"}
    for task_id in TASK_ORDER:
        assert callable(getattr(tasks, names.get(task_id, task_id)))


def test_only_network_tasks_retry(dag) -> None:
    retries = {task.task_id: task.retries for task in dag.tasks}
    assert retries == {**dict.fromkeys(TASK_ORDER, 0), "discover": 2, "ingest_bronze": 2}


def test_the_run_loads_its_logical_date(dag_module) -> None:
    """`airflow dags test gharchive_daily 2026-12-21` must load 2026-12-21."""
    logical = pendulum.datetime(2026, 12, 21, tz="UTC")
    day = dag_module.resolve_day(None, logical)
    assert day == dt.date(2026, 12, 21)
    # A plain date, not pendulum's subclass: PySpark refuses the subclass.
    assert type(day) is dt.date

    # A logical date expressed in another zone is still read as a UTC day.
    paris = pendulum.datetime(2026, 12, 22, 0, 30, tz="Europe/Paris")
    assert dag_module.resolve_day(None, paris) == dt.date(2026, 12, 21)


def test_the_day_param_wins_and_yesterday_is_the_fallback(dag_module) -> None:
    logical = pendulum.datetime(2026, 12, 21, tz="UTC")
    assert dag_module.resolve_day("2025-09-10", logical) == dt.date(2025, 9, 10)
    now = dt.datetime(2026, 12, 24, 4, 0, tzinfo=dt.UTC)
    assert dag_module.resolve_day(None, None, now) == dt.date(2026, 12, 23)


def test_the_run_log_accepts_a_pendulum_date(ctx, clean_lake) -> None:
    with task_run(ctx, "discover", pendulum.date(2026, 12, 21)):
        pass
    row = ctx.spark.table("ops.pipeline_runs").filter("task = 'discover'").first()
    assert (row["day"], row["status"]) == (dt.date(2026, 12, 21), "success")
