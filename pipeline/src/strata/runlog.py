"""Run log: one row in ``ops.pipeline_runs`` per task execution."""

from __future__ import annotations

import datetime as dt
import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from strata.config import as_date
from strata.context import RunContext

log = logging.getLogger(__name__)

RUNS_TABLE = "ops.pipeline_runs"

_RUN_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("day", DateType()),
        StructField("task", StringType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("finished_at", TimestampType(), False),
        StructField("duration_s", DoubleType(), False),
        StructField("rows_in", LongType()),
        StructField("rows_out", LongType()),
        StructField("status", StringType(), False),
        StructField("metrics", MapType(StringType(), LongType())),
        StructField("error", StringType()),
    ]
)


@dataclass
class TaskRecord:
    """Filled in by the task while it runs."""

    rows_in: int | None = None
    rows_out: int | None = None
    metrics: dict[str, int] = field(default_factory=dict)


@contextmanager
def task_run(ctx: RunContext, task: str, day: dt.date | None) -> Iterator[TaskRecord]:
    """Time a task and record its outcome, including when it fails."""
    record = TaskRecord()
    day = as_date(day) if day is not None else None
    started_at = dt.datetime.now(dt.UTC)
    clock = time.perf_counter()
    status, error = "success", None
    log.info("task %s started (run %s, day %s)", task, ctx.run_id, day)
    try:
        yield record
    except BaseException as exc:
        status, error = "failed", f"{type(exc).__name__}: {exc}"[:2000]
        raise
    finally:
        duration = round(time.perf_counter() - clock, 3)
        row = (
            ctx.run_id,
            day,
            task,
            started_at,
            dt.datetime.now(dt.UTC),
            duration,
            record.rows_in,
            record.rows_out,
            status,
            {key: int(value) for key, value in record.metrics.items()},
            error,
        )
        try:
            ctx.spark.createDataFrame([row], _RUN_SCHEMA).writeTo(RUNS_TABLE).append()
        except Exception:
            # Never let bookkeeping hide the task's own error.
            log.exception("could not record the run of task %s", task)
            if status == "success":
                raise
        log.info(
            "task %s %s in %.1fs (rows_in=%s rows_out=%s)",
            task,
            status,
            duration,
            record.rows_in,
            record.rows_out,
        )
