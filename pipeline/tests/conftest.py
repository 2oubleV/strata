"""Shared fixtures.

Nothing here needs Docker or the internet: Iceberg uses a Hadoop catalog in a
temporary directory, the object store is a directory, and "GH Archive" is a
local HTTP server that serves the fixture files.

The fixtures in ``tests/fixtures`` are real GH Archive lines from three hours
(2025-09-10 15h, 2025-11-12 15h, 2026-12-21 15h), one per payload generation.
See ``fixtures/make_fixtures.py`` for how they were cut.
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import logging
import os
import shutil
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

# Test scratch space stays inside the repository (data/ is gitignored).
SCRATCH = Path(__file__).resolve().parents[2] / "data" / "pytest"
SCRATCH.mkdir(parents=True, exist_ok=True)

# Airflow creates its home directory on import: keep it out of the user's home.
os.environ.setdefault("AIRFLOW_HOME", str(SCRATCH / "airflow"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from strata import silver, tables  # noqa: E402
from strata.config import Settings  # noqa: E402
from strata.context import RunContext  # noqa: E402
from strata.schema import SILVER_COLUMNS, SILVER_SCHEMA  # noqa: E402
from strata.spark import build_spark  # noqa: E402

# py4j logs at INFO while the interpreter shuts down, after pytest closed its streams.
logging.getLogger("py4j").setLevel(logging.WARNING)

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE_HOURS = {
    "2025-09": "2025-09-10-15.json.gz",
    "2025-11": "2025-11-12-15.json.gz",
    "2026-12": "2026-12-21-15.json.gz",
}


def pytest_configure(config: pytest.Config) -> None:
    """Default --basetemp to data/pytest/tmp instead of the system temp directory."""
    if config.option.basetemp is None:
        config.option.basetemp = str(SCRATCH / "tmp")


def fixture_lines(period: str) -> list[str]:
    """Raw lines of a fixture file, without the trailing newline."""
    with gzip.open(FIXTURES / FIXTURE_HOURS[period], "rt", encoding="utf-8") as fh:
        return [line.rstrip("\n") for line in fh]


def fixture_events(period: str) -> list[dict]:
    return [json.loads(line) for line in fixture_lines(period)]


def write_gz(path: Path, lines: list[str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for line in lines:
            fh.write(line + "\n")
    return path


def utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> dt.datetime:
    return dt.datetime(year, month, day, hour, minute, tzinfo=dt.UTC)


def event_row(event_id: str, created_at: dt.datetime, **overrides: object) -> tuple:
    """A silver row with sensible defaults, in ``SILVER_SCHEMA`` column order."""
    values: dict[str, object] = {
        "event_id": event_id,
        "type": "WatchEvent",
        "created_at": created_at,
        "actor_id": 1,
        "actor_login": "someone",
        "is_bot": False,
        "repo_id": 1,
        "repo_name": "owner/repo",
        **dict.fromkeys(SILVER_COLUMNS[8:]),
    }
    unknown = set(overrides) - set(values)
    assert not unknown, f"unknown silver columns: {unknown}"
    values.update(overrides)
    return tuple(values[column] for column in SILVER_COLUMNS)


def write_silver_day(spark: SparkSession, day: dt.date, rows: list[tuple]) -> None:
    """Replace one day of ``silver.events`` with ``rows``."""
    frame = spark.createDataFrame(rows, SILVER_SCHEMA)
    frame.writeTo(silver.EVENTS_TABLE).overwrite(silver.in_day(F.col("created_at"), day))


def reset_lake(settings: Settings, spark: SparkSession) -> None:
    """Empty every table, the bronze store, the work files and the exports."""
    for table in tables.ALL_TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    tables.create_all(spark)
    for directory in (settings.local_object_root, settings.work_dir, settings.exports_dir):
        shutil.rmtree(directory, ignore_errors=True)


@contextmanager
def serve_directory(directory: Path) -> Iterator[str]:
    """Serve ``directory`` over HTTP on a free local port. Yields the base URL."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(_QuietHandler, directory=str(directory)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


class _QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture(scope="session")
def settings(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    root = tmp_path_factory.mktemp("lake")
    return Settings.for_filesystem(
        root,
        spark_master="local[2]",
        spark_driver_memory="1g",
        spark_shuffle_partitions=2,
        keep_downloads=True,
        # Kept between test sessions so the Iceberg extension is downloaded once.
        duckdb_extensions=SCRATCH / "duckdb_extensions",
    )


@pytest.fixture(scope="session")
def spark(settings: Settings) -> Iterator[SparkSession]:
    session = build_spark(settings, app_name="strata-tests")
    tables.create_all(session)
    yield session
    session.stop()


@pytest.fixture
def ctx(settings: Settings, spark: SparkSession, request: pytest.FixtureRequest) -> RunContext:
    return RunContext(settings, run_id=f"test__{request.node.name}", _spark=spark)


@pytest.fixture
def clean_lake(settings: Settings, spark: SparkSession) -> None:
    """Start from an empty lake. For tests that write to shared tables."""
    reset_lake(settings, spark)


@pytest.fixture
def archive(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """A local stand-in for data.gharchive.org: ``(base_url, served_directory)``."""
    served = tmp_path / "archive"
    served.mkdir()
    with serve_directory(served) as base_url:
        yield base_url, served


@pytest.fixture(scope="session")
def duckdb_iceberg(settings: Settings) -> None:
    """Skip the tests that need DuckDB's Iceberg extension when it cannot be installed."""
    from strata import crosscheck

    try:
        crosscheck.connect(settings).close()
    except Exception as exc:  # no network on first use
        pytest.skip(f"DuckDB iceberg extension unavailable: {exc}")
