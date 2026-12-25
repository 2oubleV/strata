"""Run context shared by every task: settings, run id, lazy Spark session."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field

from pyspark.sql import SparkSession

from strata import tables
from strata.config import Settings
from strata.spark import build_spark
from strata.storage import ObjectStore

# Warehouses whose tables were already created by this process.
_INITIALISED: set[str] = set()


def new_run_id(prefix: str = "manual") -> str:
    return f"{prefix}__{dt.datetime.now(dt.UTC):%Y-%m-%dT%H:%M:%SZ}"


@dataclass
class RunContext:
    settings: Settings
    run_id: str = field(default_factory=new_run_id)
    _spark: SparkSession | None = field(default=None, repr=False)
    _store: ObjectStore | None = field(default=None, repr=False)

    @classmethod
    def from_env(cls, run_id: str | None = None) -> RunContext:
        return cls(settings=Settings.from_env(), run_id=run_id or new_run_id())

    @property
    def spark(self) -> SparkSession:
        """Spark session with all tables created. Built on first use."""
        if self._spark is None:
            self.store.ensure_root()
            self._spark = build_spark(self.settings)
        key = f"{self.settings.catalog_type}:{self.settings.warehouse}"
        if key not in _INITIALISED:
            tables.create_all(self._spark)
            _INITIALISED.add(key)
        return self._spark

    @property
    def store(self) -> ObjectStore:
        if self._store is None:
            self._store = ObjectStore.from_settings(self.settings)
        return self._store
