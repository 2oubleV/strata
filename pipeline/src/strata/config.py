"""Runtime configuration.

Everything environment specific lives here. The same code runs against three
targets, selected with ``STRATA_ENV``:

``local``
    MinIO (S3 API) plus an Iceberg REST catalog, both from ``infra/docker-compose.yml``.
``r2``
    Cloudflare R2 plus R2 Data Catalog (Iceberg REST). Written and documented,
    not executed yet (no account).
``fs``
    Plain local filesystem: Iceberg Hadoop catalog and a directory as object
    store. Needs no Docker. This is what the unit tests use.
"""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass, replace
from pathlib import Path

CATALOG = "strata"

# Reference window of the project (the 30 day backfill the owner runs later).
REFERENCE_WINDOW = ("2025-08-01", "2025-08-30")

# Source health: default sampling range and the period used as the healthy baseline.
SOURCE_HEALTH_START = "2024-01-01"
SOURCE_HEALTH_SAMPLE_HOUR = 15
BASELINE_START = "2025-01-01"
BASELINE_END = "2025-09-30"
# An hour of day gets a baseline only from this many healthy files: a median of
# one or two files (hours probed only because a day was ingested) means nothing.
MIN_BASELINE_SAMPLES = 30

# A day is flagged incomplete when its bytes fall below this share of the baseline.
COMPLETENESS_WARN_RATIO = 0.8

# Order of the daily run. The CLI (``run-day``) and the Airflow DAG both follow it.
TASK_ORDER = (
    "discover",
    "ingest_bronze",
    "bronze_to_silver",
    "dq_silver",
    "build_gold",
    "dq_gold",
    "export_serving",
    "retention",
)

_LOCAL_ACCESS_KEY = "strata-local"
# Throwaway value for a MinIO that only listens on 127.0.0.1. Not a secret.
_LOCAL_SECRET_KEY = "strata-local-only"


def as_date(value: dt.date) -> dt.date:
    """``value`` as a plain ``datetime.date``.

    Airflow hands out pendulum dates. They subclass ``datetime.date``, but
    PySpark's type verifier only accepts the exact class.
    """
    return dt.date(value.year, value.month, value.day)


def repo_root() -> Path:
    """Repository root: ``STRATA_HOME`` if set, else derived from this file."""
    env = os.environ.get("STRATA_HOME")
    if env:
        return Path(env).expanduser().resolve()
    here = Path(__file__).resolve()
    # pipeline/src/strata/config.py -> repository root is three levels above src.
    candidate = here.parents[3]
    if (candidate / "pipeline").is_dir():
        return candidate
    return Path.cwd()


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    env: str
    # Iceberg catalog
    catalog_type: str  # "rest" or "hadoop"
    warehouse: str
    catalog_uri: str | None = None
    catalog_token: str | None = None
    # Object store (S3 API). ``None`` endpoint with catalog_type "hadoop" means local files.
    s3_endpoint: str | None = None
    s3_access_key_id: str | None = None
    s3_secret_access_key: str | None = None
    s3_region: str = "us-east-1"
    bucket: str = "strata"
    bronze_prefix: str = "bronze/gharchive"
    # Local directories
    data_dir: Path = Path("data")
    exports_dir: Path = Path("exports")
    duckdb_extensions: Path | None = None  # default: <data_dir>/duckdb_extensions
    # Behaviour
    storage_budget_gb: float = 8.0
    snapshot_retention_hours: int = 24
    keep_downloads: bool = True
    http_concurrency: int = 8
    user_agent: str = "strata-lakehouse/0.1 (batch pipeline; python-httpx)"
    gharchive_base_url: str = "https://data.gharchive.org"
    # Spark (host, local mode)
    spark_master: str = "local[4]"
    spark_driver_memory: str = "3g"
    spark_shuffle_partitions: int = 8

    @property
    def is_object_store_s3(self) -> bool:
        return self.s3_endpoint is not None

    @property
    def work_dir(self) -> Path:
        """Local copies of raw files: download target and Spark read path."""
        return self.data_dir / "work" / "gharchive"

    @property
    def spark_local_dir(self) -> Path:
        return self.data_dir / "spark-tmp"

    @property
    def duckdb_extension_dir(self) -> Path:
        """Where DuckDB installs its extensions (inside the project, not in ~/.duckdb)."""
        return self.duckdb_extensions or self.data_dir / "duckdb_extensions"

    @property
    def local_object_root(self) -> Path:
        """Directory that plays the bucket when there is no S3 endpoint."""
        return self.data_dir / "objects" / self.bucket

    def with_overrides(self, **changes: object) -> Settings:
        return replace(self, **changes)

    @classmethod
    def for_filesystem(cls, root: Path, **overrides: object) -> Settings:
        """Docker free configuration rooted at ``root`` (tests, smoke runs)."""
        root = Path(root).resolve()
        base = cls(
            env="fs",
            catalog_type="hadoop",
            warehouse=str(root / "warehouse"),
            data_dir=root / "data",
            exports_dir=root / "exports",
        )
        return replace(base, **overrides) if overrides else base

    @classmethod
    def from_env(cls) -> Settings:
        env = os.environ.get("STRATA_ENV", "local").strip().lower()
        root = repo_root()
        data_dir = Path(os.environ.get("STRATA_DATA_DIR", root / "data")).expanduser().resolve()
        exports_dir = Path(os.environ.get("STRATA_EXPORTS_DIR", root / "exports")).expanduser()
        common: dict[str, object] = {
            "data_dir": data_dir,
            "exports_dir": exports_dir.resolve(),
            "storage_budget_gb": float(os.environ.get("STRATA_STORAGE_BUDGET_GB", "8")),
            "snapshot_retention_hours": int(
                os.environ.get("STRATA_SNAPSHOT_RETENTION_HOURS", "24")
            ),
            "http_concurrency": min(8, int(os.environ.get("STRATA_HTTP_CONCURRENCY", "8"))),
            "spark_master": os.environ.get("STRATA_SPARK_MASTER", "local[4]"),
            "spark_driver_memory": os.environ.get("STRATA_SPARK_DRIVER_MEMORY", "3g"),
            "bucket": os.environ.get("STRATA_BUCKET", "strata"),
        }

        if env == "fs":
            # Everything under data/fs: warehouse, object store directory, work files.
            base = cls.for_filesystem(data_dir / "fs")
            return replace(
                base,
                **{**common, "data_dir": base.data_dir},
                keep_downloads=_env_bool("STRATA_KEEP_DOWNLOADS", True),
            )

        if env == "local":
            bucket = str(common["bucket"])
            return cls(
                env="local",
                catalog_type="rest",
                catalog_uri=os.environ.get("STRATA_CATALOG_URI", "http://127.0.0.1:9101"),
                warehouse=os.environ.get("STRATA_CATALOG_WAREHOUSE", f"s3://{bucket}/warehouse"),
                s3_endpoint=os.environ.get("STRATA_S3_ENDPOINT", "http://127.0.0.1:9100"),
                s3_access_key_id=os.environ.get("STRATA_S3_ACCESS_KEY_ID", _LOCAL_ACCESS_KEY),
                s3_secret_access_key=os.environ.get(
                    "STRATA_S3_SECRET_ACCESS_KEY", _LOCAL_SECRET_KEY
                ),
                s3_region=os.environ.get("STRATA_S3_REGION", "us-east-1"),
                keep_downloads=_env_bool("STRATA_KEEP_DOWNLOADS", True),
                **common,
            )

        if env == "r2":
            # See docs/DECISIONS.md, "Running against Cloudflare R2". All values are
            # required and come from the environment (GitHub Actions secrets).
            missing = [
                name
                for name in (
                    "STRATA_CATALOG_URI",
                    "STRATA_CATALOG_WAREHOUSE",
                    "STRATA_CATALOG_TOKEN",
                    "STRATA_S3_ENDPOINT",
                    "STRATA_S3_ACCESS_KEY_ID",
                    "STRATA_S3_SECRET_ACCESS_KEY",
                    "STRATA_BUCKET",
                )
                if not os.environ.get(name)
            ]
            if missing:
                raise RuntimeError(
                    "STRATA_ENV=r2 needs these environment variables: " + ", ".join(missing)
                )
            return cls(
                env="r2",
                catalog_type="rest",
                catalog_uri=os.environ["STRATA_CATALOG_URI"],
                warehouse=os.environ["STRATA_CATALOG_WAREHOUSE"],
                catalog_token=os.environ["STRATA_CATALOG_TOKEN"],
                s3_endpoint=os.environ["STRATA_S3_ENDPOINT"],
                s3_access_key_id=os.environ["STRATA_S3_ACCESS_KEY_ID"],
                s3_secret_access_key=os.environ["STRATA_S3_SECRET_ACCESS_KEY"],
                s3_region=os.environ.get("STRATA_S3_REGION", "auto"),
                # A CI runner is ephemeral: nothing to gain from keeping raw files.
                keep_downloads=_env_bool("STRATA_KEEP_DOWNLOADS", False),
                **common,
            )

        raise RuntimeError(f"Unknown STRATA_ENV {env!r}: expected local, r2 or fs")
