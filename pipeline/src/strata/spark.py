"""Spark session factory.

Spark runs on the host in local mode. The Iceberg catalog is always called
``strata`` and is the session default, so SQL refers to tables as
``silver.events`` or ``gold.daily_activity`` whatever the environment.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from strata.config import CATALOG, Settings
from strata.jars import ensure_jars


def spark_conf(settings: Settings) -> dict[str, str]:
    """Spark configuration for ``settings`` (pure: easy to inspect and test)."""
    prefix = f"spark.sql.catalog.{CATALOG}"
    conf = {
        "spark.master": settings.spark_master,
        "spark.driver.memory": settings.spark_driver_memory,
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        "spark.local.dir": str(settings.spark_local_dir),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": str(settings.spark_shuffle_partitions),
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.defaultCatalog": CATALOG,
    }

    if settings.catalog_type == "hadoop":
        conf[f"{prefix}.type"] = "hadoop"
        conf[f"{prefix}.warehouse"] = settings.warehouse
        return conf

    if settings.catalog_type != "rest":
        raise ValueError(f"Unsupported catalog type {settings.catalog_type!r}")

    conf[f"{prefix}.type"] = "rest"
    conf[f"{prefix}.uri"] = str(settings.catalog_uri)
    conf[f"{prefix}.warehouse"] = settings.warehouse
    conf[f"{prefix}.io-impl"] = "org.apache.iceberg.aws.s3.S3FileIO"

    if settings.env == "r2":
        # R2 Data Catalog: bearer token for the catalog, storage credentials vended
        # per table by the catalog. Settings taken from Cloudflare's PySpark example.
        conf[f"{prefix}.token"] = str(settings.catalog_token)
        conf[f"{prefix}.header.X-Iceberg-Access-Delegation"] = "vended-credentials"
        conf[f"{prefix}.s3.remote-signing-enabled"] = "false"
    else:
        # MinIO: static keys, explicit endpoint, path style addressing.
        conf[f"{prefix}.s3.endpoint"] = str(settings.s3_endpoint)
        conf[f"{prefix}.s3.path-style-access"] = "true"
        conf[f"{prefix}.s3.access-key-id"] = str(settings.s3_access_key_id)
        conf[f"{prefix}.s3.secret-access-key"] = str(settings.s3_secret_access_key)
        conf[f"{prefix}.client.region"] = settings.s3_region
    return conf


def build_spark(settings: Settings, app_name: str = "strata") -> SparkSession:
    """Create (or reuse) the Spark session for ``settings``."""
    # One JVM per process: a second call (another task of the same Airflow run
    # executed in process, for instance) reuses the running session.
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    jars = ensure_jars(with_aws=settings.catalog_type == "rest")
    settings.spark_local_dir.mkdir(parents=True, exist_ok=True)

    builder = SparkSession.builder.appName(app_name)
    builder = builder.config("spark.jars", ",".join(str(jar) for jar in jars))
    for key, value in spark_conf(settings).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
