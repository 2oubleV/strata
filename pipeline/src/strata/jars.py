"""Pinned JVM dependencies for Spark.

Spark needs the Iceberg runtime on its classpath, and the AWS bundle when the
warehouse lives in an S3 compatible store. They are downloaded once from Maven
Central into ``pipeline/jars/`` and verified against a pinned SHA-256, so a
Spark session never resolves anything from the network at start up.

Run ``python -m strata.jars`` (or ``make setup``) to fetch them.
"""

from __future__ import annotations

import hashlib
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import httpx

MAVEN_CENTRAL = "https://repo1.maven.org/maven2"

# Supported pair, checked against https://iceberg.apache.org/multi-engine-support/
# on 2026-12-24: Iceberg 1.12.0 ships runtimes for Spark 3.5, 4.0 and 4.1.
SPARK_MINOR = "4.1"
SCALA_BINARY = "2.13"
ICEBERG_VERSION = "1.12.0"


@dataclass(frozen=True)
class Jar:
    group: str
    artifact: str
    version: str
    sha256: str

    @property
    def filename(self) -> str:
        return f"{self.artifact}-{self.version}.jar"

    @property
    def url(self) -> str:
        return (
            f"{MAVEN_CENTRAL}/{self.group.replace('.', '/')}/{self.artifact}/"
            f"{self.version}/{self.filename}"
        )


ICEBERG_SPARK_RUNTIME = Jar(
    group="org.apache.iceberg",
    artifact=f"iceberg-spark-runtime-{SPARK_MINOR}_{SCALA_BINARY}",
    version=ICEBERG_VERSION,
    sha256="3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82",
)
# AWS SDK v2 plus S3FileIO dependencies. Only needed with an S3 compatible warehouse.
ICEBERG_AWS_BUNDLE = Jar(
    group="org.apache.iceberg",
    artifact="iceberg-aws-bundle",
    version=ICEBERG_VERSION,
    sha256="dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957",
)


def jars_dir() -> Path:
    env = os.environ.get("STRATA_JARS_DIR")
    if env:
        return Path(env).expanduser().resolve()
    # pipeline/src/strata/jars.py -> pipeline/jars
    return Path(__file__).resolve().parents[2] / "jars"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_jar(jar: Jar, directory: Path | None = None) -> Path:
    """Return the local path of ``jar``, downloading and verifying it if needed."""
    directory = directory or jars_dir()
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / jar.filename
    if target.exists():
        if _sha256(target) == jar.sha256:
            return target
        target.unlink()

    partial = target.with_suffix(".jar.part")
    with (
        httpx.stream("GET", jar.url, follow_redirects=True, timeout=120.0) as response,
        partial.open("wb") as out,
    ):
        response.raise_for_status()
        for chunk in response.iter_bytes(1 << 20):
            out.write(chunk)
    actual = _sha256(partial)
    if actual != jar.sha256:
        partial.unlink()
        raise RuntimeError(f"Checksum mismatch for {jar.filename}: got {actual}")
    partial.replace(target)
    return target


def ensure_jars(*, with_aws: bool) -> list[Path]:
    jars = [ICEBERG_SPARK_RUNTIME, ICEBERG_AWS_BUNDLE] if with_aws else [ICEBERG_SPARK_RUNTIME]
    return [ensure_jar(jar) for jar in jars]


def main() -> int:
    for path in ensure_jars(with_aws=True):
        print(f"ok {path.name} ({path.stat().st_size / 1e6:.1f} MB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
