"""HTTP access to the source: URLs, retries, integrity, downloads."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
from pathlib import Path

import httpx
import pytest

from strata import source
from strata.config import Settings

from .conftest import write_gz

DAY = dt.date(2025, 9, 5)


def test_hour_is_not_zero_padded() -> None:
    assert (
        source.hour_url("https://data.gharchive.org", DAY, 7)
        == "https://data.gharchive.org/2025-09-05-7.json.gz"
    )
    assert source.hour_url("https://data.gharchive.org/", DAY, 23).endswith(
        "/2025-09-05-23.json.gz"
    )
    with pytest.raises(ValueError):
        source.hour_url("https://data.gharchive.org", DAY, 24)


def test_bronze_key_layout() -> None:
    assert (
        source.bronze_key("bronze/gharchive", DAY, 7) == "bronze/gharchive/dt=2025-09-05/7.json.gz"
    )


def test_count_lines(tmp_path: Path) -> None:
    assert source.count_lines(write_gz(tmp_path / "a.gz", ["x", "y", "z"])) == 3
    assert source.count_lines(write_gz(tmp_path / "b.gz", [])) == 0
    assert source.count_lines(write_gz(tmp_path / "c.gz", ["x", "", "z"])) == 3  # blank lines count
    unterminated = tmp_path / "d.gz"
    with gzip.open(unterminated, "wb") as fh:
        fh.write(b"x\ny")
    assert source.count_lines(unterminated) == 2


def test_md5_is_read_from_a_gcs_style_etag() -> None:
    digest = "c96f0a135a6bb899d42412751580df8b"
    assert source._md5_from_etag(f'"{digest}"') == digest
    assert source._md5_from_etag(f'W/"{digest}"') == digest
    assert source._md5_from_etag('"abc-12"') is None  # multipart style, not an MD5
    assert source._md5_from_etag(None) is None


def _status_error(code: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "http://example.invalid/x")
    return httpx.HTTPStatusError(
        "boom", request=request, response=httpx.Response(code, request=request)
    )


def test_transient_errors_are_retried_with_backoff() -> None:
    calls, sleeps = [], []

    def flaky() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise _status_error(503)
        return "ok"

    assert source.with_retries(flaky, sleep=sleeps.append) == "ok"
    assert len(calls) == 3
    assert len(sleeps) == 2 and sleeps[0] < sleeps[1], "the wait grows between attempts"


def test_permanent_errors_are_not_retried() -> None:
    calls = []

    def forbidden() -> None:
        calls.append(1)
        raise _status_error(403)

    with pytest.raises(httpx.HTTPStatusError):
        source.with_retries(forbidden, sleep=lambda _: None)
    assert len(calls) == 1


def test_retries_give_up() -> None:
    calls = []

    def down() -> None:
        calls.append(1)
        raise httpx.ConnectError("no route")

    with pytest.raises(httpx.ConnectError):
        source.with_retries(down, sleep=lambda _: None)
    assert len(calls) == source.MAX_ATTEMPTS


def test_concurrency_is_capped_at_eight(settings: Settings) -> None:
    assert source.MAX_CONCURRENCY == 8
    assert settings.http_concurrency <= source.MAX_CONCURRENCY


def test_probe_and_download(settings: Settings, archive: tuple[str, Path], tmp_path: Path) -> None:
    base_url, served = archive
    lines = ['{"id": "1"}', '{"id": "2"}', ""]
    published = write_gz(served / "2025-09-05-7.json.gz", lines)
    cfg = settings.with_overrides(gharchive_base_url=base_url)

    present, absent = source.probe_hours(cfg, [(DAY, 7), (DAY, 8)])
    assert (present.http_status, present.file_bytes) == (200, published.stat().st_size)
    assert present.hour_ts == dt.datetime(2025, 9, 5, 7, tzinfo=dt.UTC)
    assert present.available and not absent.available
    assert (absent.http_status, absent.file_bytes) == (404, None)

    target = tmp_path / "work" / "7.json.gz"
    got, missing = source.download_hours(
        cfg, [(DAY, 7, target), (DAY, 8, tmp_path / "work" / "8.json.gz")]
    )
    assert got.status == "complete" and got.path == target
    assert target.read_bytes() == published.read_bytes()
    assert got.size == published.stat().st_size
    assert got.sha256 == hashlib.sha256(published.read_bytes()).hexdigest()
    assert got.line_count == 3
    assert missing.status == "missing" and missing.path is None
    assert not (tmp_path / "work" / "8.json.gz").exists()
    assert list(target.parent.glob("*.part")) == [], "no partial file is left behind"


def test_user_agent_is_descriptive_and_generic(settings: Settings) -> None:
    with source.make_client(settings) as client:
        agent = client.headers["user-agent"]
    assert agent.startswith("strata-lakehouse/")
    assert "@" not in agent, "no contact details in the User-Agent"
