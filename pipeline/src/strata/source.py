"""GH Archive HTTP access: size probes (HEAD) and downloads.

Politeness rules, all enforced here: at most 8 concurrent requests, retries
with exponential backoff, a descriptive User-Agent without personal details.
Downloaded bytes are data, never code: files are only ever decompressed and
parsed as JSON.
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import random
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

from strata.config import Settings

MAX_CONCURRENCY = 8
MAX_ATTEMPTS = 5
_RETRY_STATUS = {408, 425, 429, 500, 502, 503, 504}
_CHUNK = 1 << 20


def hour_url(base_url: str, day: dt.date, hour: int) -> str:
    """URL of an hourly file. The hour is not zero padded."""
    if not 0 <= hour <= 23:
        raise ValueError(f"hour must be in 0..23, got {hour}")
    return f"{base_url.rstrip('/')}/{day.isoformat()}-{hour}.json.gz"


def bronze_key(prefix: str, day: dt.date, hour: int) -> str:
    return f"{prefix}/dt={day.isoformat()}/{hour}.json.gz"


def hour_start(day: dt.date, hour: int) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hour, tzinfo=dt.UTC)


@dataclass(frozen=True)
class Probe:
    """Result of a HEAD request on one hourly file."""

    hour_ts: dt.datetime
    url: str
    http_status: int
    file_bytes: int | None
    etag: str | None
    last_modified: dt.datetime | None
    probed_at: dt.datetime

    @property
    def available(self) -> bool:
        return self.http_status == 200


@dataclass(frozen=True)
class Download:
    """Result of fetching one hourly file to local disk."""

    day: dt.date
    hour: int
    url: str
    status: str  # "complete" or "missing"
    path: Path | None = None
    size: int | None = None
    sha256: str | None = None
    etag: str | None = None
    line_count: int | None = None
    downloaded_at: dt.datetime | None = None


class IntegrityError(RuntimeError):
    """The downloaded bytes do not match what the server announced."""


def make_client(settings: Settings) -> httpx.Client:
    return httpx.Client(
        headers={
            "User-Agent": settings.user_agent,
            # The files are already gzip: ask for the stored bytes, so that
            # Content-Length is the real file size.
            "Accept-Encoding": "identity",
        },
        timeout=httpx.Timeout(60.0, connect=15.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=MAX_CONCURRENCY),
    )


def with_retries[T](action: Callable[[], T], *, sleep: Callable[[float], None] = time.sleep) -> T:
    """Run ``action``, retrying transient HTTP failures with backoff and jitter."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return action()
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code not in _RETRY_STATUS or attempt == MAX_ATTEMPTS:
                raise
        except (httpx.TransportError, IntegrityError):
            if attempt == MAX_ATTEMPTS:
                raise
        sleep(min(30.0, 2.0 ** (attempt - 1)) + random.uniform(0, 0.5))
    raise AssertionError("unreachable")


def _parse_http_date(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    try:
        return parsedate_to_datetime(value).astimezone(dt.UTC)
    except (TypeError, ValueError):
        return None


def _md5_from_etag(etag: str | None) -> str | None:
    """GCS uses the hex MD5 of the object as ETag for non composite objects."""
    if not etag:
        return None
    candidate = etag.strip().removeprefix("W/").strip('"').lower()
    if len(candidate) == 32 and all(c in "0123456789abcdef" for c in candidate):
        return candidate
    return None


def probe_hour(client: httpx.Client, base_url: str, day: dt.date, hour: int) -> Probe:
    url = hour_url(base_url, day, hour)

    def head() -> httpx.Response:
        response = client.head(url)
        if response.status_code not in (200, 404):
            response.raise_for_status()
        return response

    response = with_retries(head)
    size = response.headers.get("content-length") if response.status_code == 200 else None
    return Probe(
        hour_ts=hour_start(day, hour),
        url=url,
        http_status=response.status_code,
        file_bytes=int(size) if size is not None else None,
        etag=response.headers.get("etag"),
        last_modified=_parse_http_date(response.headers.get("last-modified")),
        probed_at=dt.datetime.now(dt.UTC),
    )


def _map_bounded[T](settings: Settings, fn: Callable[..., T], items: Iterable[tuple]) -> list[T]:
    workers = max(1, min(MAX_CONCURRENCY, settings.http_concurrency))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(lambda args: fn(*args), items))


def probe_hours(settings: Settings, hours: Iterable[tuple[dt.date, int]]) -> list[Probe]:
    """HEAD every ``(day, hour)`` with bounded concurrency. Order is preserved."""
    with make_client(settings) as client:
        return _map_bounded(
            settings,
            probe_hour,
            [(client, settings.gharchive_base_url, day, hour) for day, hour in hours],
        )


def count_lines(path: Path) -> int:
    """Number of lines in a gzip file, streamed (a final line without newline counts)."""
    newlines = 0
    last = b"\n"
    with gzip.open(path, "rb") as fh:
        while chunk := fh.read(_CHUNK):
            newlines += chunk.count(b"\n")
            last = chunk[-1:]
    return newlines if last == b"\n" else newlines + 1


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def download_hour(
    client: httpx.Client, base_url: str, day: dt.date, hour: int, target: Path
) -> Download:
    """Fetch one hourly file to ``target`` and verify it.

    The file is written to a temporary name and renamed once its size matches
    Content-Length and, when the ETag is an MD5, its checksum matches too.
    A 404 is a normal outcome (GH Archive has gaps) and returns ``missing``.
    """
    url = hour_url(base_url, day, hour)
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")

    def fetch() -> Download:
        sha, md5, size = hashlib.sha256(), hashlib.md5(usedforsecurity=False), 0
        with client.stream("GET", url) as response:
            if response.status_code == 404:
                return Download(day=day, hour=hour, url=url, status="missing")
            response.raise_for_status()
            with partial.open("wb") as out:
                for chunk in response.iter_raw(_CHUNK):
                    out.write(chunk)
                    sha.update(chunk)
                    md5.update(chunk)
                    size += len(chunk)
            announced = response.headers.get("content-length")
            etag = response.headers.get("etag")
        if announced is not None and int(announced) != size:
            raise IntegrityError(f"{url}: got {size} bytes, expected {announced}")
        expected_md5 = _md5_from_etag(etag)
        if expected_md5 is not None and expected_md5 != md5.hexdigest():
            raise IntegrityError(f"{url}: MD5 does not match the ETag")
        partial.replace(target)
        return Download(
            day=day,
            hour=hour,
            url=url,
            status="complete",
            path=target,
            size=size,
            sha256=sha.hexdigest(),
            etag=etag,
            line_count=count_lines(target),
            downloaded_at=dt.datetime.now(dt.UTC),
        )

    try:
        return with_retries(fetch)
    finally:
        partial.unlink(missing_ok=True)


def download_hours(settings: Settings, jobs: Iterable[tuple[dt.date, int, Path]]) -> list[Download]:
    """Download several hourly files with bounded concurrency. Order is preserved."""
    with make_client(settings) as client:
        return _map_bounded(
            settings,
            download_hour,
            [(client, settings.gharchive_base_url, day, hour, path) for day, hour, path in jobs],
        )
