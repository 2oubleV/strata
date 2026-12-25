"""Bot detection, quarantine and deduplication."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from strata import silver
from strata.schema import KNOWN_BOT_LOGINS

from .conftest import fixture_lines, write_gz

DAY = dt.date(2025, 9, 10)


def mutate(line: str, **changes: object) -> str:
    event = json.loads(line)
    event.update(changes)
    return json.dumps(event)


def parse_lines(spark: SparkSession, tmp_path: Path, lines: list[str], name: str = "15"):
    path = write_gz(tmp_path / f"dt={DAY.isoformat()}" / f"{name}.json.gz", lines)
    return silver.parse_events(silver.read_raw_lines(spark, [path]), DAY)


# --------------------------------------------------------------------------- #
# Bots
# --------------------------------------------------------------------------- #


def test_is_bot(spark: SparkSession) -> None:
    logins = [
        ("dependabot[bot]", True),
        ("github-actions[bot]", True),
        ("Copilot", True),  # known automation without the suffix
        ("regro-cf-autotick-bot", True),
        ("torvalds", False),
        ("robotics-fan", False),  # "bot" inside a name is not enough
        ("[bot]prefix", False),
        ("copilot", False),  # the list is case sensitive, like GitHub logins in events
    ]
    frame = spark.createDataFrame(logins, "login string, expected boolean")
    rows = frame.select(
        "login", "expected", silver.is_bot(F.col("login")).alias("actual")
    ).collect()
    assert [(r["login"], r["actual"]) for r in rows] == logins


def test_known_bot_list_is_small_and_explicit() -> None:
    assert 5 <= len(KNOWN_BOT_LOGINS) <= 30
    assert not any(login.endswith("[bot]") for login in KNOWN_BOT_LOGINS)


def test_bots_are_flagged_on_real_lines(spark: SparkSession, tmp_path: Path) -> None:
    lines = fixture_lines("2025-09")
    expected = sum(
        1
        for line in lines
        if json.loads(line)["actor"]["login"].endswith("[bot]")
        or json.loads(line)["actor"]["login"] in KNOWN_BOT_LOGINS
    )
    assert expected > 0
    assert parse_lines(spark, tmp_path, lines).filter("is_bot").count() == expected


# --------------------------------------------------------------------------- #
# Quarantine
# --------------------------------------------------------------------------- #


def test_bad_lines_are_quarantined_with_a_reason(spark: SparkSession, tmp_path: Path) -> None:
    good = fixture_lines("2025-09")[0]
    event = json.loads(good)
    without_id = json.dumps({k: v for k, v in event.items() if k != "id"})
    cases = [
        (good, None),
        ("", silver.REASON_EMPTY),
        ("   ", silver.REASON_EMPTY),
        (good[:200], silver.REASON_MALFORMED),  # truncated line
        ("not json at all", silver.REASON_MALFORMED),
        ("[1, 2, 3]", silver.REASON_SCHEMA),  # valid JSON, not an event object
        (mutate(good, actor={"id": "abc", "login": "x"}), silver.REASON_SCHEMA),
        (mutate(good, payload="oops"), silver.REASON_SCHEMA),
        (without_id, f"{silver.REASON_MISSING}:id"),
        (mutate(good, type=None), f"{silver.REASON_MISSING}:type"),
        (mutate(good, actor={"id": 1}), f"{silver.REASON_MISSING}:actor.login"),
        (mutate(good, repo=None), f"{silver.REASON_MISSING}:repo.id"),
        (mutate(good, created_at="yesterday"), silver.REASON_BAD_TIMESTAMP),
        (mutate(good, created_at="2025-09-11T00:00:00Z"), silver.REASON_OUTSIDE_DAY),
        (mutate(good, created_at="2025-09-09T23:59:59Z"), silver.REASON_OUTSIDE_DAY),
        (mutate(good, id="other", created_at="2025-09-10T23:59:59Z"), None),
    ]
    parsed = parse_lines(spark, tmp_path, [line for line, _ in cases])
    rows = parsed.collect()

    assert [r["reject_reason"] for r in rows] == [reason for _, reason in cases]
    for row, (line, reason) in zip(rows, cases, strict=True):
        if reason is None:
            assert row["raw_line"] is None
        else:
            assert row["raw_line"] == line, "the quarantine keeps the line exactly as received"

    quarantine = silver.rejected_events(parsed, DAY).collect()
    assert len(quarantine) == sum(1 for _, reason in cases if reason)
    assert {r["day"] for r in quarantine} == {DAY}
    assert {r["source_file"] for r in quarantine} == {f"dt={DAY.isoformat()}/15.json.gz"}
    assert silver.valid_events(parsed).count() == 2


def test_an_event_id_given_as_a_number_is_accepted(spark: SparkSession, tmp_path: Path) -> None:
    """Ids are strings in the API; a bare number still identifies the event."""
    line = mutate(fixture_lines("2025-09")[0], id=12345)
    row = parse_lines(spark, tmp_path, [line]).first()
    assert row["reject_reason"] is None
    assert row["event_id"] == "12345"


# --------------------------------------------------------------------------- #
# Deduplication
# --------------------------------------------------------------------------- #


def test_dedup_keeps_one_row_per_event_id(spark: SparkSession, tmp_path: Path) -> None:
    lines = fixture_lines("2025-09")[:20]
    first = write_gz(tmp_path / f"dt={DAY.isoformat()}" / "15.json.gz", lines + lines[:5])
    second = write_gz(tmp_path / f"dt={DAY.isoformat()}" / "16.json.gz", lines[3:9])
    parsed = silver.parse_events(silver.read_raw_lines(spark, [first, second]), DAY)

    valid = silver.valid_events(parsed)
    deduped = silver.deduplicate(valid)

    assert valid.count() == 20 + 5 + 6
    assert deduped.count() == 20
    assert deduped.select("event_id").distinct().count() == 20
    assert {r["event_id"] for r in deduped.collect()} == {json.loads(x)["id"] for x in lines}


def test_dedup_is_deterministic_when_copies_differ(spark: SparkSession, tmp_path: Path) -> None:
    """Same id, different content: the earliest created_at wins, on every run."""
    base = fixture_lines("2025-09")[0]
    early = mutate(base, created_at="2025-09-10T15:00:01Z", actor={"id": 1, "login": "early"})
    late = mutate(base, created_at="2025-09-10T15:30:00Z", actor={"id": 2, "login": "late"})

    for order in ([early, late], [late, early]):
        folder = tmp_path / ("a" if order[0] is early else "b")
        winners = silver.deduplicate(
            silver.valid_events(parse_lines(spark, folder, order))
        ).collect()
        assert [w["actor_login"] for w in winners] == ["early"]
