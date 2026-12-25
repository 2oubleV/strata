"""Schema parsing on real lines from the three payload generations.

Expected values are recomputed from the raw JSON with plain Python, so the
Spark transform is checked against an independent implementation.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter

import pytest
from pyspark.sql import SparkSession

from strata import silver
from strata.schema import KNOWN_EVENT_TYPES, SILVER_COLUMNS, SILVER_SCHEMA

from .conftest import FIXTURE_HOURS, FIXTURES, fixture_events

DAYS = {
    "2025-09": dt.date(2025, 9, 10),
    "2025-11": dt.date(2025, 11, 12),
    "2026-12": dt.date(2026, 12, 21),
}


def parse(spark: SparkSession, period: str):
    lines = silver.read_raw_lines(spark, [FIXTURES / FIXTURE_HOURS[period]])
    return silver.parse_events(lines, DAYS[period])


def expected_merged(event: dict) -> bool | None:
    if event["type"] != "PullRequestEvent":
        return None
    payload = event["payload"]
    if payload.get("action") == "merged":
        return True
    return payload.get("action") == "closed" and bool(payload["pull_request"].get("merged"))


@pytest.mark.parametrize("period", sorted(FIXTURE_HOURS))
def test_every_real_line_parses(spark: SparkSession, period: str) -> None:
    events = fixture_events(period)
    parsed = parse(spark, period)

    rows = parsed.collect()
    assert len(rows) == len(events)
    assert [r["reject_reason"] for r in rows] == [None] * len(events)
    assert all(r["raw_line"] is None for r in rows), "valid rows must not carry the raw line"
    assert Counter(r["type"] for r in rows) == Counter(e["type"] for e in events)
    assert {r["type"] for r in rows} <= KNOWN_EVENT_TYPES


@pytest.mark.parametrize("period", sorted(FIXTURE_HOURS))
def test_core_columns_match_the_source(spark: SparkSession, period: str) -> None:
    events = {e["id"]: e for e in fixture_events(period)}
    rows = {r["event_id"]: r for r in parse(spark, period).collect()}
    assert rows.keys() == events.keys()

    for event_id, event in events.items():
        row = rows[event_id]
        assert row["actor_id"] == event["actor"]["id"]
        assert row["actor_login"] == event["actor"]["login"]
        assert row["repo_id"] == event["repo"]["id"]
        assert row["repo_name"] == event["repo"]["name"]
        assert row["org_login"] == (event.get("org") or {}).get("login")
        assert row["action"] == event["payload"].get("action")
        assert row["pr_merged"] == expected_merged(event)
        # Collected timestamps are naive local time: compare instants.
        assert row["created_at"].astimezone(dt.UTC) == dt.datetime.fromisoformat(
            event["created_at"]
        )


def test_output_columns_and_types(spark: SparkSession) -> None:
    parsed = parse(spark, "2025-09")
    assert parsed.columns == [*SILVER_COLUMNS, "source_file", "reject_reason", "raw_line"]
    types = {f.name: f.dataType for f in parsed.schema.fields}
    for field in SILVER_SCHEMA.fields:
        assert types[field.name] == field.dataType, field.name


def test_push_sizes_exist_only_on_full_payloads(spark: SparkSession) -> None:
    """2025-09 pushes carry size and distinct_size, trimmed payloads do not."""
    full = {e["id"]: e for e in fixture_events("2025-09") if e["type"] == "PushEvent"}
    rows = [r for r in parse(spark, "2025-09").collect() if r["type"] == "PushEvent"]
    assert rows and len(rows) == len(full)
    for row in rows:
        payload = full[row["event_id"]]["payload"]
        assert row["push_size"] == payload["size"]
        assert row["push_distinct_size"] == payload["distinct_size"]
        assert row["ref"] == payload["ref"]

    trimmed = [r for r in parse(spark, "2025-11").collect() if r["type"] == "PushEvent"]
    assert trimmed, "the 2025-11 fixture must contain trimmed PushEvent payloads"
    assert all(r["push_size"] is None and r["push_distinct_size"] is None for r in trimmed)
    assert all(r["ref"] and r["ref"].startswith("refs/") for r in trimmed)


def test_merged_flag_covers_both_encodings(spark: SparkSession) -> None:
    """merged=true on a closed PR (2025) and action=merged (2026) both count, once."""
    old = [r for r in parse(spark, "2025-09").collect() if r["type"] == "PullRequestEvent"]
    by_action = Counter((r["action"], r["pr_merged"]) for r in old)
    assert by_action[("closed", True)] == 2
    assert by_action[("closed", False)] == 2
    # GitHub rendered these "opened" payloads after the merge: not a merge event.
    opened_with_flag = [
        e
        for e in fixture_events("2025-09")
        if e["type"] == "PullRequestEvent"
        and e["payload"]["action"] == "opened"
        and e["payload"]["pull_request"]["merged"]
    ]
    assert len(opened_with_flag) == 2
    assert by_action[("opened", True)] == 0

    new = [r for r in parse(spark, "2026-12").collect() if r["type"] == "PullRequestEvent"]
    by_action = Counter((r["action"], r["pr_merged"]) for r in new)
    assert by_action[("merged", True)] == 6
    assert by_action[("closed", False)] == 1
    assert by_action[("labeled", False)] == 5
    assert all(r["pr_merged"] is not None for r in new)


@pytest.mark.parametrize("period", sorted(FIXTURE_HOURS))
def test_typed_payload_extracts(spark: SparkSession, period: str) -> None:
    events = {e["id"]: e for e in fixture_events(period)}
    for row in parse(spark, period).collect():
        payload = events[row["event_id"]]["payload"]
        kind = row["type"]
        if kind == "PullRequestEvent":
            assert row["pr_number"] == payload["number"]
        elif kind in ("PullRequestReviewEvent", "PullRequestReviewCommentEvent"):
            assert row["pr_number"] == payload["pull_request"]["number"]
        else:
            assert row["pr_number"] is None
        if kind in ("IssuesEvent", "IssueCommentEvent"):
            assert row["issue_number"] == payload["issue"]["number"]
        else:
            assert row["issue_number"] is None
        if kind == "ReleaseEvent":
            assert row["release_tag"] == payload["release"]["tag_name"]
        else:
            assert row["release_tag"] is None
        if kind in ("CreateEvent", "DeleteEvent"):
            assert row["ref_type"] == payload["ref_type"]
            assert row["ref"] == payload["ref"]
        else:
            assert row["ref_type"] is None


def test_new_event_type_of_2026_is_read(spark: SparkSession) -> None:
    types = Counter(r["type"] for r in parse(spark, "2026-12").collect())
    assert types["DiscussionEvent"] == 6
    assert types["PushEvent"] == 0, "the late 2026 feed has no PushEvent at all"
