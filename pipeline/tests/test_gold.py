"""Each gold aggregate on a small input whose answer is known by construction."""

from __future__ import annotations

import datetime as dt

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from strata import gold

from .conftest import event_row, utc, write_silver_day

DAY = dt.date(2030, 1, 1)
OTHER_DAY = dt.date(2030, 1, 2)


def at(hour: int, minute: int = 0) -> dt.datetime:
    return utc(2030, 1, 1, hour, minute)


def known_day() -> list[tuple]:
    """23 events on 2030-01-01. Counts are spelled out in the tests below."""
    rows: list[tuple] = []
    n = iter(range(1, 1000))

    def add(kind: str, when: dt.datetime, **kw: object) -> None:
        rows.append(event_row(f"e{next(n)}", when, type=kind, **kw))

    # a/one: 3 stars (one from a bot), 1 fork, 2 PRs opened, 2 pushes
    add("WatchEvent", at(0), repo_id=1, repo_name="a/one", actor_id=1, actor_login="ann")
    add("WatchEvent", at(0, 30), repo_id=1, repo_name="a/one", actor_id=2, actor_login="bob")
    add(
        "WatchEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=9,
        actor_login="x[bot]",
        is_bot=True,
    )
    add("ForkEvent", at(15), repo_id=1, repo_name="a/one", actor_id=2, actor_login="bob")
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=1,
        actor_login="ann",
        action="opened",
        pr_number=1,
        pr_merged=False,
    )
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=2,
        actor_login="bob",
        action="opened",
        pr_number=2,
        pr_merged=False,
    )
    add("PushEvent", at(23), repo_id=1, repo_name="a/one", actor_id=1, actor_login="ann")
    add("PushEvent", at(23, 59), repo_id=1, repo_name="a/one", actor_id=1, actor_login="ann")
    # b/two: 3 stars too (tie with a/one, broken by name), 1 PR opened by a bot
    for actor in (1, 2, 3):
        add(
            "WatchEvent",
            at(15),
            repo_id=2,
            repo_name="b/two",
            actor_id=actor,
            actor_login=f"u{actor}",
        )
    add(
        "PullRequestEvent",
        at(15),
        repo_id=2,
        repo_name="b/two",
        actor_id=9,
        actor_login="x[bot]",
        is_bot=True,
        action="opened",
        pr_number=7,
        pr_merged=False,
    )
    # c/three: 1 star
    add("WatchEvent", at(23), repo_id=3, repo_name="c/three", actor_id=3, actor_login="u3")
    # d/four: no star, 5 pushes: active but not ranked
    for _ in range(5):
        add("PushEvent", at(0), repo_id=4, repo_name="d/four", actor_id=4, actor_login="dan")
    # Pull request outcomes on a/one: 1 closed without merge, 2 merged the 2025 way
    # (closed + flag), 1 merged the 2026 way (action) by a bot, 1 labeled (ignored).
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=1,
        actor_login="ann",
        action="closed",
        pr_number=1,
        pr_merged=False,
    )
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=1,
        actor_login="ann",
        action="closed",
        pr_number=2,
        pr_merged=True,
    )
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=2,
        actor_login="bob",
        action="closed",
        pr_number=3,
        pr_merged=True,
    )
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=9,
        actor_login="x[bot]",
        is_bot=True,
        action="merged",
        pr_number=4,
        pr_merged=True,
    )
    add(
        "PullRequestEvent",
        at(15),
        repo_id=1,
        repo_name="a/one",
        actor_id=1,
        actor_login="ann",
        action="labeled",
        pr_number=5,
        pr_merged=False,
    )
    return rows


@pytest.fixture(scope="module")
def built(spark: SparkSession) -> dict[str, int]:
    rows = known_day()
    assert len(rows) == 23
    write_silver_day(spark, DAY, rows)
    # A neighbouring day that must not leak into the aggregates of DAY.
    write_silver_day(spark, OTHER_DAY, [event_row("other", utc(2030, 1, 2, 0), repo_name="a/one")])
    return gold.build_gold_day(spark, DAY)


def day_rows(spark: SparkSession, table: str, order: str | None = None) -> list[tuple]:
    """Rows of ``table`` for DAY without the day column, ordered (by every column if unset)."""
    frame = spark.table(table).filter(F.col("day") == F.lit(DAY)).drop("day")
    frame = frame.orderBy(*(order.split(",") if order else frame.columns))
    return [tuple(row) for row in frame.collect()]


def test_rows_written(built: dict[str, int]) -> None:
    assert built == {
        "gold.daily_activity": 6,
        "gold.hourly_heatmap": 3,
        "gold.top_repos_daily": 3,
        "gold.pr_flow": 2,
    }


def test_daily_activity(spark: SparkSession, built: dict[str, int]) -> None:
    # (event_type, is_bot, events, distinct_actors, distinct_repos)
    assert day_rows(spark, "gold.daily_activity", "event_type,is_bot") == [
        ("ForkEvent", False, 1, 1, 1),
        ("PullRequestEvent", False, 6, 2, 1),
        ("PullRequestEvent", True, 2, 1, 2),
        ("PushEvent", False, 7, 2, 2),
        ("WatchEvent", False, 6, 3, 3),
        ("WatchEvent", True, 1, 1, 1),
    ]


def test_hourly_heatmap(spark: SparkSession, built: dict[str, int]) -> None:
    assert day_rows(spark, "gold.hourly_heatmap", "hour_utc") == [(0, 7), (15, 13), (23, 3)]


def test_top_repos(spark: SparkSession, built: dict[str, int]) -> None:
    # (repo_name, stars, forks, prs_opened, pushes, rank): ties on stars go to the name.
    assert day_rows(spark, "gold.top_repos_daily", "rank") == [
        ("a/one", 3, 1, 2, 2, 1),
        ("b/two", 3, 0, 1, 0, 2),
        ("c/three", 1, 0, 0, 0, 3),
    ]


def test_pr_flow(spark: SparkSession, built: dict[str, int]) -> None:
    # (is_bot, prs_opened, prs_closed, prs_merged): closed means closed without merge.
    assert day_rows(spark, "gold.pr_flow", "is_bot") == [
        (False, 2, 1, 2),
        (True, 1, 0, 1),
    ]


def test_rebuilding_a_day_replaces_it(spark: SparkSession, built: dict[str, int]) -> None:
    before = {t: day_rows(spark, t) for t in gold.DAILY_QUERIES}
    assert gold.build_gold_day(spark, DAY) == built
    assert {t: day_rows(spark, t) for t in gold.DAILY_QUERIES} == before


def test_top_repos_is_capped_at_200(spark: SparkSession) -> None:
    day = dt.date(2030, 2, 1)
    stars = {f"org/repo-{repo:03d}": repo // 10 + 1 for repo in range(1, 206)}
    rows = [
        event_row(
            f"{name}-{star}", utc(2030, 2, 1, 12), repo_id=index, repo_name=name, actor_id=star
        )
        for index, (name, count) in enumerate(stars.items())
        for star in range(count)
    ]
    write_silver_day(spark, day, rows)
    gold.build_gold_day(spark, day)

    top = (
        spark.table("gold.top_repos_daily")
        .filter(F.col("day") == F.lit(day))
        .orderBy("rank")
        .select("repo_name", "stars")
        .collect()
    )
    # Most stars first, name as tie break, 200 rows out of 205 candidates.
    expected = sorted(stars.items(), key=lambda item: (-item[1], item[0]))[: gold.TOP_REPOS_LIMIT]
    assert len(top) == gold.TOP_REPOS_LIMIT == 200
    assert [tuple(row) for row in top] == expected
