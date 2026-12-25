"""Check evaluation and enforcement rules."""

from __future__ import annotations

import pytest

from strata import dq


@pytest.mark.parametrize(
    ("observed", "comparison", "expected", "passed"),
    [
        (10, "eq", 10, True),
        (9, "eq", 10, False),
        (0.9, "gte", 0.8, True),
        (0.8, "gte", 0.8, True),
        (0.06, "gte", 0.8, False),
        (3.0, "lte", 15.0, True),
        (16.0, "lte", 15.0, False),
        (None, "eq", 0, False),  # a check that could not be measured does not pass
    ],
)
def test_evaluate(observed: float | None, comparison: str, expected: float, passed: bool) -> None:
    result = dq.evaluate("check", dq.WARNING, observed, comparison, expected, {"k": 1})
    assert result.passed is passed
    assert result.details == '{"k": 1}'


def test_unknown_comparison_is_rejected() -> None:
    with pytest.raises(ValueError):
        dq.evaluate("check", dq.CRITICAL, 1, "approximately", 1)


def test_only_critical_failures_stop_the_run() -> None:
    warning = dq.evaluate("completeness_vs_baseline", dq.WARNING, 0.06, "gte", 0.8)
    passing = dq.evaluate("event_id_unique", dq.CRITICAL, 0, "eq", 0)
    dq.enforce([warning, passing])  # a failed warning is recorded, nothing more

    failing = dq.evaluate("reconciliation", dq.CRITICAL, 99, "eq", 100)
    with pytest.raises(dq.DataQualityError, match="reconciliation"):
        dq.enforce([warning, passing, failing])
