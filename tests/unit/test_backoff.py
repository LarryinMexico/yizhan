"""Contracts section 10."""

import random

import pytest

from yizhan.delivery.backoff import DEFAULT_SCHEDULE, next_delay

pytestmark = [
    pytest.mark.unit,
    # OWNER: delete this marker when you start on backoff.py, so failures show as failures.
    pytest.mark.xfail(raises=NotImplementedError, reason="backoff.py is not written yet"),
]


def seconds(attempt_no: int, **options) -> float:
    return next_delay(attempt_no, **options).total_seconds()


def test_b1_schedule_without_jitter():
    assert [seconds(n, jitter=0) for n in range(1, 8)] == list(DEFAULT_SCHEDULE)


def test_b2_jitter_within_bounds():
    rng = random.Random(1)

    samples = [seconds(3, rng=rng) for _ in range(1000)]

    assert all(240 <= sample <= 360 for sample in samples)
    assert len(set(samples)) > 1


@pytest.mark.parametrize("attempt_no", [0, -1])
def test_b3_rejects_attempt_below_one(attempt_no: int):
    with pytest.raises(ValueError):
        next_delay(attempt_no)


def test_b4_rejects_attempt_beyond_schedule():
    with pytest.raises(ValueError):
        next_delay(8)


def test_b5_deterministic_with_seeded_rng():
    assert next_delay(2, rng=random.Random(42)) == next_delay(2, rng=random.Random(42))


def test_b6_custom_schedule():
    assert seconds(2, schedule=(1, 2), jitter=0) == 2
