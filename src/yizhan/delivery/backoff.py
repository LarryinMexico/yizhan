"""How long to wait before the next attempt (contracts section 10).

OWNER: written by hand. Its tests are tests/unit/test_backoff.py.
"""

import random
from collections.abc import Sequence
from datetime import timedelta

DEFAULT_SCHEDULE: tuple[float, ...] = (10, 60, 300, 1800, 7200, 21600, 43200)


def next_delay(
    attempt_no: int,
    *,
    schedule: Sequence[float] = DEFAULT_SCHEDULE,
    jitter: float = 0.2,
    rng: random.Random | None = None,
) -> timedelta:
    """Delay to wait after failed attempt number `attempt_no` (1-based).

    Base delay is schedule[attempt_no - 1]. The result is the base multiplied by a factor
    drawn uniformly from [1 - jitter, 1 + jitter]. Raises ValueError if attempt_no < 1 or
    attempt_no > len(schedule).
    """
    raise NotImplementedError
