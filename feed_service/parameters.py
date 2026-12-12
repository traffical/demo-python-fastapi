"""The feed's Traffical parameters: keys, defaults and the range this build accepts.

Every value the feed's behaviour depends on is a parameter here, not a
literal in the ranking code. The service reads them with one ``decide()``
call per request, and a new value, a test or a rollout of one is a change in
Traffical with no deploy of this service.

The same definitions are in ``.traffical/config.yaml``, which is what
Traffical enforces when someone edits a value. ``tests/test_parameters.py``
keeps the two files in step.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass

from traffical import Decision, ParameterValue


@dataclass(frozen=True)
class NumberParameter:
    """A number parameter: its key, the default this build holds and the accepted range."""

    key: str
    default: float
    minimum: float
    maximum: float

    def read(self, assignments: Mapping[str, ParameterValue]) -> float:
        """The resolved value, or the default when it is not a usable number.

        Traffical checks the range when a value is edited. This is the second
        check: config changes without a deploy, so a resolved value is input
        to validate like any other. A number outside the range is moved to
        the nearest limit.
        """
        value = assignments.get(self.key)
        if (
            isinstance(value, bool)
            or not isinstance(value, int | float)
            or not math.isfinite(value)
        ):
            return self.default
        return min(max(float(value), self.minimum), self.maximum)


# The defaults are the feed as it was before it read anything from Traffical:
# newest first, ten items. Adding the parameters changed nothing for any user.
RECENCY_WEIGHT = NumberParameter("feed.ranking.recency_weight", 1.0, 0.0, 1.0)
POPULARITY_WEIGHT = NumberParameter("feed.ranking.popularity_weight", 0.0, 0.0, 1.0)
RECENCY_HALF_LIFE_HOURS = NumberParameter("feed.ranking.recency_half_life_hours", 24, 1, 168)
PAGE_SIZE = NumberParameter("feed.page_size", 10, 1, 50)

PARAMETERS: tuple[NumberParameter, ...] = (
    RECENCY_WEIGHT,
    POPULARITY_WEIGHT,
    RECENCY_HALF_LIFE_HOURS,
    PAGE_SIZE,
)

# Passed to every decide() call. The service runs on these values when
# Traffical has nothing to say: no bundle yet, no matching policy, or an error
# the SDK contained.
FEED_DEFAULTS: dict[str, ParameterValue] = {
    parameter.key: parameter.default for parameter in PARAMETERS
}


@dataclass(frozen=True)
class FeedParams:
    """The parameter values of one request, checked and typed."""

    recency_weight: float
    popularity_weight: float
    recency_half_life_hours: float
    page_size: int

    @classmethod
    def from_decision(cls, decision: Decision) -> FeedParams:
        return cls.from_assignments(decision.assignments)

    @classmethod
    def from_assignments(cls, assignments: Mapping[str, ParameterValue]) -> FeedParams:
        return cls(
            recency_weight=RECENCY_WEIGHT.read(assignments),
            popularity_weight=POPULARITY_WEIGHT.read(assignments),
            recency_half_life_hours=RECENCY_HALF_LIFE_HOURS.read(assignments),
            page_size=int(PAGE_SIZE.read(assignments)),
        )
