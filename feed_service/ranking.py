"""The feed's items and the scoring that orders them.

The ranking code holds no weight, half-life or page size of its own. It gets
them as ``FeedParams``, which the request handler reads from Traffical.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

from feed_service.parameters import FeedParams


@dataclass(frozen=True)
class Item:
    id: str
    title: str
    age_hours: int
    likes: int


CATALOGUE: tuple[Item, ...] = (
    Item("item-01", "Sourdough starter, day one", age_hours=2, likes=14),
    Item("item-02", "A week of cycling to work", age_hours=5, likes=230),
    Item("item-03", "Repairing a wobbly chair", age_hours=9, likes=41),
    Item("item-04", "Night sky over the harbour", age_hours=12, likes=980),
    Item("item-05", "Tomato plants in October", age_hours=20, likes=77),
    Item("item-06", "The quietest train route", age_hours=26, likes=412),
    Item("item-07", "Notes on sharpening knives", age_hours=31, likes=58),
    Item("item-08", "First snow in the valley", age_hours=40, likes=1540),
    Item("item-09", "A small bookshelf from scrap wood", age_hours=52, likes=305),
    Item("item-10", "Coffee without a grinder", age_hours=70, likes=19),
    Item("item-11", "Learning to juggle at forty", age_hours=95, likes=660),
    Item("item-12", "Twelve months of bread", age_hours=120, likes=2210),
)


def rank(items: Sequence[Item], params: FeedParams) -> list[Item]:
    """The first ``page_size`` items, best score first.

    An item's score is ``recency_weight * recency + popularity_weight *
    popularity``. Both parts are between 0 and 1:

    - recency halves every ``recency_half_life_hours`` of age
    - popularity is the logarithm of the likes, relative to the most liked item

    With a recency weight of 1 and a popularity weight of 0 the order is
    newest first. Items with the same score keep that order.
    """
    most_liked = max((item.likes for item in items), default=0)

    def score(item: Item) -> float:
        recency = math.pow(0.5, item.age_hours / params.recency_half_life_hours)
        popularity = math.log1p(item.likes) / math.log1p(most_liked) if most_liked else 0.0
        return params.recency_weight * recency + params.popularity_weight * popularity

    ranked = sorted(items, key=lambda item: (-score(item), item.age_hours, item.id))
    return ranked[: params.page_size]
