"""The feed's items and the ranking variants an experiment can choose between."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass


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

Ranker = Callable[[Sequence[Item]], list[Item]]


def by_recency(items: Sequence[Item]) -> list[Item]:
    return sorted(items, key=lambda item: item.age_hours)


def by_popularity(items: Sequence[Item]) -> list[Item]:
    return sorted(items, key=lambda item: item.likes, reverse=True)


RANKERS: dict[str, Ranker] = {
    "recency": by_recency,
    "popularity": by_popularity,
}

DEFAULT_RANKING = "recency"
DEFAULT_PAGE_SIZE = 10
MAX_PAGE_SIZE = 50


def rank(ranking: str, page_size: int) -> list[Item]:
    return RANKERS[ranking](CATALOGUE)[:page_size]
