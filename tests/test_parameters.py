"""The parameter definitions: in code, in config-as-code and in the bundles."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import pytest
import yaml

from feed_service.parameters import (
    FEED_DEFAULTS,
    PAGE_SIZE,
    PARAMETERS,
    POPULARITY_WEIGHT,
    FeedParams,
)
from feed_service.ranking import CATALOGUE, rank
from tests.conftest import BUNDLES, DEFAULTS_BUNDLE

CONFIG_FILE = Path(__file__).resolve().parents[1] / ".traffical" / "config.yaml"
BUNDLE_FILES = sorted(BUNDLES.glob("*.json"))


def config_parameters() -> dict[str, dict[str, Any]]:
    """The parameters of ``.traffical/config.yaml`` by their full key."""
    config = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))
    found: dict[str, dict[str, Any]] = dict(config.get("parameters") or {})
    for namespace, content in (config.get("namespaces") or {}).items():
        for local_key, definition in content["parameters"].items():
            found[f"{namespace}.{local_key}"] = definition
    return found


def test_config_as_code_and_the_code_define_the_same_parameters() -> None:
    defined = config_parameters()

    assert set(defined) == {parameter.key for parameter in PARAMETERS}
    for parameter in PARAMETERS:
        definition = defined[parameter.key]
        assert definition["type"] == "number"
        assert definition["default"] == parameter.default
        assert definition["constraints"] == {"min": parameter.minimum, "max": parameter.maximum}
        assert definition["description"]


def test_the_first_bundle_has_the_code_defaults() -> None:
    bundle = json.loads(DEFAULTS_BUNDLE.read_text(encoding="utf-8"))

    assert {p["key"]: p["default"] for p in bundle["parameters"]} == FEED_DEFAULTS
    assert all(layer["policies"] == [] for layer in bundle["layers"])


@pytest.mark.parametrize("bundle_file", BUNDLE_FILES, ids=lambda path: path.name)
def test_every_bundle_value_is_one_this_build_accepts(bundle_file: Path) -> None:
    """No bundle serves a key the code does not read or a value outside its range."""
    bundle = json.loads(bundle_file.read_text(encoding="utf-8"))
    by_key = {parameter.key: parameter for parameter in PARAMETERS}

    served: list[tuple[str, Any]] = [(p["key"], p["default"]) for p in bundle["parameters"]]
    for layer in bundle["layers"]:
        for policy in layer["policies"]:
            assert policy["key"]
            for allocation in policy["allocations"]:
                assert allocation["key"]
                served.extend(allocation["overrides"].items())

    for key, value in served:
        parameter = by_key[key]
        assert parameter.minimum <= value <= parameter.maximum


def test_the_defaults_rank_newest_first() -> None:
    """The defaults are the feed as it was before it had parameters."""
    params = FeedParams.from_assignments(FEED_DEFAULTS)

    ranked = rank(CATALOGUE, params)

    assert [item.id for item in ranked] == [
        item.id for item in sorted(CATALOGUE, key=lambda item: item.age_hours)[:10]
    ]


def test_a_popularity_weight_moves_liked_items_up() -> None:
    params = FeedParams(
        recency_weight=0.0, popularity_weight=1.0, recency_half_life_hours=24, page_size=3
    )

    assert [item.likes for item in rank(CATALOGUE, params)] == [2210, 1540, 980]


@pytest.mark.parametrize("unusable", [None, "0.5", True, math.nan, math.inf, [0.5]])
def test_a_value_that_is_not_a_number_falls_back_to_the_default(unusable: Any) -> None:
    assert POPULARITY_WEIGHT.read({POPULARITY_WEIGHT.key: unusable}) == POPULARITY_WEIGHT.default
    assert POPULARITY_WEIGHT.read({}) == POPULARITY_WEIGHT.default


def test_a_number_outside_the_range_is_moved_to_the_nearest_limit() -> None:
    assert POPULARITY_WEIGHT.read({POPULARITY_WEIGHT.key: 7}) == 1.0
    assert POPULARITY_WEIGHT.read({POPULARITY_WEIGHT.key: -1}) == 0.0
    assert FeedParams.from_assignments({PAGE_SIZE.key: 500}).page_size == 50
    assert FeedParams.from_assignments({PAGE_SIZE.key: 0}).page_size == 1
    assert FeedParams.from_assignments({PAGE_SIZE.key: 12.9}).page_size == 12
