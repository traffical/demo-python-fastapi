"""The /feed endpoint: the same code under every bundle in ``bundles/``."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from demo_tools.fake_collector import FakeCollector
from feed_service.parameters import FEED_DEFAULTS, FeedParams
from feed_service.ranking import CATALOGUE, rank
from tests.conftest import (
    AA_BUNDLE,
    DEFAULTS_BUNDLE,
    NEW_DEFAULT_BUNDLE,
    NEXT_TESTS_BUNDLE,
    ROLLOUT_BUNDLE,
    SettingsFactory,
    running_service,
    wait_until,
)

DEFAULT_VALUES = {
    "recency_weight": 1.0,
    "popularity_weight": 0.0,
    "recency_half_life_hours": 24.0,
    "page_size": 10,
}
BLEND_VALUES = {**DEFAULT_VALUES, "recency_weight": 0.6, "popularity_weight": 0.4}
BLEND_KEYS = {
    **FEED_DEFAULTS,
    "feed.ranking.recency_weight": 0.6,
    "feed.ranking.popularity_weight": 0.4,
}
NEWEST_FIRST = [item.id for item in sorted(CATALOGUE, key=lambda item: item.age_hours)]


def feeds(service: TestClient, users: int, platform: str | None = None) -> list[dict[str, Any]]:
    bodies = []
    for i in range(users):
        params = {"user_id": f"user-{i}"}
        if platform is not None:
            params["platform"] = platform
        response = service.get("/feed", params=params)
        assert response.status_code == 200
        bodies.append(response.json())
    return bodies


def item_ids(body: dict[str, Any]) -> list[str]:
    return [item["id"] for item in body["items"]]


def test_feed_runs_on_the_code_defaults_when_no_bundle_is_available(
    make_settings: SettingsFactory, collector: FakeCollector, tmp_path: Path
) -> None:
    settings = make_settings(bundle_file=tmp_path / "missing.json", ready_timeout_seconds=0.2)

    with running_service(settings) as service:
        bodies = feeds(service, 20)

    for body in bodies:
        assert body["reason"] == "no-bundle"
        assert body["parameters"] == DEFAULT_VALUES
        assert item_ids(body) == NEWEST_FIRST[:10]
    # Nobody was assigned to anything, so there is nothing to report.
    assert collector.messages == []


def test_parameters_without_a_policy_change_nothing(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """Step 1: the parameters exist in Traffical, at today's values."""
    with running_service(make_settings(bundle_file=DEFAULTS_BUNDLE)) as service:
        bodies = feeds(service, 50)

    assert {body["reason"] for body in bodies} == {"default"}
    assert all(body["parameters"] == DEFAULT_VALUES for body in bodies)
    assert all(item_ids(body) == NEWEST_FIRST[:10] for body in bodies)
    assert collector.messages == []


def test_an_ab_test_serves_two_sets_of_values(make_settings: SettingsFactory) -> None:
    """Step 3: half of the users get the blended ranking."""
    with running_service(make_settings()) as service:
        bodies = feeds(service, 50)

    assert all(body["reason"] == "resolved" for body in bodies)
    control = [body for body in bodies if body["parameters"] == DEFAULT_VALUES]
    blend = [body for body in bodies if body["parameters"] == BLEND_VALUES]
    assert control and blend and len(control) + len(blend) == len(bodies)

    blend_order = [item.id for item in rank(CATALOGUE, FeedParams.from_assignments(BLEND_KEYS))]
    assert all(item_ids(body) == NEWEST_FIRST[:10] for body in control)
    assert all(item_ids(body) == blend_order for body in blend)
    assert blend_order != NEWEST_FIRST[:10]


def test_the_same_user_always_gets_the_same_values(make_settings: SettingsFactory) -> None:
    with running_service(make_settings()) as service:
        seen = [service.get("/feed", params={"user_id": "user-42"}).json() for _ in range(5)]

    assert all(body["parameters"] == seen[0]["parameters"] for body in seen)


def test_feed_requires_a_user_id(make_settings: SettingsFactory) -> None:
    with running_service(make_settings()) as service:
        assert service.get("/feed").status_code == 422


def test_aa_policy_splits_units_evenly_and_changes_nothing(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """Step 2, and the check from the README's rollout guide."""
    users = 1000
    settings = make_settings(bundle_file=AA_BUNDLE)

    with running_service(settings) as service:
        bodies = feeds(service, users)
        # Every tenth user comes back once more: no new rows may follow.
        for i in range(0, users, 10):
            service.get("/feed", params={"user_id": f"user-{i}"})

    assert all(body["parameters"] == DEFAULT_VALUES for body in bodies)
    assert wait_until(lambda: len(collector.messages) == 2 * users)

    summary = collector.summary()
    assert summary["messages"] == 2 * users  # one decision and one exposure row per user
    assert summary["repeated_rows"] == 0
    assert summary["duplicate_message_ids"] == 0
    assert summary["units_in_several_allocations"] == 0
    exposure_shares = {
        line["allocation"]: line["share"]
        for line in summary["assignments"]
        if line["policy"] == "feed-ranking-aa" and line["type"] == "exposure"
    }
    assert set(exposure_shares) == {"a", "b"}
    # 1000 units at an expected 50 % each: three standard deviations are 4.7 points.
    assert all(abs(share - 0.5) < 0.05 for share in exposure_shares.values())


def test_a_rollout_serves_the_new_values_to_a_share_of_users(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """Step 4: a quarter of the users get the winner, the rest stay on the default."""
    users = 1000
    with running_service(make_settings(bundle_file=ROLLOUT_BUNDLE)) as service:
        bodies = feeds(service, users)

    rolled_out = [body for body in bodies if body["parameters"] == BLEND_VALUES]
    untouched = [body for body in bodies if body["parameters"] == DEFAULT_VALUES]
    assert len(rolled_out) + len(untouched) == users
    # 1000 units at an expected 25 %: three standard deviations are 4.1 points.
    assert abs(len(rolled_out) / users - 0.25) < 0.045
    assert {body["reason"] for body in untouched} == {"default"}
    # Only users inside the rollout were assigned to something.
    assert len({m["properties"]["unit_key"] for m in collector.messages}) == len(rolled_out)


def test_a_new_default_reaches_everyone_without_a_deploy(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """Step 5: the winner is the parameter default. The code still holds the old one."""
    assert FEED_DEFAULTS["feed.ranking.popularity_weight"] == 0.0

    with running_service(make_settings(bundle_file=NEW_DEFAULT_BUNDLE)) as service:
        bodies = feeds(service, 50)

    assert all(body["parameters"] == BLEND_VALUES for body in bodies)
    assert {body["reason"] for body in bodies} == {"default"}
    assert collector.messages == []


def test_two_tests_run_side_by_side_in_two_layers(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """Step 6: a four-way test of the weights, and a page size test for one platform."""
    users = 400
    with running_service(make_settings(bundle_file=NEXT_TESTS_BUNDLE)) as service:
        ios = feeds(service, users, platform="ios")
        android = feeds(service, users, platform="android")

    weights = {
        (body["parameters"]["recency_weight"], body["parameters"]["popularity_weight"])
        for body in ios + android
    }
    assert weights == {(0.6, 0.4), (0.8, 0.2), (0.4, 0.6), (0.2, 0.8)}
    # The page size test only applies to one platform.
    assert {body["parameters"]["page_size"] for body in ios} == {10, 6}
    assert {body["parameters"]["page_size"] for body in android} == {10}
    assert all(len(body["items"]) == body["parameters"]["page_size"] for body in ios)

    policies = {m["properties"]["policy_key"] for m in collector.messages}
    assert policies == {"feed-popularity-sweep", "feed-page-size-ios"}
    layers = {
        m["properties"]["policy_key"]: m["properties"]["layer_id"] for m in collector.messages
    }
    assert layers == {
        "feed-popularity-sweep": "layer_feed_ranking",
        "feed-page-size-ios": "layer_feed_layout",
    }
