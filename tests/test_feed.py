"""The /feed endpoint: defaults without a bundle, variants with one."""

from __future__ import annotations

from pathlib import Path

from demo_tools.fake_collector import FakeCollector
from feed_service.app import FEED_DEFAULTS
from feed_service.ranking import rank
from tests.conftest import AA_BUNDLE, SettingsFactory, running_service, wait_until


def test_feed_returns_caller_defaults_when_no_bundle_is_available(
    make_settings: SettingsFactory, collector: FakeCollector, tmp_path: Path
) -> None:
    settings = make_settings(bundle_file=tmp_path / "missing.json", ready_timeout_seconds=0.2)

    with running_service(settings) as service:
        responses = [service.get("/feed", params={"user_id": f"user-{i}"}) for i in range(20)]

    for response in responses:
        assert response.status_code == 200
        body = response.json()
        assert body["reason"] == "no-bundle"
        assert body["ranking"] == FEED_DEFAULTS["feed.ranking"]
        assert len(body["items"]) == FEED_DEFAULTS["feed.page_size"]
    # Nobody was assigned to anything, so there is nothing to report.
    assert collector.messages == []


def test_feed_ranks_by_the_assigned_variant(make_settings: SettingsFactory) -> None:
    with running_service(make_settings()) as service:
        bodies = [service.get("/feed", params={"user_id": f"user-{i}"}).json() for i in range(50)]

    by_ranking = {body["ranking"]: body for body in bodies}
    assert set(by_ranking) == {"recency", "popularity"}
    assert all(body["reason"] == "resolved" for body in bodies)

    recency_ids = [item["id"] for item in by_ranking["recency"]["items"]]
    popularity_ids = [item["id"] for item in by_ranking["popularity"]["items"]]
    assert recency_ids == [item.id for item in rank("recency", 10)]
    assert popularity_ids == [item.id for item in rank("popularity", 10)]
    assert recency_ids != popularity_ids


def test_the_same_user_always_gets_the_same_ranking(make_settings: SettingsFactory) -> None:
    with running_service(make_settings()) as service:
        rankings = {
            service.get("/feed", params={"user_id": "user-42"}).json()["ranking"] for _ in range(5)
        }

    assert len(rankings) == 1


def test_feed_requires_a_user_id(make_settings: SettingsFactory) -> None:
    with running_service(make_settings()) as service:
        assert service.get("/feed").status_code == 422


def test_aa_policy_splits_units_evenly_and_changes_nothing(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """The check from the README's rollout guide, against the A/A bundle."""
    users = 1000
    settings = make_settings(bundle_file=AA_BUNDLE)

    with running_service(settings) as service:
        rankings = {
            service.get("/feed", params={"user_id": f"user-{i}"}).json()["ranking"]
            for i in range(users)
        }
        # Every user comes back once more: no new rows may follow.
        for i in range(0, users, 10):
            service.get("/feed", params={"user_id": f"user-{i}"})

    assert rankings == {"recency"}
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
