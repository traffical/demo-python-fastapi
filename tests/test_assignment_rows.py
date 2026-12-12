"""The assignment row: usable as the source of a Traffical assignment definition."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from traffical import AssignmentLogEntry

from feed_service.assignment_rows import (
    ASSIGNMENT_SOURCE_COLUMNS,
    ASSIGNMENT_SOURCE_OPTIONAL_COLUMNS,
    assignment_row,
)
from feed_service.parameters import FEED_DEFAULTS
from feed_service.traffical_client import build_traffical_client
from tests.conftest import BUNDLES, SettingsFactory

BUNDLES_WITH_POLICIES = sorted(
    path
    for path in BUNDLES.glob("*.json")
    if any(layer["policies"] for layer in json.loads(path.read_text(encoding="utf-8"))["layers"])
)


def logged_rows(make_settings: SettingsFactory, bundle_file: Path) -> list[dict[str, Any]]:
    """Decision and exposure rows of 300 users on three platforms."""
    entries: list[AssignmentLogEntry] = []
    settings = make_settings(bundle_file=bundle_file)
    traffical = build_traffical_client(settings, assignment_logger=entries.append)
    try:
        assert traffical.wait_for_ready(2.0)
        for i in range(300):
            context = {"userId": f"user-{i}", "platform": ("ios", "android", "web")[i % 3]}
            traffical.track_exposure(traffical.decide(context, FEED_DEFAULTS))
    finally:
        traffical.close(settings.close_timeout_seconds)
    return [assignment_row(entry) for entry in entries]


def test_the_required_fields_of_an_assignment_definition_are_mapped() -> None:
    assert ASSIGNMENT_SOURCE_COLUMNS == {
        "entityKey": "unit_key",
        "timestamp": "assigned_at",
        "policyKey": "policy_key",
        "allocationKey": "allocation_key",
    }
    assert ASSIGNMENT_SOURCE_OPTIONAL_COLUMNS == ("layer_id", "source_type")


@pytest.mark.parametrize("bundle_file", BUNDLES_WITH_POLICIES, ids=lambda path: path.name)
def test_every_row_can_feed_an_assignment_definition(
    make_settings: SettingsFactory, bundle_file: Path
) -> None:
    bundle = json.loads(bundle_file.read_text(encoding="utf-8"))
    allocations_of = {
        policy["key"]: (layer["id"], {allocation["key"] for allocation in policy["allocations"]})
        for layer in bundle["layers"]
        for policy in layer["policies"]
    }

    rows = logged_rows(make_settings, bundle_file)

    assert rows
    for row in rows:
        for column in (*ASSIGNMENT_SOURCE_COLUMNS.values(), *ASSIGNMENT_SOURCE_OPTIONAL_COLUMNS):
            assert isinstance(row[column], str) and row[column]
        # The keys are the ones the policy and its allocations have in Traffical.
        layer_id, allocation_keys = allocations_of[row["policy_key"]]
        assert row["allocation_key"] in allocation_keys
        assert row["layer_id"] == layer_id
        assert row["source_type"] in ("decision", "exposure")
        assert row["unit_key"].startswith("user-")
        assert row["unit_key_field"] == "userId"
        assigned_at = datetime.fromisoformat(row["assigned_at"].replace("Z", "+00:00"))
        assert assigned_at.tzinfo is not None
        # Nothing that collides with a field of the track call that carries the row.
        assert not {"type", "timestamp", "anonymous_id", "user_id"} & set(row)
    # A row is plain JSON.
    assert json.loads(json.dumps(rows)) == rows


def test_one_decision_and_one_exposure_row_per_unit_and_policy(
    make_settings: SettingsFactory,
) -> None:
    rows = logged_rows(make_settings, BUNDLES / "03_ab.json")

    seen = [(row["unit_key"], row["policy_key"], row["source_type"]) for row in rows]
    assert len(seen) == len(set(seen)) == 600
    allocations = {(row["unit_key"], row["allocation_key"]) for row in rows}
    assert len(allocations) == 300  # a unit is in one allocation of the policy


def test_the_row_keeps_the_remaining_columns_of_the_sdk_row() -> None:
    entry = AssignmentLogEntry(
        unit_key="device-9",
        policy_id="policy_feed_ranking_blend",
        allocation_name="blend",
        timestamp="2026-01-01T00:00:00.000Z",
        layer_id="layer_feed_ranking",
        org_id="org_demo",
        project_id="proj_demo",
        env="production",
        type="exposure",
        policy_key="feed-ranking-blend",
        allocation_key="blend",
        sdk_name="python",
        sdk_version="0.4.1",
        properties={"platform": "ios", "assigned_at": "not this one"},
        decision_id="dec_1",
        id="asn_1",
        unit_key_field="deviceId",
    )

    row = assignment_row(entry)

    assert list(row)[:8] == [
        "assignment_id",
        "source_type",
        "assigned_at",
        "unit_key",
        "unit_key_field",
        "policy_key",
        "allocation_key",
        "layer_id",
    ]
    assert row["assigned_at"] == "2026-01-01T00:00:00.000Z"
    assert row["source_type"] == "exposure"
    assert row["unit_key_field"] == "deviceId"
    assert row["sdk_version"] == "0.4.1"
    assert row["decision_id"] == "dec_1"
    assert row["policy_id"] == "policy_feed_ranking_blend"
    assert row["platform"] == "ios"
