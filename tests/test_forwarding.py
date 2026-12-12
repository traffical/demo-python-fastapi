"""The collector forwarder on its own, against a scripted HTTP transport."""

from __future__ import annotations

import base64
import json
from typing import Any

import httpx
import pytest
from traffical import AssignmentLogEntry

from feed_service.assignment_rows import assignment_row, identity_field, track_envelope
from feed_service.forwarding import CollectorError, CollectorForwarder

URL = "http://collector.test/v1/batch"


def entry(
    unit_key: str = "user-1", entry_id: str = "asg_1", unit_key_field: str | None = "userId"
) -> AssignmentLogEntry:
    return AssignmentLogEntry(
        unit_key=unit_key,
        policy_id="policy_feed_ranking",
        allocation_name="control",
        timestamp="2026-01-01T00:00:00.000Z",
        layer_id="layer_feed_ranking",
        org_id="org_demo",
        project_id="proj_demo",
        env="production",
        type="exposure",
        policy_key="feed-ranking",
        allocation_key="control",
        id=entry_id,
        unit_key_field=unit_key_field,
    )


class ScriptedCollector:
    """Answers with the given statuses in order, then with 200."""

    def __init__(self, *statuses: int) -> None:
        self.statuses = list(statuses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        status = self.statuses.pop(0) if self.statuses else 200
        return httpx.Response(status, json={"success": status == 200})

    def forwarder(self, **options: Any) -> CollectorForwarder:
        return CollectorForwarder(
            URL,
            "write-key",
            transport=httpx.MockTransport(self),
            sleep=lambda seconds: None,
            **options,
        )


def test_envelope_maps_the_row_onto_a_track_call() -> None:
    row = assignment_row(entry())

    envelope = track_envelope(row)

    assert envelope == {
        "type": "track",
        "event": "Experiment Assignment",
        "messageId": "asg_1",
        "timestamp": "2026-01-01T00:00:00.000Z",
        "userId": "user-1",
        "properties": row,
    }
    anonymous = track_envelope(assignment_row(entry(unit_key_field="deviceId")))
    assert anonymous["anonymousId"] == "user-1"
    assert "userId" not in anonymous


@pytest.mark.parametrize(
    ("unit_key_field", "expected"),
    [
        ("userId", "userId"),
        ("accountId", "userId"),
        ("anonymousId", "anonymousId"),
        ("deviceId", "anonymousId"),
        ("session_id", "anonymousId"),
        (None, "anonymousId"),
    ],
)
def test_identity_follows_the_field_the_unit_key_was_read_from(
    unit_key_field: str | None, expected: str
) -> None:
    assert identity_field(unit_key_field) == expected


def test_the_anonymous_field_names_can_be_replaced() -> None:
    assert identity_field("visitorId", {"visitorId"}) == "anonymousId"
    assert identity_field("deviceId", {"visitorId"}) == "userId"


def test_each_row_in_a_batch_gets_its_own_identity_field() -> None:
    collector = ScriptedCollector()

    collector.forwarder()(
        [
            entry("user-1", "asg_1", "userId"),
            entry("device-9", "asg_2", "deviceId"),
            entry("unknown-3", "asg_3", None),
        ]
    )

    batch = json.loads(collector.requests[0].content)["batch"]
    assert batch[0]["userId"] == "user-1" and "anonymousId" not in batch[0]
    assert batch[1]["anonymousId"] == "device-9" and "userId" not in batch[1]
    assert batch[2]["anonymousId"] == "unknown-3" and "userId" not in batch[2]
    # The field name travels with the row, so a later reader can tell the ids apart.
    assert [message["properties"]["unit_key_field"] for message in batch] == [
        "userId",
        "deviceId",
        None,
    ]


def test_one_request_per_batch_with_the_write_key_as_basic_auth_user() -> None:
    collector = ScriptedCollector()

    collector.forwarder()([entry("user-1", "asg_1"), entry("user-2", "asg_2")])

    (request,) = collector.requests
    assert str(request.url) == URL
    assert request.headers["Authorization"] == "Basic " + base64.b64encode(b"write-key:").decode()
    body = json.loads(request.content)
    assert [message["messageId"] for message in body["batch"]] == ["asg_1", "asg_2"]
    assert body["sentAt"].endswith("Z")


def test_a_retried_batch_keeps_its_message_ids() -> None:
    collector = ScriptedCollector(503, 429)

    collector.forwarder(max_attempts=3)([entry()])

    bodies = [json.loads(request.content)["batch"] for request in collector.requests]
    assert len(bodies) == 3
    assert bodies[0] == bodies[1] == bodies[2]


def test_gives_up_after_the_last_attempt() -> None:
    collector = ScriptedCollector(503, 503, 503)

    with pytest.raises(CollectorError, match="HTTP 503"):
        collector.forwarder(max_attempts=3)([entry()])

    assert len(collector.requests) == 3


def test_a_rejected_batch_is_not_retried() -> None:
    collector = ScriptedCollector(400)

    with pytest.raises(CollectorError, match="HTTP 400"):
        collector.forwarder(max_attempts=3)([entry()])

    assert len(collector.requests) == 1


def test_a_transport_error_is_retried_and_reported_without_the_url() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    forwarder = CollectorForwarder(
        URL, "write-key", transport=httpx.MockTransport(refuse), sleep=lambda seconds: None
    )

    with pytest.raises(CollectorError) as raised:
        forwarder([entry()])

    assert str(raised.value) == "collector request failed: ConnectError"
