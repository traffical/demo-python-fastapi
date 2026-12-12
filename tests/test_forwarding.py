"""The collector forwarder on its own, against a scripted HTTP transport."""

from __future__ import annotations

import base64
import json
from typing import Any

import httpx
import pytest
from traffical import AssignmentLogEntry

from feed_service.forwarding import CollectorError, CollectorForwarder, track_envelope

URL = "http://collector.test/v1/batch"


def entry(unit_key: str = "user-1", entry_id: str = "asg_1") -> AssignmentLogEntry:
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
    row = entry().to_row()

    envelope = track_envelope(row, "userId")

    assert envelope == {
        "type": "track",
        "event": "Experiment Assignment",
        "messageId": "asg_1",
        "timestamp": "2026-01-01T00:00:00.000Z",
        "userId": "user-1",
        "properties": row,
    }
    assert track_envelope(row, "anonymousId")["anonymousId"] == "user-1"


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
