"""How assignment rows leave the service: forwarded by the server, or in the response."""

from __future__ import annotations

import socket

from traffical import AssignmentType

from demo_tools.fake_collector import FakeCollector
from feed_service.assignment_rows import EVENT_NAME
from feed_service.forwarding import AssignmentPipeline
from feed_service.parameters import FEED_DEFAULTS
from feed_service.traffical_client import build_traffical_client, log_contained_error
from tests.conftest import AB_BUNDLE_VERSION, SettingsFactory, running_service, wait_until


def test_rows_reach_the_collector_in_batches(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    users = 25
    settings = make_settings(sink_batch_size=10)

    with running_service(settings) as service:
        for i in range(users):
            assert service.get("/feed", params={"user_id": f"user-{i}"}).status_code == 200
        # A decision row and an exposure row per user, delivered while the
        # service is still running.
        assert wait_until(lambda: len(collector.messages) == 2 * users)

    batches = collector.batches
    assert len(batches) >= 5
    assert all(1 <= len(batch) <= 10 for batch in batches)
    assert sum(len(batch) for batch in batches) == 2 * users


def test_full_batches_reach_the_collector_under_load(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    users = 1000
    # A long flush interval: while the service runs, only full batches go out.
    settings = make_settings(sink_batch_size=100, sink_flush_interval_seconds=60.0)

    with running_service(settings) as service:
        for i in range(users):
            service.get("/feed", params={"user_id": f"user-{i}"})
        assert wait_until(lambda: len(collector.messages) == 2 * users)
        batches = collector.batches

    # 2,000 rows at a batch size of 100: 20 requests, each one full.
    assert [len(batch) for batch in batches] == [100] * 20
    assert collector.request_count == 20


def test_rows_are_segment_compatible_track_calls(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    with running_service(make_settings()) as service:
        body = service.get("/feed", params={"user_id": "user-7"}).json()

    messages = collector.messages
    assert [m["properties"]["source_type"] for m in messages] == ["decision", "exposure"]
    for message in messages:
        properties = message["properties"]
        assert message["type"] == "track"
        assert message["event"] == EVENT_NAME
        assert message["userId"] == "user-7"
        assert "anonymousId" not in message
        assert message["messageId"] == properties["assignment_id"]
        assert message["timestamp"] == properties["assigned_at"]
        assert properties["unit_key"] == "user-7"
        assert properties["unit_key_field"] == "userId"
        assert properties["policy_key"] == "feed-ranking-blend"
        assert properties["allocation_key"] in ("control", "blend")
        assert properties["layer_id"] == "layer_feed_ranking"
        assert properties["decision_id"] == body["decision_id"]
        assert properties["config_version"] == AB_BUNDLE_VERSION
        # No property shares a name with a field of the track call itself.
        assert not {"type", "timestamp", "anonymous_id", "user_id"} & set(properties)
    assert len({message["messageId"] for message in messages}) == 2
    # In server delivery mode the response carries no rows.
    assert "assignments" not in body


def test_a_unit_key_from_an_anonymous_field_is_sent_as_anonymous_id(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    # The bundle buckets on the context field "userId". Declaring that field
    # anonymous is what a service does whose "userId" holds device ids.
    settings = make_settings(collector_anonymous_unit_fields=frozenset({"userId"}))

    with running_service(settings) as service:
        service.get("/feed", params={"user_id": "device-abc"})

    assert [message["anonymousId"] for message in collector.messages] == ["device-abc"] * 2
    assert all("userId" not in message for message in collector.messages)


def test_repeat_requests_send_one_row_per_unit_policy_and_type(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    with running_service(make_settings()) as service:
        for _ in range(10):
            service.get("/feed", params={"user_id": "user-1"})

    row_types = sorted(m["properties"]["source_type"] for m in collector.messages)
    assert row_types == ["decision", "exposure"]
    assert collector.summary()["repeated_rows"] == 0


def test_a_failing_collector_never_fails_a_request(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    collector.fail_status = 503
    settings = make_settings(sink_batch_size=5, collector_max_attempts=2)

    with running_service(settings) as service:
        responses = [service.get("/feed", params={"user_id": f"user-{i}"}) for i in range(20)]
        assert all(response.status_code == 200 for response in responses)
        assert all(response.json()["reason"] == "resolved" for response in responses)

        # The rows were lost, and the service says so.
        assert wait_until(lambda: service.get("/healthz").json()["assignment_sink"]["failed"] == 40)
        health = service.get("/healthz")
        assert health.status_code == 200
        assert health.json()["assignment_sink"]["delivered"] == 0
        assert service.get("/readyz").status_code == 200

    assert collector.messages == []
    # Each batch was tried twice before it was given up.
    assert collector.request_count >= 2


def test_an_unreachable_collector_never_fails_a_request(make_settings: SettingsFactory) -> None:
    with socket.socket() as placeholder:
        placeholder.bind(("127.0.0.1", 0))
        closed_port = placeholder.getsockname()[1]
    settings = make_settings(
        collector_url=f"http://127.0.0.1:{closed_port}/v1/batch", collector_max_attempts=1
    )

    with running_service(settings) as service:
        responses = [service.get("/feed", params={"user_id": f"user-{i}"}) for i in range(10)]
        assert all(response.status_code == 200 for response in responses)
        assert wait_until(lambda: service.get("/healthz").json()["assignment_sink"]["failed"] == 20)


def test_shutdown_delivers_queued_rows(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    users = 30
    # Nothing is sent while the service runs: the batch never fills and the
    # flush interval is a minute.
    settings = make_settings(sink_batch_size=1000, sink_flush_interval_seconds=60.0)

    with running_service(settings) as service:
        for i in range(users):
            service.get("/feed", params={"user_id": f"user-{i}"})
        assert service.get("/healthz").json()["assignment_sink"]["queue_size"] == 2 * users
        assert collector.messages == []

    # Leaving the block ran the lifespan shutdown.
    assert len(collector.messages) == 2 * users
    assert len(collector.batches) == 1


def test_a_row_has_the_same_id_on_both_delivery_paths(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    """A receiver can deduplicate on messageId, whichever way a row reached it."""
    row_types: tuple[AssignmentType, ...] = ("decision", "exposure")
    settings = make_settings()
    pipeline = AssignmentPipeline.start(settings, on_error=log_contained_error)
    traffical = build_traffical_client(settings, assignment_logger=pipeline.sink)
    try:
        assert traffical.wait_for_ready(2.0)
        decision = traffical.decide({"userId": "user-7"}, FEED_DEFAULTS)
        traffical.track_exposure(decision)
        # What the response path would return for the same decision, asked twice.
        in_response = {
            (entry.type, entry.id)
            for _ in range(2)
            for row_type in row_types
            for entry in traffical.assignment_entries(decision, row_type)
        }
    finally:
        traffical.close(settings.close_timeout_seconds)
        pipeline.close(settings.sink_close_timeout_seconds)

    forwarded = {
        (message["properties"]["source_type"], message["messageId"])
        for message in collector.messages
    }
    assert len(forwarded) == 2
    assert forwarded == in_response


def test_response_mode_returns_the_rows_and_sends_nothing(
    make_settings: SettingsFactory, collector: FakeCollector
) -> None:
    settings = make_settings(assignment_delivery="response", collector_url="")

    with running_service(settings) as service:
        first = service.get("/feed", params={"user_id": "user-7"}).json()
        second = service.get("/feed", params={"user_id": "user-7"}).json()
        health = service.get("/healthz").json()

    for body in (first, second):
        (row,) = body["assignments"]
        assert row["unit_key"] == "user-7"
        assert row["unit_key_field"] == "userId"
        assert row["source_type"] == "decision"
        assert row["policy_key"] == "feed-ranking-blend"
        blended = body["parameters"]["popularity_weight"] > 0
        assert row["allocation_key"] == ("blend" if blended else "control")
        assert row["decision_id"] == body["decision_id"]
    # No deduplication here: the caller gets a row on every request. Each
    # request is a new decision, so its row has a new id.
    assert first["assignments"][0]["assignment_id"] != second["assignments"][0]["assignment_id"]
    assert "assignment_sink" not in health
    assert collector.request_count == 0
