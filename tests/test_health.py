"""/healthz, /readyz, the refresh route and the on_error hook."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from feed_service.traffical_client import log_contained_error
from tests.conftest import (
    AB_BUNDLE,
    AB_BUNDLE_VERSION,
    SettingsFactory,
    running_service,
    wait_until,
)


def test_health_and_readiness_with_a_bundle(make_settings: SettingsFactory) -> None:
    with running_service(make_settings()) as service:
        service.get("/feed", params={"user_id": "user-1"})
        health = service.get("/healthz")
        ready = service.get("/readyz")

    assert health.status_code == 200
    body = health.json()
    assert body["status"] == "ok"
    assert body["traffical"]["has_bundle"] is True
    assert body["traffical"]["config_version"] == AB_BUNDLE_VERSION
    assert body["traffical"]["consecutive_config_fetch_failures"] == 0
    assert body["traffical"]["resolution_errors"] == 0
    assert body["traffical"]["dropped_assignment_logs"] == 0
    assert body["traffical"]["dropped_event_logs"] == 0
    assert body["assignment_sink"]["dropped"] == 0
    assert ready.status_code == 200
    assert ready.json()["ready"] is True


def test_without_a_bundle_the_service_is_alive_but_not_ready(
    make_settings: SettingsFactory, tmp_path: Path
) -> None:
    settings = make_settings(bundle_file=tmp_path / "missing.json", ready_timeout_seconds=0.2)

    with running_service(settings) as service:
        health = service.get("/healthz")
        ready = service.get("/readyz")

    assert health.status_code == 200
    assert health.json()["status"] == "degraded"
    assert health.json()["traffical"]["has_bundle"] is False
    assert health.json()["traffical"]["config_version"] is None
    assert health.json()["traffical"]["consecutive_config_fetch_failures"] >= 1
    assert health.json()["traffical"]["last_error"]["tag"] == "config.fetch"
    assert ready.status_code == 503
    assert ready.json()["ready"] is False


def test_readiness_can_ignore_a_missing_bundle(
    make_settings: SettingsFactory, tmp_path: Path
) -> None:
    settings = make_settings(
        bundle_file=tmp_path / "missing.json",
        ready_timeout_seconds=0.2,
        readyz_requires_bundle=False,
    )

    with running_service(settings) as service:
        ready = service.get("/readyz")

    assert ready.status_code == 200
    assert ready.json()["status"] == "degraded"


def test_the_service_becomes_ready_when_the_bundle_arrives(
    make_settings: SettingsFactory, tmp_path: Path
) -> None:
    bundle_file = tmp_path / "bundle.json"
    settings = make_settings(bundle_file=bundle_file, ready_timeout_seconds=0.2)

    with running_service(settings) as service:
        assert service.get("/readyz").status_code == 503
        assert service.post("/internal/refresh-config").json()["refreshed"] is False

        bundle_file.write_text(AB_BUNDLE.read_text(encoding="utf-8"), encoding="utf-8")
        refreshed = service.post("/internal/refresh-config").json()

        assert refreshed == {"refreshed": True, "config_version": AB_BUNDLE_VERSION}
        assert service.get("/readyz").status_code == 200
        assert service.get("/feed", params={"user_id": "user-1"}).json()["reason"] == "resolved"


def test_contained_errors_reach_the_service_logger(
    make_settings: SettingsFactory, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    settings = make_settings(bundle_file=tmp_path / "missing.json", ready_timeout_seconds=0.2)

    with caplog.at_level(logging.ERROR, logger="feed_service.traffical"), running_service(settings):
        assert wait_until(lambda: any(r.name == "feed_service.traffical" for r in caplog.records))

    record = next(r for r in caplog.records if r.name == "feed_service.traffical")
    assert "config.fetch" in record.getMessage()
    assert record.exc_info is not None


def test_the_error_hook_logs_the_tag_and_the_exception(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.ERROR, logger="feed_service.traffical"):
        log_contained_error("sink.handler", RuntimeError("collector returned HTTP 503"))

    (record,) = caplog.records
    assert record.getMessage() == (
        "Traffical contained an error in sink.handler: collector returned HTTP 503"
    )
    assert record.exc_info is not None and record.exc_info[0] is RuntimeError
