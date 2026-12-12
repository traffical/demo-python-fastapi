"""Shared fixtures. Everything runs offline: a bundle file and a loopback collector."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from demo_tools.fake_collector import FakeCollector
from feed_service.app import create_app
from feed_service.settings import Settings

BUNDLES = Path(__file__).resolve().parents[1] / "bundles"
DEFAULTS_BUNDLE = BUNDLES / "01_defaults.json"
AA_BUNDLE = BUNDLES / "02_aa.json"
AB_BUNDLE = BUNDLES / "03_ab.json"
ROLLOUT_BUNDLE = BUNDLES / "04_rollout.json"
NEW_DEFAULT_BUNDLE = BUNDLES / "05_new_default.json"
NEXT_TESTS_BUNDLE = BUNDLES / "06_next_tests.json"
AB_BUNDLE_VERSION = "2026-01-03T00:00:00.000Z"
WRITE_KEY = "test-write-key"

SettingsFactory = Callable[..., Settings]


@pytest.fixture
def collector() -> Iterator[FakeCollector]:
    with FakeCollector(write_key=WRITE_KEY) as running:
        yield running


@pytest.fixture
def make_settings(collector: FakeCollector) -> SettingsFactory:
    """Settings for an offline run against the A/B bundle and the fake collector."""

    def factory(**overrides: Any) -> Settings:
        values: dict[str, Any] = {
            "api_key": "offline",
            "project_id": "proj_demo",
            "org_id": "org_demo",
            "bundle_file": AB_BUNDLE,
            "ready_timeout_seconds": 2.0,
            "collector_url": collector.url,
            "collector_write_key": WRITE_KEY,
            "collector_timeout_seconds": 1.0,
            "collector_backoff_seconds": 0.01,
            "sink_flush_interval_seconds": 0.05,
        }
        values.update(overrides)
        return Settings(**values)

    return factory


@contextmanager
def running_service(settings: Settings) -> Iterator[TestClient]:
    """The app with its lifespan: startup on enter, shutdown on exit."""
    with TestClient(create_app(settings)) as client:
        yield client


def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> bool:
    """Polls ``condition`` until it holds; False when the timeout elapses first."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return condition()
