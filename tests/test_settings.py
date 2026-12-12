"""Settings from environment variables."""

from __future__ import annotations

from pathlib import Path

import pytest

from feed_service.settings import Settings, SettingsError

COLLECTOR = {"COLLECTOR_URL": "http://127.0.0.1:8001/v1/batch", "COLLECTOR_WRITE_KEY": "key"}


def test_offline_run_needs_only_a_bundle_file_and_a_collector() -> None:
    settings = Settings.from_env({"TRAFFICAL_BUNDLE_FILE": "bundles/feed_ab.json", **COLLECTOR})

    assert settings.bundle_file == Path("bundles/feed_ab.json")
    assert settings.api_key == settings.project_id == settings.org_id == "offline"
    assert settings.env == "production"
    assert settings.assignment_delivery == "server"
    assert settings.readyz_requires_bundle is True
    assert "deviceId" in settings.collector_anonymous_unit_fields
    assert "userId" not in settings.collector_anonymous_unit_fields


def test_credentials_are_required_without_a_bundle_file() -> None:
    with pytest.raises(SettingsError, match="TRAFFICAL_API_KEY is required"):
        Settings.from_env(COLLECTOR)


def test_server_delivery_requires_a_collector_url() -> None:
    with pytest.raises(SettingsError, match="COLLECTOR_URL is required"):
        Settings.from_env({"TRAFFICAL_BUNDLE_FILE": "bundles/feed_ab.json"})


def test_response_delivery_needs_no_collector() -> None:
    settings = Settings.from_env(
        {"TRAFFICAL_BUNDLE_FILE": "bundles/feed_ab.json", "ASSIGNMENT_DELIVERY": "response"}
    )

    assert settings.assignment_delivery == "response"
    assert settings.shutdown_budget_seconds == settings.close_timeout_seconds


def test_production_values_are_read_from_the_environment() -> None:
    settings = Settings.from_env(
        {
            "TRAFFICAL_API_KEY": "traffical_sk_example",
            "TRAFFICAL_PROJECT_ID": "proj_example",
            "TRAFFICAL_ORG_ID": "org_example",
            "TRAFFICAL_ENV": "staging",
            "TRAFFICAL_CONFIG_CACHE_PATH": "/var/cache/feed/traffical-bundle.json",
            "TRAFFICAL_DEDUP_MAX_ENTRIES": "500000",
            "TRAFFICAL_CLOSE_TIMEOUT_SECONDS": "3",
            "READYZ_REQUIRES_BUNDLE": "false",
            "COLLECTOR_ANONYMOUS_UNIT_FIELDS": "visitorId, deviceId",
            **COLLECTOR,
        }
    )

    assert settings.bundle_file is None
    assert settings.env == "staging"
    assert settings.config_cache_path == Path("/var/cache/feed/traffical-bundle.json")
    assert settings.dedup_max_entries == 500_000
    assert settings.close_timeout_seconds == 3.0
    assert settings.readyz_requires_bundle is False
    assert settings.collector_anonymous_unit_fields == {"visitorId", "deviceId"}


def test_the_default_shutdown_budget_is_known() -> None:
    settings = Settings.from_env({"TRAFFICAL_BUNDLE_FILE": "bundles/feed_ab.json", **COLLECTOR})

    # 5 s client close + 5 s sink close + 3 attempts of (2 s timeout + 0.2 s backoff).
    assert settings.shutdown_budget_seconds == pytest.approx(16.6)


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("ASSIGNMENT_DELIVERY", "both", "ASSIGNMENT_DELIVERY must be"),
        ("TRAFFICAL_DEDUP_MAX_ENTRIES", "many", "must be an integer"),
        ("TRAFFICAL_READY_TIMEOUT_SECONDS", "soon", "must be a number"),
        ("READYZ_REQUIRES_BUNDLE", "maybe", "must be true or false"),
    ],
)
def test_unusable_values_are_refused(name: str, value: str, message: str) -> None:
    env = {"TRAFFICAL_BUNDLE_FILE": "bundles/feed_ab.json", **COLLECTOR, name: value}

    with pytest.raises(SettingsError, match=message):
        Settings.from_env(env)
