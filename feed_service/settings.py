"""Service settings, read once per process from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from feed_service.assignment_rows import DEFAULT_ANONYMOUS_UNIT_FIELDS

AssignmentDelivery = Literal["server", "response"]

OFFLINE_PLACEHOLDER = "offline"


class SettingsError(ValueError):
    """An environment variable is missing or has a value that cannot be used."""


@dataclass(frozen=True)
class Settings:
    """Everything the service reads from its environment.

    ``bundle_file`` switches the SDK to a bundle file on disk, which is how
    the demo and the tests run without a network. Leave it unset in
    production, where the SDK fetches the bundle with ``api_key``.

    ``assignment_delivery`` picks how assignment rows leave the process:
    ``"server"`` forwards them to ``collector_url`` from a background thread,
    ``"response"`` returns them in the ``/feed`` response for the caller to
    report.
    """

    api_key: str
    project_id: str
    org_id: str
    env: str = "production"
    bundle_file: Path | None = None
    config_cache_path: Path | None = None
    refresh_interval_seconds: float = 60.0
    ready_timeout_seconds: float = 5.0
    close_timeout_seconds: float = 5.0
    dedup_max_entries: int = 100_000
    readyz_requires_bundle: bool = True

    assignment_delivery: AssignmentDelivery = "server"
    collector_url: str = ""
    collector_write_key: str = ""
    collector_anonymous_unit_fields: frozenset[str] = DEFAULT_ANONYMOUS_UNIT_FIELDS
    collector_timeout_seconds: float = 2.0
    collector_max_attempts: int = 3
    collector_backoff_seconds: float = 0.2
    sink_batch_size: int = 100
    sink_flush_interval_seconds: float = 1.0
    sink_max_queue_size: int = 10_000
    sink_close_timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        if self.assignment_delivery not in ("server", "response"):
            raise SettingsError('ASSIGNMENT_DELIVERY must be "server" or "response"')
        if self.assignment_delivery == "server" and not self.collector_url:
            raise SettingsError("COLLECTOR_URL is required when ASSIGNMENT_DELIVERY is server")
        if self.collector_max_attempts < 1:
            raise SettingsError("COLLECTOR_MAX_ATTEMPTS must be at least 1")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if environ is None else environ
        bundle_file = _path(env, "TRAFFICAL_BUNDLE_FILE")
        # The SDK requires all four identifiers. With a bundle file nothing is
        # sent to Traffical, so placeholders are enough for an offline run.
        fallback = OFFLINE_PLACEHOLDER if bundle_file is not None else None
        return cls(
            api_key=_required(env, "TRAFFICAL_API_KEY", fallback),
            project_id=_required(env, "TRAFFICAL_PROJECT_ID", fallback),
            org_id=_required(env, "TRAFFICAL_ORG_ID", fallback),
            env=env.get("TRAFFICAL_ENV", "") or "production",
            bundle_file=bundle_file,
            config_cache_path=_path(env, "TRAFFICAL_CONFIG_CACHE_PATH"),
            refresh_interval_seconds=_float(env, "TRAFFICAL_REFRESH_INTERVAL_SECONDS", 60.0),
            ready_timeout_seconds=_float(env, "TRAFFICAL_READY_TIMEOUT_SECONDS", 5.0),
            close_timeout_seconds=_float(env, "TRAFFICAL_CLOSE_TIMEOUT_SECONDS", 5.0),
            dedup_max_entries=_int(env, "TRAFFICAL_DEDUP_MAX_ENTRIES", 100_000),
            readyz_requires_bundle=_bool(env, "READYZ_REQUIRES_BUNDLE", True),
            assignment_delivery=cast(
                AssignmentDelivery, env.get("ASSIGNMENT_DELIVERY", "") or "server"
            ),
            collector_url=env.get("COLLECTOR_URL", ""),
            collector_write_key=env.get("COLLECTOR_WRITE_KEY", ""),
            collector_anonymous_unit_fields=_names(
                env, "COLLECTOR_ANONYMOUS_UNIT_FIELDS", DEFAULT_ANONYMOUS_UNIT_FIELDS
            ),
            collector_timeout_seconds=_float(env, "COLLECTOR_TIMEOUT_SECONDS", 2.0),
            collector_max_attempts=_int(env, "COLLECTOR_MAX_ATTEMPTS", 3),
            sink_batch_size=_int(env, "ASSIGNMENT_BATCH_SIZE", 100),
            sink_flush_interval_seconds=_float(env, "ASSIGNMENT_FLUSH_INTERVAL_SECONDS", 1.0),
            sink_max_queue_size=_int(env, "ASSIGNMENT_MAX_QUEUE_SIZE", 10_000),
            sink_close_timeout_seconds=_float(env, "ASSIGNMENT_CLOSE_TIMEOUT_SECONDS", 5.0),
        )

    @property
    def shutdown_budget_seconds(self) -> float:
        """Upper bound for the time the lifespan shutdown spends on the SDK.

        ``close()`` of the client, ``close()`` of the sink, plus one collector
        call that was already in flight when the sink's budget ran out. Keep
        the orchestrator's grace period above this.
        """
        one_collector_call = self.collector_max_attempts * (
            self.collector_timeout_seconds + self.collector_backoff_seconds
        )
        if self.assignment_delivery != "server":
            return self.close_timeout_seconds
        return self.close_timeout_seconds + self.sink_close_timeout_seconds + one_collector_call


def _required(env: Mapping[str, str], name: str, fallback: str | None) -> str:
    value = env.get(name, "")
    if value:
        return value
    if fallback is not None:
        return fallback
    raise SettingsError(f"{name} is required unless TRAFFICAL_BUNDLE_FILE is set")


def _path(env: Mapping[str, str], name: str) -> Path | None:
    value = env.get(name, "")
    return Path(value) if value else None


def _names(env: Mapping[str, str], name: str, default: frozenset[str]) -> frozenset[str]:
    """A comma-separated list of names; the default when unset or empty."""
    names = frozenset(part.strip() for part in env.get(name, "").split(",") if part.strip())
    return names or default


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    value = env.get(name, "")
    if not value:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise SettingsError(f"{name} must be a number, got {value!r}") from exc


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    value = env.get(name, "")
    if not value:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise SettingsError(f"{name} must be an integer, got {value!r}") from exc


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    value = env.get(name, "").strip().lower()
    if not value:
        return default
    if value in ("1", "true", "yes", "on"):
        return True
    if value in ("0", "false", "no", "off"):
        return False
    raise SettingsError(f"{name} must be true or false, got {value!r}")
