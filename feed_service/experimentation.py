"""Builds the Traffical client and the pieces around it, once per process."""

from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass
from typing import Any

from traffical import (
    AssignmentLogEntry,
    BatchingSink,
    TrafficalClient,
    TrafficalClientOptions,
)
from traffical.config import FileConfigSource

from feed_service.forwarding import CollectorForwarder
from feed_service.settings import Settings

logger = logging.getLogger("feed_service.traffical")


def log_contained_error(tag: str, error: Exception) -> None:
    """``on_error`` hook: sends errors the SDK contained to the service's logger.

    The SDK calls this at most once per five minutes for each distinct
    failure, on the thread where the failure happened. Replace the body with
    a call to your error tracker if you use one. It must not block.
    """
    logger.error("Traffical contained an error in %s: %s", tag, error, exc_info=error)


@dataclass
class Experimentation:
    """The client plus, in server delivery mode, the sink and its forwarder."""

    settings: Settings
    client: TrafficalClient
    sink: BatchingSink[AssignmentLogEntry] | None = None
    forwarder: CollectorForwarder | None = None

    def health(self) -> dict[str, Any]:
        """A snapshot for ``/healthz`` and ``/readyz``.

        The client's counters are monotonic for the lifetime of the process.
        Alert on how fast they grow, not on their absolute value.
        """
        diagnostics = self.client.get_diagnostics()
        snapshot: dict[str, Any] = {"traffical": dataclasses.asdict(diagnostics)}
        if self.sink is not None:
            # The sink keeps its own counters. A collector that refuses rows
            # shows up here and not in the client's diagnostics.
            snapshot["assignment_sink"] = {
                "queue_size": self.sink.queue_size,
                "delivered": self.sink.delivered_count,
                "failed": self.sink.failed_count,
                "dropped": self.sink.dropped_count,
            }
        return snapshot

    def close(self) -> None:
        """Stops the client, then delivers what the sink still holds.

        The order matters: once the client is closed nothing adds rows, so
        the sink's final flush sees the complete queue. Both calls are
        bounded, see ``Settings.shutdown_budget_seconds``.
        """
        self.client.close(timeout=self.settings.close_timeout_seconds)
        if self.sink is not None:
            self.sink.close(timeout=self.settings.sink_close_timeout_seconds)
        if self.forwarder is not None:
            self.forwarder.close()


def build_experimentation(settings: Settings) -> Experimentation:
    """Creates the client. Call it from the lifespan, so each worker has its own."""
    sink: BatchingSink[AssignmentLogEntry] | None = None
    forwarder: CollectorForwarder | None = None
    if settings.assignment_delivery == "server":
        forwarder = CollectorForwarder(
            settings.collector_url,
            settings.collector_write_key,
            anonymous_unit_fields=settings.collector_anonymous_unit_fields,
            timeout_seconds=settings.collector_timeout_seconds,
            max_attempts=settings.collector_max_attempts,
            backoff_seconds=settings.collector_backoff_seconds,
        )
        sink = BatchingSink(
            forwarder,
            batch_size=settings.sink_batch_size,
            flush_interval_seconds=settings.sink_flush_interval_seconds,
            max_queue_size=settings.sink_max_queue_size,
            on_error=log_contained_error,
        )

    client = TrafficalClient(
        TrafficalClientOptions(
            api_key=settings.api_key,
            project_id=settings.project_id,
            org_id=settings.org_id,
            env=settings.env,
            # A bundle file replaces the HTTP fetch for offline runs.
            config_source=(
                FileConfigSource(settings.bundle_file) if settings.bundle_file is not None else None
            ),
            refresh_interval_seconds=settings.refresh_interval_seconds,
            # The last fetched bundle, kept on a volume that outlives the
            # container. A process that starts while the config endpoint is
            # unreachable resolves against it instead of serving defaults.
            # The SDK ignores it when a bundle file is the source.
            config_cache_path=settings.config_cache_path,
            # Assignment data leaves through the service's own pipeline only.
            disable_cloud_events=True,
            assignment_logger=sink,
            # Distinct users one process serves per hour, times the policies
            # a user matches, times two for decision and exposure rows. A
            # full cache evicts its oldest entry and that row is logged again.
            dedup_max_entries=settings.dedup_max_entries,
            close_timeout_seconds=settings.close_timeout_seconds,
            on_error=log_contained_error,
        )
    )
    return Experimentation(settings=settings, client=client, sink=sink, forwarder=forwarder)
