"""Creates the Traffical client, once per process."""

from __future__ import annotations

import logging

from traffical import AssignmentLogger, TrafficalClient, TrafficalClientOptions
from traffical.config import FileConfigSource

from feed_service.settings import Settings

logger = logging.getLogger("feed_service.traffical")


def log_contained_error(tag: str, error: Exception) -> None:
    """``on_error`` hook: sends errors the SDK contained to the service's logger.

    The SDK calls this at most once per five minutes for each distinct
    failure, on the thread where the failure happened. Replace the body with
    a call to your error tracker if you use one. It must not block.
    """
    logger.error("Traffical contained an error in %s: %s", tag, error, exc_info=error)


def build_traffical_client(
    settings: Settings, *, assignment_logger: AssignmentLogger | None = None
) -> TrafficalClient:
    """Creates the client. Call it from the FastAPI lifespan, so each worker has its own.

    ``assignment_logger`` receives one row per assignment. In server delivery
    mode it is the sink of the ``AssignmentPipeline``. Without one the client
    logs nothing, and the rows are read with ``client.assignment_entries()``.
    """
    return TrafficalClient(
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
            assignment_logger=assignment_logger,
            # Distinct users one process serves per hour, times the policies
            # a user matches, times two for decision and exposure rows. A
            # full cache evicts its oldest entry and that row is logged again.
            dedup_max_entries=settings.dedup_max_entries,
            close_timeout_seconds=settings.close_timeout_seconds,
            on_error=log_contained_error,
        )
    )
