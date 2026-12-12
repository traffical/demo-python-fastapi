"""Sends assignment rows to an HTTP collector, off the request path.

``AssignmentPipeline`` is what the service starts in server delivery mode: a
``BatchingSink`` that the Traffical client logs to, and the
``CollectorForwarder`` that the sink hands its batches to. The sink calls the
forwarder from its own background thread, so nothing in this module runs on
a request.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Collection
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx
from traffical import AssignmentLogEntry, BatchingSink, ErrorCallback

from feed_service.assignment_rows import (
    DEFAULT_ANONYMOUS_UNIT_FIELDS,
    assignment_row,
    track_envelope,
)
from feed_service.settings import Settings

# Worth another attempt: the collector may accept the same batch later.
RETRYABLE_STATUS = frozenset({408, 429, 500, 502, 503, 504})


class CollectorError(Exception):
    """The collector did not accept a batch."""


class CollectorForwarder:
    """Posts batches of assignment rows to ``url`` with bounded retries.

    A batch that is still refused after ``max_attempts`` raises
    ``CollectorError``. The sink contains the exception, counts the rows in
    ``failed_count`` and reports it through its ``on_error`` callback.

    One call takes at most ``max_attempts * (timeout_seconds +
    backoff_seconds)``. The sink cannot interrupt a call that is in flight,
    so this bound is part of the shutdown budget.

    The HTTP client is opened in the constructor. Create the forwarder after
    a fork (in the FastAPI lifespan), not at import time.
    """

    def __init__(
        self,
        url: str,
        write_key: str,
        *,
        anonymous_unit_fields: Collection[str] = DEFAULT_ANONYMOUS_UNIT_FIELDS,
        timeout_seconds: float = 2.0,
        max_attempts: int = 3,
        backoff_seconds: float = 0.2,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._url = url
        self._anonymous_unit_fields = frozenset(anonymous_unit_fields)
        self._max_attempts = max_attempts
        self._backoff_seconds = backoff_seconds
        self._sleep = sleep
        # Segment's HTTP API authenticates with the write key as the basic
        # auth user name and an empty password.
        self._client = httpx.Client(
            timeout=timeout_seconds, auth=(write_key, ""), transport=transport
        )

    def __call__(self, entries: list[AssignmentLogEntry]) -> None:
        payload = {
            "batch": [self._envelope(entry) for entry in entries],
            "sentAt": _utc_now_iso(),
        }
        for attempt in range(1, self._max_attempts + 1):
            error, retryable = self._post(payload)
            if error is None:
                return
            if not retryable or attempt == self._max_attempts:
                raise error
            self._sleep(self._backoff_seconds * attempt)

    def close(self) -> None:
        self._client.close()

    def _envelope(self, entry: AssignmentLogEntry) -> dict[str, Any]:
        return track_envelope(assignment_row(entry), self._anonymous_unit_fields)

    def _post(self, payload: dict[str, Any]) -> tuple[CollectorError | None, bool]:
        """One attempt: the error it ended with (None on success) and whether to retry."""
        try:
            response = self._client.post(self._url, json=payload)
        except httpx.HTTPError as exc:
            return CollectorError(f"collector request failed: {type(exc).__name__}"), True
        if response.is_success:
            return None, False
        status = response.status_code
        return CollectorError(f"collector returned HTTP {status}"), status in RETRYABLE_STATUS


@dataclass
class AssignmentPipeline:
    """The sink the Traffical client logs to, and the forwarder behind it.

    Pass ``sink`` as the client's ``assignment_logger``. Logging a row only
    appends it to the sink's queue.
    """

    sink: BatchingSink[AssignmentLogEntry]
    forwarder: CollectorForwarder

    @classmethod
    def start(cls, settings: Settings, *, on_error: ErrorCallback) -> AssignmentPipeline:
        """Opens the collector connection and starts the sink's thread.

        Call it from the FastAPI lifespan, so each worker process has its own.
        """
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
            on_error=on_error,
        )
        return cls(sink=sink, forwarder=forwarder)

    def stats(self) -> dict[str, int]:
        """The sink's counters for ``/healthz``.

        The sink keeps its own counters. A collector that refuses rows shows
        up here and not in the Traffical client's diagnostics.
        """
        return {
            "queue_size": self.sink.queue_size,
            "delivered": self.sink.delivered_count,
            "failed": self.sink.failed_count,
            "dropped": self.sink.dropped_count,
        }

    def close(self, timeout: float) -> None:
        """Delivers what the sink still holds, within ``timeout`` seconds.

        Close the Traffical client first. A closed client adds no more rows,
        so this final flush sees the complete queue.
        """
        self.sink.close(timeout=timeout)
        self.forwarder.close()


def _utc_now_iso() -> str:
    now = datetime.now(timezone.utc)
    return now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
