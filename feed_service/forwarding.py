"""Forwards assignment rows to an HTTP collector as Segment-compatible track calls.

``CollectorForwarder`` is the handler of a ``BatchingSink``. The sink calls
it from its own background thread with a list of entries, so nothing in this
module runs on a request.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Collection, Mapping
from datetime import datetime, timezone
from typing import Any, Literal

import httpx
from traffical import AssignmentLogEntry

IdentityField = Literal["userId", "anonymousId"]

EVENT_NAME = "Experiment Assignment"

# Context field names whose values identify a device or a session, not a
# known user. A unit key read from one of them is sent as ``anonymousId``.
DEFAULT_ANONYMOUS_UNIT_FIELDS: frozenset[str] = frozenset(
    {"anonymousId", "anonymous_id", "deviceId", "device_id", "sessionId", "session_id"}
)

# Worth another attempt: the collector may accept the same batch later.
RETRYABLE_STATUS = frozenset({408, 429, 500, 502, 503, 504})


class CollectorError(Exception):
    """The collector did not accept a batch."""


def identity_field(
    unit_key_field: str | None,
    anonymous_unit_fields: Collection[str] = DEFAULT_ANONYMOUS_UNIT_FIELDS,
) -> IdentityField:
    """Whether a unit key goes out as ``userId`` or as ``anonymousId``.

    ``unit_key_field`` is ``AssignmentLogEntry.unit_key_field``, the name of
    the context field the unit key was read from. The rule:

    - a field listed in ``anonymous_unit_fields`` is an anonymous id
    - any other field name is a user id
    - ``None`` is an anonymous id. The SDK does not know the field in server
      evaluation mode, and an id of unknown kind should not be attached to a
      user profile.
    """
    if unit_key_field is None or unit_key_field in anonymous_unit_fields:
        return "anonymousId"
    return "userId"


def track_envelope(row: Mapping[str, Any], identity: IdentityField) -> dict[str, Any]:
    """One assignment row as a Segment-compatible ``track`` call.

    ``row`` is ``AssignmentLogEntry.to_row()``. Its ``assignment_id`` becomes
    the ``messageId``. The SDK derives that id from the decision, the layer,
    the policy and the row type, so a collector that deduplicates on
    ``messageId`` counts a row once, whether it arrives in a retried batch,
    from this forwarder or from a caller that reports the same decision.
    ``identity`` says whether the unit key is sent as ``userId`` or as
    ``anonymousId``, see ``identity_field``.
    """
    return {
        "type": "track",
        "event": EVENT_NAME,
        "messageId": row["assignment_id"],
        "timestamp": row["timestamp"],
        identity: row["unit_key"],
        "properties": dict(row),
    }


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
        identity = identity_field(entry.unit_key_field, self._anonymous_unit_fields)
        return track_envelope(entry.to_row(), identity)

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


def _utc_now_iso() -> str:
    now = datetime.now(timezone.utc)
    return now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
