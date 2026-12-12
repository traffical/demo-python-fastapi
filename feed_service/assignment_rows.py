"""The assignment row this service hands to an event pipeline.

One row says that a unit was assigned to an allocation of a policy. The same
row shape leaves the service on both delivery paths: forwarded to the
collector, or returned in the ``/feed`` response.

The row carries what a Traffical assignment definition reads from your
warehouse, see ``ASSIGNMENT_SOURCE_COLUMNS``.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any, Literal

from traffical import AssignmentLogEntry

IdentityField = Literal["userId", "anonymousId"]

EVENT_NAME = "Experiment Assignment"

# The required fields of a Traffical assignment definition, and the column of
# the row that each one maps to.
ASSIGNMENT_SOURCE_COLUMNS: dict[str, str] = {
    "entityKey": "unit_key",
    "timestamp": "assigned_at",
    "policyKey": "policy_key",
    "allocationKey": "allocation_key",
}

# Also on every row. ``layer_id`` is the layer the policy belongs to.
# ``source_type`` says whether the row is a decision or an exposure, for a
# definition whose signal is mixed.
ASSIGNMENT_SOURCE_OPTIONAL_COLUMNS: tuple[str, ...] = ("layer_id", "source_type")

# Context field names whose values identify a device or a session, not a
# known user. A unit key read from one of them is sent as ``anonymousId``.
DEFAULT_ANONYMOUS_UNIT_FIELDS: frozenset[str] = frozenset(
    {"anonymousId", "anonymous_id", "deviceId", "device_id", "sessionId", "session_id"}
)


def assignment_row(entry: AssignmentLogEntry) -> dict[str, Any]:
    """One assignment as a flat row for a warehouse table.

    This is ``entry.to_row()`` with four changes. They keep every column
    unambiguous once a loader writes the row's columns next to the columns
    of the track call that carried it:

    - ``timestamp`` becomes ``assigned_at``. A collector may adjust the track
      call's own ``timestamp`` for clock skew. ``assigned_at`` stays the time
      the SDK made the assignment.
    - ``type`` becomes ``source_type`` (``"decision"`` or ``"exposure"``), so
      it cannot be confused with the call type ``"track"``.
    - ``anonymous_id`` is left out. The track call says whether the unit key
      is a user id or an anonymous id, and ``unit_key`` always has the value.
    - ``unit_key_field``, ``sdk_name`` and ``sdk_version`` are added.
      ``unit_key_field`` is the name of the context field the unit key was
      read from, for example ``"userId"``.
    """
    raw = entry.to_row()
    raw.pop("anonymous_id", None)
    row: dict[str, Any] = {
        "assignment_id": raw.pop("assignment_id"),
        "source_type": raw.pop("type"),
        "assigned_at": raw.pop("timestamp"),
        "unit_key": raw.pop("unit_key"),
        "unit_key_field": entry.unit_key_field,
        "policy_key": raw.pop("policy_key"),
        "allocation_key": raw.pop("allocation_key"),
        "layer_id": raw.pop("layer_id"),
        "sdk_name": entry.sdk_name,
        "sdk_version": entry.sdk_version,
    }
    # The remaining columns of to_row(), and after them any context
    # properties the SDK attached. None of them replaces a column above.
    for name, value in raw.items():
        row.setdefault(name, value)
    return row


def identity_field(
    unit_key_field: str | None,
    anonymous_unit_fields: Collection[str] = DEFAULT_ANONYMOUS_UNIT_FIELDS,
) -> IdentityField:
    """Whether a unit key goes out as ``userId`` or as ``anonymousId``.

    ``unit_key_field`` is the name of the context field the unit key was
    read from. The rule:

    - a field listed in ``anonymous_unit_fields`` is an anonymous id
    - any other field name is a user id
    - ``None`` is an anonymous id. The SDK does not know the field in server
      evaluation mode, and an id of unknown kind should not be attached to a
      user profile.
    """
    if unit_key_field is None or unit_key_field in anonymous_unit_fields:
        return "anonymousId"
    return "userId"


def track_envelope(
    row: Mapping[str, Any],
    anonymous_unit_fields: Collection[str] = DEFAULT_ANONYMOUS_UNIT_FIELDS,
) -> dict[str, Any]:
    """One assignment row as a Segment-compatible ``track`` call.

    ``row`` is the result of ``assignment_row()``. Its ``assignment_id``
    becomes the ``messageId``. The SDK derives that id from the decision, the
    layer, the policy and the row type, so a collector that deduplicates on
    ``messageId`` counts a row once, whether it arrives in a retried batch,
    from the forwarder or from a caller that reports the same decision.

    The unit key is sent as ``userId`` or as ``anonymousId``, decided from
    the row's ``unit_key_field``, see ``identity_field``.
    """
    identity = identity_field(row.get("unit_key_field"), anonymous_unit_fields)
    return {
        "type": "track",
        "event": EVENT_NAME,
        "messageId": row["assignment_id"],
        "timestamp": row["assigned_at"],
        identity: row["unit_key"],
        "properties": dict(row),
    }
