"""A local stand-in for a Segment-compatible HTTP collector.

It accepts ``POST /v1/batch`` with the write key as the basic auth user name,
keeps everything in memory and answers two questions about what it received:

    GET /messages   every message, in arrival order
    GET /summary    rows and distinct units per policy, allocation and type

Run it with:

    python -m demo_tools.fake_collector --port 8001 --write-key demo-write-key

The standard library is all it needs. Do not use it for anything but a demo.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import threading
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import TracebackType
from typing import Any

BATCH_PATH = "/v1/batch"


class FakeCollector:
    """An HTTP collector on a loopback port, started and stopped from the caller's thread.

    ``fail_status`` makes every batch request answer with that status and
    store nothing, which is how the tests simulate an outage.
    """

    def __init__(
        self, *, host: str = "127.0.0.1", port: int = 0, write_key: str | None = None
    ) -> None:
        self.write_key = write_key
        self.fail_status: int | None = None
        self._lock = threading.Lock()
        self._batches: list[list[dict[str, Any]]] = []
        self._requests = 0
        self._server = ThreadingHTTPServer((host, port), _handler_for(self))
        self._server.daemon_threads = True
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def url(self) -> str:
        """The batch endpoint, the value for ``COLLECTOR_URL``."""
        return f"http://{self._server.server_address[0]!s}:{self.port}{BATCH_PATH}"

    @property
    def batches(self) -> list[list[dict[str, Any]]]:
        """The accepted batches, one list of messages per request."""
        with self._lock:
            return [list(batch) for batch in self._batches]

    @property
    def messages(self) -> list[dict[str, Any]]:
        with self._lock:
            return [message for batch in self._batches for message in batch]

    @property
    def request_count(self) -> int:
        """Batch requests received, including refused ones."""
        with self._lock:
            return self._requests

    def start(self) -> FakeCollector:
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.05},
            name="fake-collector",
            daemon=True,
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def serve_forever(self) -> None:
        self._server.serve_forever()

    def __enter__(self) -> FakeCollector:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.stop()

    def receive(self, authorization: str | None, body: bytes) -> tuple[int, dict[str, Any]]:
        """Handles one batch request; returns the status and the JSON answer."""
        with self._lock:
            self._requests += 1
        if self.fail_status is not None:
            return self.fail_status, {"success": False, "error": "simulated failure"}
        if self.write_key is not None and not _authorized(authorization, self.write_key):
            return 401, {"success": False, "error": "invalid write key"}
        try:
            payload = json.loads(body)
            batch = payload["batch"]
            if not isinstance(batch, list) or not all(isinstance(m, dict) for m in batch):
                raise ValueError("batch is not a list of objects")
        except (ValueError, KeyError, TypeError) as error:
            return 400, {"success": False, "error": f"invalid batch: {error}"}
        with self._lock:
            self._batches.append(batch)
        return 200, {"success": True}

    def summary(self) -> dict[str, Any]:
        """What the A/A checks in the README look at.

        ``share`` is an allocation's part of the distinct units of its
        policy. ``repeated_rows`` counts rows beyond the first for one unit,
        policy, allocation and type. ``units_in_several_allocations`` counts
        units that appear under more than one allocation of the same policy.
        """
        messages = self.messages
        rows: Counter[tuple[str, str, str]] = Counter()
        units: defaultdict[tuple[str, str, str], set[str]] = defaultdict(set)
        policy_units: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
        allocations_of_unit: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
        for message in messages:
            properties = message.get("properties") or {}
            policy = str(properties.get("policy_key") or properties.get("policy_id"))
            allocation = str(properties.get("allocation_key") or properties.get("allocation_name"))
            row_type = str(properties.get("source_type"))
            unit = str(properties.get("unit_key"))
            rows[(policy, allocation, row_type)] += 1
            units[(policy, allocation, row_type)].add(unit)
            policy_units[(policy, row_type)].add(unit)
            allocations_of_unit[(policy, unit)].add(allocation)
        message_ids = [message.get("messageId") for message in messages]
        return {
            "requests": self.request_count,
            "batches": len(self.batches),
            "messages": len(messages),
            "duplicate_message_ids": len(message_ids) - len(set(message_ids)),
            "repeated_rows": sum(rows.values()) - sum(len(found) for found in units.values()),
            "units_in_several_allocations": sum(
                1 for found in allocations_of_unit.values() if len(found) > 1
            ),
            "assignments": [
                {
                    "policy": policy,
                    "allocation": allocation,
                    "type": row_type,
                    "rows": rows[(policy, allocation, row_type)],
                    "units": len(found),
                    "share": round(len(found) / len(policy_units[(policy, row_type)]), 4),
                }
                for (policy, allocation, row_type), found in sorted(units.items())
            ],
        }


def _authorized(authorization: str | None, write_key: str) -> bool:
    if authorization is None or not authorization.startswith("Basic "):
        return False
    try:
        decoded = base64.b64decode(authorization[len("Basic ") :]).decode("utf-8")
    except ValueError:
        return False
    return decoded.partition(":")[0] == write_key


def _handler_for(collector: FakeCollector) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            if self.path != BATCH_PATH:
                self._send(404, {"error": "not found"})
                return
            length = int(self.headers.get("Content-Length") or 0)
            status, answer = collector.receive(
                self.headers.get("Authorization"), self.rfile.read(length)
            )
            self._send(status, answer)

        def do_GET(self) -> None:
            if self.path == "/messages":
                self._send(200, {"messages": collector.messages})
            elif self.path == "/summary":
                self._send(200, collector.summary())
            else:
                self._send(404, {"error": "not found"})

        def log_message(self, format: str, *args: Any) -> None:
            """Keeps the terminal and the test output quiet."""

        def _send(self, status: int, body: dict[str, Any]) -> None:
            data = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="A local Segment-compatible fake collector.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--write-key", default=None, help="require this write key")
    parser.add_argument(
        "--fail-status", type=int, default=None, help="answer every batch with this status"
    )
    args = parser.parse_args()
    collector = FakeCollector(host=args.host, port=args.port, write_key=args.write_key)
    collector.fail_status = args.fail_status
    print(f"Fake collector listening on {collector.url}", flush=True)
    print(f"Summary: http://{args.host}:{collector.port}/summary", flush=True)
    with contextlib.suppress(KeyboardInterrupt):
        collector.serve_forever()


if __name__ == "__main__":
    main()
