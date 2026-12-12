"""Requests the feed for many users, the way a calling service would.

    python -m demo_tools.simulate_traffic --users 2000

When the service runs in response delivery mode, every answer carries the
assignment rows of that request. Pass ``--report-to`` to play the caller that
reports them: the rows are wrapped in the same Segment-compatible envelope
and posted to the collector, once per unit, policy and allocation.
"""

from __future__ import annotations

import argparse
from typing import Any

import httpx

from feed_service.forwarding import track_envelope

REPORT_BATCH_SIZE = 100


def main() -> None:
    parser = argparse.ArgumentParser(description="Send feed requests for many users.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--users", type=int, default=2000)
    parser.add_argument("--repeat", type=int, default=1, help="requests per user")
    parser.add_argument("--report-to", default=None, help="collector batch URL (response mode)")
    parser.add_argument("--write-key", default="demo-write-key")
    args = parser.parse_args()

    rankings: dict[str, int] = {}
    reported: set[tuple[str, str, str]] = set()
    pending: list[dict[str, Any]] = []

    with httpx.Client(timeout=5.0) as http:

        def report(force: bool = False) -> None:
            if args.report_to is None or not pending:
                return
            if len(pending) < REPORT_BATCH_SIZE and not force:
                return
            http.post(
                args.report_to, json={"batch": pending}, auth=(args.write_key, "")
            ).raise_for_status()
            pending.clear()

        for _ in range(args.repeat):
            for index in range(args.users):
                response = http.get(f"{args.base_url}/feed", params={"user_id": f"user-{index}"})
                response.raise_for_status()
                body = response.json()
                rankings[body["ranking"]] = rankings.get(body["ranking"], 0) + 1
                for row in body.get("assignments") or []:
                    # The response carries a row on every request, and each
                    # request is a new decision with a new id. The caller
                    # decides how often to report one.
                    key = (row["unit_key"], row["policy_id"], row["allocation_name"])
                    if key not in reported:
                        reported.add(key)
                        pending.append(track_envelope(row, "userId"))
                report()
        report(force=True)

    total = sum(rankings.values())
    print(f"{total} requests")
    for ranking, count in sorted(rankings.items()):
        print(f"  ranking={ranking}: {count} ({count / total:.1%})")
    if args.report_to is not None:
        print(f"reported {len(reported)} assignment rows to {args.report_to}")


if __name__ == "__main__":
    main()
