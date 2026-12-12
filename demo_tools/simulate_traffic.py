"""Requests the feed for many users, the way a calling service would.

    python -m demo_tools.simulate_traffic --users 2000

Every user asks from one of three platforms, so a policy that only applies
to one platform has traffic to work with. The script prints how many
requests were answered with each set of parameter values.

When the service runs in response delivery mode, every answer carries the
assignment rows of that request. Pass ``--report-to`` to play the caller that
reports them: the rows are wrapped in the same Segment-compatible envelope
and posted to the collector, once per unit, policy and allocation.
"""

from __future__ import annotations

import argparse
from typing import Any

import httpx

from feed_service.assignment_rows import track_envelope

REPORT_BATCH_SIZE = 100
PLATFORMS = ("ios", "android", "web")


def main() -> None:
    parser = argparse.ArgumentParser(description="Send feed requests for many users.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--users", type=int, default=2000)
    parser.add_argument("--repeat", type=int, default=1, help="requests per user")
    parser.add_argument("--report-to", default=None, help="collector batch URL (response mode)")
    parser.add_argument("--write-key", default="demo-write-key")
    args = parser.parse_args()

    served: dict[str, int] = {}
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
                response = http.get(
                    f"{args.base_url}/feed",
                    params={"user_id": f"user-{index}", "platform": PLATFORMS[index % 3]},
                )
                response.raise_for_status()
                body = response.json()
                values = _describe(body["parameters"])
                served[values] = served.get(values, 0) + 1
                for row in body.get("assignments") or []:
                    # The response carries a row on every request, and each
                    # request is a new decision with a new id. The caller
                    # decides how often to report one.
                    key = (row["unit_key"], row["policy_key"], row["allocation_key"])
                    if key not in reported:
                        reported.add(key)
                        pending.append(track_envelope(row))
                report()
        report(force=True)

    total = sum(served.values())
    print(f"{total} requests")
    for values, count in sorted(served.items()):
        print(f"  {values}: {count} ({count / total:.1%})")
    if args.report_to is not None:
        print(f"reported {len(reported)} assignment rows to {args.report_to}")


def _describe(parameters: dict[str, Any]) -> str:
    return (
        f"recency_weight={parameters['recency_weight']:g} "
        f"popularity_weight={parameters['popularity_weight']:g} "
        f"page_size={parameters['page_size']}"
    )


if __name__ == "__main__":
    main()
