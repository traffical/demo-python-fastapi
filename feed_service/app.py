"""The feed service: one Traffical client per process, created in the lifespan.

Run it with uvicorn:

    uvicorn feed_service.app:app

or with gunicorn and uvicorn workers:

    gunicorn -c gunicorn.conf.py feed_service.app:app

In both cases the lifespan below is the hook that creates and closes the
client. Uvicorn runs it once per process, and so does each gunicorn worker
after it was forked.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any, cast

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from traffical import ParameterValue

from feed_service.experimentation import Experimentation, build_experimentation
from feed_service.ranking import (
    DEFAULT_PAGE_SIZE,
    DEFAULT_RANKING,
    MAX_PAGE_SIZE,
    RANKERS,
    rank,
)
from feed_service.settings import Settings

logger = logging.getLogger("feed_service")

# The values the feed uses when Traffical has nothing to say: no bundle yet,
# no matching policy, or a contained error. They are the control experience.
FEED_DEFAULTS: dict[str, ParameterValue] = {
    "feed.ranking": DEFAULT_RANKING,
    "feed.page_size": DEFAULT_PAGE_SIZE,
}


class FeedItem(BaseModel):
    id: str
    title: str
    age_hours: int
    likes: int


class FeedResponse(BaseModel):
    user_id: str
    ranking: str
    items: list[FeedItem]
    decision_id: str
    reason: str | None
    # Only in response delivery mode: the rows the caller reports.
    assignments: list[dict[str, Any]] | None = None


def create_app(settings: Settings | None = None) -> FastAPI:
    """Builds the app. ``settings`` is for tests; by default they come from the environment."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        resolved = settings if settings is not None else Settings.from_env()
        experimentation = build_experimentation(resolved)
        # Waits for the first bundle, but not forever. Without one the
        # service still starts and serves FEED_DEFAULTS while the SDK keeps
        # fetching in the background.
        ready = await asyncio.to_thread(
            experimentation.client.wait_for_ready, resolved.ready_timeout_seconds
        )
        if not ready:
            logger.warning(
                "No Traffical bundle after %.1f s, serving defaults until one arrives",
                resolved.ready_timeout_seconds,
            )
        app.state.experimentation = experimentation
        try:
            yield
        finally:
            # Bounded: see Settings.shutdown_budget_seconds.
            await asyncio.to_thread(experimentation.close)

    app = FastAPI(title="Feed service", lifespan=lifespan)

    @app.get("/feed", response_model=FeedResponse, response_model_exclude_none=True)
    async def feed(
        request: Request,
        user_id: str = Query(min_length=1, max_length=256),
        platform: str | None = Query(default=None, max_length=32),
    ) -> FeedResponse:
        experimentation = _experimentation(request)
        client = experimentation.client

        # A local lookup against the bundle in memory, well under a
        # millisecond, so it is fine to call from an async handler.
        context: dict[str, Any] = {"userId": user_id}
        if platform is not None:
            context["platform"] = platform
        decision = client.decide(context, FEED_DEFAULTS)

        ranking = _ranking(decision.assignments)
        items = rank(ranking, _page_size(decision.assignments))

        # The feed is about to be returned, which is this service's best
        # signal that the user will see it.
        client.track_exposure(decision)

        assignments: list[dict[str, Any]] | None = None
        if experimentation.settings.assignment_delivery == "response":
            assignments = [entry.to_row() for entry in client.assignment_entries(decision)]

        return FeedResponse(
            user_id=user_id,
            ranking=ranking,
            items=[FeedItem(**vars(item)) for item in items],
            decision_id=decision.decision_id,
            reason=decision.metadata.reason,
            assignments=assignments,
        )

    @app.get("/healthz")
    async def healthz(request: Request) -> dict[str, Any]:
        """Liveness. Always 200 while the process answers.

        A missing bundle or a failing collector is not fixed by a restart, so
        neither fails this probe. The body carries the SDK's diagnostics for
        dashboards and alerts.
        """
        snapshot = _experimentation(request).health()
        return {"status": _status(snapshot), **snapshot}

    @app.get("/readyz")
    async def readyz(request: Request) -> JSONResponse:
        """Readiness. 503 until the client holds a bundle, unless configured otherwise."""
        experimentation = _experimentation(request)
        snapshot = experimentation.health()
        has_bundle = bool(snapshot["traffical"]["has_bundle"])
        ready = has_bundle or not experimentation.settings.readyz_requires_bundle
        body = {"ready": ready, "status": _status(snapshot), **snapshot}
        return JSONResponse(body, status_code=200 if ready else 503)

    @app.post("/internal/refresh-config")
    async def refresh_config(request: Request) -> dict[str, Any]:
        """Fetches the bundle now instead of at the next interval.

        The fetch runs on the calling thread, so it is moved off the event
        loop. Keep this route off the public network.
        """
        client = _experimentation(request).client
        refreshed = await asyncio.to_thread(client.refresh_config)
        return {"refreshed": refreshed, "config_version": client.get_diagnostics().config_version}

    return app


def _experimentation(request: Request) -> Experimentation:
    return cast(Experimentation, request.app.state.experimentation)


def _ranking(assignments: Mapping[str, ParameterValue]) -> str:
    """The ranking to use. A value this build does not know falls back to the default.

    Config can be changed without a deploy, so a resolved value is input to
    validate like any other.
    """
    value = assignments.get("feed.ranking")
    return value if isinstance(value, str) and value in RANKERS else DEFAULT_RANKING


def _page_size(assignments: Mapping[str, ParameterValue]) -> int:
    value = assignments.get("feed.page_size")
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        return DEFAULT_PAGE_SIZE
    return max(1, min(int(value), MAX_PAGE_SIZE))


def _status(snapshot: Mapping[str, Any]) -> str:
    """``ok`` or ``degraded``, from current state only (not from lifetime counters)."""
    traffical = snapshot["traffical"]
    if not traffical["has_bundle"] or traffical["consecutive_config_fetch_failures"] > 0:
        return "degraded"
    return "ok"


app = create_app()
