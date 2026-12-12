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
import dataclasses
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Annotated, Any, cast

from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from traffical import TrafficalClient

from feed_service.assignment_rows import assignment_row
from feed_service.forwarding import AssignmentPipeline
from feed_service.parameters import FEED_DEFAULTS, FeedParams
from feed_service.ranking import CATALOGUE, rank
from feed_service.settings import Settings
from feed_service.traffical_client import build_traffical_client, log_contained_error

logger = logging.getLogger("feed_service")


class FeedItem(BaseModel):
    id: str
    title: str
    age_hours: int
    likes: int


class FeedParameters(BaseModel):
    """The parameter values this response was built with."""

    recency_weight: float
    popularity_weight: float
    recency_half_life_hours: float
    page_size: int


class FeedResponse(BaseModel):
    user_id: str
    parameters: FeedParameters
    items: list[FeedItem]
    decision_id: str
    reason: str | None
    # Only in response delivery mode: the rows the caller reports.
    assignments: list[dict[str, Any]] | None = None


def get_traffical(request: Request) -> TrafficalClient:
    """The process's Traffical client, for handlers to depend on."""
    return cast(TrafficalClient, request.app.state.traffical)


def get_settings(request: Request) -> Settings:
    return cast(Settings, request.app.state.settings)


Traffical = Annotated[TrafficalClient, Depends(get_traffical)]
ServiceSettings = Annotated[Settings, Depends(get_settings)]


def create_app(settings: Settings | None = None) -> FastAPI:
    """Builds the app. ``settings`` is for tests; by default they come from the environment."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        resolved = settings if settings is not None else Settings.from_env()
        # Server delivery mode: assignment rows go to a queue in memory, and
        # a background thread posts them to the collector.
        pipeline = (
            AssignmentPipeline.start(resolved, on_error=log_contained_error)
            if resolved.assignment_delivery == "server"
            else None
        )
        traffical = build_traffical_client(
            resolved, assignment_logger=pipeline.sink if pipeline is not None else None
        )
        # Waits for the first bundle, but not forever. Without one the
        # service still starts and serves FEED_DEFAULTS while the SDK keeps
        # fetching in the background.
        ready = await asyncio.to_thread(traffical.wait_for_ready, resolved.ready_timeout_seconds)
        if not ready:
            logger.warning(
                "No Traffical bundle after %.1f s, serving defaults until one arrives",
                resolved.ready_timeout_seconds,
            )
        app.state.settings = resolved
        app.state.traffical = traffical
        app.state.assignment_pipeline = pipeline
        try:
            yield
        finally:
            # The client first, the pipeline second. A closed client adds no
            # more rows, so the sink's final flush sees the complete queue.
            # Both calls are bounded, see Settings.shutdown_budget_seconds.
            await asyncio.to_thread(traffical.close, resolved.close_timeout_seconds)
            if pipeline is not None:
                await asyncio.to_thread(pipeline.close, resolved.sink_close_timeout_seconds)

    app = FastAPI(title="Feed service", lifespan=lifespan)

    @app.get("/feed", response_model=FeedResponse, response_model_exclude_none=True)
    async def feed(
        traffical: Traffical,
        service_settings: ServiceSettings,
        user_id: str = Query(min_length=1, max_length=256),
        platform: str | None = Query(default=None, max_length=32),
    ) -> FeedResponse:
        # The context says who is asking. "userId" is the unit key the
        # project buckets on. Other fields, such as the platform, are there
        # for policies that only apply to part of the traffic.
        context: dict[str, Any] = {"userId": user_id}
        if platform is not None:
            context["platform"] = platform

        # One call for every parameter the feed reads. It is a local lookup
        # against the bundle in memory, well under a millisecond, so it is
        # fine to call from an async handler.
        decision = traffical.decide(context, FEED_DEFAULTS)
        params = FeedParams.from_decision(decision)

        items = rank(CATALOGUE, params)

        # The feed is about to be returned, which is this service's best
        # signal that the user will see it.
        traffical.track_exposure(decision)

        assignments: list[dict[str, Any]] | None = None
        if service_settings.assignment_delivery == "response":
            assignments = [
                assignment_row(entry) for entry in traffical.assignment_entries(decision)
            ]

        return FeedResponse(
            user_id=user_id,
            parameters=FeedParameters(**dataclasses.asdict(params)),
            items=[FeedItem(**dataclasses.asdict(item)) for item in items],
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
        snapshot = _snapshot(request)
        return {"status": _status(snapshot), **snapshot}

    @app.get("/readyz")
    async def readyz(request: Request, service_settings: ServiceSettings) -> JSONResponse:
        """Readiness. 503 until the client holds a bundle, unless configured otherwise."""
        snapshot = _snapshot(request)
        has_bundle = bool(snapshot["traffical"]["has_bundle"])
        ready = has_bundle or not service_settings.readyz_requires_bundle
        body = {"ready": ready, "status": _status(snapshot), **snapshot}
        return JSONResponse(body, status_code=200 if ready else 503)

    @app.post("/internal/refresh-config")
    async def refresh_config(traffical: Traffical) -> dict[str, Any]:
        """Fetches the bundle now instead of at the next interval.

        The fetch runs on the calling thread, so it is moved off the event
        loop. Keep this route off the public network.
        """
        refreshed = await asyncio.to_thread(traffical.refresh_config)
        return {
            "refreshed": refreshed,
            "config_version": traffical.get_diagnostics().config_version,
        }

    return app


def _snapshot(request: Request) -> dict[str, Any]:
    """What ``/healthz`` and ``/readyz`` report.

    The client's counters are monotonic for the lifetime of the process.
    Alert on how fast they grow, not on their absolute value.
    """
    diagnostics = get_traffical(request).get_diagnostics()
    snapshot: dict[str, Any] = {"traffical": dataclasses.asdict(diagnostics)}
    pipeline = cast("AssignmentPipeline | None", request.app.state.assignment_pipeline)
    if pipeline is not None:
        snapshot["assignment_sink"] = pipeline.stats()
    return snapshot


def _status(snapshot: Mapping[str, Any]) -> str:
    """``ok`` or ``degraded``, from current state only (not from lifetime counters)."""
    traffical = snapshot["traffical"]
    if not traffical["has_bundle"] or traffical["consecutive_config_fetch_failures"] > 0:
        return "degraded"
    return "ok"


app = create_app()
