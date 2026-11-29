"""Unified FastAPI real-time engine with REST snapshots, throttled delta WS, and scheduler."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from mstint.adapters import ADAPTER_REGISTRY
from mstint.engine.broadcaster import LiveStreamMode, LiveTimingBroadcaster
from mstint.engine.calendar_sync import (
    DEFAULT_F1_CALENDAR_URL,
    CalendarSyncService,
)
from mstint.engine.scheduler import (
    AdapterFactory,
    ScheduledSession,
    ScheduleRepository,
    SessionScheduler,
    SQLiteScheduleRepository,
)
from mstint.engine.store import InMemoryStateStore, TimingStateStore
from mstint.ops.security import verify_admin_token
from mstint.schema.enums import SeriesId
from mstint.schema.hub import build_hub_payload, summarize_live_snapshot

if TYPE_CHECKING:
    from mstint.ops.alerts import FeedWatchdog, WebhookAlertNotifier


def create_engine_app(
    *,
    store: TimingStateStore | None = None,
    repository: ScheduleRepository | None = None,
    throttle_ms: int = 300,
    scheduler_interval_sec: float = 30.0,
    adapter_factory: AdapterFactory | None = None,
    auto_start_scheduler: bool = True,
    cors_origins: Sequence[str] = ("*",),
    alert_notifier: WebhookAlertNotifier | None = None,
    watchdog_stall_ms: int = 30_000,
    watchdog_interval_sec: float = 10.0,
    admin_token: str | None = None,
    auto_sync_calendars: bool = False,
    calendar_sync_interval_sec: float = 21_600.0,
    f1_calendar_url: str = DEFAULT_F1_CALENDAR_URL,
    nascar_calendar_url: str | None = None,
) -> FastAPI:
    """Create the Phase 4+ FastAPI + WebSocket real-time timing backend."""
    from mstint.ops.alerts import FeedWatchdog

    state_store = store or InMemoryStateStore()
    schedule_repo = repository or SQLiteScheduleRepository(":memory:")
    broadcaster = LiveTimingBroadcaster(state_store, throttle_ms=throttle_ms)
    scheduler = SessionScheduler(
        schedule_repo,
        broadcaster,
        adapter_factory=adapter_factory,
    )
    watchdog: FeedWatchdog | None = (
        FeedWatchdog(
            scheduler,
            alert_notifier,
            stall_threshold_ms=watchdog_stall_ms,
        )
        if alert_notifier is not None
        else None
    )
    calendar_sync = CalendarSyncService(
        schedule_repo,
        scheduler=scheduler,
        f1_url=f1_calendar_url,
        nascar_url=nascar_calendar_url,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if auto_start_scheduler:
            await scheduler.reconcile_once()
            scheduler.start_loop(interval_sec=scheduler_interval_sec)
        if auto_sync_calendars:
            calendar_sync.start_loop(interval_sec=calendar_sync_interval_sec)
        if watchdog is not None:
            watchdog.start_loop(interval_sec=watchdog_interval_sec)
        try:
            yield
        finally:
            await calendar_sync.stop()
            if watchdog is not None:
                await watchdog.stop()
            await scheduler.stop_all()
            await broadcaster.shutdown()

    app = FastAPI(
        title="M-Stint Real-Time Timing Engine",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(cors_origins),
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.state.store = state_store
    app.state.repository = schedule_repo
    app.state.broadcaster = broadcaster
    app.state.scheduler = scheduler
    app.state.watchdog = watchdog
    app.state.calendar_sync = calendar_sync

    @app.get("/health")
    async def health() -> dict[str, Any]:
        live_snaps = await state_store.list_live_snapshots()
        return {
            "status": "ok",
            "throttleMs": broadcaster.throttle_ms,
            "liveSeries": [snap.series_id.value for snap in live_snaps],
            "activeWorkers": scheduler.active_session_ids,
        }

    @app.get("/api/live")
    async def list_live_sessions() -> list[dict[str, Any]]:
        live_snaps = await state_store.list_live_snapshots()
        return [summarize_live_snapshot(snap) for snap in live_snaps]

    @app.get("/api/live/{series_id}")
    async def get_live_snapshot(series_id: SeriesId) -> dict[str, Any]:
        snapshot = await state_store.get_snapshot(series_id)
        if snapshot is None:
            raise HTTPException(
                status_code=404,
                detail=f"No live snapshot currently available for series {series_id.value!r}",
            )
        return snapshot.model_dump(mode="json", by_alias=True)

    async def _handle_live_ws(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: LiveStreamMode,
    ) -> None:
        await broadcaster.register_client(websocket, series_id, mode)
        try:
            while True:
                msg = await websocket.receive_text()
                if msg.strip().lower() == "ping":
                    await broadcaster.send_pong(websocket, series_id)
        except WebSocketDisconnect:
            broadcaster.unregister_client(websocket, series_id)
        except Exception:
            broadcaster.unregister_client(websocket, series_id)

    @app.websocket("/ws/live/{series_id}")
    async def ws_live(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: Annotated[LiveStreamMode, Query()] = LiveStreamMode.DELTA,
    ) -> None:
        await _handle_live_ws(websocket, series_id, mode)

    @app.websocket("/live/{series_id}")
    async def ws_live_alias(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: Annotated[LiveStreamMode, Query()] = LiveStreamMode.DELTA,
    ) -> None:
        await _handle_live_ws(websocket, series_id, mode)

    @app.get("/api/schedule")
    async def list_schedule(
        series_id: Annotated[SeriesId | None, Query(alias="seriesId")] = None,
        only_enabled: Annotated[bool, Query(alias="onlyEnabled")] = False,
    ) -> list[dict[str, Any]]:
        sessions = schedule_repo.list_sessions(series_id=series_id, only_enabled=only_enabled)
        return [sess.model_dump(mode="json", by_alias=True) for sess in sessions]

    @app.post("/api/schedule", status_code=201)
    async def upsert_schedule(
        session: ScheduledSession,
        request: Request,
    ) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        saved = schedule_repo.upsert_session(session)
        await scheduler.reconcile_once()
        return saved.model_dump(mode="json", by_alias=True)

    @app.post("/api/schedule/bulk", status_code=201)
    async def upsert_schedule_bulk(
        sessions: list[ScheduledSession],
        request: Request,
    ) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        saved = [schedule_repo.upsert_session(sess) for sess in sessions]
        reconcile = await scheduler.reconcile_once()
        return {
            "count": len(saved),
            "sessions": [sess.model_dump(mode="json", by_alias=True) for sess in saved],
            "reconcile": reconcile.model_dump(mode="json", by_alias=True),
        }

    @app.delete("/api/schedule/{session_id}")
    async def delete_schedule(session_id: str, request: Request) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        deleted = schedule_repo.delete_session(session_id)
        if not deleted:
            raise HTTPException(status_code=404, detail=f"Session {session_id!r} not found")
        reconcile = await scheduler.reconcile_once()
        return {
            "deleted": session_id,
            "reconcile": reconcile.model_dump(mode="json", by_alias=True),
        }

    @app.post("/api/schedule/reconcile")
    async def reconcile_schedule(request: Request) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        result = await scheduler.reconcile_once()
        return result.model_dump(mode="json", by_alias=True)

    @app.post("/api/schedule/sync")
    async def sync_real_schedule(
        request: Request,
        only_future: Annotated[bool, Query(alias="onlyFuture")] = True,
    ) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        result = await calendar_sync.sync_once(only_future=only_future)
        return result.model_dump(mode="json", by_alias=True)

    @app.get("/api/engine/metrics")
    async def engine_metrics() -> dict[str, Any]:
        return {
            "throttleMs": broadcaster.throttle_ms,
            "channels": broadcaster.metrics(),
            "workers": scheduler.worker_statuses(),
        }

    @app.get("/api/hub")
    async def global_hub() -> dict[str, Any]:
        live_snaps = await state_store.list_live_snapshots()
        scheduled = schedule_repo.list_sessions(only_enabled=True)
        return build_hub_payload(
            live_snapshots=live_snaps,
            scheduled_sessions=scheduled,
            available_series=set(ADAPTER_REGISTRY),
        )

    return app
