"""FastAPI HTTP + WebSocket mock feed server for single-series and multi-series replays."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from mstint.ops.security import verify_admin_token
from mstint.replay.generator import build_sample_snapshots, load_seed_snapshot
from mstint.replay.models import (
    REPLAY_SCHEMA_VERSION,
    ReplayControlAction,
    ReplayControlRequest,
    ReplayRecord,
    ReplayRecordKind,
    ReplayStatus,
    ReplayStreamMode,
)
from mstint.replay.player import ReplayEngine, ReplayFrame
from mstint.replay.recorder import load_replay_records
from mstint.schema.enums import SeriesId
from mstint.schema.hub import build_hub_payload, summarize_live_snapshot
from mstint.schema.models import LiveTimingSnapshot


@dataclass
class _ClientSubscription:
    websocket: WebSocket
    mode: ReplayStreamMode
    has_base_snapshot: bool = False
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class ReplayFeedHub:
    """Coordinates a ReplayEngine background loop with REST and WebSocket subscribers."""

    def __init__(self, engine: ReplayEngine) -> None:
        self.engine = engine
        self._clients: dict[WebSocket, _ClientSubscription] = {}
        self._task: asyncio.Task[None] | None = None
        self._restart_signal: asyncio.Event | None = None
        self._stopped = False

    def _get_restart_signal(self) -> asyncio.Event:
        if self._restart_signal is None:
            self._restart_signal = asyncio.Event()
        return self._restart_signal

    async def start(self) -> None:
        """Start the background playback and fan-out task."""
        if self._task is not None:
            return
        self._stopped = False
        self._task = asyncio.create_task(self._run_broadcast_loop(), name="mstint-replay-hub")

    async def stop(self) -> None:
        """Stop playback and close all connected WebSocket clients."""
        self._stopped = True
        self.engine.stop()
        if self._restart_signal is not None:
            self._restart_signal.set()
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

        for ws in list(self._clients):
            with contextlib.suppress(Exception):
                await ws.close()
        self._clients.clear()
        self.engine.set_connected_clients(0)

    def apply_control(self, req: ReplayControlRequest) -> ReplayStatus:
        """Apply live speed, pause/resume, loop, or seek controls to the running replay."""
        if req.speed is not None:
            self.engine.set_speed(req.speed)
        if req.loop is not None:
            self.engine.set_loop(req.loop)
        if req.seek_offset_ms is not None:
            self.engine.seek(req.seek_offset_ms)
            self._reset_client_bases()
        if req.action == ReplayControlAction.PAUSE:
            self.engine.pause()
        elif req.action == ReplayControlAction.RESUME:
            self.engine.resume()
        elif req.action == ReplayControlAction.RESTART:
            self.engine.restart()
            self.engine.resume()
            self._reset_client_bases()

        if self._restart_signal is not None:
            self._restart_signal.set()
        return self.engine.status()

    def _reset_client_bases(self) -> None:
        for sub in self._clients.values():
            sub.has_base_snapshot = False

    async def register_client(self, websocket: WebSocket, mode: ReplayStreamMode) -> None:
        """Accept a WebSocket subscriber and push current snapshot state if available."""
        await websocket.accept()
        sub = _ClientSubscription(websocket=websocket, mode=mode, has_base_snapshot=False)
        self._clients[websocket] = sub
        self.engine.set_connected_clients(len(self._clients))

        if mode in (ReplayStreamMode.SNAPSHOT, ReplayStreamMode.DELTA):
            current = self.engine.current_snapshot
            if current is not None:
                envelope = {
                    "type": "snapshot",
                    "offsetMs": self.engine.status().current_offset_ms,
                    "sequence": current.sequence,
                    "payload": current.model_dump(mode="json", by_alias=True),
                }
                async with sub.send_lock:
                    await websocket.send_json(envelope)
                sub.has_base_snapshot = True

    async def send_pong(self, websocket: WebSocket) -> None:
        """Reply with a keepalive pong without racing broadcast sends."""
        sub = self._clients.get(websocket)
        if sub is None:
            await websocket.send_json({"type": "pong"})
            return
        async with sub.send_lock:
            await websocket.send_json({"type": "pong"})

    def unregister_client(self, websocket: WebSocket) -> None:
        """Remove a disconnected WebSocket subscriber."""
        self._clients.pop(websocket, None)
        self.engine.set_connected_clients(len(self._clients))

    def _build_message(self, sub: _ClientSubscription, frame: ReplayFrame) -> dict[str, Any] | None:
        if sub.mode == ReplayStreamMode.RAW:
            return {
                "type": "raw",
                "offsetMs": frame.record.offset_ms,
                "kind": frame.record.kind.value,
                "source": frame.record.source,
                "payload": frame.record.payload,
            }

        if frame.snapshot is None:
            return None

        if sub.mode == ReplayStreamMode.DELTA and sub.has_base_snapshot and frame.delta is not None:
            return {
                "type": "delta",
                "offsetMs": frame.record.offset_ms,
                "sequence": frame.delta.sequence,
                "payload": frame.delta.model_dump(mode="json", by_alias=True),
            }

        sub.has_base_snapshot = True
        return {
            "type": "snapshot",
            "offsetMs": frame.record.offset_ms,
            "sequence": frame.snapshot.sequence,
            "payload": frame.snapshot.model_dump(mode="json", by_alias=True),
        }

    async def _broadcast_frame(self, frame: ReplayFrame) -> None:
        if not self._clients:
            return

        stale: list[WebSocket] = []
        for ws, sub in list(self._clients.items()):
            message = self._build_message(sub, frame)
            if message is None:
                continue
            try:
                async with sub.send_lock:
                    await ws.send_json(message)
            except Exception:
                stale.append(ws)

        for ws in stale:
            self.unregister_client(ws)

    async def _run_broadcast_loop(self) -> None:
        signal = self._get_restart_signal()
        while not self._stopped:
            async for frame in self.engine.iter_frames():
                if self._stopped:
                    return
                await self._broadcast_frame(frame)

            if self._stopped:
                return

            # Replay finished without looping; wait until restart/seek or shutdown.
            signal.clear()
            if not self.engine.status().finished:
                continue
            await signal.wait()


async def _serve_hub_websocket(
    websocket: WebSocket,
    hub: ReplayFeedHub,
    mode: ReplayStreamMode,
) -> None:
    await hub.register_client(websocket, mode)
    try:
        while True:
            raw_text = await websocket.receive_text()
            if raw_text.strip().lower() == "ping":
                await hub.send_pong(websocket)
    except WebSocketDisconnect:
        hub.unregister_client(websocket)
    except Exception:
        hub.unregister_client(websocket)


def _active_snapshots_from_hubs(hubs: Mapping[SeriesId, ReplayFeedHub]) -> list[LiveTimingSnapshot]:
    snapshots: list[LiveTimingSnapshot] = []
    for series_id in sorted(hubs, key=lambda sid: sid.value):
        hub = hubs[series_id]
        snap = hub.engine.current_snapshot
        if snap is None:
            for rec in hub.engine.records:
                if rec.kind == ReplayRecordKind.SNAPSHOT:
                    snap = rec.to_snapshot(mark_replay_health=True)
                    break
        if snap is not None:
            snapshots.append(snap)
    return snapshots


def _build_replay_schedule_entries(
    hubs: Mapping[SeriesId, ReplayFeedHub],
    *,
    now: datetime,
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for idx, snap in enumerate(_active_snapshots_from_hubs(hubs)):
        # Keep active replay streams inside an open live window around current UTC time.
        starts_at = now - timedelta(minutes=25 + idx * 5)
        ends_at = now + timedelta(minutes=95 + idx * 10)
        entries.append(
            {
                "sessionId": f"replay-{snap.series_id.value}-{snap.session.session_id}",
                "seriesId": snap.series_id.value,
                "eventId": snap.event_id,
                "eventName": snap.event_name,
                "sessionName": snap.session.name,
                "sessionType": snap.session.type.value,
                "startsAt": starts_at.isoformat(),
                "endsAt": ends_at.isoformat(),
                "preWindowMinutes": 15,
                "postWindowMinutes": 30,
                "enabled": True,
                "adapterConfig": {},
                "isActiveWindow": True,
            }
        )
    return entries


def create_replay_app_from_engine(
    engine: ReplayEngine,
    *,
    cors_origins: Sequence[str] = ("*",),
    admin_token: str | None = None,
) -> FastAPI:
    """Create a FastAPI Mock Feed Server wired to an existing single-series ReplayEngine."""
    hub = ReplayFeedHub(engine)
    target_series = engine.records[0].series_id
    hubs = {target_series: hub}

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await hub.start()
        try:
            yield
        finally:
            await hub.stop()

    app = FastAPI(
        title="M-Stint Mock Replay Feed Server",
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
    app.state.replay_hub = hub

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "replay": hub.engine.status().model_dump(mode="json", by_alias=True),
        }

    @app.get("/api/replay/status")
    async def get_replay_status() -> dict[str, Any]:
        return hub.engine.status().model_dump(mode="json", by_alias=True)

    @app.post("/api/replay/control")
    async def control_replay(body: ReplayControlRequest, request: Request) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        updated = hub.apply_control(body)
        return updated.model_dump(mode="json", by_alias=True)

    @app.get("/api/live")
    async def list_live() -> list[dict[str, Any]]:
        snap = hub.engine.current_snapshot
        return [summarize_live_snapshot(snap)] if snap is not None else []

    @app.get("/api/live/{series_id}")
    async def get_live_snapshot(series_id: SeriesId) -> dict[str, Any]:
        if series_id != target_series:
            raise HTTPException(
                status_code=404,
                detail=(
                    f"Replay server is loaded with {target_series.value!r}, "
                    f"not {series_id.value!r}"
                ),
            )
        snapshot = hub.engine.current_snapshot
        if snapshot is None:
            raise HTTPException(status_code=503, detail="No snapshot emitted yet")
        return snapshot.model_dump(mode="json", by_alias=True)

    @app.get("/api/hub")
    async def replay_hub() -> dict[str, Any]:
        now = datetime.now(UTC)
        live_snaps = [hub.engine.current_snapshot] if hub.engine.current_snapshot else []
        scheduled = _build_replay_schedule_entries(hubs, now=now)
        return build_hub_payload(
            live_snapshots=live_snaps,
            scheduled_sessions=scheduled,
            now=now,
        )

    @app.websocket("/ws/live/{series_id}")
    async def ws_live_feed(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: Annotated[ReplayStreamMode, Query()] = ReplayStreamMode.SNAPSHOT,
    ) -> None:
        if series_id != target_series:
            await websocket.close(code=4004, reason=f"Series {series_id.value} not loaded")
            return
        await _serve_hub_websocket(websocket, hub, mode)

    @app.websocket("/live/{series_id}")
    async def ws_live_alias(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: Annotated[ReplayStreamMode, Query()] = ReplayStreamMode.SNAPSHOT,
    ) -> None:
        if series_id != target_series:
            await websocket.close(code=4004, reason=f"Series {series_id.value} not loaded")
            return
        await _serve_hub_websocket(websocket, hub, mode)

    return app


def build_showcase_replay_engines(
    *,
    series_ids: Sequence[SeriesId] | None = None,
    speed: float = 1.0,
    loop: bool = True,
    paused: bool = False,
    frame_count: int = 12,
    step_ms: int = 1500,
    max_sleep_sec: float | None = None,
) -> dict[SeriesId, ReplayEngine]:
    """Construct looping in-memory ReplayEngines covering every requested series cleanly."""
    targets = list(series_ids) if series_ids is not None else list(SeriesId)
    engines: dict[SeriesId, ReplayEngine] = {}

    for series_id in targets:
        seed = load_seed_snapshot(series_id)
        snapshots = build_sample_snapshots(seed, frame_count=frame_count, step_ms=step_ms)
        records = [
            ReplayRecord(
                schema_version=REPLAY_SCHEMA_VERSION,
                offset_ms=idx * step_ms,
                recorded_at_ms=snap.timestamp_ms,
                series_id=snap.series_id,
                session_id=snap.session.session_id,
                kind=ReplayRecordKind.SNAPSHOT,
                source="showcase-seed",
                payload=snap.model_dump(mode="json", by_alias=True),
            )
            for idx, snap in enumerate(snapshots)
        ]
        engines[series_id] = ReplayEngine(
            records,
            speed=speed,
            loop=loop,
            paused=paused,
            max_sleep_sec=max_sleep_sec,
        )
    return engines


def create_multi_replay_app(
    engines: Mapping[SeriesId, ReplayEngine],
    *,
    cors_origins: Sequence[str] = ("*",),
    admin_token: str | None = None,
    real_calendar_fetcher: Callable[[], Awaitable[Sequence[Any]]] | None = None,
    calendar_refresh_sec: float = 21_600.0,
) -> FastAPI:
    """Create a FastAPI Showcase Replay Server streaming multiple series and `/api/hub` live."""
    if not engines:
        raise ValueError("create_multi_replay_app requires at least one ReplayEngine")

    hubs: dict[SeriesId, ReplayFeedHub] = {
        series_id: ReplayFeedHub(engine) for series_id, engine in engines.items()
    }
    cached_real_sessions: list[Any] = []
    calendar_task: asyncio.Task[None] | None = None

    async def _refresh_calendar_loop() -> None:
        assert real_calendar_fetcher is not None
        while True:
            with contextlib.suppress(Exception):
                fetched = list(await real_calendar_fetcher())
                if fetched:
                    cached_real_sessions[:] = fetched
            await asyncio.sleep(calendar_refresh_sec)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        nonlocal calendar_task
        for hub in hubs.values():
            await hub.start()
        if real_calendar_fetcher is not None:
            calendar_task = asyncio.create_task(
                _refresh_calendar_loop(),
                name="mstint-replay-calendar-sync",
            )
        try:
            yield
        finally:
            if calendar_task is not None:
                calendar_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await calendar_task
                calendar_task = None
            for hub in hubs.values():
                await hub.stop()

    app = FastAPI(
        title="M-Stint Multi-Series Showcase Replay Server",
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
    app.state.replay_hubs = hubs

    @app.get("/health")
    async def health() -> dict[str, Any]:
        primary_series = SeriesId.F1 if SeriesId.F1 in hubs else next(iter(hubs))
        return {
            "status": "ok",
            "mode": "multi-replay",
            "liveSeries": [sid.value for sid in hubs],
            "replay": hubs[primary_series].engine.status().model_dump(mode="json", by_alias=True),
            "series": {
                sid.value: hub.engine.status().model_dump(mode="json", by_alias=True)
                for sid, hub in hubs.items()
            },
        }

    @app.get("/api/replay/status")
    async def get_multi_replay_status() -> dict[str, Any]:
        return {
            sid.value: hub.engine.status().model_dump(mode="json", by_alias=True)
            for sid, hub in hubs.items()
        }

    @app.post("/api/replay/control")
    async def control_multi_replay(
        body: ReplayControlRequest,
        request: Request,
    ) -> dict[str, Any]:
        verify_admin_token(admin_token, request)
        return {
            sid.value: hub.apply_control(body).model_dump(mode="json", by_alias=True)
            for sid, hub in hubs.items()
        }

    @app.get("/api/live")
    async def list_live() -> list[dict[str, Any]]:
        snaps = [
            hub.engine.current_snapshot
            for hub in hubs.values()
            if hub.engine.current_snapshot is not None
        ]
        return [summarize_live_snapshot(snap) for snap in snaps]

    @app.get("/api/live/{series_id}")
    async def get_live_snapshot(series_id: SeriesId) -> dict[str, Any]:
        hub = hubs.get(series_id)
        if hub is None:
            raise HTTPException(
                status_code=404,
                detail=f"Series {series_id.value!r} is not loaded on this replay server",
            )
        snapshot = hub.engine.current_snapshot
        if snapshot is None:
            for rec in hub.engine.records:
                if rec.kind == ReplayRecordKind.SNAPSHOT:
                    snapshot = rec.to_snapshot(mark_replay_health=True)
                    break
        if snapshot is None:
            raise HTTPException(status_code=503, detail="No snapshot emitted yet")
        return snapshot.model_dump(mode="json", by_alias=True)

    @app.get("/api/hub")
    async def global_hub() -> dict[str, Any]:
        now = datetime.now(UTC)
        live_snaps = _active_snapshots_from_hubs(hubs)
        fallback_entries = _build_replay_schedule_entries(hubs, now=now)
        active_real = [
            sess
            for sess in cached_real_sessions
            if sess.ends_at + timedelta(minutes=sess.post_window_minutes) >= now
        ]
        if active_real:
            real_series = {sess.series_id.value for sess in active_real}
            remaining_fallback = [
                entry for entry in fallback_entries if entry["seriesId"] not in real_series
            ]
            scheduled: list[Any] = [*active_real, *remaining_fallback]
        else:
            scheduled = fallback_entries
        return build_hub_payload(
            live_snapshots=live_snaps,
            scheduled_sessions=scheduled,
            now=now,
        )

    @app.websocket("/ws/live/{series_id}")
    async def ws_live_feed(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: Annotated[ReplayStreamMode, Query()] = ReplayStreamMode.DELTA,
    ) -> None:
        hub = hubs.get(series_id)
        if hub is None:
            await websocket.close(code=4004, reason=f"Series {series_id.value} not loaded")
            return
        await _serve_hub_websocket(websocket, hub, mode)

    @app.websocket("/live/{series_id}")
    async def ws_live_alias(
        websocket: WebSocket,
        series_id: SeriesId,
        mode: Annotated[ReplayStreamMode, Query()] = ReplayStreamMode.DELTA,
    ) -> None:
        hub = hubs.get(series_id)
        if hub is None:
            await websocket.close(code=4004, reason=f"Series {series_id.value} not loaded")
            return
        await _serve_hub_websocket(websocket, hub, mode)

    return app


def create_replay_app(
    replay_path: Path | str,
    *,
    speed: float = 1.0,
    loop: bool = False,
    paused: bool = False,
    max_sleep_sec: float | None = None,
    cors_origins: Sequence[str] = ("*",),
    admin_token: str | None = None,
) -> FastAPI:
    """Load a JSONL replay recording and construct the FastAPI Mock Feed Server."""
    records = load_replay_records(replay_path, validate_snapshots=True)
    engine = ReplayEngine(
        records,
        speed=speed,
        loop=loop,
        paused=paused,
        max_sleep_sec=max_sleep_sec,
    )
    return create_replay_app_from_engine(
        engine,
        cors_origins=cors_origins,
        admin_token=admin_token,
    )
