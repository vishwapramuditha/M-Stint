"""Tests for Phase 7: webhook alerts, stall watchdog, Postgres repo, and Heroku ASGI factory."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from fastapi.testclient import TestClient

from mstint.deploy import (
    build_notifier_from_env,
    build_repository_from_env,
    build_state_store_from_env,
    create_app,
    parse_cors_origins,
)
from mstint.engine import (
    InMemoryStateStore,
    LiveTimingBroadcaster,
    PostgresScheduleRepository,
    RedisStateStore,
    ScheduledSession,
    SessionScheduler,
    SQLiteScheduleRepository,
    normalize_postgres_url,
    parse_jolpica_f1_calendar,
    parse_nascar_calendar,
    sync_calendars,
)
from mstint.ops import AlertChannelType, AlertEvent, FeedWatchdog, WebhookAlertNotifier
from mstint.replay import build_showcase_replay_engines, create_multi_replay_app
from mstint.schema import AdapterConnectionStatus, SeriesId, SessionType


class _FakeScheduler:
    def __init__(self, statuses: list[dict[str, Any]]) -> None:
        self.statuses = statuses

    def worker_statuses(self) -> list[dict[str, Any]]:
        return self.statuses


def test_discord_and_telegram_webhook_formatting_and_cooldown() -> None:
    sent_requests: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent_requests.append((str(request.url), json.loads(request.content.decode("utf-8"))))
        return httpx.Response(204)

    now_sec = [100.0]
    discord = WebhookAlertNotifier(
        channel=AlertChannelType.DISCORD,
        webhook_url="https://discord.com/api/webhooks/123/abc",
        cooldown_sec=300.0,
        transport=httpx.MockTransport(handler),
        clock_sec=lambda: now_sec[0],
    )
    event = AlertEvent(
        key="stall:f1-race",
        severity="CRITICAL",
        title="M-Stint Feed Alert (F1)",
        message="No data for 32s",
        series_id="f1",
        session_id="f1-race",
    )

    async def verify() -> None:
        assert await discord.notify(event) is True
        # Duplicate alert inside 300s cooldown is suppressed.
        assert await discord.notify(event) is False
        now_sec[0] = 405.0
        assert await discord.notify(event) is True

        telegram = WebhookAlertNotifier(
            channel=AlertChannelType.TELEGRAM,
            telegram_bot_token="bot123",
            telegram_chat_id="99999",
            cooldown_sec=0.0,
            transport=httpx.MockTransport(handler),
        )
        assert await telegram.notify(event) is True

    asyncio.run(verify())

    assert len(sent_requests) == 3
    assert sent_requests[0][0] == "https://discord.com/api/webhooks/123/abc"
    assert sent_requests[0][1]["embeds"][0]["title"] == "M-Stint Feed Alert (F1)"
    assert sent_requests[2][0] == "https://api.telegram.org/botbot123/sendMessage"
    assert sent_requests[2][1]["chat_id"] == "99999"


def test_feed_watchdog_detects_30s_stall_and_recovery() -> None:
    delivered: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        delivered.append((str(request.url), json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json={"ok": True})

    now_ms = [1_000_000]
    worker_state = [
        {
            "sessionId": "wec-lemans",
            "seriesId": "wec",
            "adapterName": "alkamel-wec",
            "health": {
                "status": AdapterConnectionStatus.CONNECTED.value,
                "lastUpstreamMessageMs": 995_000,
                "errorMessage": None,
            },
            "workerError": None,
        }
    ]
    fake_scheduler: SessionScheduler = _FakeScheduler(worker_state)  # type: ignore[assignment]
    notifier = WebhookAlertNotifier(
        channel=AlertChannelType.GENERIC,
        webhook_url="https://alerts.example.local/hook",
        cooldown_sec=300.0,
        transport=httpx.MockTransport(handler),
    )
    watchdog = FeedWatchdog(
        fake_scheduler,
        notifier,
        stall_threshold_ms=30_000,
        now_ms_fn=lambda: now_ms[0],
    )

    async def verify() -> None:
        # 5s elapsed -> healthy, no alert.
        assert await watchdog.check_once() == []

        # Advance 35s with no new message -> 40s silent -> CRITICAL stall alert.
        now_ms[0] = 1_035_000
        alerts = await watchdog.check_once()
        assert len(alerts) == 1
        assert alerts[0].severity == "CRITICAL"

        # Upstream resumes -> RECOVERED alert fires immediately.
        worker_state[0]["health"]["lastUpstreamMessageMs"] = 1_036_000
        now_ms[0] = 1_037_000
        recovered = await watchdog.check_once()
        assert len(recovered) == 1
        assert recovered[0].severity == "RECOVERED"

    asyncio.run(verify())
    assert len(delivered) == 2


def test_postgres_url_normalization_and_repository_round_trip() -> None:
    assert (
        normalize_postgres_url("postgres://user:pass@host:5432/db")
        == "postgresql://user:pass@host:5432/db"
    )

    class _FakeCursor:
        def __init__(self, rows: dict[str, dict[str, Any]]) -> None:
            self.rows = rows
            self._result: list[dict[str, Any]] = []
            self.rowcount = 0

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def execute(self, sql: str, params: Any = None) -> None:
            clean = " ".join(sql.split()).upper()
            if clean.startswith("CREATE TABLE"):
                return
            if clean.startswith("INSERT INTO RACE_SESSIONS"):
                (
                    session_id,
                    series_id,
                    event_id,
                    event_name,
                    session_name,
                    session_type,
                    starts_at,
                    ends_at,
                    pre_w,
                    post_w,
                    enabled,
                    adapter_cfg,
                ) = params
                self.rows[session_id] = {
                    "session_id": session_id,
                    "series_id": series_id,
                    "event_id": event_id,
                    "event_name": event_name,
                    "session_name": session_name,
                    "session_type": session_type,
                    "starts_at": starts_at,
                    "ends_at": ends_at,
                    "pre_window_minutes": pre_w,
                    "post_window_minutes": post_w,
                    "enabled": enabled,
                    "adapter_config": adapter_cfg,
                }
                self.rowcount = 1
            elif clean.startswith("SELECT * FROM RACE_SESSIONS WHERE SESSION_ID"):
                row = self.rows.get(params[0])
                self._result = [row] if row else []
            elif clean.startswith("SELECT * FROM RACE_SESSIONS"):
                self._result = sorted(self.rows.values(), key=lambda r: r["starts_at"])
            elif clean.startswith("DELETE FROM RACE_SESSIONS"):
                removed = self.rows.pop(params[0], None)
                self.rowcount = 1 if removed is not None else 0

        def fetchone(self) -> dict[str, Any] | None:
            return self._result[0] if self._result else None

        def fetchall(self) -> list[dict[str, Any]]:
            return list(self._result)

    class _FakeConn:
        def __init__(self) -> None:
            self.rows: dict[str, dict[str, Any]] = {}
            self.closed = False

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self.rows)

        def commit(self) -> None:
            return None

        def close(self) -> None:
            self.closed = True

    fake_conn = _FakeConn()
    repo = PostgresScheduleRepository(
        "postgres://u:p@db.heroku.local:5432/mstint",
        connect_fn=lambda _url, **_kw: fake_conn,
    )
    assert repo.database_url.startswith("postgresql://")

    starts = datetime(2026, 8, 2, 13, 0, tzinfo=UTC)
    session = ScheduledSession(
        session_id="pg-f1-hungary",
        series_id=SeriesId.F1,
        event_id="2026-f1-hungary",
        event_name="Hungarian Grand Prix",
        session_name="Race",
        session_type=SessionType.RACE,
        starts_at=starts,
        ends_at=starts + timedelta(hours=2),
    )
    repo.upsert_session(session)
    assert repo.get_session("pg-f1-hungary") == session
    assert repo.list_sessions() == [session]
    assert repo.delete_session("pg-f1-hungary") is True
    assert repo.get_session("pg-f1-hungary") is None
    repo.close()
    assert fake_conn.closed is True


def test_deploy_env_wiring_and_heroku_replay_mode(tmp_path: Path) -> None:
    assert parse_cors_origins("https://a.vercel.app, https://b.vercel.app") == (
        "https://a.vercel.app",
        "https://b.vercel.app",
    )
    assert isinstance(build_state_store_from_env({}), InMemoryStateStore)
    assert isinstance(
        build_state_store_from_env({"REDIS_URL": "rediss://:pass@redis.heroku.com:6380"}),
        RedisStateStore,
    )
    assert isinstance(
        build_repository_from_env({"MSTINT_DB_PATH": str(tmp_path / "local.db")}),
        SQLiteScheduleRepository,
    )
    assert build_notifier_from_env(
        {"MSTINT_DISCORD_WEBHOOK_URL": "https://discord.com/api/webhooks/x/y"}
    ) is not None

    # Heroku replay mode serves live WebSocket telemetry from JSONL fixtures immediately.
    replay_app = create_app(
        {
            "MSTINT_MODE": "replay",
            "MSTINT_REPLAY_FILE": "fixtures/replays/f1_monaco_sample.jsonl",
            "MSTINT_REPLAY_SPEED": "20.0",
            "MSTINT_REPLAY_LOOP": "true",
        }
    )
    with TestClient(replay_app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["replay"]["seriesId"] == "f1"

    # Engine mode wires broadcaster + scheduler + optional watchdog cleanly.
    engine_app = create_app(
        {
            "MSTINT_MODE": "engine",
            "MSTINT_DB_PATH": str(tmp_path / "engine.db"),
            "MSTINT_CORS_ORIGINS": "https://mstint.vercel.app",
            "MSTINT_AUTO_SCHEDULER": "false",
            "MSTINT_AUTO_CALENDAR_SYNC": "false",
            "MSTINT_DISCORD_WEBHOOK_URL": "https://discord.com/api/webhooks/1/2",
        }
    )
    assert engine_app.state.watchdog is not None
    assert isinstance(engine_app.state.broadcaster, LiveTimingBroadcaster)
    with TestClient(engine_app) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/api/hub").status_code == 200


def test_public_showcase_multi_replay_admin_auth_and_url_guard(tmp_path: Path) -> None:
    # Default replay mode without MSTINT_REPLAY_FILE exposes all 7 series, /api/hub, and WS pong.
    showcase_app = create_app(
        {
            "MSTINT_MODE": "replay",
            "MSTINT_REPLAY_SPEED": "20.0",
            "MSTINT_ADMIN_TOKEN": "top-secret-op-token",
        }
    )
    with TestClient(showcase_app) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert set(health.json()["liveSeries"]) == {sid.value for sid in SeriesId}

        assert client.get("/api/live/wec").status_code == 200
        assert client.get("/api/live/nascar").status_code == 200
        hub = client.get("/api/hub")
        assert hub.status_code == 200
        assert len(hub.json()["upcomingWeekend"]) == 7

        # Replay controls require valid operator token when MSTINT_ADMIN_TOKEN is configured.
        unauth = client.post("/api/replay/control", json={"action": "pause"})
        assert unauth.status_code == 401
        auth = client.post(
            "/api/replay/control",
            headers={"X-Admin-Token": "top-secret-op-token"},
            json={"action": "pause"},
        )
        assert auth.status_code == 200

        with client.websocket_connect("/ws/live/motogp?mode=delta") as ws:
            first = ws.receive_json()
            assert first["type"] in {"snapshot", "delta"}
            ws.send_text("ping")
            assert ws.receive_json() == {"type": "pong"}

    # Engine admin mutations + URL SSRF guard.
    secured_engine = create_app(
        {
            "MSTINT_MODE": "engine",
            "MSTINT_DB_PATH": str(tmp_path / "secured.db"),
            "MSTINT_AUTO_SCHEDULER": "false",
            "MSTINT_AUTO_CALENDAR_SYNC": "false",
            "MSTINT_ADMIN_TOKEN": "engine-secret-123",
        }
    )
    starts = datetime.now(UTC) + timedelta(hours=1)
    payload = [
        {
            "sessionId": "sec-f1-1",
            "seriesId": "f1",
            "eventId": "2026-f1-test",
            "eventName": "Test GP",
            "sessionName": "Race",
            "sessionType": "RACE",
            "startsAt": starts.isoformat(),
            "endsAt": (starts + timedelta(hours=2)).isoformat(),
        }
    ]
    with TestClient(secured_engine) as client:
        assert client.post("/api/schedule/bulk", json=payload).status_code == 401
        ok_bulk = client.post(
            "/api/schedule/bulk",
            headers={"Authorization": "Bearer engine-secret-123"},
            json=payload,
        )
        assert ok_bulk.status_code == 201
        assert ok_bulk.json()["count"] == 1

        bad_scheme = [
            {
                **payload[0],
                "sessionId": "bad-url-1",
                "adapterConfig": {"endpoint_url": "file:///etc/passwd"},
            }
        ]
        rejected = client.post(
            "/api/schedule/bulk",
            headers={"Authorization": "Bearer engine-secret-123"},
            json=bad_scheme,
        )
        assert rejected.status_code == 422


def test_asgi_serves_static_frontend_alongside_api_and_ws(tmp_path: Path) -> None:
    static_dir = tmp_path / "web_out"
    static_dir.mkdir(parents=True)
    (static_dir / "index.html").write_text("<html><body>M-Stint UI</body></html>", encoding="utf-8")

    app = create_app(
        {
            "MSTINT_MODE": "replay",
            "MSTINT_REPLAY_SPEED": "20.0",
            "MSTINT_FRONTEND_DIR": str(static_dir),
        }
    )
    with TestClient(app) as client:
        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert "M-Stint UI" in root_resp.text
        assert client.get("/health").status_code == 200
        assert client.get("/api/hub").status_code == 200


def test_real_calendar_parsers_sync_and_showcase_hub_overlay(tmp_path: Path) -> None:
    f1_payload = {
        "MRData": {
            "RaceTable": {
                "Races": [
                    {
                        "season": "2026",
                        "round": "23",
                        "raceName": "Abu Dhabi Grand Prix",
                        "date": "2026-12-06",
                        "time": "13:00:00Z",
                        "FirstPractice": {"date": "2026-12-04", "time": "09:30:00Z"},
                        "Qualifying": {"date": "2026-12-05", "time": "14:00:00Z"},
                    }
                ]
            }
        }
    }
    nascar_payload = [
        {
            "race_id": 5601,
            "series_id": 1,
            "race_season": 2026,
            "race_name": "Season Finale Race",
            "race_date": "2026-12-13T19:00:00",
            "schedule": [
                {
                    "event_name": "Haulers Enter",
                    "start_time_utc": "2026-12-11T14:00:00",
                    "run_type": 0,
                },
                {
                    "event_name": "Practice",
                    "start_time_utc": "2026-12-12T16:00:00",
                    "run_type": 1,
                },
                {
                    "event_name": "Race",
                    "start_time_utc": "2026-12-13T19:00:00",
                    "run_type": 3,
                },
            ],
        }
    ]

    f1_sessions = parse_jolpica_f1_calendar(f1_payload)
    nascar_sessions = parse_nascar_calendar(nascar_payload)
    assert [s.session_type for s in f1_sessions] == [
        SessionType.PRACTICE,
        SessionType.QUALIFYING,
        SessionType.RACE,
    ]
    assert f1_sessions[-1].event_name == "Abu Dhabi Grand Prix"
    # Hauler run_type=0 is ignored; Practice + Race are preserved cleanly.
    assert [s.session_type for s in nascar_sessions] == [
        SessionType.PRACTICE,
        SessionType.RACE,
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        if "jolpi" in str(request.url):
            return httpx.Response(200, json=f1_payload)
        return httpx.Response(200, json=nascar_payload)

    repo = SQLiteScheduleRepository(tmp_path / "sync.db")
    try:
        res = asyncio.run(
            sync_calendars(
                repo,
                year=2026,
                now=datetime(2026, 12, 5, 10, 0, tzinfo=UTC),
                transport=httpx.MockTransport(handler),
            )
        )
        # FirstPractice (Dec 4) already passed; Quali + Race + 2 NASCAR remain.
        assert res.synced_count == 4
        assert res.f1_count == 2
        assert res.nascar_count == 2
        assert res.errors == []
        assert len(repo.list_sessions()) == 4
    finally:
        repo.close()

    # Showcase multi-replay app overlays fetched real sessions into /api/hub cleanly.
    engines = build_showcase_replay_engines(series_ids=[SeriesId.F1, SeriesId.WEC], speed=20.0)
    future_start = datetime.now(UTC) + timedelta(days=3)
    overlay_sess = ScheduledSession(
        session_id="real-f1-abudhabi-test",
        series_id=SeriesId.F1,
        event_id="2026-f1-r23",
        event_name="Abu Dhabi Grand Prix",
        session_name="Grand Prix Race",
        session_type=SessionType.RACE,
        starts_at=future_start,
        ends_at=future_start + timedelta(hours=2),
    )

    async def fake_loader() -> list[ScheduledSession]:
        return [overlay_sess]

    replay_app = create_multi_replay_app(engines, real_calendar_fetcher=fake_loader)
    with TestClient(replay_app) as client:
        hub = client.get("/api/hub").json()
        event_names = {item["eventName"] for item in hub["upcomingWeekend"]}
        assert "Abu Dhabi Grand Prix" in event_names
        assert "24 Hours of Le Mans" in event_names
