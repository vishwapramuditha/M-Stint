"""Cloud/Docker ASGI factory configuring M-Stint from environment variables (Heroku ready)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import redis.asyncio as redis_async
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from mstint.engine import (
    InMemoryStateStore,
    PostgresScheduleRepository,
    RedisStateStore,
    ScheduleRepository,
    SQLiteScheduleRepository,
    TimingStateStore,
    create_engine_app,
    fetch_real_schedules,
)
from mstint.ops import AlertChannelType, WebhookAlertNotifier
from mstint.replay import (
    build_showcase_replay_engines,
    create_multi_replay_app,
    create_replay_app,
)
from mstint.schema.hub import resolve_repo_path


def _parse_bool(raw: str | None, *, default: bool = False) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def parse_cors_origins(raw: str | None) -> tuple[str, ...]:
    """Parse comma-separated CORS origins from MSTINT_CORS_ORIGINS."""
    if not raw or not raw.strip():
        return ("*",)
    parts = [origin.strip() for origin in raw.split(",") if origin.strip()]
    return tuple(parts) if parts else ("*",)


def build_notifier_from_env(env: Mapping[str, str]) -> WebhookAlertNotifier | None:
    """Construct Discord, Telegram, or generic WebhookAlertNotifier when configured."""
    cooldown = float(env.get("MSTINT_ALERT_COOLDOWN_SEC", "300"))
    if discord_url := env.get("MSTINT_DISCORD_WEBHOOK_URL"):
        return WebhookAlertNotifier(
            channel=AlertChannelType.DISCORD,
            webhook_url=discord_url,
            cooldown_sec=cooldown,
        )
    tg_token = env.get("MSTINT_TELEGRAM_BOT_TOKEN")
    tg_chat = env.get("MSTINT_TELEGRAM_CHAT_ID")
    if tg_token and tg_chat:
        return WebhookAlertNotifier(
            channel=AlertChannelType.TELEGRAM,
            telegram_bot_token=tg_token,
            telegram_chat_id=tg_chat,
            cooldown_sec=cooldown,
        )
    if generic_url := env.get("MSTINT_ALERT_WEBHOOK_URL"):
        return WebhookAlertNotifier(
            channel=AlertChannelType.GENERIC,
            webhook_url=generic_url,
            cooldown_sec=cooldown,
        )
    return None


def build_state_store_from_env(env: Mapping[str, str]) -> TimingStateStore:
    """Build RedisStateStore when REDIS_URL is set, otherwise InMemoryStateStore."""
    redis_url = env.get("REDIS_URL")
    if not redis_url:
        return InMemoryStateStore()

    kwargs: dict[str, object] = {}
    if redis_url.startswith("rediss://"):
        # Heroku Redis TLS often uses self-signed certificates on mini/essential plans.
        kwargs["ssl_cert_reqs"] = None
    client = redis_async.from_url(redis_url, **kwargs)
    return RedisStateStore(
        client,
        key_prefix=env.get("MSTINT_REDIS_PREFIX", "mstint"),
    )


def build_repository_from_env(env: Mapping[str, str]) -> ScheduleRepository:
    """Build PostgresScheduleRepository when DATABASE_URL is set, else SQLiteScheduleRepository."""
    database_url = env.get("DATABASE_URL")
    if database_url and database_url.startswith(("postgres://", "postgresql://")):
        return PostgresScheduleRepository(database_url)
    return SQLiteScheduleRepository(env.get("MSTINT_DB_PATH", "data/mstint.db"))


def mount_frontend_static(
    app: FastAPI,
    frontend_dir: Path | str | None = None,
) -> bool:
    """Serve the built Next.js static export (`web/out/`) at `/` when present."""
    target = (
        Path(frontend_dir)
        if frontend_dir is not None
        else resolve_repo_path("web", "out", anchor=Path(__file__))
    )
    if not (target / "index.html").is_file():
        return False

    app.mount("/", StaticFiles(directory=str(target), html=True), name="mstint-web")
    return True


def create_app(env: Mapping[str, str] | None = None) -> FastAPI:
    """Create the FastAPI application configured for Heroku, Docker, or local cloud hosting."""
    cfg = env if env is not None else os.environ
    mode = cfg.get("MSTINT_MODE", "engine").strip().lower()
    cors_origins = parse_cors_origins(cfg.get("MSTINT_CORS_ORIGINS"))
    admin_token = cfg.get("MSTINT_ADMIN_TOKEN") or None
    frontend_dir = cfg.get("MSTINT_FRONTEND_DIR") or None

    if mode == "replay":
        speed = float(cfg.get("MSTINT_REPLAY_SPEED", "2.0"))
        loop = _parse_bool(cfg.get("MSTINT_REPLAY_LOOP"), default=True)
        paused = _parse_bool(cfg.get("MSTINT_REPLAY_PAUSED"), default=False)
        explicit_file = (cfg.get("MSTINT_REPLAY_FILE") or "").strip()
        use_multi = _parse_bool(cfg.get("MSTINT_REPLAY_MULTI"), default=not explicit_file)

        if use_multi and not explicit_file:
            engines = build_showcase_replay_engines(speed=speed, loop=loop, paused=paused)
            sync_real_cal = _parse_bool(cfg.get("MSTINT_SYNC_REAL_CALENDAR"), default=False)

            async def _load_real_calendar() -> list[Any]:
                sessions, _, _, _ = await fetch_real_schedules()
                return sessions

            app = create_multi_replay_app(
                engines,
                cors_origins=cors_origins,
                admin_token=admin_token,
                real_calendar_fetcher=_load_real_calendar if sync_real_cal else None,
            )
            mount_frontend_static(app, frontend_dir)
            return app

        replay_file = explicit_file or "fixtures/replays/f1_monaco_sample.jsonl"
        app = create_replay_app(
            replay_file,
            speed=speed,
            loop=loop,
            paused=paused,
            cors_origins=cors_origins,
            admin_token=admin_token,
        )
        mount_frontend_static(app, frontend_dir)
        return app

    store = build_state_store_from_env(cfg)
    repository = build_repository_from_env(cfg)
    throttle_ms = int(cfg.get("MSTINT_THROTTLE_MS", "300"))
    scheduler_interval = float(cfg.get("MSTINT_SCHEDULER_INTERVAL_SEC", "30.0"))
    stall_ms = int(cfg.get("MSTINT_STALL_THRESHOLD_MS", "30000"))
    notifier = build_notifier_from_env(cfg)

    app = create_engine_app(
        store=store,
        repository=repository,
        throttle_ms=throttle_ms,
        scheduler_interval_sec=scheduler_interval,
        auto_start_scheduler=_parse_bool(cfg.get("MSTINT_AUTO_SCHEDULER"), default=True),
        cors_origins=cors_origins,
        alert_notifier=notifier,
        watchdog_stall_ms=stall_ms,
        admin_token=admin_token,
        auto_sync_calendars=_parse_bool(cfg.get("MSTINT_AUTO_CALENDAR_SYNC"), default=True),
    )
    mount_frontend_static(app, frontend_dir)
    return app
