"""Real-world race calendar auto-sync (Jolpica F1 + NASCAR Cup schedules)."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from pydantic import AwareDatetime, Field

from mstint.engine.scheduler import ScheduledSession, ScheduleRepository, SessionScheduler
from mstint.schema.enums import SeriesId, SessionType
from mstint.schema.models import SchemaModel

DEFAULT_F1_CALENDAR_URL = "https://api.jolpi.ca/ergast/f1/current.json"
DEFAULT_NASCAR_CALENDAR_URL_TEMPLATE = (
    "https://cf.nascar.com/cacher/{year}/1/race_list_basic.json"
)

_F1_SESSION_SLOTS: tuple[tuple[str, str, SessionType, int], ...] = (
    ("FirstPractice", "Practice 1", SessionType.PRACTICE, 60),
    ("SecondPractice", "Practice 2", SessionType.PRACTICE, 60),
    ("ThirdPractice", "Practice 3", SessionType.PRACTICE, 60),
    ("SprintQualifying", "Sprint Qualifying", SessionType.SPRINT_QUALIFYING, 45),
    ("SprintShootout", "Sprint Shootout", SessionType.SPRINT_QUALIFYING, 45),
    ("Sprint", "Sprint", SessionType.SPRINT, 60),
    ("Qualifying", "Qualifying", SessionType.QUALIFYING, 60),
)


class CalendarSyncResult(SchemaModel):
    """Summary returned by real-world calendar synchronization runs."""

    synced_at: AwareDatetime
    synced_count: int = Field(ge=0)
    f1_count: int = Field(ge=0)
    nascar_count: int = Field(ge=0)
    errors: list[str] = Field(default_factory=list)


def _slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    return slug or "session"


def _parse_utc_datetime(raw: str | None) -> datetime | None:
    if not raw or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _combine_f1_date_time(date_str: str | None, time_str: str | None) -> datetime | None:
    if not date_str or not date_str.strip():
        return None
    clean_time = (time_str or "14:00:00Z").strip()
    return _parse_utc_datetime(f"{date_str.strip()}T{clean_time}")


def parse_jolpica_f1_calendar(payload: Mapping[str, Any]) -> list[ScheduledSession]:
    """Parse an Ergast/Jolpica F1 season payload into `ScheduledSession` windows."""
    mrdata = payload.get("MRData")
    race_table = mrdata.get("RaceTable") if isinstance(mrdata, Mapping) else {}
    races = race_table.get("Races") if isinstance(race_table, Mapping) else []
    if not isinstance(races, list):
        return []

    sessions: list[ScheduledSession] = []
    for race in races:
        if not isinstance(race, Mapping):
            continue
        season = str(race.get("season") or datetime.now(UTC).year)
        round_num = str(race.get("round") or len(sessions) + 1)
        round_tag = f"r{int(round_num):02d}" if round_num.isdigit() else _slugify(round_num)
        event_id = f"{season}-f1-{round_tag}"
        event_name = str(race.get("raceName") or f"Formula 1 Round {round_num}")

        for key, label, session_type, duration_min in _F1_SESSION_SLOTS:
            slot = race.get(key)
            if not isinstance(slot, Mapping):
                continue
            starts_at = _combine_f1_date_time(slot.get("date"), slot.get("time"))
            if starts_at is None:
                continue
            sessions.append(
                ScheduledSession(
                    session_id=f"f1-{season}-{round_tag}-{_slugify(key)}",
                    series_id=SeriesId.F1,
                    event_id=event_id,
                    event_name=event_name,
                    session_name=label,
                    session_type=session_type,
                    starts_at=starts_at,
                    ends_at=starts_at + timedelta(minutes=duration_min),
                )
            )

        race_start = _combine_f1_date_time(race.get("date"), race.get("time"))
        if race_start is not None:
            sessions.append(
                ScheduledSession(
                    session_id=f"f1-{season}-{round_tag}-race",
                    series_id=SeriesId.F1,
                    event_id=event_id,
                    event_name=event_name,
                    session_name="Grand Prix Race",
                    session_type=SessionType.RACE,
                    starts_at=race_start,
                    ends_at=race_start + timedelta(minutes=120),
                )
            )

    sessions.sort(key=lambda s: s.starts_at)
    return sessions


def _nascar_run_type_meta(run_type: int) -> tuple[SessionType, int] | None:
    if run_type == 1:
        return (SessionType.PRACTICE, 60)
    if run_type == 2:
        return (SessionType.QUALIFYING, 60)
    if run_type == 3:
        return (SessionType.RACE, 180)
    return None


def parse_nascar_calendar(payload: Sequence[Mapping[str, Any]]) -> list[ScheduledSession]:
    """Parse NASCAR `race_list_basic.json` entries into `ScheduledSession` windows."""
    if not isinstance(payload, Sequence) or isinstance(payload, (str, bytes)):
        return []

    sessions: list[ScheduledSession] = []
    for race in payload:
        if not isinstance(race, Mapping):
            continue
        race_id = race.get("race_id")
        if race_id is None:
            continue
        season = int(race.get("race_season") or datetime.now(UTC).year)
        event_id = f"nascar-{season}-{race_id}"
        event_name = str(race.get("race_name") or f"NASCAR Race {race_id}")
        raw_schedule = race.get("schedule")

        extracted_any = False
        if isinstance(raw_schedule, list):
            for idx, item in enumerate(raw_schedule):
                if not isinstance(item, Mapping):
                    continue
                run_type = int(item.get("run_type") or 0)
                meta = _nascar_run_type_meta(run_type)
                if meta is None:
                    continue
                starts_at = _parse_utc_datetime(item.get("start_time_utc"))
                if starts_at is None:
                    continue
                session_type, duration_min = meta
                sess_name = str(item.get("event_name") or session_type.value.title()).strip()
                sessions.append(
                    ScheduledSession(
                        session_id=f"nascar-{season}-{race_id}-rt{run_type}-{idx}",
                        series_id=SeriesId.NASCAR,
                        event_id=event_id,
                        event_name=event_name,
                        session_name=sess_name or "Session",
                        session_type=session_type,
                        starts_at=starts_at,
                        ends_at=starts_at + timedelta(minutes=duration_min),
                    )
                )
                extracted_any = True

        if not extracted_any:
            fallback_start = _parse_utc_datetime(
                race.get("race_date") or race.get("date_scheduled")
            )
            if fallback_start is not None:
                sessions.append(
                    ScheduledSession(
                        session_id=f"nascar-{season}-{race_id}-race",
                        series_id=SeriesId.NASCAR,
                        event_id=event_id,
                        event_name=event_name,
                        session_name="Cup Series Race",
                        session_type=SessionType.RACE,
                        starts_at=fallback_start,
                        ends_at=fallback_start + timedelta(minutes=180),
                    )
                )

    sessions.sort(key=lambda s: s.starts_at)
    return sessions


async def fetch_real_schedules(
    *,
    year: int | None = None,
    f1_url: str = DEFAULT_F1_CALENDAR_URL,
    nascar_url: str | None = None,
    timeout_sec: float = 10.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> tuple[list[ScheduledSession], int, int, list[str]]:
    """Fetch upcoming and season schedules from Jolpica F1 and NASCAR feeds safely."""
    target_year = year or datetime.now(UTC).year
    resolved_nascar_url = nascar_url or DEFAULT_NASCAR_CALENDAR_URL_TEMPLATE.format(
        year=target_year
    )

    f1_sessions: list[ScheduledSession] = []
    nascar_sessions: list[ScheduledSession] = []
    errors: list[str] = []

    async with httpx.AsyncClient(
        timeout=timeout_sec,
        transport=transport,
        headers={"User-Agent": "M-Stint/1.0"},
    ) as client:
        try:
            f1_resp = await client.get(f1_url)
            f1_resp.raise_for_status()
            f1_sessions = parse_jolpica_f1_calendar(f1_resp.json())
        except Exception as exc:
            errors.append(f"f1 calendar error: {exc}")

        try:
            nas_resp = await client.get(resolved_nascar_url)
            nas_resp.raise_for_status()
            nas_data = nas_resp.json()
            if isinstance(nas_data, list):
                nascar_sessions = parse_nascar_calendar(nas_data)
            else:
                errors.append("nascar calendar payload was not a JSON array")
        except Exception as exc:
            errors.append(f"nascar calendar error: {exc}")

    combined = sorted([*f1_sessions, *nascar_sessions], key=lambda s: s.starts_at)
    return combined, len(f1_sessions), len(nascar_sessions), errors


async def sync_calendars(
    repository: ScheduleRepository,
    *,
    scheduler: SessionScheduler | None = None,
    year: int | None = None,
    f1_url: str = DEFAULT_F1_CALENDAR_URL,
    nascar_url: str | None = None,
    only_future: bool = True,
    now: datetime | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> CalendarSyncResult:
    """Fetch real F1 and NASCAR schedules and upsert them into `ScheduleRepository`."""
    eval_now = (now or datetime.now(UTC)).astimezone(UTC)
    sessions, raw_f1_count, raw_nascar_count, errors = await fetch_real_schedules(
        year=year or eval_now.year,
        f1_url=f1_url,
        nascar_url=nascar_url,
        transport=transport,
    )

    if only_future:
        to_persist = [
            sess
            for sess in sessions
            if sess.ends_at + timedelta(minutes=sess.post_window_minutes) >= eval_now
        ]
        f1_count = sum(1 for sess in to_persist if sess.series_id == SeriesId.F1)
        nascar_count = sum(1 for sess in to_persist if sess.series_id == SeriesId.NASCAR)
    else:
        to_persist = sessions
        f1_count = raw_f1_count
        nascar_count = raw_nascar_count

    for sess in to_persist:
        repository.upsert_session(sess)

    if scheduler is not None and to_persist:
        await scheduler.reconcile_once(eval_now)

    return CalendarSyncResult(
        synced_at=eval_now,
        synced_count=len(to_persist),
        f1_count=f1_count,
        nascar_count=nascar_count,
        errors=errors,
    )


class CalendarSyncService:
    """Periodic background worker keeping real F1 and NASCAR schedules synchronized."""

    def __init__(
        self,
        repository: ScheduleRepository,
        *,
        scheduler: SessionScheduler | None = None,
        f1_url: str = DEFAULT_F1_CALENDAR_URL,
        nascar_url: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.repository = repository
        self.scheduler = scheduler
        self.f1_url = f1_url
        self.nascar_url = nascar_url
        self.transport = transport
        self.last_result: CalendarSyncResult | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_requested = False

    async def sync_once(self, *, only_future: bool = True) -> CalendarSyncResult:
        result = await sync_calendars(
            self.repository,
            scheduler=self.scheduler,
            f1_url=self.f1_url,
            nascar_url=self.nascar_url,
            only_future=only_future,
            transport=self.transport,
        )
        self.last_result = result
        return result

    def start_loop(self, *, interval_sec: float = 21_600.0) -> None:
        if self._task is not None:
            return
        self._stop_requested = False
        self._task = asyncio.create_task(
            self._run_loop(interval_sec=interval_sec),
            name="mstint-calendar-sync",
        )

    async def _run_loop(self, *, interval_sec: float) -> None:
        while not self._stop_requested:
            with contextlib.suppress(Exception):
                await self.sync_once()
            await asyncio.sleep(interval_sec)

    async def stop(self) -> None:
        self._stop_requested = True
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
