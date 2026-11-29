"""CLI utilities for validating snapshots, exporting schemas, inspecting, and replaying data."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

import uvicorn
from pydantic import ValidationError

from mstint.adapters import create_adapter
from mstint.engine import SQLiteScheduleRepository, create_engine_app, sync_calendars
from mstint.replay import (
    ReplayEngine,
    ReplayRecordKind,
    SessionRecorder,
    build_showcase_replay_engines,
    create_multi_replay_app,
    create_replay_app,
    generate_sample_replay,
    load_replay_records,
    summarize_replay,
)
from mstint.schema.enums import SeriesId
from mstint.schema.export import write_schema_artifacts
from mstint.schema.helpers import format_duration_ms, format_gap, validate_snapshot_json
from mstint.schema.models import LiveTimingSnapshot


def _collect_json_files(targets: list[str]) -> list[Path]:
    files: list[Path] = []
    for raw_target in targets:
        path = Path(raw_target)
        if path.is_dir():
            files.extend(sorted(path.glob("*.json")))
        else:
            files.append(path)
    return files


def _cmd_validate(targets: list[str]) -> int:
    files = _collect_json_files(targets)
    if not files:
        print("No JSON files matched.", file=sys.stderr)
        return 1

    failures = 0
    for path in files:
        try:
            snapshot = validate_snapshot_json(path.read_bytes())
        except (OSError, ValidationError) as exc:
            failures += 1
            print(f"[FAIL] {path}: {exc}", file=sys.stderr)
            continue
        print(
            f"[OK]   {path} | series={snapshot.series_id.value} "
            f"format={snapshot.session.timing_format.value} "
            f"status={snapshot.session.status.value} "
            f"competitors={len(snapshot.competitors)}"
        )

    return 1 if failures else 0


def _cmd_export_schema(root: str) -> int:
    repo_root = Path(root).resolve()
    json_path, ts_path = write_schema_artifacts(repo_root)
    print(f"Wrote JSON Schema: {json_path}")
    print(f"Wrote TypeScript types: {ts_path}")
    return 0


def _render_table(snapshot: LiveTimingSnapshot) -> str:
    header = (
        f"{snapshot.series_id.value.upper()} | {snapshot.event_name} — {snapshot.session.name} "
        f"[{snapshot.session.status.value}] ({snapshot.session.timing_format.value})"
    )
    lines = [
        header,
        "-" * len(header),
        (
            f"{'POS':>3} {'CLS':>8} {'NO':>4} {'DRIVER':<24} "
            f"{'GAP':>10} {'INT':>10} {'LAST':>10} {'BEST':>10} {'PTS/PIT':>7}"
        ),
    ]
    for comp in snapshot.competitors:
        pit_str = "PIT" if comp.pit.in_pit else f"{comp.pit.stops}P"
        lines.append(
            f"{comp.position:>3} "
            f"{comp.vehicle_class[:8]:>8} "
            f"{comp.entry_number:>4} "
            f"{comp.active_driver_name[:24]:<24} "
            f"{format_gap(comp.gap_to_leader):>10} "
            f"{format_gap(comp.interval):>10} "
            f"{format_duration_ms(comp.last_lap_ms):>10} "
            f"{format_duration_ms(comp.best_lap_ms):>10} "
            f"{pit_str:>7}"
        )
    return "\n".join(lines)


def _cmd_inspect(file_path: str) -> int:
    path = Path(file_path)
    snapshot = validate_snapshot_json(path.read_bytes())
    print(_render_table(snapshot))
    return 0


def _cmd_replay_info(file_path: str) -> int:
    records = load_replay_records(file_path, validate_snapshots=True)
    meta = summarize_replay(records)
    print(
        f"Replay: {file_path}\n"
        f"  Series:    {meta.series_id.value}\n"
        f"  Session:   {meta.session_id}\n"
        f"  Records:   {meta.record_count} "
        f"(snapshots={meta.snapshot_count}, raw={meta.raw_count})\n"
        f"  Duration:  {format_duration_ms(meta.duration_ms)}"
    )
    return 0


def _cmd_replay_generate(
    series: str,
    output: str,
    frames: int,
    step_ms: int,
) -> int:
    series_id = SeriesId(series)
    records = generate_sample_replay(
        series_id,
        output,
        frame_count=frames,
        step_ms=step_ms,
    )
    meta = summarize_replay(records)
    print(
        f"Generated {meta.record_count} {meta.series_id.value} replay frames -> {output} "
        f"(duration={format_duration_ms(meta.duration_ms)})"
    )
    return 0


async def _run_terminal_replay(
    file_path: str,
    *,
    speed: float,
    loop: bool,
    max_sleep_sec: float | None,
) -> None:
    records = load_replay_records(file_path, validate_snapshots=True)
    engine = ReplayEngine(
        records,
        speed=speed,
        loop=loop,
        max_sleep_sec=max_sleep_sec,
    )
    async for frame in engine.iter_frames():
        print(f"\n[frame={frame.index + 1}/{len(records)} offset={frame.record.offset_ms}ms]")
        if frame.snapshot is not None:
            print(_render_table(frame.snapshot))
        elif frame.record.kind == ReplayRecordKind.RAW:
            print(f"RAW ({frame.record.source or 'unknown'}): {frame.record.payload}")


def _cmd_replay_run(
    file_path: str,
    speed: float,
    loop: bool,
    max_sleep_sec: float | None,
) -> int:
    asyncio.run(
        _run_terminal_replay(
            file_path,
            speed=speed,
            loop=loop,
            max_sleep_sec=max_sleep_sec,
        )
    )
    return 0


def _cmd_replay_serve(
    file_path: str | None,
    *,
    serve_all: bool,
    host: str,
    port: int,
    speed: float,
    loop: bool,
    paused: bool,
    max_sleep_sec: float | None,
) -> int:
    if serve_all or file_path is None:
        engines = build_showcase_replay_engines(
            speed=speed,
            loop=loop,
            paused=paused,
            max_sleep_sec=max_sleep_sec,
        )
        app = create_multi_replay_app(engines)
    else:
        app = create_replay_app(
            file_path,
            speed=speed,
            loop=loop,
            paused=paused,
            max_sleep_sec=max_sleep_sec,
        )
    uvicorn.run(app, host=host, port=port)
    return 0


async def _normalize_raw_recording(input_path: str, output_path: str) -> int:
    records = load_replay_records(input_path, validate_snapshots=False)
    if not records:
        print(f"No records found in {input_path}", file=sys.stderr)
        return 1

    series_id = records[0].series_id
    adapter = create_adapter(series_id)
    count = 0

    with SessionRecorder(
        output_path,
        series_id=series_id,
        session_id=records[0].session_id,
    ) as recorder:
        for record in records:
            if record.kind == ReplayRecordKind.RAW:
                snapshot = await adapter.normalize(record.payload)
                recorder.record_snapshot(
                    snapshot,
                    recorded_at_ms=record.recorded_at_ms,
                    source=record.source,
                )
            else:
                snapshot = record.to_snapshot(mark_replay_health=False)
                recorder.record_snapshot(
                    snapshot,
                    recorded_at_ms=record.recorded_at_ms,
                    source=record.source,
                )
            count += 1

    print(f"Normalized {count} {series_id.value} records -> {output_path}")
    return 0


def _cmd_replay_normalize(input_path: str, output_path: str) -> int:
    return asyncio.run(_normalize_raw_recording(input_path, output_path))


def _cmd_engine_serve(
    *,
    db_path: str,
    host: str,
    port: int,
    throttle_ms: int,
    scheduler_interval_sec: float,
    auto_sync_calendars: bool,
) -> int:
    repo = SQLiteScheduleRepository(db_path)
    app = create_engine_app(
        repository=repo,
        throttle_ms=throttle_ms,
        scheduler_interval_sec=scheduler_interval_sec,
        auto_sync_calendars=auto_sync_calendars,
    )
    try:
        uvicorn.run(app, host=host, port=port)
    finally:
        repo.close()
    return 0


def _cmd_schedule_sync(*, db_path: str, year: int | None, only_future: bool) -> int:
    repo = SQLiteScheduleRepository(db_path)
    try:
        result = asyncio.run(sync_calendars(repo, year=year, only_future=only_future))
    finally:
        repo.close()
    print(
        f"Synced {result.synced_count} sessions "
        f"(F1={result.f1_count}, NASCAR={result.nascar_count}) -> {db_path}"
    )
    for err in result.errors:
        print(f"[WARN] {err}", file=sys.stderr)
    return 1 if (result.errors and result.synced_count == 0) else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="mstint", description="M-Stint timing platform CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    validate_p = subparsers.add_parser("validate", help="Validate snapshot JSON files")
    validate_p.add_argument("targets", nargs="+", help="JSON files or directories")

    export_p = subparsers.add_parser(
        "export-schema", help="Export JSON Schema and TypeScript types"
    )
    export_p.add_argument("--root", default=".", help="Repository root directory")

    inspect_p = subparsers.add_parser("inspect", help="Print a terminal timing tower for a fixture")
    inspect_p.add_argument("file", help="Path to a snapshot JSON file")

    replay_p = subparsers.add_parser("replay", help="Record, generate, and replay race feeds")
    replay_sub = replay_p.add_subparsers(dest="replay_command", required=True)

    info_p = replay_sub.add_parser("info", help="Inspect a JSONL replay file")
    info_p.add_argument("file", help="Path to a .jsonl replay recording")

    gen_p = replay_sub.add_parser(
        "generate-sample", help="Generate a synthetic JSONL replay from a series fixture"
    )
    gen_p.add_argument("series", choices=[s.value for s in SeriesId], help="Target series ID")
    gen_p.add_argument("--output", "-o", required=True, help="Output .jsonl file path")
    gen_p.add_argument("--frames", type=int, default=10, help="Number of frames to generate")
    gen_p.add_argument("--step-ms", type=int, default=1500, help="Milliseconds between frames")

    run_p = replay_sub.add_parser("run", help="Replay a JSONL file directly in the terminal")
    run_p.add_argument("file", help="Path to a .jsonl replay recording")
    run_p.add_argument("--speed", type=float, default=1.0, help="Playback speed multiplier")
    run_p.add_argument("--loop", action="store_true", help="Loop continuously")
    run_p.add_argument(
        "--max-sleep-sec",
        type=float,
        default=None,
        help="Optional cap on inter-frame wait time in seconds",
    )

    serve_p = replay_sub.add_parser(
        "serve", help="Start local FastAPI + WebSocket mock feed server"
    )
    serve_p.add_argument(
        "file",
        nargs="?",
        default=None,
        help="Path to a .jsonl replay recording (omit or use --all for all 7 series)",
    )
    serve_p.add_argument(
        "--all",
        action="store_true",
        help="Serve looping multi-series showcase feeds and /api/hub across all 7 series",
    )
    serve_p.add_argument("--host", default="127.0.0.1", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port")
    serve_p.add_argument("--speed", type=float, default=1.0, help="Playback speed multiplier")
    serve_p.add_argument("--loop", action="store_true", help="Loop continuously")
    serve_p.add_argument("--paused", action="store_true", help="Start paused until resumed via API")
    serve_p.add_argument(
        "--max-sleep-sec",
        type=float,
        default=None,
        help="Optional cap on inter-frame wait time in seconds",
    )

    norm_p = replay_sub.add_parser(
        "normalize",
        help="Run a raw JSONL recording offline through a Phase 3 SeriesAdapter",
    )
    norm_p.add_argument("file", help="Input .jsonl recording containing RAW or SNAPSHOT records")
    norm_p.add_argument("--output", "-o", required=True, help="Output normalized .jsonl file")

    engine_p = subparsers.add_parser("engine", help="Run the Phase 4 real-time timing backend")
    engine_sub = engine_p.add_subparsers(dest="engine_command", required=True)
    eng_serve_p = engine_sub.add_parser(
        "serve",
        help="Start FastAPI + WebSocket delta server with session auto-scheduler",
    )
    eng_serve_p.add_argument(
        "--db",
        default="data/mstint.db",
        help="SQLite calendar database path (or ':memory:')",
    )
    eng_serve_p.add_argument("--host", default="127.0.0.1", help="Bind host")
    eng_serve_p.add_argument("--port", type=int, default=8000, help="Bind port")
    eng_serve_p.add_argument(
        "--throttle-ms",
        type=int,
        default=300,
        help="WebSocket delta coalescing window in milliseconds (250-500ms recommended)",
    )
    eng_serve_p.add_argument(
        "--scheduler-interval-sec",
        type=float,
        default=30.0,
        help="Auto-scheduler check interval in seconds",
    )
    eng_serve_p.add_argument(
        "--sync-calendars",
        action="store_true",
        help="Automatically sync real F1 and NASCAR schedules on startup and every 6h",
    )

    sched_p = subparsers.add_parser("schedule", help="Manage real-world race schedules")
    sched_sub = sched_p.add_subparsers(dest="schedule_command", required=True)
    sched_sync_p = sched_sub.add_parser(
        "sync",
        help="Fetch real F1 (Jolpica) and NASCAR schedules into the SQLite calendar",
    )
    sched_sync_p.add_argument("--db", default="data/mstint.db", help="SQLite calendar path")
    sched_sync_p.add_argument("--year", type=int, default=None, help="Season year override")
    sched_sync_p.add_argument(
        "--all",
        action="store_true",
        help="Include past season sessions in addition to upcoming events",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "validate":
        return _cmd_validate(args.targets)
    if args.command == "export-schema":
        return _cmd_export_schema(args.root)
    if args.command == "inspect":
        return _cmd_inspect(args.file)
    if args.command == "replay":
        if args.replay_command == "info":
            return _cmd_replay_info(args.file)
        if args.replay_command == "generate-sample":
            return _cmd_replay_generate(args.series, args.output, args.frames, args.step_ms)
        if args.replay_command == "run":
            return _cmd_replay_run(args.file, args.speed, args.loop, args.max_sleep_sec)
        if args.replay_command == "serve":
            return _cmd_replay_serve(
                args.file,
                serve_all=args.all,
                host=args.host,
                port=args.port,
                speed=args.speed,
                loop=args.loop,
                paused=args.paused,
                max_sleep_sec=args.max_sleep_sec,
            )
        if args.replay_command == "normalize":
            return _cmd_replay_normalize(args.file, args.output)
    if args.command == "engine" and args.engine_command == "serve":
        return _cmd_engine_serve(
            db_path=args.db,
            host=args.host,
            port=args.port,
            throttle_ms=args.throttle_ms,
            scheduler_interval_sec=args.scheduler_interval_sec,
            auto_sync_calendars=args.sync_calendars,
        )
    if args.command == "schedule" and args.schedule_command == "sync":
        return _cmd_schedule_sync(
            db_path=args.db,
            year=args.year,
            only_future=not args.all,
        )
    return 1
