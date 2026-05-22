from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


SCHEMA_VERSION = 1
SMALL_MESSAGE_COUNT_RESET_THRESHOLD = 10
MAX_IN_ORDER_MESSAGE_GAP = 10
DEFAULT_SESSION_IDLE_GAP_SECONDS = 300
MODEL_NAME_OVERRIDES = {
    "openai/gpt-5.3-codex": "GPT-5.3 Codex",
    "openai/gpt-5.5": "GPT-5.5",
    "anthropic/claude-opus-4.7": "Claude Opus 4.7",
}


@dataclass
class RawEvent:
    id: int
    source_path: str
    line_no: int
    ts: str | None
    time_unix: int | None
    tag: str
    level: str | None
    data: dict[str, Any]


@dataclass
class RequestDraft:
    request_id: int
    model_id: str | None


def parse_ts(value: str | None) -> tuple[str | None, int | None]:
    if not value:
        return None, None
    normalized = value.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(timezone.utc)
    return dt.isoformat().replace("+00:00", "Z"), int(dt.timestamp())


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA journal_mode = WAL;
        PRAGMA foreign_keys = ON;

        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        INSERT INTO metadata(key, value)
        VALUES ('schema_version', '1')
        ON CONFLICT(key) DO UPDATE SET value = excluded.value;

        CREATE TABLE IF NOT EXISTS raw_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_path TEXT NOT NULL,
            line_no INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            ts TEXT,
            time_unix INTEGER,
            level TEXT,
            tag TEXT NOT NULL,
            raw_json TEXT NOT NULL,
            ingested_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
            UNIQUE(source_path, line_no, sha256)
        );

        CREATE TABLE IF NOT EXISTS requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            start_event_id INTEGER REFERENCES raw_events(id),
            usage_event_id INTEGER NOT NULL UNIQUE REFERENCES raw_events(id),
            end_event_id INTEGER UNIQUE REFERENCES raw_events(id),
            start_ts TEXT,
            start_time_unix INTEGER,
            usage_ts TEXT NOT NULL,
            usage_time_unix INTEGER NOT NULL,
            end_ts TEXT,
            end_time_unix INTEGER,
            request_time TEXT NOT NULL,
            request_time_unix INTEGER NOT NULL,
            model_id TEXT,
            model_name TEXT,
            api_mode TEXT,
            base_url TEXT,
            message_count INTEGER,
            duration_ms INTEGER,
            prompt_tokens INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            cached_tokens INTEGER NOT NULL DEFAULT 0,
            cache_write_tokens INTEGER NOT NULL DEFAULT 0,
            prompt_audio_tokens INTEGER NOT NULL DEFAULT 0,
            prompt_video_tokens INTEGER NOT NULL DEFAULT 0,
            reasoning_tokens INTEGER NOT NULL DEFAULT 0,
            completion_image_tokens INTEGER NOT NULL DEFAULT 0,
            completion_audio_tokens INTEGER NOT NULL DEFAULT 0,
            cost REAL NOT NULL DEFAULT 0,
            is_byok INTEGER NOT NULL DEFAULT 0,
            cost_prompt REAL NOT NULL DEFAULT 0,
            cost_completion REAL NOT NULL DEFAULT 0,
            cost_total REAL NOT NULL DEFAULT 0,
            session_id TEXT,
            process_id TEXT,
            split_reason TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
        );

        CREATE INDEX IF NOT EXISTS idx_requests_time ON requests(request_time_unix);
        CREATE INDEX IF NOT EXISTS idx_requests_model ON requests(model_id);
        CREATE INDEX IF NOT EXISTS idx_requests_process ON requests(process_id);

        CREATE TABLE IF NOT EXISTS processes (
            id TEXT PRIMARY KEY,
            first_request_time TEXT NOT NULL,
            first_request_time_unix INTEGER NOT NULL,
            last_request_time TEXT NOT NULL,
            last_request_time_unix INTEGER NOT NULL,
            request_count INTEGER NOT NULL,
            min_message_count INTEGER,
            max_message_count INTEGER,
            models TEXT NOT NULL,
            model_names TEXT NOT NULL DEFAULT '',
            total_cost REAL NOT NULL DEFAULT 0,
            prompt_tokens INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            cached_tokens INTEGER NOT NULL DEFAULT 0,
            reasoning_tokens INTEGER NOT NULL DEFAULT 0,
            duration_ms INTEGER NOT NULL DEFAULT 0,
            split_reason TEXT
        );

        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL,
            started_at_unix INTEGER NOT NULL,
            ended_at TEXT NOT NULL,
            ended_at_unix INTEGER NOT NULL,
            duration_seconds INTEGER NOT NULL,
            idle_gap_seconds INTEGER NOT NULL,
            request_count INTEGER NOT NULL,
            process_count INTEGER NOT NULL,
            models TEXT NOT NULL,
            model_names TEXT NOT NULL,
            total_cost REAL NOT NULL DEFAULT 0,
            prompt_tokens INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            cached_tokens INTEGER NOT NULL DEFAULT 0,
            reasoning_tokens INTEGER NOT NULL DEFAULT 0,
            duration_ms INTEGER NOT NULL DEFAULT 0
        );

        CREATE VIEW IF NOT EXISTS daily_usage AS
        SELECT
            date(request_time) AS day,
            model_id,
            count(*) AS requests,
            sum(cost) AS cost,
            sum(prompt_tokens) AS prompt_tokens,
            sum(completion_tokens) AS completion_tokens,
            sum(total_tokens) AS total_tokens,
            sum(cached_tokens) AS cached_tokens,
            sum(reasoning_tokens) AS reasoning_tokens
        FROM requests
        GROUP BY day, model_id;
        """
    )
    ensure_column(conn, "requests", "model_name", "TEXT")
    ensure_column(conn, "requests", "session_id", "TEXT")
    ensure_column(conn, "processes", "model_names", "TEXT NOT NULL DEFAULT ''")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_requests_session ON requests(session_id)")
    normalize_existing_model_ids(conn)


def ensure_column(conn: sqlite3.Connection, table: str, column: str, declaration: str) -> None:
    columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in columns:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")


def normalize_existing_model_ids(conn: sqlite3.Connection) -> None:
    rows = conn.execute(
        """
        SELECT id, model_id
        FROM requests
        WHERE model_id LIKE '%::%'
        """
    ).fetchall()
    for row in rows:
        model_id = normalize_model_id(row["model_id"])
        conn.execute(
            """
            UPDATE requests
            SET model_id = ?,
                model_name = ?
            WHERE id = ?
            """,
            (model_id, model_display_name(model_id), row["id"]),
        )


def read_json_lines(path: Path) -> list[tuple[int, str, dict[str, Any]]]:
    rows: list[tuple[int, str, dict[str, Any]]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            raw = line.strip()
            if not raw:
                continue
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict) and payload.get("tag"):
                rows.append((line_no, raw, payload))
    return rows


def upsert_raw_event(conn: sqlite3.Connection, source_path: str, line_no: int, raw: str, payload: dict[str, Any]) -> RawEvent:
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    ts, time_unix = parse_ts(payload.get("ts"))
    conn.execute(
        """
        INSERT OR IGNORE INTO raw_events(source_path, line_no, sha256, ts, time_unix, level, tag, raw_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (source_path, line_no, digest, ts, time_unix, payload.get("level"), payload["tag"], raw),
    )
    row = conn.execute(
        """
        SELECT id, source_path, line_no, ts, time_unix, level, tag, raw_json
        FROM raw_events
        WHERE source_path = ? AND line_no = ? AND sha256 = ?
        """,
        (source_path, line_no, digest),
    ).fetchone()
    stored_payload = json.loads(row["raw_json"])
    return RawEvent(
        id=row["id"],
        source_path=row["source_path"],
        line_no=row["line_no"],
        ts=row["ts"],
        time_unix=row["time_unix"],
        level=row["level"],
        tag=row["tag"],
        data=stored_payload.get("data") or {},
    )


def insert_usage_request(conn: sqlite3.Connection, start: RawEvent | None, usage: RawEvent) -> RequestDraft:
    usage_data = usage.data
    usage_block = usage_data.get("usage") or {}
    prompt_details = usage_block.get("prompt_tokens_details") or {}
    completion_details = usage_block.get("completion_tokens_details") or {}
    cost_details = usage_block.get("cost_details") or {}
    start_data = start.data if start else {}
    request_time = usage.ts
    request_time_unix = usage.time_unix
    if request_time is None or request_time_unix is None:
        raise ValueError(f"usage event {usage.id} has no timestamp")

    model_id = normalize_model_id(usage_data.get("modelId") or start_data.get("modelId"))
    values = {
        "start_event_id": start.id if start else None,
        "usage_event_id": usage.id,
        "start_ts": start.ts if start else None,
        "start_time_unix": start.time_unix if start else None,
        "usage_ts": usage.ts,
        "usage_time_unix": usage.time_unix,
        "request_time": request_time,
        "request_time_unix": request_time_unix,
        "model_id": model_id,
        "model_name": model_display_name(model_id),
        "api_mode": start_data.get("apiMode"),
        "base_url": start_data.get("baseUrl"),
        "message_count": start_data.get("messageCount"),
        "prompt_tokens": usage_block.get("prompt_tokens") or 0,
        "completion_tokens": usage_block.get("completion_tokens") or 0,
        "total_tokens": usage_block.get("total_tokens") or 0,
        "cached_tokens": prompt_details.get("cached_tokens") or 0,
        "cache_write_tokens": prompt_details.get("cache_write_tokens") or 0,
        "prompt_audio_tokens": prompt_details.get("audio_tokens") or 0,
        "prompt_video_tokens": prompt_details.get("video_tokens") or 0,
        "reasoning_tokens": completion_details.get("reasoning_tokens") or 0,
        "completion_image_tokens": completion_details.get("image_tokens") or 0,
        "completion_audio_tokens": completion_details.get("audio_tokens") or 0,
        "cost": usage_block.get("cost") or 0,
        "is_byok": 1 if usage_block.get("is_byok") else 0,
        "cost_prompt": cost_details.get("upstream_inference_prompt_cost") or 0,
        "cost_completion": cost_details.get("upstream_inference_completions_cost") or 0,
        "cost_total": cost_details.get("upstream_inference_cost") or usage_block.get("cost") or 0,
    }
    conn.execute(
        """
        INSERT INTO requests(
            start_event_id, usage_event_id, start_ts, start_time_unix, usage_ts, usage_time_unix,
            request_time, request_time_unix, model_id, model_name, api_mode, base_url, message_count,
            prompt_tokens, completion_tokens, total_tokens, cached_tokens, cache_write_tokens,
            prompt_audio_tokens, prompt_video_tokens, reasoning_tokens, completion_image_tokens,
            completion_audio_tokens, cost, is_byok, cost_prompt, cost_completion, cost_total
        )
        VALUES (
            :start_event_id, :usage_event_id, :start_ts, :start_time_unix, :usage_ts, :usage_time_unix,
            :request_time, :request_time_unix, :model_id, :model_name, :api_mode, :base_url, :message_count,
            :prompt_tokens, :completion_tokens, :total_tokens, :cached_tokens, :cache_write_tokens,
            :prompt_audio_tokens, :prompt_video_tokens, :reasoning_tokens, :completion_image_tokens,
            :completion_audio_tokens, :cost, :is_byok, :cost_prompt, :cost_completion, :cost_total
        )
        ON CONFLICT(usage_event_id) DO UPDATE SET
            start_event_id = excluded.start_event_id,
            start_ts = excluded.start_ts,
            start_time_unix = excluded.start_time_unix,
            model_id = excluded.model_id,
            model_name = excluded.model_name,
            api_mode = excluded.api_mode,
            base_url = excluded.base_url,
            message_count = excluded.message_count,
            prompt_tokens = excluded.prompt_tokens,
            completion_tokens = excluded.completion_tokens,
            total_tokens = excluded.total_tokens,
            cached_tokens = excluded.cached_tokens,
            cache_write_tokens = excluded.cache_write_tokens,
            reasoning_tokens = excluded.reasoning_tokens,
            cost = excluded.cost,
            cost_prompt = excluded.cost_prompt,
            cost_completion = excluded.cost_completion,
            cost_total = excluded.cost_total
        """,
        values,
    )
    row = conn.execute("SELECT id, model_id FROM requests WHERE usage_event_id = ?", (usage.id,)).fetchone()
    return RequestDraft(request_id=row["id"], model_id=row["model_id"])


def attach_end_event(conn: sqlite3.Connection, draft: RequestDraft, end: RawEvent) -> None:
    duration_ms = (end.data or {}).get("durationMs")
    conn.execute(
        """
        UPDATE requests
        SET end_event_id = ?,
            end_ts = ?,
            end_time_unix = ?,
            duration_ms = ?
        WHERE id = ?
        """,
        (end.id, end.ts, end.time_unix, duration_ms, draft.request_id),
    )


def import_logs(
    conn: sqlite3.Connection,
    logs_dir: Path,
    session_gap_seconds: int = DEFAULT_SESSION_IDLE_GAP_SECONDS,
) -> dict[str, int]:
    imported_files = 0
    raw_seen = 0
    usage_seen = 0
    pending_start: RawEvent | None = None
    pending_request: RequestDraft | None = None

    for path in sorted(logs_dir.glob("*.log")):
        imported_files += 1
        for line_no, raw, payload in read_json_lines(path):
            raw_seen += 1
            event = upsert_raw_event(conn, str(path), line_no, raw, payload)
            if event.tag == "request.start":
                pending_start = event
                pending_request = None
            elif event.tag == "usage.report":
                usage_seen += 1
                pending_request = insert_usage_request(conn, pending_start, event)
                pending_start = None
            elif event.tag == "request.end" and pending_request:
                attach_end_event(conn, pending_request, event)
                pending_request = None

    rebuild_processes(conn)
    rebuild_sessions(conn, session_gap_seconds)
    return {"files": imported_files, "raw_events": raw_seen, "usage_reports": usage_seen}


def rebuild_processes(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM processes")
    conn.execute("UPDATE requests SET process_id = NULL, split_reason = NULL")

    active_processes: dict[str, dict[str, Any]] = {}
    latest_process_by_model: dict[str, str] = {}
    current_process: str | None = None
    process_seq = 0

    rows = conn.execute(
        """
        SELECT id, message_count, model_id
        FROM requests
        WHERE message_count IS NOT NULL
        ORDER BY request_time_unix, id
        """
    ).fetchall()
    for row in rows:
        message_count = row["message_count"]
        model_id = row["model_id"]
        split_reason: str | None = None

        if current_process and can_continue_process(active_processes[current_process], message_count, model_id):
            process_id = current_process
        elif model_id and (model_process := latest_process_by_model.get(model_id)) and can_continue_process(
            active_processes[model_process], message_count, model_id
        ):
            process_id = model_process
        elif current_process and message_count < SMALL_MESSAGE_COUNT_RESET_THRESHOLD:
            process_seq += 1
            process_id = f"process_{process_seq:06d}"
            split_reason = "small_message_count_reset"
        else:
            process_id = find_previous_process(active_processes, current_process, message_count, model_id)

        if process_id is None:
            process_seq += 1
            process_id = f"process_{process_seq:06d}"
            split_reason = "initial" if current_process is None else "message_count_out_of_order"

        conn.execute(
            "UPDATE requests SET process_id = ?, split_reason = ? WHERE id = ?",
            (process_id, split_reason, row["id"]),
        )
        active_processes[process_id] = {"message_count": message_count, "request_id": row["id"], "model_id": model_id}
        if model_id:
            latest_process_by_model[model_id] = process_id
        current_process = process_id

    process_rows = conn.execute(
        """
        SELECT
            process_id,
            min(request_time_unix) AS first_unix,
            max(request_time_unix) AS last_unix,
            count(*) AS request_count,
            min(message_count) AS min_message_count,
            max(message_count) AS max_message_count,
            sum(cost) AS total_cost,
            sum(prompt_tokens) AS prompt_tokens,
            sum(completion_tokens) AS completion_tokens,
            sum(total_tokens) AS total_tokens,
            sum(cached_tokens) AS cached_tokens,
            sum(reasoning_tokens) AS reasoning_tokens,
            sum(coalesce(duration_ms, 0)) AS duration_ms,
            min(CASE WHEN split_reason IS NOT NULL THEN split_reason END) AS split_reason
        FROM requests
        WHERE process_id IS NOT NULL
        GROUP BY process_id
        ORDER BY first_unix, process_id
        """
    ).fetchall()
    for row in process_rows:
        models = [
            model_row["model_id"]
            for model_row in conn.execute(
                """
                SELECT DISTINCT model_id
                FROM requests
                WHERE process_id = ? AND model_id IS NOT NULL
                ORDER BY model_id
                """,
                (row["process_id"],),
            ).fetchall()
        ]
        model_names = [
            model_row["model_name"]
            for model_row in conn.execute(
                """
                SELECT DISTINCT coalesce(model_name, model_id) AS model_name
                FROM requests
                WHERE process_id = ? AND coalesce(model_name, model_id) IS NOT NULL
                ORDER BY model_name
                """,
                (row["process_id"],),
            ).fetchall()
        ]
        first_time = unix_to_iso(row["first_unix"])
        last_time = unix_to_iso(row["last_unix"])
        conn.execute(
            """
            INSERT INTO processes(
                id, first_request_time, first_request_time_unix, last_request_time, last_request_time_unix,
                request_count, min_message_count, max_message_count, models, model_names, total_cost,
                prompt_tokens, completion_tokens, total_tokens, cached_tokens, reasoning_tokens,
                duration_ms, split_reason
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["process_id"],
                first_time,
                row["first_unix"],
                last_time,
                row["last_unix"],
                row["request_count"],
                row["min_message_count"],
                row["max_message_count"],
                ", ".join(models),
                ", ".join(model_names),
                row["total_cost"],
                row["prompt_tokens"],
                row["completion_tokens"],
                row["total_tokens"],
                row["cached_tokens"],
                row["reasoning_tokens"],
                row["duration_ms"],
                row["split_reason"],
            ),
        )


def rebuild_sessions(conn: sqlite3.Connection, session_gap_seconds: int) -> None:
    conn.execute("DELETE FROM sessions")
    conn.execute("UPDATE requests SET session_id = NULL")

    rows = conn.execute(
        """
        SELECT id, request_time_unix, message_count
        FROM requests
        ORDER BY request_time_unix, id
        """
    ).fetchall()

    session_seq = 0
    current_session: str | None = None
    previous_request_time_unix: int | None = None

    for row in rows:
        if (
            current_session is None
            or previous_request_time_unix is None
            or (
                row["request_time_unix"] - previous_request_time_unix >= session_gap_seconds
                and is_small_session_start(row["message_count"])
            )
        ):
            session_seq += 1
            current_session = f"session_{session_seq:06d}"

        conn.execute("UPDATE requests SET session_id = ? WHERE id = ?", (current_session, row["id"]))
        previous_request_time_unix = row["request_time_unix"]

    session_rows = conn.execute(
        """
        SELECT
            session_id,
            min(request_time_unix) AS first_unix,
            max(request_time_unix) AS last_unix,
            count(*) AS request_count,
            count(DISTINCT process_id) AS process_count,
            sum(cost) AS total_cost,
            sum(prompt_tokens) AS prompt_tokens,
            sum(completion_tokens) AS completion_tokens,
            sum(total_tokens) AS total_tokens,
            sum(cached_tokens) AS cached_tokens,
            sum(reasoning_tokens) AS reasoning_tokens,
            sum(coalesce(duration_ms, 0)) AS duration_ms
        FROM requests
        WHERE session_id IS NOT NULL
        GROUP BY session_id
        ORDER BY first_unix, session_id
        """
    ).fetchall()

    for row in session_rows:
        models = [
            model_row["model_id"]
            for model_row in conn.execute(
                """
                SELECT DISTINCT model_id
                FROM requests
                WHERE session_id = ? AND model_id IS NOT NULL
                ORDER BY model_id
                """,
                (row["session_id"],),
            ).fetchall()
        ]
        model_names = [
            model_row["model_name"]
            for model_row in conn.execute(
                """
                SELECT DISTINCT coalesce(model_name, model_id) AS model_name
                FROM requests
                WHERE session_id = ? AND coalesce(model_name, model_id) IS NOT NULL
                ORDER BY model_name
                """,
                (row["session_id"],),
            ).fetchall()
        ]
        conn.execute(
            """
            INSERT INTO sessions(
                id, started_at, started_at_unix, ended_at, ended_at_unix, duration_seconds,
                idle_gap_seconds, request_count, process_count, models, model_names, total_cost,
                prompt_tokens, completion_tokens, total_tokens, cached_tokens, reasoning_tokens,
                duration_ms
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["session_id"],
                unix_to_iso(row["first_unix"]),
                row["first_unix"],
                unix_to_iso(row["last_unix"]),
                row["last_unix"],
                row["last_unix"] - row["first_unix"],
                session_gap_seconds,
                row["request_count"],
                row["process_count"],
                ", ".join(models),
                ", ".join(model_names),
                row["total_cost"],
                row["prompt_tokens"],
                row["completion_tokens"],
                row["total_tokens"],
                row["cached_tokens"],
                row["reasoning_tokens"],
                row["duration_ms"],
            ),
        )


def can_continue(previous_message_count: int, message_count: int) -> bool:
    gap = message_count - previous_message_count
    return 0 < gap <= MAX_IN_ORDER_MESSAGE_GAP


def can_continue_process(process_state: dict[str, Any], message_count: int, model_id: str | None) -> bool:
    return process_state.get("model_id") == model_id and can_continue(process_state["message_count"], message_count)


def is_small_session_start(message_count: int | None) -> bool:
    return message_count is not None and message_count < SMALL_MESSAGE_COUNT_RESET_THRESHOLD


def find_previous_process(
    active_processes: dict[str, dict[str, Any]],
    current_process: str | None,
    message_count: int,
    model_id: str | None,
) -> str | None:
    candidates = [
        (message_count - state["message_count"], state["request_id"], process_id)
        for process_id, state in active_processes.items()
        if process_id != current_process and can_continue_process(state, message_count, model_id)
    ]
    if not candidates:
        return None
    candidates.sort(key=lambda item: (item[0], -item[1]))
    return candidates[0][2]


def model_display_name(model_id: str | None) -> str | None:
    model_id = normalize_model_id(model_id)
    if not model_id:
        return None
    if model_id in MODEL_NAME_OVERRIDES:
        return MODEL_NAME_OVERRIDES[model_id]
    name = model_id.split("/", 1)[-1]
    parts = []
    for part in name.replace("_", "-").split("-"):
        lower = part.lower()
        if lower in {"gpt", "api", "llm"}:
            parts.append(lower.upper())
        elif lower in {"claude", "opus", "sonnet", "haiku", "codex", "mini", "pro", "flash"}:
            parts.append(lower.capitalize())
        elif lower.isalpha():
            parts.append(lower.capitalize())
        else:
            parts.append(part.upper() if len(part) == 1 else part)
    return " ".join(parts)


def normalize_model_id(model_id: str | None) -> str | None:
    if not model_id:
        return None
    return model_id.split("::", 1)[0]


def unix_to_iso(value: int) -> str:
    return datetime.fromtimestamp(value, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    init_db(conn)
    return conn


def run_once(
    logs_dir: Path,
    db_path: Path,
    session_gap_seconds: int = DEFAULT_SESSION_IDLE_GAP_SECONDS,
) -> dict[str, int]:
    with connect(db_path) as conn:
        stats = import_logs(conn, logs_dir, session_gap_seconds=session_gap_seconds)
        stats["requests"] = conn.execute("SELECT count(*) FROM requests").fetchone()[0]
        stats["processes"] = conn.execute("SELECT count(*) FROM processes").fetchone()[0]
        stats["sessions"] = conn.execute("SELECT count(*) FROM sessions").fetchone()[0]
        return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Import OAI Copilot usage logs into SQLite for Grafana.")
    parser.add_argument("--logs-dir", type=Path, default=Path("/logs"))
    parser.add_argument("--db", type=Path, default=Path("/data/usage.sqlite"))
    parser.add_argument("--once", action="store_true", help="Import once and exit.")
    parser.add_argument("--watch", type=int, default=0, help="Repeat import every N seconds.")
    parser.add_argument(
        "--session-gap",
        type=int,
        default=DEFAULT_SESSION_IDLE_GAP_SECONDS,
        help="Start a new time session after this many idle seconds between requests.",
    )
    args = parser.parse_args()

    if not args.logs_dir.exists():
        raise SystemExit(f"logs directory does not exist: {args.logs_dir}")

    if args.watch and args.watch > 0:
        while True:
            stats = run_once(args.logs_dir, args.db, session_gap_seconds=args.session_gap)
            print(json.dumps(stats, sort_keys=True), flush=True)
            time.sleep(args.watch)
    else:
        stats = run_once(args.logs_dir, args.db, session_gap_seconds=args.session_gap)
        print(json.dumps(stats, sort_keys=True))


if __name__ == "__main__":
    main()
