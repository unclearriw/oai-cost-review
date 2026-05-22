import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from ingest.oaicopilot_ingest import import_logs, init_db, is_small_session_start, model_display_name, normalize_existing_model_ids


def event(ts, tag, data):
    return json.dumps({"ts": ts, "level": "info", "tag": tag, "data": data}, separators=(",", ":"))


def start(ts, model, message_count):
    return event(ts, "request.start", {"modelId": model, "messageCount": message_count, "apiMode": "openai", "baseUrl": "https://example.test"})


def usage(ts, model, prompt=10, completion=2, cost=0.01):
    return event(
        ts,
        "usage.report",
        {
            "modelId": model,
            "usage": {
                "prompt_tokens": prompt,
                "completion_tokens": completion,
                "total_tokens": prompt + completion,
                "cost": cost,
                "is_byok": False,
                "prompt_tokens_details": {"cached_tokens": 4, "cache_write_tokens": 0, "audio_tokens": 0, "video_tokens": 0},
                "completion_tokens_details": {"reasoning_tokens": 1, "image_tokens": 0, "audio_tokens": 0},
                "cost_details": {
                    "upstream_inference_cost": cost,
                    "upstream_inference_prompt_cost": cost / 2,
                    "upstream_inference_completions_cost": cost / 2,
                },
            },
        },
    )


def end(ts, model, duration=100):
    return event(ts, "request.end", {"modelId": model, "durationMs": duration})


class IngestTests(unittest.TestCase):
    def make_db_and_logs(self, lines):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        logs = root / "logs"
        logs.mkdir()
        (logs / "oaicopilot-test.log").write_text("\n".join(lines) + "\n", encoding="utf-8")
        conn = sqlite3.connect(root / "usage.sqlite")
        conn.row_factory = sqlite3.Row
        init_db(conn)
        self.addCleanup(conn.close)
        return tmp, conn, logs

    def test_links_start_usage_end(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-test", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-test"),
                end("2026-05-22T10:00:02Z", "openai/gpt-test", 250),
            ]
        )
        import_logs(conn, logs)
        row = conn.execute("SELECT message_count, duration_ms, cost FROM requests").fetchone()
        self.assertEqual(row["message_count"], 3)
        self.assertEqual(row["duration_ms"], 250)
        self.assertEqual(row["cost"], 0.01)

    def test_reimport_is_idempotent(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-test", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-test"),
                end("2026-05-22T10:00:02Z", "openai/gpt-test"),
            ]
        )
        import_logs(conn, logs)
        import_logs(conn, logs)
        self.assertEqual(conn.execute("SELECT count(*) FROM raw_events").fetchone()[0], 3)
        self.assertEqual(conn.execute("SELECT count(*) FROM requests").fetchone()[0], 1)

    def test_message_count_three_starts_new_process(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-test", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-test"),
                end("2026-05-22T10:00:02Z", "openai/gpt-test"),
                start("2026-05-22T10:00:03Z", "openai/gpt-test", 5),
                usage("2026-05-22T10:00:04Z", "openai/gpt-test"),
                end("2026-05-22T10:00:05Z", "openai/gpt-test"),
                start("2026-05-22T10:00:06Z", "openai/gpt-test", 3),
                usage("2026-05-22T10:00:07Z", "openai/gpt-test"),
                end("2026-05-22T10:00:08Z", "openai/gpt-test"),
            ]
        )
        import_logs(conn, logs)
        self.assertEqual(conn.execute("SELECT count(*) FROM processes").fetchone()[0], 2)

    def test_small_message_count_reset_starts_new_process(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-test", 40),
                usage("2026-05-22T10:00:01Z", "openai/gpt-test"),
                end("2026-05-22T10:00:02Z", "openai/gpt-test"),
                start("2026-05-22T10:00:03Z", "openai/gpt-test", 7),
                usage("2026-05-22T10:00:04Z", "openai/gpt-test"),
                end("2026-05-22T10:00:05Z", "openai/gpt-test"),
            ]
        )
        import_logs(conn, logs)
        row = conn.execute("SELECT count(*) AS process_count FROM processes").fetchone()
        reset = conn.execute("SELECT split_reason FROM requests WHERE message_count = 7").fetchone()
        self.assertEqual(row["process_count"], 2)
        self.assertEqual(reset["split_reason"], "small_message_count_reset")

    def test_increasing_message_count_splits_on_model_change(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-a", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-a"),
                end("2026-05-22T10:00:02Z", "openai/gpt-a"),
                start("2026-05-22T10:00:03Z", "openai/gpt-b", 7),
                usage("2026-05-22T10:00:04Z", "openai/gpt-b"),
                end("2026-05-22T10:00:05Z", "openai/gpt-b"),
            ]
        )
        import_logs(conn, logs)
        processes = conn.execute("SELECT request_count, models FROM processes ORDER BY id").fetchall()
        self.assertEqual([(row["request_count"], row["models"]) for row in processes], [(1, "openai/gpt-a"), (1, "openai/gpt-b")])

    def test_large_out_of_order_message_count_can_resume_previous_process(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-a", 40),
                usage("2026-05-22T10:00:01Z", "openai/gpt-a"),
                end("2026-05-22T10:00:02Z", "openai/gpt-a"),
                start("2026-05-22T10:00:03Z", "openai/gpt-b", 7),
                usage("2026-05-22T10:00:04Z", "openai/gpt-b"),
                end("2026-05-22T10:00:05Z", "openai/gpt-b"),
                start("2026-05-22T10:00:06Z", "openai/gpt-a", 42),
                usage("2026-05-22T10:00:07Z", "openai/gpt-a"),
                end("2026-05-22T10:00:08Z", "openai/gpt-a"),
            ]
        )
        import_logs(conn, logs)
        rows = conn.execute(
            "SELECT process_id, group_concat(message_count) AS message_counts FROM requests GROUP BY process_id ORDER BY process_id"
        ).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["message_counts"], "40,42")
        self.assertEqual(rows[1]["message_counts"], "7")

    def test_small_message_count_can_resume_previous_model_after_interruption(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-a", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-a"),
                end("2026-05-22T10:00:02Z", "openai/gpt-a"),
                start("2026-05-22T10:00:03Z", "openai/gpt-b", 7),
                usage("2026-05-22T10:00:04Z", "openai/gpt-b"),
                end("2026-05-22T10:00:05Z", "openai/gpt-b"),
                start("2026-05-22T10:00:06Z", "openai/gpt-a", 5),
                usage("2026-05-22T10:00:07Z", "openai/gpt-a"),
                end("2026-05-22T10:00:08Z", "openai/gpt-a"),
            ]
        )
        import_logs(conn, logs)
        rows = conn.execute(
            "SELECT process_id, group_concat(message_count) AS message_counts FROM requests GROUP BY process_id ORDER BY process_id"
        ).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["message_counts"], "3,5")
        self.assertEqual(rows[1]["message_counts"], "7")

    def test_model_double_colon_suffixes_are_normalized(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-5.5::medium", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-5.5::medium"),
                end("2026-05-22T10:00:02Z", "openai/gpt-5.5::medium"),
                start("2026-05-22T10:00:03Z", "openai/gpt-5.5::custom-routing-tier", 5),
                usage("2026-05-22T10:00:04Z", "openai/gpt-5.5::custom-routing-tier"),
                end("2026-05-22T10:00:05Z", "openai/gpt-5.5::custom-routing-tier"),
            ]
        )
        import_logs(conn, logs)
        models = conn.execute("SELECT DISTINCT model_id, model_name FROM requests").fetchall()
        process = conn.execute("SELECT request_count, models, model_names FROM processes").fetchone()
        self.assertEqual([(row["model_id"], row["model_name"]) for row in models], [("openai/gpt-5.5", "GPT-5.5")])
        self.assertEqual((process["request_count"], process["models"], process["model_names"]), (2, "openai/gpt-5.5", "GPT-5.5"))

    def test_existing_model_suffixes_are_normalized(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-5.5", 3),
                usage("2026-05-22T10:00:01Z", "openai/gpt-5.5"),
                end("2026-05-22T10:00:02Z", "openai/gpt-5.5"),
            ]
        )
        import_logs(conn, logs)
        conn.execute("UPDATE requests SET model_id = ?, model_name = ? WHERE id = 1", ("openai/gpt-5.5::legacy-tier", "GPT 5.5 Legacy Tier"))
        normalize_existing_model_ids(conn)
        row = conn.execute("SELECT model_id, model_name FROM requests WHERE id = 1").fetchone()
        self.assertEqual((row["model_id"], row["model_name"]), ("openai/gpt-5.5", "GPT-5.5"))

    def test_model_display_names(self):
        self.assertEqual(model_display_name("openai/gpt-5.3-codex"), "GPT-5.3 Codex")
        self.assertEqual(model_display_name("openai/gpt-5.5"), "GPT-5.5")
        self.assertEqual(model_display_name("openai/gpt-5.5::custom-routing-tier"), "GPT-5.5")
        self.assertEqual(model_display_name("anthropic/claude-opus-4.7"), "Claude Opus 4.7")
        self.assertEqual(model_display_name("provider/example-fast-pro"), "Example Fast Pro")

    def test_sessions_split_only_when_gap_is_followed_by_small_message_count(self):
        tmp, conn, logs = self.make_db_and_logs(
            [
                start("2026-05-22T10:00:00Z", "openai/gpt-test", 40),
                usage("2026-05-22T10:00:01Z", "openai/gpt-test"),
                end("2026-05-22T10:00:02Z", "openai/gpt-test"),
                start("2026-05-22T10:02:00Z", "openai/gpt-test", 42),
                usage("2026-05-22T10:02:01Z", "openai/gpt-test"),
                end("2026-05-22T10:02:02Z", "openai/gpt-test"),
                start("2026-05-22T10:04:00Z", "openai/gpt-test", 7),
                usage("2026-05-22T10:04:01Z", "openai/gpt-test"),
                end("2026-05-22T10:04:02Z", "openai/gpt-test"),
            ]
        )
        import_logs(conn, logs, session_gap_seconds=60)
        sessions = conn.execute("SELECT id, request_count FROM sessions ORDER BY id").fetchall()
        self.assertEqual([(row["id"], row["request_count"]) for row in sessions], [("session_000001", 2), ("session_000002", 1)])

    def test_small_session_start(self):
        self.assertTrue(is_small_session_start(3))
        self.assertTrue(is_small_session_start(9))
        self.assertFalse(is_small_session_start(10))
        self.assertFalse(is_small_session_start(None))


if __name__ == "__main__":
    unittest.main()
