# Grafana-first Cost Reviewer

Local Grafana dashboard for OAI Copilot usage logs from `~/.copilot/oaicopilot/logs`.

The importer reads JSONL log files, stores raw events and normalized requests in `data/usage.sqlite`, and rebuilds process/session grouping from `request.start.messageCount`. Cost comes only from `usage.cost` and `usage.cost_details`.

## Run

```powershell
docker compose run --rm ingest
docker compose up grafana
```

Open `http://localhost:3000/d/oaicopilot-cost-reviewer`.

If your logs are not in the default location, set `OAICOPILOT_LOGS`:

```powershell
$env:OAICOPILOT_LOGS = "C:\Users\you\.copilot\oaicopilot\logs"
docker compose run --rm ingest
```

## Watch Mode

For continuous import, run the ingest container with a watch interval:

```powershell
docker compose run --rm ingest --logs-dir /logs --db /data/usage.sqlite --watch 30
```

## Data Model

- `raw_events`: every valid JSONL event with source file, line, hash, timestamp, tag, and raw JSON.
- `requests`: one row per `usage.report`, linked to surrounding `request.start` and `request.end` when present.
- `sessions`: time-based groups of requests for larger work blocks.
- `processes`: rebuilt grouping based on `messageCount`.

Known model IDs are mapped to display names in the importer, for example `openai/gpt-5.3-codex` -> `GPT-5.3 Codex`, `openai/gpt-5.5` -> `GPT-5.5`, and `anthropic/claude-opus-4.7` -> `Claude Opus 4.7`. Unknown IDs fall back to a readable version of the identifier.

Process grouping keeps multiple active `messageCount` chains:

- Increasing `messageCount` continues the current process when the gap is 1-10 messages, even across model changes.
- If the current chain does not fit and `messageCount < 10`, the request starts a new process with `split_reason = 'small_message_count_reset'`.
- If the current chain does not fit and `messageCount >= 10`, the importer tries to resume a previous active chain where the new value continues in order.
- If no chain fits, the request starts a new process with `split_reason = 'message_count_out_of_order'`.

Session grouping uses both time and `messageCount`: after an idle gap of `--session-gap` seconds, a new session starts only when the next request has a small `messageCount` (`< 10`). If the next request has a larger `messageCount`, it is treated as a continuation of the previous session. The default gap is 300 seconds.

## Tests

The tests run inside the ingest image, so local Python is not required:

```powershell
docker build -f Dockerfile.ingest -t cost-reviewer-ingest .
docker run --rm --entrypoint python cost-reviewer-ingest -m unittest discover -s tests
```
