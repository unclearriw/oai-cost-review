# Grafana-first Cost Reviewer

Local Grafana dashboard for OAI Copilot usage logs from `~/.copilot/oaicopilot/logs`.

The importer reads JSONL log files, stores raw events and normalized requests in `data/usage.sqlite`, and rebuilds process/session grouping from `request.start.messageCount`. Cost comes only from `usage.cost` and `usage.cost_details`.

## Run

```powershell
.\start-cost-reviewer.cmd
```

Open `http://localhost:3000/d/oaicopilot-cost-reviewer`.

If your logs are not in the default location, set `OAICOPILOT_LOGS`:

```powershell
.\start-cost-reviewer.cmd -LogsPath "C:\Users\you\.copilot\oaicopilot\logs"
```

To use a different import interval or run containers in the background:

```powershell
.\start-cost-reviewer.cmd -WatchSeconds 10 -Detached
```

The default table timezone is `Europe/Helsinki`. Override it when needed:

```powershell
.\start-cost-reviewer.cmd -TimeZone "Europe/Helsinki"
```

In Docker Desktop, start the whole `cost-reviewer` compose app, not the individual stopped `ingest` container. Docker Desktop's per-container Start button uses `docker start`, which does not start the other service. If only `ingest` is running, use the script above or run:

```powershell
docker compose up -d --build ingest
```

## Watch Mode

The `ingest` container runs continuously by default and imports logs every `INGEST_WATCH_SECONDS` seconds. For a one-shot import instead, override the service command:

```powershell
docker compose run --rm ingest --logs-dir /logs --db /data/usage.sqlite --once
```

## Data Model

- `raw_events`: every valid JSONL event with source file, line, hash, timestamp, tag, and raw JSON.
- `requests`: one row per `usage.report`, linked to surrounding `request.start` and `request.end` when present.
- `sessions`: time-based groups of requests for larger work blocks.
- `processes`: rebuilt grouping based on `messageCount`.

Known model IDs are mapped to display names in the importer, for example `openai/gpt-5.3-codex` -> `GPT-5.3 Codex`, `openai/gpt-5.5` -> `GPT-5.5`, and `anthropic/claude-opus-4.7` -> `Claude Opus 4.7`. Model option suffixes like `::medium` and `::high` are stripped before storage, so those variants are grouped under the same base model. Unknown IDs fall back to a readable version of the identifier.

Process grouping keeps multiple active `messageCount` chains:

- Increasing `messageCount` continues the current process when the gap is 1-10 messages for the same model.
- When the model changes, the importer remembers the latest counter per model. If that model appears again and its `messageCount` still grows by 1-10 messages from the saved value, the previous process resumes.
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
