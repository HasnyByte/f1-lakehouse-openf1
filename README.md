# F1 Lakehouse on OpenF1

A batch lakehouse built on historical Formula 1 timing data (seasons 2023–2026) from the
[OpenF1 API](https://openf1.org/), processed on Databricks Free Edition with a medallion
architecture. The project uses historical data only. Live data needs OpenF1's paid tier and is out of scope.

> Status: **Step 1 of 4, extraction and landing.** Bronze/silver, gold marts, and dashboards are next.

## Architecture (step 1)

```
OpenF1 REST API ──(GitHub Actions, Python, ≤30 req/min)──► UC Volume /Volumes/f1/raw/landing
  18 endpoints                                              {endpoint}/year=/session_key=/[driver_number=]/part-NNN.json.gz
                                                            _state/manifest.json  (resume checkpoint)
```

The extractor runs outside Databricks because outbound internet access from Free Edition
compute is restricted to a limited set of trusted domains
([docs](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)).

## Key design decisions

| Decision | Why |
|---|---|
| Rate limit of 1 request per 2.1 s, plus retries with backoff on 429/5xx | The free tier allows 3 req/s and 30 req/min. The per-minute limit is the one that binds. |
| Manifest of finished tasks | The full backfill takes longer than one 6-hour GitHub Actions job, so each run resumes where the last one stopped. |
| Deterministic file paths and overwrite on write | Re-running a task replaces its files instead of duplicating them (idempotent). |
| Raw records stored unchanged as gzip NDJSON | Bronze keeps the source as received. Typing and cleaning happen in silver. |
| Telemetry fetched per session × driver and split into time windows when too large | `car_data` and `location` are about 3.7 Hz. A whole session in one request may be refused. |
| Only sessions that ended at least 24 h ago | Guarantees that no live data is requested. |
| Telemetry limited to Race and Qualifying at first | Keeps the job inside API time and Free Edition compute quotas. Add `Practice` in `config/endpoints.yml` later. |

## Endpoint notes

- `intervals`, `overtakes`, `championship_drivers`, `championship_teams`: race sessions only.
- `championship_*`: beta in OpenF1. Their schema may change.
- `overtakes`: may be incomplete, and includes position changes from pit stops and penalties.
- `team_radio`: recording URLs only, a limited selection, and coverage dropped sharply in 2026.
- `pit.stop_duration`: available from the 2024 US GP onward.

## Run locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest -q                                   # offline tests, no network needed

# Small real extraction: one race weekend of 2024, small endpoints only
python -m openf1_extract.extract --target local --root ./landing --seasons 2024 \
  --only meetings,sessions,drivers,laps,stints,pit,intervals --max-sessions 5
python -m openf1_extract.profile --target local --root ./landing
```

## Run on GitHub Actions into Databricks

1. In Databricks (SQL editor):
   ```sql
   CREATE CATALOG IF NOT EXISTS f1;
   CREATE SCHEMA IF NOT EXISTS f1.raw;
   CREATE VOLUME IF NOT EXISTS f1.raw.landing;
   ```
2. Create a personal access token (User settings → Developer → Access tokens).
3. In GitHub → Settings → Secrets and variables → Actions, add the secrets `DATABRICKS_HOST`
   (workspace URL) and `DATABRICKS_TOKEN`.
4. Actions → `extract-openf1` → Run workflow. The coverage report appears in the run summary.

## Credits

Data: [OpenF1](https://openf1.org/) ([source](https://github.com/br-g/openf1)). This project is not affiliated with Formula 1.
