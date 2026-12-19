# F1 Lakehouse on OpenF1

A batch lakehouse built on historical Formula 1 timing data (seasons 2023–2026) from the
[OpenF1 API](https://openf1.org/), processed on Databricks Free Edition with a medallion
architecture. The project uses historical data only. Live data needs OpenF1's paid tier and is out of scope.

**At a glance**

- 4 seasons, 18 OpenF1 endpoints, ~241M telemetry rows (`car_data` + `location`)
- Bronze → silver → gold in one Lakeflow Declarative Pipeline, with data quality expectations and a quarantine table
- 6 gold tables for championship, race story, tyre strategy, race conditions and telemetry analysis
- Weekly automated refresh: GitHub Actions extract → Lakeflow Job with a quality gate → AI/BI dashboard
- Everything deployed as code with a Declarative Automation Bundle

![F1 Lakehouse Analytics dashboard](docs/images/dashboard-race-story.png)

## Architecture

![Architecture](docs/f1-lakehouse-architecture-v3.png)

| Stage | What happens | Where |
|---|---|---|
| **Extract** | Python extractor calls 18 OpenF1 endpoints, rate-limited and resumable | GitHub Actions, every Tuesday 06:00 UTC |
| **Load** | Raw responses stored unchanged as gzip NDJSON | Unity Catalog Volume `f1.raw.landing` |
| **Transform** | Bronze (Auto Loader, raw strings) → silver (typed, deduplicated, validated) → gold (6 materialized views) | Lakeflow Declarative Pipeline `f1_medallion` |
| **Serve** | 5-page AI/BI dashboard, refreshed only after quality checks pass | Lakeflow Job `f1_refresh`, every Tuesday 12:00 UTC |

The pipeline, the job and the dashboard are defined in `databricks.yml` and `resources/`,
so one bundle deploy recreates the whole project in a workspace.

## Tech stack

| Area | Tools |
|---|---|
| Extraction | Python, GitHub Actions (scheduled + manual runs) |
| Storage & governance | Delta Lake, Unity Catalog (catalog `f1`, schemas `raw` / `bronze` / `silver` / `gold`, Volume `raw.landing`) |
| Processing | Lakeflow Declarative Pipelines (PySpark), Auto Loader, serverless compute |
| Orchestration | Lakeflow Jobs (pipeline, notebook, if/else and dashboard tasks) |
| Serving | Databricks AI/BI dashboard |
| CI/CD | Declarative Automation Bundles, Databricks Git folders, GitHub |

## Pipeline layers

### Ingestion (OpenF1 → landing Volume)

```
OpenF1 REST API ──(GitHub Actions, Python, ≤30 req/min)──► UC Volume /Volumes/f1/raw/landing
  18 endpoints                                              {endpoint}/year=/session_key=/[driver_number=]/part-NNN.json.gz
                                                            _state/manifest.json  (resume checkpoint)
```

The extractor runs outside Databricks because outbound internet access from Free Edition
compute is restricted to a limited set of trusted domains
([docs](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)).

### Bronze: raw, append-only

- Auto Loader streams every new landing file into one Delta table per endpoint.
- All columns are kept as strings, plus source file metadata, so a schema change in the API never breaks ingestion.
- `meetings` and `sessions` are small reference endpoints that are re-written on every run, so they are materialized views instead of streaming tables.
- Telemetry (`car_data`, `location`, ~120M rows each) has its own bronze and silver files.

### Silver: typed, deduplicated, validated

- One spec per endpoint defines column types, primary key and data quality rules.
- Rows are cast to proper types and deduplicated on the primary key.
- Expectations with two severities:
  - **drop**: broken records (for example a missing key) are removed from silver and written to `f1.silver.quarantine` with the rule that failed.
  - **warn**: suspicious but real records are kept and flagged. Example: 146 laps whose sector times do not add up to the lap time (red flag stoppages) get `is_sector_mismatch = true` and are excluded from pace analysis in gold.
- Telemetry silver is streaming without deduplication (append-only sensor data) and uses liquid clustering on `session_key, driver_number`.

### Gold: analysis-ready marts (materialized views)

| Table | Grain | Question it answers |
|---|---|---|
| `dim_session` | 1 row per session | Which round, circuit and session type is this? Cancelled races get `round = NULL`. |
| `race_story` | driver × lap | Position, gap to leader and interval on every lap of every race |
| `tyre_pace` | driver × lap | Compound and tyre age per lap, and whether the lap shows representative pace (no lap 1, pit laps, safety car or traffic, ≤107% of the session median) |
| `season_standings` | driver × round | Championship points and position after each round, points per weekend, grid vs finish, overtakes |
| `race_conditions` | 1 row per Race / Sprint | Safety cars, VSCs, red flags, penalties, track limits, weather and wet-tyre usage |
| `telemetry_compare` | telemetry sample | Speed, throttle, brake, gear and track position along each driver's fastest lap, with distance from the line |

## Orchestration

Two schedules run one after the other every Tuesday, after the race weekend:

| Time (UTC) | Runner | What it does |
|---|---|---|
| 06:00 | GitHub Actions `extract-openf1` | Pulls new finished sessions into the landing Volume (time budget 330 min, resumes from the manifest) |
| 12:00 | Lakeflow Job `f1_refresh` | Refreshes the pipeline, checks gold data quality, then refreshes the dashboard |

```
refresh_medallion ──► check_quality ──► is_data_ok ──┬── true ──► refresh_dashboard
 (pipeline task,       (notebook:        (if/else)    │
  1 retry after 5 min)  5 SQL checks)                 └── false ─► report_bad_data (fails the run, sends email)
```

- `check_quality` runs 5 checks (gold tables not empty, unique keys in `dim_session` and `race_story`,
  weekend points add up to the final standings, every race present in `race_story`) and passes the
  number of failed checks to the next task with a task value.
- `max_concurrent_runs: 1` prevents two refreshes from overlapping.
- A file arrival trigger was considered but not used: the landing Volume holds more than 10,000 files,
  which is above the limit for file arrival triggers without file events.

## Dashboard

One AI/BI dashboard, **F1 Lakehouse Analytics**, with 5 pages:

| Page | Question it answers | Gold source |
|---|---|---|
| Championship | How did the title fight develop round by round, and who gained the most on race day? | `season_standings` |
| Race Story | How did positions and gaps change lap by lap in one race, and what was the final classification? | `race_story` |
| Tyre Strategy | Who used which tyres, when did they pit, and how fast did each compound lose pace? | `tyre_pace` |
| Race Conditions | Which races were interrupted by safety cars, VSCs or red flags, and what was the weather? | `race_conditions` |
| Telemetry | Where on the lap is one driver faster than another (speed, throttle, gear, track map)? | `telemetry_compare` |

![Championship](docs/images/dashboard-championship.png)
![Tyre Strategy](docs/images/dashboard-tyre-strategy.png)
![Race Conditions](docs/images/dashboard-race-conditions.png)
![Telemetry](docs/images/dashboard-telemetry.png)

## Data validation

Every gold table was checked against publicly known race results before it was used in the dashboard:

| Check | Expected (real world) | Result |
|---|---|---|
| 2024 final drivers' standings | VER 437, NOR 374, LEC 356, PIA 292 | Match |
| 2024 Italian GP result | LEC wins, PIA +2.664 s, NOR +6.153 s, 53 laps | Match |
| 2024 Italian GP, LEC tyre strategy | MEDIUM laps 1–15, HARD laps 16–53 (one stop) | Match |
| 2023 Australian GP incidents | 3 safety cars, 1 VSC, 3 red flags | Match, after excluding a red flag shown after the chequered flag |
| 2023 wet races | Monaco and Zandvoort | Match |
| 2023 Austrian GP track limits | Large number of deleted laps (stewards revised the result after the race) | 89 deletions, 10 penalties |
| Pit stops counted two ways (pit-out laps vs stint changes) | Same number | Match (2026 Abu Dhabi: 36) |
| Telemetry lap distance | Official circuit length | Within 1–2% (see Known limitations) |

Two issues were found and fixed through these checks: a red flag after the finish was counted as a
race incident, and drivers listed in the championship for rounds they did not race had no name.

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
| Bronze keeps every column as a string | A schema change in the API never breaks ingestion. Types are applied in silver from explicit specs. |
| Silver rules split into **drop** and **warn**, with a quarantine table | Records are never discarded silently. Broken rows go to quarantine with the rule they failed; suspicious but real rows stay and are flagged. |
| Gold tables are materialized views | Gold joins and aggregates over the full history. A materialized view recomputes correctly when silver data changes; a streaming table would only append. |
| Range joins plus forward fill for position and gaps | `position` and `intervals` are event streams at irregular times. Each event is mapped to the lap it happened in, and the last known value is carried forward. |
| Gold telemetry keeps only each driver's fastest lap | Reduces ~240M sensor rows to ~1.2M samples, small enough for interactive dashboard queries. |
| Broadcast joins for small tables (sessions, lap windows) | Avoids shuffling the large telemetry and lap tables. |
| Representative pace = clean laps ≤ 107% of the session median | Removes safety car, VSC and traffic laps without labeling them by hand. |
| Flags and safety cars counted only before the chequered flag; penalties counted all session | A red flag after the finish is not a race incident, but stewards often decide penalties after the race. |
| Quality gate with an if/else task before the dashboard refresh | Bad data fails the run and sends an email instead of silently reaching the dashboard. |
| No emails, hosts or IDs in the repo | The repo is public. The notification email, warehouse ID and resource IDs are resolved at deploy time (`${workspace.current_user.userName}`, warehouse lookup, `${resources...id}`). |
| Dashboard tables use their own SQL-ordered datasets | Table widget sorting was unreliable, so ordering is done in SQL with one row per driver or stint. |

## Known limitations

- **Telemetry distance offset.** Distance along the lap starts at the first sensor sample (~3.7 Hz), which arrives a few
  tens of meters after the line. Each driver's trace can be shifted by 20–40 m, and lap distance is 1–2% shorter than the
  official length. Corner speeds, top speeds and gears are comparable; exact braking points are not.
- **The quality gate runs after gold is written.** It stops the dashboard refresh and alerts on bad data, but the gold
  tables are already updated. Fully blocking bad data would need a staging step before publishing gold.
- **Gaps in source data.** The 2026 `pit` endpoint is empty for many sessions; empty extraction tasks are marked done and
  not retried. `overtakes` may be incomplete, and `championship_*` endpoints are beta.
- **Pace across stints is biased by fuel load.** Later stints run with less fuel, so tyre compounds are best compared
  within the same stint across drivers.
- **Historical only, weekly.** New race data appears in the dashboard on the Tuesday after the race weekend.
- **Free Edition limits.** Serverless compute only, a limited number of concurrent job tasks, and restricted outbound
  internet (hence extraction on GitHub Actions). There is one `dev` target and no separate production workspace.

## Endpoint notes

- `intervals`, `overtakes`, `championship_drivers`, `championship_teams`: race sessions only.
- `championship_*`: beta in OpenF1. Their schema may change.
- `overtakes`: may be incomplete, and includes position changes from pit stops and penalties.
- `team_radio`: recording URLs only, a limited selection, and coverage dropped sharply in 2026.
- `pit.stop_duration`: available from the 2024 US GP onward.

## Setup and deploy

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
5. In Databricks: **Workspace → Create → Git folder** from this repository.
6. Open `databricks.yml` → **Deployments** (rocket icon) → target `dev` → **Deploy**. This creates the pipeline
   `f1_medallion`, the job `f1_refresh` and the dashboard **F1 Lakehouse Analytics**. The dashboard expects a SQL
   warehouse named `Serverless Starter Warehouse` (change the lookup in `databricks.yml` if yours is different).
7. Run `f1_medallion` once to build all tables, then run `f1_refresh` to check quality and refresh the dashboard.
8. After every code change: **edit → Deploy → Run**. The pipeline and job run the deployed bundle copy, not the Git folder.

## Local development (extractor only)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest -q                                   # offline tests, no network needed

# Small real extraction: one race weekend of 2024, small endpoints only
python -m openf1_extract.extract --target local --root ./landing --seasons 2024 \
  --only meetings,sessions,drivers,laps,stints,pit,intervals --max-sessions 5
python -m openf1_extract.profile --target local --root ./landing
```

## Operational notes

- **New season:** add the year to `seasons` in `config/endpoints.yml` once OpenF1 publishes the schedule, then test with
  a manual run of `extract-openf1` (Run workflow → `seasons: 2027`).
- **GitHub disables scheduled workflows** in public repositories after 60 days without activity. Check the Actions tab
  before a new season and re-enable `extract-openf1` if needed.
- **Token expiry:** the Databricks token in GitHub Secrets has an expiry date. Replace `DATABRICKS_TOKEN` before it expires.
- **Pause the weekly refresh** without deleting it: set `pause_status: PAUSED` in `resources/f1_refresh.job.yml` and deploy.
- **Dashboard defaults** point to the latest race (2026 Abu Dhabi). Update them when a new season starts.

## Credits

Data: [OpenF1](https://openf1.org/) ([source](https://github.com/br-g/openf1)). This project is not affiliated with Formula 1.
