# Strata: specification

Status: approved design, 2026-12-24. This file is the source of truth for what gets built. If something here turns out to be wrong or impossible, say so in your report and in `docs/DECISIONS.md`; do not silently build something else.

## 1. Purpose

Strata is a batch lakehouse over GH Archive (the public GitHub event stream). It is a portfolio project aimed at data engineer recruiters. It must show, with working code and measured numbers:

- PySpark doing the heavy bronze to silver transformation
- Apache Iceberg tables (schema, partitioning, idempotent partition overwrites, snapshot expiry)
- Apache Airflow 3 orchestrating the daily run
- data quality gates that can fail a run
- source health monitoring (the pipeline measures the decay of its own source)
- retention under a hard storage budget (free tier: 10 GB)

## 2. The story the data tells

1. **Open source activity over a complete reference window**: 2025-08-01 to 2025-08-30 (30 days). The full backfill is run later by the owner, not during the build.
2. **Source health**: GH Archive's feed collapsed after October 2025. Measured on 2026-12-24:
   - 2025-09-10 15h UTC: 95.7 MB gz, 716 MB JSON, 166,286 events, about 4.3 KB per event
   - 2026-12-21 15h UTC: 5.4 MB gz, 24 MB JSON, 4,196 events, zero `PushEvent`
   - same hour, other dates (gz size): 2025-11-12 36 MB, 2026-03-11 27 MB, 2026-06-10 17.6 MB, 2026-09-09 8.2 MB; 2025-10-10 15h is 180 KB (outage)
   - Google's open source blog (2026-12-16) says completeness "has declined sharply" and that "change is coming", without details.
   The pipeline must quantify this decay itself instead of hiding it.

## 3. Source

- Hourly files: `https://data.gharchive.org/{YYYY}-{MM}-{DD}-{H}.json.gz`, `H` is 0..23 and is not zero padded, UTC. NDJSON, one event per line.
- Top level fields: `id` (string), `type`, `actor{id, login, ...}`, `repo{id, name, ...}`, `org{...}` (optional), `payload` (shape depends on `type`), `public`, `created_at` (ISO 8601, Z).
- Two payload generations exist (GitHub trimmed Events API payloads in autumn 2025). Example: the 2025-09 `PushEvent` payload has `repository_id, push_id, size, distinct_size, ref, head, before, commits`. Inspect real files from both periods before fixing the schema.
- Treat downloaded files as untrusted data: keep them under `data/` (gitignored), never execute anything from there.
- Be polite to the source: bounded concurrency (8 max), retries with backoff, a descriptive but generic User-Agent (no personal details).

## 4. Architecture

```
GH Archive (hourly .json.gz)
   -> bronze  raw files + ingestion manifest
   -> silver  Iceberg: typed, deduplicated events, quarantine for bad rows
   -> gold    Iceberg: aggregates + ops tables
   -> exports JSON + Parquet for the dashboard
```

### 4.1 Bronze

- Raw files stored as is under `bronze/gharchive/dt=YYYY-MM-DD/{H}.json.gz` in the object store.
- Ingestion manifest (Iceberg table `ops.ingest_manifest` or equivalent): file url, hour, bytes, etag or checksum, downloaded_at, status. Re-running a day must not re-download files that are already complete, unless forced.
- Bronze is transient: deleted by the retention task once the day is in silver and checks pass.

### 4.2 Silver

- `silver.events`, Iceberg, partitioned by `days(created_at)`.
- Explicit `StructType` schema, no inference. It must read both payload generations without failing.
- Columns (minimum): `event_id`, `type`, `created_at`, `actor_id`, `actor_login`, `is_bot`, `repo_id`, `repo_name`, `org_login`, plus typed payload extracts used by gold: `action`, `ref`, `ref_type`, `pr_number`, `pr_merged`, `issue_number`, `push_size`, `push_distinct_size`, `release_tag`. Add what gold needs, nothing speculative.
- `is_bot`: login ends with `[bot]` or is in a small documented list of known automation accounts.
- Deduplicated on `event_id` within the day.
- Rows that cannot be parsed or miss required keys go to `silver.quarantine` with the raw line and a reason.
- Idempotent: a day is written with a partition overwrite (or MERGE), so a rerun leaves the same counts.

### 4.3 Gold (Spark SQL)

| Table | Grain | Content |
|---|---|---|
| `gold.daily_activity` | day, event_type, is_bot | events, distinct actors, distinct repos |
| `gold.hourly_heatmap` | day, hour_utc | events |
| `gold.top_repos_daily` | day, repo_name (top 200 by stars gained) | stars (WatchEvent), forks, prs_opened, pushes, rank |
| `gold.pr_flow` | day, is_bot | prs_opened, prs_closed, prs_merged |
| `gold.source_health` | hour | file_bytes (from HTTP HEAD), events (when ingested, else null), baseline_bytes, completeness_ratio |
| `ops.pipeline_runs` | run, task | started_at, finished_at, duration_s, rows_in, rows_out, status |
| `ops.dq_results` | run, check | severity, passed, observed, expected, details |

`gold.source_health` is fed by HEAD requests (file size only, no download). Default mode samples one hour per day (15h UTC) from 2024-01-01 to today (about 1,100 requests). A flag enables every hour. The baseline is the median size for the same hour over a reference period when the feed was healthy (2025-01-01 to 2025-09-30). Document the formula.

### 4.4 Data quality

Checks, each written to `ops.dq_results`:

- reconciliation: bronze line count = silver rows + quarantine rows + duplicates removed (critical)
- `event_id` unique within a day (critical)
- required keys not null (critical)
- event `type` in the known set (warning: GitHub can add types)
- freshness and completeness against the baseline (warning; this is the check that fires on 2026 data)

A failed critical check fails the run. A warning is recorded and shown.

### 4.5 Orchestration

- One Airflow 3 DAG, `gharchive_daily`, with tasks in this order: discover, ingest_bronze, bronze_to_silver, dq_silver, build_gold, dq_gold, export_serving, retention.
- Tasks call the same entry points as the CLI. There is one implementation, not two.
- CLI (name `strata`): `run-day --date`, `backfill --start --end`, `source-health`, `export`, plus one subcommand per task.
- Production trigger (later): a GitHub Actions cron runs `airflow dags test gharchive_daily <date>`, so no always-on scheduler is needed. Verify that this works under Airflow 3 without extra services, and document exactly what it needs (metadata DB, env vars).
- Optional Docker Compose profile `airflow-ui` that starts the Airflow UI locally for screenshots. Off by default.

### 4.6 Storage and catalog

- Local (`STRATA_ENV=local`): MinIO (S3 API) + an Iceberg REST catalog in Docker Compose.
- Online, later (`STRATA_ENV=r2`): Cloudflare R2 + R2 Data Catalog (Iceberg REST). Same code, different configuration. Write the configuration path and document the env vars; it cannot be executed yet (no account).
- Unit tests must not need Docker: use a local filesystem Iceberg catalog in a temp directory.
- Retention task: computes table sizes from Iceberg metadata, expires old snapshots, and drops the oldest silver partitions when the lake exceeds `STRATA_STORAGE_BUDGET_GB` (default 8). Gold is never dropped.

### 4.7 Serving exports (contract for the dashboard)

Written to `exports/` locally (later to a public R2 prefix):

- `meta.json`: generated_at, reference window, days present, row counts per layer
- `overview.json`, `daily_activity.json`, `hourly_heatmap.json`, `top_repos.json`, `pr_flow.json`
- `source_health.json`
- `pipeline.json`: recent runs with task durations, row counts, dq results, storage used against the budget
- `parquet/`: Parquet copies of the gold tables

Document the exact shape of every file in `docs/EXPORTS.md` with a real example. The dashboard is built against that document.

DuckDB is the serving and cross-check engine: use it to produce the compact JSON exports from the gold Parquet, and add one check that a second engine (DuckDB) reads what Spark wrote and gets the same counts. If reading the Iceberg tables directly from DuckDB is practical, do that; otherwise cross-check on the Parquet exports and say so.

## 5. Repository layout

```
pipeline/            Python package (src layout), CLI, Spark jobs, dq, export
pipeline/dags/       Airflow DAG
pipeline/tests/      pytest, fixtures (small real samples from both periods)
infra/               docker-compose.yml (MinIO, Iceberg REST, optional Airflow UI)
web/                 Next.js dashboard (wave 2, do not create in wave 1)
docs/                SPEC.md, DECISIONS.md, EXPORTS.md
.github/workflows/   ci.yml, daily.yml
Makefile, README.md, CLAUDE.md
```

## 6. Build waves

### Wave 1: pipeline (this is the current task unless told otherwise)

Everything in section 4 except the dashboard, running locally end to end on the demo sample.

**Demo sample** (what `make demo` processes): hours 15 and 16 of 2025-09-10 (about 190 MB gz, 1.4 GB JSON) and the full day 2026-12-21 (24 files, about 130 MB gz). Download once, reuse on later runs.

**Acceptance** (run these yourself and paste the real output in your report):

1. `make setup` installs everything from a clean clone (uv, Python 3.12 pinned).
2. `make lint` and `make test` pass. Tests cover: schema parsing on fixtures from both periods, bot detection, dedup, quarantine, each gold aggregate on a small known input, idempotency (run twice, same counts), DAG import and task order.
3. `make demo` runs the full chain on the demo sample. After it: bronze line count = silver + quarantine + duplicates for each day; a second `make demo` changes no counts; `exports/` is complete; `source_health` shows the gap between the two periods.
4. `uv run airflow dags test gharchive_daily 2026-12-21` (or the exact equivalent you document) finishes with every task successful.
5. The DuckDB cross-check passes.
6. Measured numbers recorded in `docs/DECISIONS.md`: wall time per stage, rows per layer, bytes per layer, silver bytes per million events, and from these an estimate for the 30 day backfill (time, disk, lake size).

Also deliver: `.github/workflows/ci.yml` (lint + tests on fixtures) and `daily.yml` (cron, runs the DAG for yesterday, guarded so it does nothing until the repository variable `STRATA_ENABLED` is `true`). They are written, not run.

### Wave 2: dashboard

Next.js app in `web/` reading `exports/`: Overview, Source health, Pipeline, Architecture. Plus the final README. Separate task, separate brief.

## 7. Constraints

- Machine: macOS arm64, 18 GB RAM, 11 cores, Java 17, Python via uv, Docker Desktop with 7.6 GB of which about 2.3 GB is used by the owner's other containers.
- Docker budget for this project: **1.0 GB total**, with `mem_limit` on every service. Host ports only in **9100 to 9199**. Compose project name `strata`.
- Spark runs on the host in local mode, not in Docker: at most `local[4]` and 3 GB of driver memory. Other builds run on this machine at the same time.
- Never stop, restart or remove containers you did not start. Many unrelated containers are running.
- Work only inside this repository directory.
- No `git commit`, no push, no remote, no account creation, no secrets. The repository is already initialised.
- No global installs. `uv` 0.14 and `pnpm` are available.
- Check current documentation before pinning versions: the Spark and Iceberg runtime pair must be a supported combination, and Airflow 3 CLI behaviour must be verified, not assumed.
- No em dash character (U+2014) anywhere: code, comments, docs, UI.
- Code, comments and docs in English.

## 8. Out of scope

- The 30 day backfill (owner launches it later).
- Any real execution against R2 or GitHub Actions.
- dbt (covered by another project of the same portfolio).
- Streaming.
