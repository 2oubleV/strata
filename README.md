# Strata

> **En bref.** Strata est un lakehouse batch construit sur GH Archive, le flux
> public des événements GitHub : PySpark pour la transformation bronze vers
> silver, tables Apache Iceberg, orchestration Airflow 3, contrôles qualité qui
> peuvent faire échouer un run, et DuckDB pour servir les exports et recouper
> les chiffres de Spark. Le pipeline mesure aussi la dégradation de sa propre
> source : fin 2026, GH Archive ne publie plus qu'environ 5 % du volume de 2025.
> Tout tourne en local avec `make demo` (Spark sur la machine, MinIO et un
> catalogue Iceberg REST dans Docker). Un tableau de bord Next.js (`web/`),
> rendu statiquement à partir des exports JSON, montre l'activité chargée, la
> santé de la source, les runs du pipeline et l'architecture.

Strata is a batch lakehouse over [GH Archive](https://www.gharchive.org/), the
public GitHub event stream, with a dashboard that is rendered from what the
pipeline exports. The pipeline (`pipeline/`) and the dashboard (`web/`) both
run locally. Nothing is deployed, and the online path (Cloudflare R2, GitHub
Actions) is written but has never run: see [Limits](#limits).

## The dashboard

| Overview | Source health | Pipeline | Architecture |
|---|---|---|---|
| [<img src="docs/screenshots/overview.png" width="200" alt="Overview page: the collapse of the source, then events per day by type, hours, repositories and pull requests">](docs/screenshots/overview.png) | [<img src="docs/screenshots/source-health.png" width="200" alt="Source health page: size of the hourly file against its baseline since 2024, month by month, and the loaded days">](docs/screenshots/source-health.png) | [<img src="docs/screenshots/pipeline.png" width="200" alt="Pipeline page: runs and task durations, rows per layer, data quality checks, storage against the budget">](docs/screenshots/pipeline.png) | [<img src="docs/screenshots/architecture.png" width="200" alt="Architecture page: pipeline diagram, what has never run, decisions, measured numbers, limits">](docs/screenshots/architecture.png) |

Four pages, each one prerendered from the eight JSON files of `exports/`:

- **Overview** (`/`): the collapse of the source first (the latest hourly file
  against its 2025 baseline), then what the loaded days hold: events per day by
  type, bots against people, hour by hour, repositories gaining stars, pull
  request flow.
- **Source health** (`/source-health`): the size of one hourly file a day since
  2024 against its baseline, how the ratio is computed, month by month, the
  loaded days against the baseline, missing hours.
- **Pipeline** (`/pipeline`): runs and task durations, rows per layer and their
  reconciliation, every data quality check with its result, storage against
  the 8 GB budget.
- **Architecture** (`/architecture`): the pipeline diagram, what has never run,
  the decisions and their reasons, measured numbers, limits, and what changes
  at 100 times the volume.

The screenshots show the demo sample: two hours of 2025-09-10 and the whole
day 2026-12-21. Every page reads its window, days and hours from the files, so
the same site shows the 30 day reference window once it is loaded, and it says
so when a day is partial ("2 of 24 hours").

## Architecture

```mermaid
flowchart LR
  hand["By hand<br/>make dag-test"] --> dag
  cron["GitHub Actions cron<br/>written, never run"]:::never -.-> dag
  dag["Airflow 3 DAG gharchive_daily<br/>eight tasks in order, one process"]
  dag --> src

  src["GH Archive<br/>hourly .json.gz"] -->|"discover, ingest_bronze<br/>httpx"| bronze["Bronze<br/>raw files + manifest"]
  bronze -->|"bronze_to_silver, dq_silver<br/>PySpark"| silver["Silver<br/>typed events + quarantine"]
  silver -->|"build_gold, dq_gold<br/>Spark SQL"| gold["Gold<br/>5 gold tables, 4 ops tables"]
  gold -->|"export_serving<br/>DuckDB"| exports["Exports<br/>8 JSON, 9 Parquet files"]
  exports -->|"next build"| web["Dashboard<br/>Next.js, static pages"]

  silver -.- check["DuckDB cross-check<br/>same counts as Spark"]
  gold -.- check

  subgraph store["Where bronze, silver and gold live (retention, the last task, works here)"]
    local["Local, runs today<br/>MinIO in Docker + Iceberg REST fixture"]
    online["Online, never run<br/>Cloudflare R2 + R2 Data Catalog"]:::never
  end
  bronze -.- store
  silver -.- store
  gold -.- store

  classDef never stroke-dasharray: 5 5
```

A dashed outline means written from the documentation and never executed.

One Airflow 3 DAG, `gharchive_daily`, runs eight tasks in order: `discover`,
`ingest_bronze`, `bronze_to_silver`, `dq_silver`, `build_gold`, `dq_gold`,
`export_serving`, `retention`. The `strata` CLI calls the same functions.

```
GH Archive (hourly .json.gz)
   -> bronze  raw files in the object store + ingestion manifest
   -> silver  Iceberg: typed, deduplicated events, quarantine for bad lines
   -> gold    Iceberg: daily aggregates, source health, run and check logs
   -> exports JSON + Parquet for the dashboard (built by DuckDB)
```

## Run it

### The pipeline

Needs Docker, [uv](https://docs.astral.sh/uv/) and Java 17. Nothing is
installed globally.

```bash
make setup      # Python 3.12, dependencies, two Iceberg jars (checksum verified)
make test       # 85 tests, no Docker, no call to GH Archive
make demo       # MinIO + Iceberg REST catalog, then the demo sample end to end
make dag-test   # the same day through Airflow: airflow dags test gharchive_daily 2026-12-21
make status     # reconciliation of the layers, day by day
make down       # stop the two containers (data stays under data/)
```

`make demo` loads two busy hours of 2025-09-10 and the whole day 2026-12-21
(about 310 MB of downloads, kept for later runs, and about 1,100 HEAD requests
to sample the size of the source since 2024). The first run takes a little over
3 minutes, later runs about 1 minute.

```
day          hours  bronze_lines  silver_rows  quarantine  duplicates  gold_events  bronze_MB  silver_MB  reconciled
2025-09-10       2       331,304      331,304           0           0      331,304      188.0       10.9  yes
2026-12-21      24       124,834      124,832           2           0      124,832      123.4        4.8  yes
```

Two hours of 2025 hold 2.7 times more events than the whole day of 2026. The
`completeness_vs_baseline` check reports 0.0558 for 2026-12-21 against a
threshold of 0.8: a warning, recorded and exported, that does not stop the run.

Docker runs the object store and the catalog only (576 MB of memory limits,
ports 9100 and 9101 on 127.0.0.1). Spark runs on the host: `local[4]`, 3 GB.

### The dashboard

Needs Node 22.18 or later (24 is what the CI job uses) and
[pnpm](https://pnpm.io/). It does not need Docker or the pipeline: a snapshot
of the exports is kept in `web/data/`.

```bash
make web-setup   # pnpm install, from the lockfile
make web-dev     # development server on http://localhost:3101
make web-check   # lint, typecheck, unit tests, production build
cd web && pnpm start   # serve the production build on http://localhost:3101
```

Where the data comes from:

- By default the pages are built from `web/data/`. `pnpm dev` and `pnpm build`
  first copy `exports/*.json` into it when `exports/` exists (`pnpm sync-data`
  does only that), so a build after `make demo` shows the new run.
- With `STRATA_DATA_URL` set, the same eight files are fetched from that base
  URL and the pages are rendered again at most once an hour. Nothing else
  changes.
- Every file is validated against a schema when it is loaded
  (`web/lib/schemas.ts`, written from `docs/EXPORTS.md`). A missing key or a
  wrong type fails the build with the file and the path of the problem,
  instead of drawing a wrong chart.

Every variable is optional and documented in `web/.env.example`:

| Variable | Effect |
|---|---|
| `STRATA_DATA_URL` | base URL of the exports, instead of the snapshot in `web/data/` |
| `NEXT_PUBLIC_PORTFOLIO_URL` | link to the portfolio; not rendered when unset |
| `NEXT_PUBLIC_REPO_URL` | link to the source code; not rendered when unset |
| `NEXT_PUBLIC_RIPTIDE_URL`, `NEXT_PUBLIC_PIERRE_URL` | links to the two sister projects; not rendered when unset |

Checks that ship with the site (the last two need the Chromium of Playwright,
`pnpm exec playwright install chromium`):

```bash
cd web
pnpm test            # formatting, schemas against the real exports, derivations, axis layout
pnpm check-numbers   # the figures shown on screen against the values in the JSON files
pnpm screenshots     # every page at 1440x900 and 390x844, light and dark; fails on any
                     # console error or warning, failed request or horizontal overflow
```

In the browser the site loads nothing from another origin: no script, no
analytics, no cookie, and the two IBM Plex families are downloaded once at
build time by `next/font` and served by the site itself (so a build needs
network access to Google Fonts). The colour scheme follows the system until
the toggle is used; that choice is kept in the browser's local storage. The
design system is `docs/DESIGN.md`, shared with two sister dashboards.

## Decisions, and why

The full list, with what was verified and what was not, is
`docs/DECISIONS.md` (D1 to D18). The ones that shape the pipeline:

- **A rerun replaces the day, it never appends** (D8). Silver is written with
  an Iceberg overwrite of the day, daily gold tables with an overwrite of
  their partition, the manifest and the probes with `MERGE INTO`. After a
  second and a third run every data table has the same row count and, with
  load timestamps excluded, the same content hash (`quarantined_at`,
  `downloaded_at`, `updated_at` and `probed_at` change on every run).
- **Every line is accounted for** (D10). Bronze lines are counted in Python at
  download, silver and quarantine rows are read back from the tables,
  duplicates are counted by Spark. The reconciliation check compares them and
  is critical: a mismatch stops the run.
- **A second engine has to agree** (D17). DuckDB reads the Iceberg tables
  directly and compares 11 values per day with what Spark counted. Also
  critical.
- **An explicit, narrow schema** (D6). Only the JSON fields the pipeline uses
  are declared. Real files showed three payload shapes (2025-09, 2025-11,
  2026-12), not the two the specification expected. All three are read.
- **Completeness is a warning, not a gate** (D14). A day that is small because
  the source shrank is still a true day: a critical check would refuse to load
  exactly the data that shows the collapse.
- **The baseline is per hour of day and needs 30 files** (D12). Activity has a
  daily cycle, and an hour probed once would otherwise get a baseline of one
  file and a meaningless ratio of 1.0. Without a baseline the ratio is null.
- **One implementation, two entry points** (D2). The DAG tasks call the same
  eight functions as the CLI, in process, and a test asserts both use the same
  order. `airflow dags test` needs no scheduler, API server or executor, and
  exits with status 1 when a task fails.
- **Spark reads a verified local copy of the raw files** (D1). The object
  store keeps the durable bronze copy; reading it from Spark would need
  `hadoop-aws` and a second AWS SDK bundle for no benefit in local mode. The
  Iceberg tables do live in the object store.
- **The budget counts the bytes really stored** (D15, D16). Bronze plus
  warehouse, with metadata and snapshots that have not expired. Raw files are
  purged only when every critical check of the day passed.
- **Everything downloaded is pinned** (D3, D4, D5). Jars by SHA-256, the MinIO
  image by digest.
- **The dashboard computes nothing** (D18 and `docs/EXPORTS.md`). DuckDB writes
  compact JSON, the site validates and draws it. No database, no API.

## Measured numbers

From `docs/DECISIONS.md` section 6 and the exports, measured on 2026-12-24 on
one machine (macOS arm64, 11 cores, 18 GB; Spark on the host, `local[4]`, 3 GB
driver).

| What | Value |
|---|---|
| `make demo`, first run from an empty lake | 3 min 19 s (156 s in the tasks) |
| `make demo`, second run | 1 min 09 s |
| `make dag-test DATE=2026-12-21` | 49 s |
| Demo sample, bronze | 26 hourly files, 311 MB compressed, 456,138 lines |
| Demo sample, silver | 456,136 rows in 15.7 MB of Parquet, 2 lines quarantined, 0 duplicates |
| Compression | 567.3 compressed bytes and 32.78 silver bytes per event (2025-09 sample) |
| Bytes stored in the bucket | 39.7 MB, 0.5% of the 8 GB budget, bronze purged |
| `bronze_to_silver` on four cores | 33.3 to 59.7 MB/s compressed, 58,600 to 105,200 lines/s |
| Spark temp space | 353 MB for 1.3 million lines (266 bytes per line) |
| Download | 6.5 to 9.1 MB/s on this connection |
| Source sample | 1,088 hourly files probed since 2024, none missing; the latest is at 4.8% of its baseline |

The reference window (2025-08-01 to 2025-08-30) **has not been loaded**. Its
size was measured with 720 HEAD requests: 59.8 GB compressed, about 105 million
events. The rest is an estimate: about 3.5 GB of silver (43% of the budget),
2 h 20 to 3 h 50 for the backfill, 12 to 15 GB of disk at the peak. The command
is `cd pipeline && uv run strata backfill --start 2025-08-01 --end 2025-08-30`.

## Limits

Never run:

- **Cloudflare R2 and R2 Data Catalog.** The configuration path follows
  Cloudflare's PySpark example. There is no account.
- **GitHub Actions.** `ci.yml` (pipeline and dashboard jobs) and `daily.yml`
  (cron, off until the repository variable `STRATA_ENABLED` is true) are
  written and have never run.
- **The 30 day backfill.** A full day at 2025 volume has never been processed
  end to end; the estimate above is built on two hours of one day and on a
  benchmark made of copies.
- **Publishing the exports and deploying the site.** The pipeline writes the
  exports to a local directory, and the dashboard has only been built and
  served on a local machine. `STRATA_DATA_URL` was tested against a local
  static server only.

Known weaknesses:

- One hour of day (15h UTC) has a baseline, so a day's completeness compares
  one file with one baseline. Sampling every hour exists as a flag and was not
  run.
- The baseline period (January to September 2025) straddles two regimes of the
  source: the median 15h file goes from 129.0 MB in May 2025 to 88.0 MB in
  June 2025.
- In the payload shape of November 2025 a merged pull request cannot be told
  from a closed one.
- Bot detection is a suffix and a list of 17 accounts.
- The local catalog and the Airflow database are SQLite files: one writer at a
  time.
- Orphan files are not cleaned, silver is not sorted, and the Spark JSON
  parser accepts some malformed lines instead of quarantining them.
- The dashboard with 30 or more days was only checked against a synthetic
  dataset (`web/scripts/make-fixture.mjs`), not against a real backfill.

## At 100 times the volume

Nothing here was run. It is arithmetic on the measured numbers above (one day
of the reference window times 100: about 352 million events and 199 GB
compressed a day), followed by what would have to change.

| Dimension | At 100 times | What changes |
|---|---|---|
| Download | 6 h 05 to 8 h 31 for one day at the measured rate | Ingestion runs next to the object store and in parallel. The rate did not rise between 2 and 8 streams here: the connection was the limit. |
| Bronze to silver | 56 min to 1 h 40 for one day on four cores | The same Spark job on a cluster (the master is already a setting). Spark reads bronze from the object store, which reverses D1. |
| Deduplication | about 94 GB of shuffle space for one day | A window over the ids of a whole day becomes the largest consumer of temporary disk. Its memory use on a full 2025 day was never observed. |
| Silver | 11.5 GB per day, 346 GB for 30 days | The 8 GB budget would hold about 17 hours. A day needs many files of a target size and a sort order. |
| Catalog and orchestration | several days loading at once | A managed REST catalog and an Airflow deployment with a scheduler and a real database, instead of SQLite and one process. |
| Checks | the same checks on 100 times the rows | Their cost grows with the day; counting distinct ids with a second engine at that size was not measured. |
| Gold, exports, dashboard, source health | the same grain | Nothing: the aggregates do not grow with the number of events, and probing sizes does not depend on the volume. |

## Where things are

```
pipeline/src/strata/   the package: source, ingest, silver, gold, dq, export, retention, cli
pipeline/dags/         the Airflow DAG
pipeline/tests/        pytest, with small real samples of three payload generations
infra/                 docker-compose.yml (MinIO, Iceberg REST, optional Airflow UI)
exports/               what the dashboard reads (written by the pipeline)
web/app/               the four pages (Next.js App Router)
web/components/        charts (React SVG with d3 scales), shell, architecture diagram
web/lib/               data loading, schemas of the exports, formatting, derivations
web/data/              snapshot of exports/ the site is built from
web/scripts/           sync-data, screenshots, check-numbers, fixture tools
web/tests/             unit tests (node --test)
docs/SPEC.md           the approved design
docs/DESIGN.md         the design system of the dashboard
docs/DECISIONS.md      versions, decisions, deviations, measured numbers
docs/EXPORTS.md        exact shape of every export file, with real examples
docs/screenshots/      the four pages, light theme, 1440 px wide
```
