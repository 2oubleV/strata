# Strata: decisions and measured numbers

Wave 1 (pipeline), written on 2026-12-24. This file records what was checked
before pinning versions, the choices made while building, where the build
departs from `docs/SPEC.md`, and the numbers measured on the demo sample.

Everything in section 6 was measured on the machine described there, on
2026-12-24, except the measured half of section 6.6 (2026-12-25). Nothing in
this file is taken from a vendor benchmark.

Updated on 2026-12-25, after the 30 day backfill and the publication: the
measured half of section 6.6, the dated notes in D12, D14 and D18, decisions
D19 to D21 and section 8. What was written on 2026-12-24 is kept as it was;
what came after is dated.

## 1. Versions

| Component | Pinned | Why this one |
|---|---|---|
| Python | 3.12 (`pipeline/.python-version`, 3.12.10 here) | required by the spec, managed by uv 0.14 |
| PySpark | 4.1.4 | newest Spark line that has an Iceberg runtime. PySpark 4.2 and 4.3 exist on PyPI but Maven Central has no `iceberg-spark-runtime-4.2` or `-4.3` |
| Apache Iceberg | 1.12.0 (released 2026-09-29) | current release; ships runtimes for Spark 3.5, 4.0 and 4.1 |
| Iceberg Spark runtime | `iceberg-spark-runtime-4.1_2.13-1.12.0.jar` | Spark 4.1 is built for Scala 2.13 only |
| Iceberg AWS bundle | `iceberg-aws-bundle-1.12.0.jar` | S3FileIO and its AWS SDK, same version as the runtime |
| Apache Airflow | 3.4.1 (task SDK 1.4.1) | current Airflow 3 release |
| DuckDB | 2.0.1 (extensions `iceberg`, `httpfs`) | serving and cross-check engine |
| pyarrow | 27.0.0 | object store access (`pyarrow.fs`) and Parquet exports |
| httpx | 0.29.0 | HTTP client for GH Archive |
| ruff / pytest | 0.17.8 / 9.2.0 | lint and tests |
| MinIO | `cgr.dev/chainguard/minio@sha256:c9932482...` | see decision D3 |
| Iceberg REST catalog | `apache/iceberg-rest-fixture:1.10.1@sha256:f7d679d3...` | see decision D4 |
| Airflow image (optional UI) | `apache/airflow:slim-3.4.1-python3.12@sha256:905da62b...` | same Airflow version as the Python environment |

Python dependencies are locked in `pipeline/uv.lock`. The two jars are not in
the repository: `make setup` downloads them from Maven Central and checks them
against the SHA-256 pinned in `pipeline/src/strata/jars.py`.

### What was verified in the documentation (2026-12-24)

- **Spark and Iceberg pair.** The Iceberg "multi-engine support" page lists
  Spark 3.5, 4.0 and 4.1 as maintained for Iceberg 1.12.0 (Spark 3.4 was
  removed in 1.12). Maven Central has the `4.1_2.13` runtime for 1.12.0. The
  SHA-256 of both downloaded jars matches the checksum files published next to
  them on Maven Central.
- **Iceberg REST catalog with an S3 compatible store.** Catalog properties
  `type=rest`, `uri`, `warehouse`, `io-impl=org.apache.iceberg.aws.s3.S3FileIO`,
  `s3.endpoint`, `s3.path-style-access=true`, static keys. Verified by running
  it: Spark 4.1.4 created, overwrote and dropped a table through the REST
  fixture on MinIO before any pipeline code was written.
- **Cloudflare R2 Data Catalog.** Cloudflare's PySpark example uses
  `type=rest`, `uri`, `warehouse`, `token`,
  `header.X-Iceberg-Access-Delegation=vended-credentials` and
  `s3.remote-signing-enabled=false`. The `r2` branch of
  `pipeline/src/strata/spark.py` follows it. Not executed: there is no account.
- **DuckDB and Iceberg.** DuckDB 2.0 reads an Iceberg table with
  `iceberg_scan('<metadata.json>')` and an S3 secret
  (`ENDPOINT`, `URL_STYLE 'path'`, `USE_SSL false` for MinIO). Verified by
  running it against a table written by Spark.
- **Airflow 3 `dags test`.** See section 4.
- **GitHub event types.** The GitHub documentation lists 16 public event
  types; they are the `KNOWN_EVENT_TYPES` of the `known_event_types` check.

## 2. Decisions

**D1. Spark reads the raw files from a local work directory, not from the
object store.** The object store keeps the durable bronze copy
(`bronze/gharchive/dt=YYYY-MM-DD/{H}.json.gz`); Spark reads a verified local
copy under `data/work/`. Reading `s3a://` would need `hadoop-aws` 3.4.2 and its
AWS SDK bundle (several hundred MB) next to the SDK already inside
`iceberg-aws-bundle`, for no benefit in local mode. Iceberg tables do live in
the object store, through S3FileIO. If a day has to be replayed and the local
copy is gone, `bronze_to_silver` fetches the files back from bronze.

**D2. One Python environment, Airflow included.** The DAG tasks call
`strata.tasks` directly, in process. There is one implementation: the CLI and
the DAG call the same eight functions, and a test asserts that the order used
by `strata run-day` is the DAG's task order.

**D3. MinIO from Chainguard, pinned by digest.** The community images
`minio/minio` were withdrawn from Docker Hub and Quay in late 2025. Chainguard
still builds MinIO from source, but its free tier only publishes `latest`, so
the compose file pins the digest. Risk: that digest can disappear one day. Any
S3 compatible server would do; only the endpoint matters to the pipeline.

**D4. `apache/iceberg-rest-fixture` 1.10.1 as the REST catalog.** It is the
reference REST server of the Iceberg project (a JDBC catalog behind the REST
protocol). 1.10.1 is the newest release tag on Docker Hub; 1.11 and 1.12 only
exist as a nightly `latest`. The catalog state is a SQLite file on a bind mount
(`data/catalog/`), so tables survive a container restart. A 1.12 client against
a 1.10 REST server worked for everything the pipeline does. It is a fixture,
not a production catalog; in production the catalog is R2 Data Catalog.

**D5. Jars are downloaded with a pinned SHA-256**, not resolved with
`spark.jars.packages`: no Ivy cache in the home directory, and a reproducible,
verified pair of files.

**D6. The silver schema is explicit and narrow.** `RAW_EVENT_SCHEMA` only
declares the JSON fields the pipeline uses; the 4 KB of payload per event that
gold does not need is skipped by the parser. `event_id` stays a string, as in
the source. Three payload generations were found in real files, not two:

| Period | PushEvent payload | PullRequestEvent |
|---|---|---|
| 2025-09 | `size`, `distinct_size`, `commits`, ... | actions `opened`, `closed`, `reopened`; full `pull_request` with `merged` |
| 2025-11 | trimmed: `before`, `head`, `push_id`, `ref`, `repository_id` | `pull_request` reduced to ids; new actions (`labeled`, `assigned`, ...); no `merged` flag, no `merged` action |
| 2026-12 | no PushEvent at all | same trimmed shape, plus `action = merged` |

`pr_merged` is `true` for `action = merged`, or `action = closed` with
`pull_request.merged = true`. Known gap: in the November 2025 shape a merge
cannot be told from a plain close. `push_size` and `push_distinct_size` are
null from the trimmed shape on.

**D7. Quarantine reasons.** A line goes to `silver.quarantine` with its raw
text and one of: `empty_line`, `malformed_json`, `schema_mismatch`,
`missing_required_key:<key>`, `invalid_created_at`, `created_at_outside_day`.
Known leniency of the Spark JSON parser, accepted: a valid object followed by
trailing garbage, and duplicate keys, are parsed.

**D8. Idempotency by overwrite, not MERGE.** A silver day is written with
`writeTo("silver.events").overwrite(created_at in [day, day + 1))`; the daily
gold tables and the quarantine with `overwrite(day = D)`; the manifest and the
probes with `MERGE INTO`. A rerun replaces the day. Measured: after a second
and a third run, every data table has the same row count and the same content
hash, the hash being taken over every column except the load timestamps
(section 6.4). Those columns record when a run wrote a row and change on every
run: `silver.quarantine.quarantined_at`, `ops.ingest_manifest.downloaded_at`
and `updated_at`, `ops.source_probes.probed_at`.

**D9. Deduplication is deterministic.** `row_number()` over `event_id`, ordered
by `created_at`, source file, then a hash of the row, so the surviving row does
not depend on task scheduling.

**D10. Reconciliation counts come from three independent places.** Bronze
lines are counted in Python when a file is downloaded (stored in the manifest),
silver and quarantine rows are read back from the tables, duplicates are
counted by Spark. The check compares them.

**D11. Bot detection is evidence based.** Login ends with `[bot]`, or is one
of 17 automation accounts found by profiling a real hour (2025-09-10 15h) and
listed with their event counts in `pipeline/src/strata/schema.py`.

**D12. Source health.** Formula:

```
baseline_bytes(h)     = median size of the files of hour of day h that existed
                        between 2025-01-01 and 2025-09-30, defined only from at
                        least 30 such files
completeness_ratio(t) = file_bytes(t) / baseline_bytes(hour_of_day(t))
```

A file the source does not have (HTTP 404) counts as 0 bytes, ratio 0. The
baseline is per hour of day because activity has a strong daily cycle. The
default mode samples 15h UTC once a day since 2024-01-01 (1,088 hours on
2026-12-24); `strata source-health --all-hours` samples every hour. Probing
is incremental: an hour is final once it was probed at an age of 3 days, so
later runs issue two or three requests.

The minimum of 30 files was added during the build: hours that are probed only
because a day was ingested (for example 16h of 2025-09-10) would otherwise get
a "baseline" made of one file and a meaningless ratio of 1.0. Without a
baseline the ratio is null.

Since the backfill (2026-12-25) every hour of day has a baseline, because the
30 days of the reference window fall inside the baseline period and their 720
files were probed when they were ingested. In `source_health.json` of that
day: 15h rests on 273 files, 16h on 31 (the window and 2025-09-10), each of the
22 other hours on exactly 30, the files of the window itself. For those 23
hours the loaded days are compared with their own median: the ratio says how a
day sits within August 2025, not within January to September 2025. Only
`strata source-health --all-hours` over the whole period would change that; it
was not run.

**D13. The `discover` task also refreshes the source health sample**, so the
DAG keeps `gold.source_health` current without a ninth task. The first run
therefore issues about 1,100 HEAD requests (36 s measured).

**D14. The completeness check compares the hours that have a baseline.** In
the default mode that is the 15h file of the day. On 2026-12-21 it reports
0.0558 against a threshold of 0.8 and is recorded as a failed warning: the run
goes on, as the spec asks.

During the backfill (2026-12-25) the check compared the 15h file alone for
2025-08-01 to 2025-08-28, 15h and 16h for 2025-08-29, and all 24 hours for
2025-08-30, the day the other hours reached 30 files. It recorded a failed
warning for 8 days of the window: 2025-08-02 (0.6823), 08-03 (0.7141), 08-09
(0.7398), 08-16 (0.6855), 08-17 (0.7313), 08-23 (0.6239), 08-24 (0.6661) and
08-30 (0.7295, over 24 hours). All are Saturdays or Sundays. With the three
demo runs of 2026-12-21 that makes the 11 failed warnings of
`ops.dq_results`. Recomputed with the final baselines over the 24 hours of
each day (`ingested_days` of `source_health.json`), 7 days of the window are
under 0.8, the same ones without 2025-08-09 (0.68 to 0.79), and 2026-12-21 is
at 0.0596. The baseline has no day of the week in it, so the warning cannot
tell a weekend from a source that publishes less.

**D15. Storage budget.** `STRATA_STORAGE_BUDGET_GB` is in decimal GB and is
compared to the bytes actually stored in the bucket (bronze plus warehouse,
metadata and unexpired snapshots included), not to the live table sizes. When
over budget, retention deletes the oldest days of `silver.events`, expires the
snapshots of that table at once so the files are really removed (time travel
on silver is given up at that moment), never drops the newest day, and never
touches gold. Snapshots are otherwise kept 24 hours
(`STRATA_SNAPSHOT_RETENTION_HOURS`).

**D16. Bronze is purged only when the day is safe**: the latest result of
every critical check of that day passed and the reconciliation check exists.
A test tampers with silver and verifies that the gate raises and that retention
then keeps the raw files.

**D17. DuckDB reads the Iceberg tables directly.** The cross-check uses
`iceberg_scan` on the current `metadata.json` of each table (location read from
Spark's `metadata_log_entries`), through MinIO. It compares 11 values per day:
rows, distinct ids and bot rows of silver, rows and totals of the four daily
gold tables. Attaching the REST catalog from DuckDB was not needed. The JSON
exports are produced by DuckDB from the Parquet copies only.

**D18. `exports/` is not gitignored.** The dashboard of wave 2 reads it.
Whether to commit it is the owner's call. For the demo sample it is 17 files
and 223 KB (170 KB of JSON, 53 KB of Parquet, section 6.2), which `du` reports
as 256 KB because each file occupies whole 4 KB blocks on disk.

Since 2026-12-25 it is committed, with its copy `web/data/`, for the 32 days
of the lake: 17 files, 640,210 bytes of JSON and 140,980 bytes of Parquet.

**D19. The object store client waits 60 seconds for a response and 10 to
connect.** pyarrow's `S3FileSystem` keeps the default request timeout of the
AWS SDK, 3 seconds on macOS. The bytes really stored (D15) are measured by
listing the whole bucket (`retention.physical_usage`, called by `retention`
and by `export_serving`), and that listing gave up three times during the
backfill: `AWS Error NETWORK_CONNECTION during ListObjectsV2 operation:
curlCode: 28, Timeout was reached` ("Operation too slow. Less than 1 bytes/sec
transferred the last 3 seconds"). Once in `retention` on 2025-08-14, while the
laptop was asleep, then in `export_serving` on 2025-08-25 and 2025-08-26 with
the laptop awake. `ObjectStore.from_settings` in
`pipeline/src/strata/storage.py` now passes `request_timeout=60,
connect_timeout=10`. The last five days of the window ran after the change
without a failure; `make lint` exits 0 and `make test` passes its 85 tests.
Not measured: how long the listing takes. At the end of the backfill the
bucket held 3,005 objects.

**D20. The dashboard takes every percentage from two counts.** The exports
carry ratios rounded to four decimals (`share`, `bot_share`, `merge_rate`,
`completeness_ratio`, `median_ratio`, `min_ratio`, `latest_ratio`,
`used_ratio`) next to the counts they come from. Printing such a ratio as a
percentage with one decimal rounds a second time: `overview.json` gives
`PushEvent` a share of 0.6275 (69,803,760 / 111,241,592 = 0.62749695), and the
Overview printed 62.8% where the figure is 62.7%.

The fix is in the dashboard, not in the export. When the files are loaded
(`getDataset` in `web/lib/data.ts`), `exactRatios` (`web/lib/ratios.ts`)
replaces each of those ratios by the division of its two counts, so every
page, chart and table receives an unrounded value and the formatter does the
only rounding. More decimals in the export were not chosen: a fixed number of
decimals keeps the same defect at a finer step, the counts are already in the
files, and the contract of `docs/EXPORTS.md` stays as it is.

What is recomputed: the share of each event type and the bot shares
(`overview.json`); the merge rates (`pr_flow.json`, merged over merged plus
closed); every completeness ratio of `source_health.json` (a file against the
baseline of its hour of day, a day as the sum of its files over the sum of
their baselines, the monthly median and lowest ratio over the daily sample,
the latest ratio); the share of the budget in use (`pipeline.json`).

A check result is a record, not a display value: `dq[].observed` is what the
run compared with its threshold, so it is shown as recorded, with every
decimal it has (0.7295), and never rounded again. Where a page prints the
completeness check as a percentage, it divides `details.file_bytes` by
`details.baseline_bytes`. The gold table and `ops.dq_results` keep their four
decimals.

Tests: `web/tests/ratios.test.ts` holds the `PushEvent` case (62.8% from the
rounded ratio, 62.7% from the counts) and asserts, on the real exports, that
every recomputed ratio agrees with the exported one within half a unit of its
fourth decimal. `pnpm check-numbers` computes the percentages it expects on
screen from the counts as well.

**D21. Publication (2026-12-25).** The repository is public at
<https://github.com/2oubleV/strata>, branch `main`, with `exports/` and
`web/data/` committed for the 32 days.

- **CI.** `ci.yml` runs on GitHub Actions at every push; the first three
  runs, all on 2026-12-25, were green. First run: the `pipeline` job 125 s,
  the `web` job 38 s. `daily.yml` has never run: it
  is off until the repository variable `STRATA_ENABLED` is true, and there is
  no R2 account.
- **`setup-uv` is pinned by commit.** `astral-sh/setup-uv@v10` does not exist
  as a floating tag (found on the first CI run of the sister project Riptide).
  Both workflows use
  `astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951 # v10.4.2`.
- **`.gitignore`.** `data/` became `/data/`, which ignores the directory at
  the root only (the pattern without the slash also matches `web/data/`), and
  `.vercel/` was added.
- **Dashboard.** <https://strata-lakehouse.vercel.app>, on Vercel (Hobby
  plan): project root `web`, source files outside the root included, Node
  24.x, built from GitHub at every push to `main` (the build observed took
  35 s). `STRATA_DATA_URL` is not set, so the pages are built from
  `web/data/`. The four link variables are set (repository, portfolio,
  Riptide at <https://riptide-streaming.vercel.app>, Pierre at
  <https://pierre-dvf.vercel.app>).
- **Checked on that host.** The four pages answer 200 and the home page shows
  111,241,592. 16 loads in headless Chromium (4 pages, 375 and 1440 px, light
  and dark) with no horizontal overflow and no console message. 88 requests
  counted over the four pages by a script outside the repository, all to the
  site's own host, none failed.
- **Not checked there.** Firefox, Safari, a touch device.
- **Checked locally before the push**, on the same 32 days: `make web-check`
  exits 0, and the Overview and Pipeline pages were looked at in a browser
  (the daily charts draw 32 days with the two axis breaks).

## 3. Storage and catalog configuration

`STRATA_ENV` selects the environment. The catalog is always named `strata` and
is the session's default catalog, so the code never mentions an environment.

| `STRATA_ENV` | Catalog | Object store | Used by |
|---|---|---|---|
| `local` (default) | Iceberg REST at `http://127.0.0.1:9101` | MinIO at `http://127.0.0.1:9100`, bucket `strata` | `make demo`, `make dag-test` |
| `fs` | Hadoop catalog in a directory | a directory | unit tests (no Docker) |
| `r2` | R2 Data Catalog (REST) | Cloudflare R2 | later, never executed |

Variables for `r2`, all required (`Settings.from_env` fails with the list of
missing names otherwise):

| Variable | Content |
|---|---|
| `STRATA_CATALOG_URI` | catalog URI shown by R2 Data Catalog |
| `STRATA_CATALOG_WAREHOUSE` | warehouse name shown by R2 Data Catalog |
| `STRATA_CATALOG_TOKEN` | API token with R2 Data Catalog and R2 storage permissions (secret) |
| `STRATA_S3_ENDPOINT` | `https://<account-id>.r2.cloudflarestorage.com` |
| `STRATA_S3_ACCESS_KEY_ID`, `STRATA_S3_SECRET_ACCESS_KEY` | R2 S3 credentials (secret), used for bronze and by DuckDB |
| `STRATA_BUCKET` | bucket name |

Optional everywhere: `STRATA_STORAGE_BUDGET_GB` (8),
`STRATA_SNAPSHOT_RETENTION_HOURS` (24), `STRATA_KEEP_DOWNLOADS` (1 locally, 0
on `r2`), `STRATA_HTTP_CONCURRENCY` (8, also the maximum),
`STRATA_SPARK_MASTER` (`local[4]`), `STRATA_SPARK_DRIVER_MEMORY` (`3g`). See
`infra/.env.example`.

The local MinIO keys (`strata-local` / `strata-local-only`) are throwaway
defaults for a server that only listens on 127.0.0.1. They are not secrets.

Docker: project `strata`, ports 9100 (MinIO), 9101 (REST) and 9180 (optional
Airflow UI), all bound to 127.0.0.1. Memory limits: MinIO 256 MB, REST catalog
320 MB, optional UI 448 MB: 576 MB by default, 1,024 MB with the UI. Measured
after the demo: MinIO 121 MiB, REST catalog 185 MiB, UI 246 MiB.

## 4. Airflow: what `airflow dags test` needs

Verified with Airflow 3.4.1, by reading the documentation and by running it.

`airflow dags test gharchive_daily 2026-12-21` runs the whole DAG in one
process: no scheduler, no API server, no executor, no DAG processor. It parses
the DAG from the configured DAG bundle, serializes it into the metadata
database, creates a manual run with logical date 2026-12-21T00:00:00Z and
executes the tasks in order.

What it needs:

1. A metadata database, migrated once: `airflow db migrate`. The default
   SQLite file in `$AIRFLOW_HOME` is enough (2 to 3 seconds to create).
2. Three environment variables (the Makefile exports them):
   `AIRFLOW_HOME=<repo>/data/airflow`,
   `AIRFLOW__CORE__DAGS_FOLDER=<repo>/pipeline/dags`,
   `AIRFLOW__CORE__LOAD_EXAMPLES=False`.
3. The `strata` package in the same environment, and Java 17 for Spark.

Exact equivalent of the acceptance command, from the repository root:
`make dag-test DATE=2026-12-21` (starts the local stack, migrates the database,
then runs `uv run airflow dags test gharchive_daily 2026-12-21` in `pipeline/`).
`make dag-run` is the same without Docker, for an environment whose storage
comes from `STRATA_ENV` (this is what `.github/workflows/daily.yml` calls).

Observed behaviour worth knowing:

- **Exit status.** 0 when the run succeeds. When a task fails the command
  prints `DagRun failed` and exits with status 1 (verified with a run made to
  fail on purpose). A failed critical check therefore fails the CI job.
- **Retries are real.** `discover` and `ingest_bronze` have 2 retries, 1 minute
  apart; `dags test` waits for them. A run that fails in `discover` takes a
  little over 2 minutes to report.
- **Same logical date twice.** A second `dags test` for the same date replaces
  the previous run in the metadata database.
- **Which day is loaded.** The run's logical date, read as a UTC day. The
  scheduled run of 04:00 UTC on day D+1 has logical date D. The `day` param
  overrides it.
- **Which schedule triggers a run.** Not that timetable: it only fires under
  an Airflow scheduler, and nothing here runs one. A daily run is triggered by
  the cron of `.github/workflows/daily.yml`, at 05:15 UTC, which calls
  `airflow dags test` for the previous UTC day (never run so far). The two
  times differ for no recorded reason: they were written separately, and the
  inconsistency is left as is because the 04:00 timetable is never used.
- **Dates are pendulum dates.** PySpark's type verifier rejects that subclass
  of `datetime.date`. This made the first DAG run fail; the DAG now converts
  to a plain date and a test covers it.
- **`AIRFLOW_HOME` must always be set.** Importing `airflow` creates
  `$AIRFLOW_HOME`, `~/airflow` by default. The Makefile and the test
  configuration point it inside the repository.
- **Noise at exit.** With SQLite the process logs
  `Exception closing connection <aiosqlite...>` at error level while shutting
  down, after the run is marked successful. The exit status is still 0.
- **Signals.** While it waited for a retry, the process ignored SIGTERM and had
  to be killed (seen once).

The optional UI (`make airflow-ui`, http://localhost:9180) is an Airflow API
server in a container that reads the same SQLite file. It has no scheduler and
no DAG processor: it shows the DAG, its runs and task durations, and cannot
execute anything. `make dag-test` stops it first, because SQLite should not
have writers on both sides of the Docker VM.

## 5. Source: what was measured

All sizes are compressed (`.json.gz`), from the source on 2026-12-24.

| | 2025-09-10 15h | 2026-12-21 15h |
|---|---|---|
| file size | 95,732,192 bytes | 5,381,351 bytes |
| events | 166,286 | 4,196 |
| completeness ratio | 0.9933 | 0.0558 |
| `PushEvent` | present (the most frequent type) | none |

Days loaded by the demo:

| Day | Hours | Compressed bytes | Events | Events per hour | Compressed bytes per event | Bot share |
|---|---|---|---|---|---|---|
| 2025-09-10 | 15, 16 | 187,952,543 | 331,304 | 165,652 | 567.3 | 23.9% |
| 2026-12-21 | 0 to 23 | 123,381,333 | 124,832 | 5,201 | 988.4 | 34.9% |

Median size of the 15h file by month, and its ratio to the baseline
(96,373,591 bytes, median of 273 files between 2025-01-01 and 2025-09-30):

| Month | Median MB | Median ratio | Lowest ratio |
|---|---|---|---|
| 2024-06 | 123.7 | 1.28 | 0.63 |
| 2025-03 | 141.3 | 1.47 | 0.85 |
| 2025-05 | 129.0 | 1.34 | 0.62 |
| 2025-06 | 88.0 | 0.91 | 0.63 |
| 2025-08 | 94.0 | 0.98 | 0.62 |
| 2025-09 | 93.8 | 0.97 | 0.65 |
| 2025-10 | 37.4 | 0.39 | 0.0012 |
| 2025-11 | 36.3 | 0.38 | 0.26 |
| 2026-03 | 28.2 | 0.29 | 0.24 |
| 2026-06 | 21.3 | 0.22 | 0.16 |
| 2026-09 | 18.3 | 0.19 | 0.018 |
| 2026-11 | 4.6 | 0.048 | 0.025 |
| 2026-12 (23 days) | 4.3 | 0.045 | 0.026 |

Findings:

- No sampled hour is missing: 1,088 of 1,088 files exist. The source decays by
  shrinking, not by disappearing. A check on file presence would see nothing.
- 2025-10-09 to 2025-10-14: the 15h files are 118 KB to 479 KB (ratio 0.001 to
  0.005). The spec mentions the 2025-10-10 outage; it lasted six days at that
  hour.
- A first step down happened in June 2025, before the collapse: the median 15h
  file goes from 129.0 MB in May to 88.0 MB in June. The baseline period of the
  spec (2025-01 to 2025-09) straddles both regimes, which is why months before
  June 2025 sit around 1.2 to 1.5. The reference window (August 2025) is in the
  lower regime, at 0.98.
- The latest sample (2026-12-23 15h) is 4,588,445 bytes: ratio 0.0476.
- Two lines of 2026-12-21 (17h) are quarantined with
  `missing_required_key:repo.id`: `ForkEvent` records whose `repo` is `{}`.
  Real upstream defects, kept with their raw text.

## 6. Measured numbers

Machine: macOS arm64, 11 cores, 18 GB. Spark 4.1.4 on the host, `local[4]`,
3 GB driver, 8 shuffle partitions. MinIO and the REST catalog in Docker. Other
builds were running on the machine at the same time, so wall times carry some
noise: cold and warm figures are both given.

### 6.1 Wall time per stage

`make demo`, first run from an empty lake (nothing downloaded, no table):
3 min 19 s in total: 156 s in the tasks below, the rest to start the two
containers, create the tables and start two JVMs. Second run (files already
downloaded and verified): 1 min 09 s.
`make dag-test DATE=2026-12-21`: 49 s.

Task durations in seconds, from `ops.pipeline_runs`:

| Task | 2025-09-10, first run | 2025-09-10, rerun | 2026-12-21, first run | 2026-12-21, rerun | 2026-12-21, Airflow |
|---|---|---|---|---|---|
| discover | 36.3 | 9.3 | 1.8 | 1.4 | 8.3 |
| ingest_bronze | 28.8 | 4.8 | 21.2 | 4.1 | 4.4 |
| bronze_to_silver | 20.6 | 10.9 | 4.4 | 4.0 | 5.4 |
| dq_silver | 5.0 | 1.8 | 1.1 | 1.1 | 1.4 |
| build_gold | 9.8 | 3.5 | 2.0 | 1.8 | 2.3 |
| dq_gold | 5.6 | 1.9 | 1.5 | 1.2 | 1.8 |
| export_serving | 9.4 | 3.2 | 2.5 | 2.1 | 3.4 |
| retention | 4.3 | 1.8 | 1.8 | 1.8 | 2.3 |
| **total** | **119.7** | **37.1** | **36.2** | **17.6** | **29.4** |

Reading the table: the first `discover` includes the 1,087 HEAD requests of the
source health sample and the start of the Spark session (the first task of a
process always pays for it, hence 8 to 9 s in the reruns). The first
`ingest_bronze` downloads; the reruns find bronze purged and put the verified
local copies back. In one `make demo` process 2025-09-10 runs first, so it
also pays for the JVM warm up.

### 6.2 Rows and bytes per layer

| Layer | 2025-09-10 (2 hours) | 2026-12-21 (24 hours) |
|---|---|---|
| bronze: files | 2 | 24 |
| bronze: compressed bytes | 187,952,543 | 123,381,333 |
| bronze: lines | 331,304 | 124,834 |
| `silver.events`: rows | 331,304 | 124,832 |
| `silver.events`: bytes | 10,859,308 (1 Parquet file) | 4,798,105 (1 Parquet file) |
| `silver.quarantine`: rows | 0 | 2 |
| duplicates removed | 0 | 0 |
| `gold.daily_activity`: rows | 27 | 30 |
| `gold.hourly_heatmap`: rows | 2 | 24 |
| `gold.top_repos_daily`: rows | 200 | 200 |
| `gold.pr_flow`: rows | 2 | 2 |

Reconciliation: 331,304 = 331,304 + 0 + 0 and 124,834 = 124,832 + 2 + 0.

Whole lake after two `make demo` and one `make dag-test` (figures of the
exports generated at 2026-12-24T17:38:20Z):

| Table | Rows | Live data bytes |
|---|---|---|
| `silver.events` | 456,136 | 15,657,413 |
| `silver.quarantine` | 2 | 4,035 |
| `gold.daily_activity` | 57 | 4,803 |
| `gold.hourly_heatmap` | 26 | 2,017 |
| `gold.top_repos_daily` | 400 | 12,404 |
| `gold.pr_flow` | 4 | 3,042 |
| `gold.source_health` | 1,112 | 17,315 |
| `ops.source_probes` | 1,112 | 52,936 |
| `ops.ingest_manifest` | 26 | 9,883 |
| `ops.pipeline_runs` | 40 | 9,781 |
| `ops.dq_results` | 65 | 14,151 |

Bytes actually stored in the bucket: 39,666,008 (0.5% of the 8 GB budget),
bronze 0 (purged). That is 2.5 times the live data: it includes the Iceberg
metadata and the data files of the two earlier versions of each day, which the
snapshots keep for 24 hours.

Exports: 8 JSON files (170 KB, `source_health.json` is 119 KB of it) and 9
Parquet files (53 KB): 223 KB in all, 256 KB as allocated on disk (`du`).
Measured again on the exports generated at 2026-12-24T17:38:20Z: 170,304 bytes
of JSON, 52,760 bytes of Parquet.

### 6.3 Silver bytes per million events

| Payload generation | Silver bytes per event | MB per million events |
|---|---|---|
| 2025-09 (10,859,308 / 331,304) | 32.78 | **32.8** |
| 2026-12 (4,798,105 / 124,832) | 38.44 | 38.4 |

Parquet, zstd, 18 columns. Against the compressed raw files, silver is 17.3
times smaller for 2025-09 (187,952,543 / 10,859,308): it keeps the columns gold
needs, not the payload. No sort order is set on the table; sorting within a day
was not tried.

### 6.4 Idempotency

Row count and content hash (sum of `xxhash64` over every column except load
timestamps) of each data table, taken after the first `make demo`, after the
second, and after `make dag-test`: identical for `silver.events`,
`silver.quarantine`, the five gold tables, `ops.ingest_manifest` and
`ops.source_probes`. The Parquet file of a silver day has the same size, to the
byte, after each run. Only the two append only logs grow, by design:
`ops.pipeline_runs` 16, 32, 40 rows and `ops.dq_results` 26, 52, 65.

### 6.5 Throughput of `bronze_to_silver` on four cores

The demo only has two large files, which occupy two cores. To measure four,
eight "hours" (the two real 2025-09-10 files, four hard links each) went
through the real `build_silver_day` in a throwaway filesystem lake:

| | Value |
|---|---|
| input | 8 files, 751,810,172 bytes compressed, 1,325,216 lines |
| first run (cold code paths) | 22.6 s: 33.3 MB/s compressed, 58,600 lines/s |
| second run | 12.6 s: 59.7 MB/s compressed, 105,200 lines/s |
| peak Spark temp space | 353 MB (266 bytes per line) |

Limit of this measure: the copies share their event ids, so deduplication
removes three lines out of four and the final Parquet write is a quarter of
what a real day would write. Parsing, which dominates, is measured at full
scale.

### 6.6 The 30 day backfill (2025-08-01 to 2025-08-30): estimated, then measured

The estimate was written on 2026-12-24, before the run, and is kept as it was.
The backfill ran on 2026-12-25; what it measured is in the second half, beside
each estimated value.

#### Estimate (2026-12-24)

Not run at the time. Inputs:

- Size of the window at the source, measured with 720 HEAD requests on
  2026-12-24: 720 files, none missing, **59,843,100,820 bytes** compressed.
  Per day: 1.41 GB minimum, 2.12 GB median, 2.47 GB maximum. Largest file
  121 MB.
- 567.3 compressed bytes per event and 32.78 silver bytes per event (2025-09
  sample, sections 5 and 6.3).

Events: 59,843,100,820 / 567.3 = **about 105 million** (3.5 million a day).

Final lake size: 105.5 million x 32.78 bytes = **about 3.5 GB** of silver.
Gold and ops add a few MB, metadata a few tens of MB. That is 43% of the 8 GB
budget, so retention should not have to drop any day. Margin of error: the
bytes per event come from two afternoon hours of a single day.

Time:

| Stage | Basis | 30 days |
|---|---|---|
| download, verify, upload to bronze | 6.5 to 9.1 MB/s measured (188 MB in 28.8 s and in 20.6 s) | 59,843 MB / 9.1 to 6.5 = 1 h 50 to 2 h 35 |
| bronze_to_silver | 33.3 to 59.7 MB/s (section 6.5) | 59,843 MB / 59.7 to 33.3 = 17 to 30 min |
| the six other tasks | 21 s per day measured on 331,304 events; not measured on a full day, taken as 30 to 90 s | 15 to 45 min |
| **total** | | **about 2 h 20 to 3 h 50** |

The download dominates and depends on the network. The measured rate did not
rise between 2 parallel streams (2025 files) and 8 (2026 files, 5.8 to
8.7 MB/s), which suggests the connection was the limit here.

Peak disk on the machine, with the default of `strata backfill` (raw files are
deleted from `data/work` once their day is in silver):

| Item | GB |
|---|---|
| lake at the end of the backfill | 3.5 |
| bronze of the day being loaded, in MinIO (largest day) | 2.5 |
| MinIO trash: purged bronze of the one or two previous days (MinIO emptied it within about 12 minutes here) | 2.5 to 5.0 |
| local copy of the day being loaded | 2.5 |
| Spark temp space (4.4 million lines x 266 bytes) | 1.2 |
| **peak** | **about 12 to 15** |

With `--keep-downloads` add the whole window: 60 GB.

Command, for the owner, later:
`cd pipeline && uv run strata backfill --start 2025-08-01 --end 2025-08-30`
(with the stack started by `make up`).

#### Measured (2026-12-25)

The command above, on the same machine: local stack (MinIO and the REST
catalog in Docker), Spark on the host, `local[4]`, 3 GB driver. Figures are
those of `meta.json`, `pipeline.json` and `exports/parquet/` as exported at
2026-12-25T19:12Z, unless another source is named.

| Quantity | Estimated | Measured |
|---|---|---|
| hourly files | 720, none missing | 720, none missing |
| compressed bytes | 59,843,100,820 (720 HEAD requests) | 59,843,100,820 written to bronze: equal, to the byte |
| compressed bytes per day | 1.41 GB minimum, 2.12 GB median, 2.47 GB maximum | 1,410,651,708 minimum, 2,115,835,168 median, 2,474,282,278 maximum |
| lines read | not estimated | 110,785,484 |
| events in silver | about 105 million | **110,785,456**; 0 quarantined; 28 duplicates removed (2025-08-03: 10, 08-11: 1, 08-12: 8, 08-13: 9) |
| events per day | 3.5 million | 3,457,207 to 3,823,371, median 3,737,044 |
| compressed bytes per event | 567.3 | 540.2 |
| silver bytes | about 3.5 GB | **3,939,755,129** (30 Parquet files, one a day) |
| silver bytes per event | 32.78 | 35.56 |
| bytes stored at the end | about 3.5 GB, 43% of the budget | **4,799,208,516**, 60.0% of the budget, for the whole lake (below) |
| duration | 2 h 20 to 3 h 50 | **8,100.6 s (2 h 15 min)** inside the eight tasks; 8,347.7 s (2 h 19 min) as the command timed its 30 days |
| peak disk on the machine | 12 to 15 GB | not measured |
| peak memory | not estimated | not measured |

Every one of the 30 days reconciles in `make status`: lines read = silver rows
+ quarantined + duplicates, 110,785,484 = 110,785,456 + 0 + 28.

Where the estimate was off. The two ratios taken from two afternoon hours of
2025-09-10 did not hold over a month, which is the margin of error the
estimate named: an event weighs 540.2 compressed bytes over the window, not
567.3, so there are 5% more events than estimated, and it weighs 35.56 bytes
in silver, not 32.78. The stored bytes are further from the estimate for a
reason the estimate did not count, below.

**The lake at the end.** It holds 32 days: the window, the 2 hours of
2025-09-10 and the day 2026-12-21 of the demo. 746 hourly files, 111,241,592
silver rows, bronze at 0 after the purge. The 4,799,208,516 bytes stored,
broken down by listing the bucket (3,005 objects, read only, on 2026-12-25
after the last run):

| Part | Bytes |
|---|---|
| current data files of `silver.events` (32 files, one a day) | 3,955,412,542 |
| earlier versions of silver days still kept by snapshots (6 files) | 816,070,322 |
| Iceberg metadata of the 11 tables (2,237 files; `ops.pipeline_runs` alone is 9,569,774 bytes in 946 files) | 22,668,080 |
| data files of the gold tables, the ops tables and the quarantine, current and earlier | 5,057,572 |
| **total** | **4,799,208,516** |

The six earlier versions are the days that were loaded more than once: four
of 2025-08-14, one of 2025-08-25, one of 2025-08-26. Each has the size of the
current file of its day, to the byte (135,310,739, 137,625,271 and
137,202,095 bytes). Snapshots keep them for 24 hours (D15). Without them the
lake is 3,983,138,194 bytes, 49.8% of the budget; a run of `retention` after
the 24 hours should bring the bucket there, which was not observed.

**Time.** Seconds inside each task, from `ops.pipeline_runs`, over the one
fully successful run of each of the 30 days:

| Task | Total | Median of the 30 days | Slowest day | Estimated for 30 days |
|---|---|---|---|---|
| discover | 105.2 s (1.8 min) | 2.9 s | 11.6 s | |
| ingest_bronze | 5,363.8 s (89.4 min) | 158.9 s | 301.0 s | 1 h 50 to 2 h 35 |
| bronze_to_silver | 1,434.5 s (23.9 min) | 45.0 s | 114.7 s | 17 to 30 min |
| dq_silver | 114.9 s (1.9 min) | 3.6 s | 7.1 s | |
| build_gold | 254.0 s (4.2 min) | 8.6 s | 11.1 s | |
| dq_gold | 144.7 s (2.4 min) | 4.6 s | 8.1 s | |
| export_serving | 256.0 s (4.3 min) | 9.2 s | 15.6 s | |
| retention | 427.6 s (7.1 min) | 14.7 s | 47.1 s | |
| the six tasks other than ingest and silver | 1,302.4 s (21.7 min) | | | 15 to 45 min |
| **total** | **8,100.6 s (2 h 15 min)** | 254.4 s | 392.8 s | 2 h 20 to 3 h 50 |

The fastest day took 167.1 s of task time. Rates over the window:
`ingest_bronze` (download, verify, upload) 11.2 MB/s of compressed input,
against 6.5 to 9.1 measured on the demo; `bronze_to_silver` 41.7 MB/s and
77,200 lines per second, inside the 33.3 to 59.7 MB/s of section 6.5.

The command also times each day itself, around the eight tasks
(`data/backfill_2025-08*.log`, not in the repository): 8,347.7 s in all,
178.7 s for the fastest day, 262 s at the median, 397.4 s for the slowest. The
247 s between the two totals are spent between the tasks and were not broken
down.

Wall clock is not a measure of the pipeline here. The first task started at
02:42 and the last one ended at 20:12 local time, because the laptop slept,
lid closed, from about 03:55 to 18:56. Thirteen days were done before it
slept.

**Failures.** All are recorded by the pipeline itself. `ops.pipeline_runs`
holds 37 backfill runs and 281 task runs for the window: 275 successful, 6
failed. `ops.dq_results` holds, over the whole lake, 533 results: 3 critical
failures and 11 warning failures (D14).

1. 2025-08-14, three runs: `dq_gold` failed on `duckdb_crosscheck`, which
   could not run. Section 8 has the circumstances.
2. 2025-08-14, one run: `retention` failed on the listing of the whole bucket
   (D19). The same listing failed in `export_serving` on 2025-08-25 and on
   2025-08-26.
3. One more run of 2025-08-14 holds a single task, `discover`, successful, and
   nothing after it. It records no failure; why it stopped there was not
   looked into.

Each time, the command was started again from the day that had failed, and
that day was loaded again from the start (D8). 2025-08-14 was run six times,
2025-08-25 and 2025-08-26 twice. The final state reconciles.

**Three checks made outside the pipeline** on 2026-12-25: the bronze byte
total against the total of the 720 HEAD requests of 2026-12-24 (equal);
`2025-08-17-10.json.gz` downloaded by hand has 150,065 lines and 150,065
distinct ids, and `gold.hourly_heatmap` gives 150,065 for that hour; the
totals recomputed with DuckDB from `exports/parquet/` equal the JSON files
(111,241,592 events, 31,426,197 from bots, 4,375,507 pull requests opened,
2,951,489 merged, 874,545 closed, 16 event types).

**Not measured**: peak disk and peak memory. What can be said: 30 full days at
2025 volume (3.46 to 3.82 million events a day) went through with the 3 GB
driver.

## 7. Deviations from the spec

1. **Three payload generations, not two** (D6). The schema reads all three.
2. **Bronze on disk during processing** (D1): Spark reads a local verified
   copy, the object store holds the durable one.
3. **`ops.source_probes` exists in addition to `gold.source_health`.** Raw
   HEAD observations are kept in an ops table and the gold table is derived
   from them, so the baseline can be recomputed without asking the source
   again.
4. **`gold.source_health` has an `is_missing` column**, and the ops tables have
   a few columns beyond the minimum of the spec: `ops.pipeline_runs.metrics`
   and `error`, `ops.dq_results.comparison`.
5. **A baseline needs 30 files** (D12). The spec defines the baseline as a
   median without a minimum.
6. **Extra warning checks**: `quarantine_rate` and `hours_present`, next to the
   five the spec lists. The spec's "freshness and completeness" is two checks,
   `freshness` and `completeness_vs_baseline`.
7. **Extra CLI commands**: `init`, `status`, `demo`. Extra Makefile targets:
   `up`, `down`, `status`, `export`, `dag-test`, `dag-run`, `airflow-ui`.
8. **Extra exports**: `parquet/days.parquet`, `parquet/storage.parquet` and
   Parquet copies of the two ops tables, which `meta.json` and `pipeline.json`
   are built from.
9. **Docker memory with the optional UI is 1,024 MB**, read as the 1.0 GB of
   the spec. The default stack is 576 MB.
10. **MinIO image** is Chainguard's build pinned by digest, and the **REST
    catalog is 1.10.1** while the client is 1.12.0 (D3, D4).

## 8. Not done, not verified, fragile

State on 2026-12-25. The 30 day backfill, which this list gave as not run on
2026-12-24, ran on 2026-12-25 (section 6.6), and `ci.yml` ran on GitHub
Actions (D21).

- **Nothing was executed against R2, and `daily.yml` has never run.** The `r2`
  configuration path and the daily workflow are written from the documentation
  only; there is no R2 account, and the workflow is off until the repository
  variable `STRATA_ENABLED` is true. `upload-artifact@v7`, which only that
  workflow uses, was not exercised. `setup-uv` is pinned by commit in both
  workflows, because the `v10` tag written first does not exist (D21).
- **Publishing `exports/` to a public R2 prefix is not implemented.** Exports
  are written to the local directory and a copy is committed; the daily
  workflow keeps them as a workflow artifact. `STRATA_DATA_URL` was only tried
  against a local static server: the public site does not set it.
- **Peak disk and peak memory of the backfill were not measured.** 30 full
  days at 2025 volume (3.46 to 3.82 million events a day) went through with
  the 3 GB driver; that is all that is known.
- **The DuckDB cross-check fails when the clock of Docker drifts.** On
  2025-08-14 the check could not run in three runs: when DuckDB read the
  current `metadata.json` of a table (`silver.events` twice, `gold.pr_flow`
  once), MinIO answered HTTP 403 with `RequestTimeTooSkewed` ("The difference
  between the request time and the server's time is too large"), as recorded
  in the details of the check. In the same runs Spark had read and written
  the same tables. Circumstances: the laptop was asleep, lid closed, and woke
  for seconds at a time; the three runs lasted 3 h 40, 1 h 17 and 2 h 35 for
  six tasks; the Docker clock was measured 571 s behind the host at one
  point. The check is critical, so each run stopped there, and the day was
  loaded again in 3 min 10 s once the laptop was awake. Not verified: a
  reproduction with a clock set back on purpose. Nothing was changed in the
  code for it.
- **A local backfill needs the machine awake.** The run of 2026-12-25 spans
  17 h 30 of wall clock for 2 h 15 of work, because the laptop slept.
- **Listing the whole bucket is how stored bytes are measured** (D15, D19).
  It timed out at 3 seconds three times during the backfill, twice with 25
  and 26 days loaded and the laptop awake; the timeout is now 60 seconds, and
  the cost of the listing itself was not measured.
- **The completeness warning fires on quiet days.** 8 days of the window were
  recorded under the threshold, all Saturdays or Sundays (D14).
- **Most baselines rest on the loaded window itself**: 23 hours of day out of
  24 (D12).
- **The public site was checked in one browser engine** (headless Chromium).
  Firefox, Safari and a touch device were not tried (D21).
- **`remove_orphan_files` is not called.** Files left by a crashed write would
  stay in the bucket.
- **The Airflow UI was checked from the outside only**: the container starts
  within its memory limit, `/api/v2/monitor/health` reports the metadata
  database healthy, the API refuses anonymous calls, and the Airflow CLI inside
  the container lists the recorded runs. Nobody logged in to look at the pages.
- **November 2025 pull requests**: merges cannot be told from closes (D6).
- **Silver sort order**: not tuned (section 6.3).
- **SQLite catalog and metadata database** are fine for one writer. Do not run
  two pipeline processes at the same time against the local stack.
- **Chainguard MinIO digest** may stop being pullable (D3).
- **Spark's JSON parser is lenient** on trailing garbage and duplicate keys
  (D7).
