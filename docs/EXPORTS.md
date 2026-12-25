# Serving exports: the contract for the dashboard

`export_serving` (the seventh task of the DAG, also `make export`) writes
everything the dashboard needs to `exports/`. The dashboard reads these files
and nothing else: it never talks to Spark, Iceberg or the object store.

```
exports/
  meta.json             what is in the lake, counts per layer
  overview.json         headline numbers
  daily_activity.json   gold.daily_activity
  hourly_heatmap.json   gold.hourly_heatmap
  top_repos.json        gold.top_repos_daily, cut for display
  pr_flow.json          gold.pr_flow
  source_health.json    gold.source_health: the decay of the source
  pipeline.json         runs, task durations, checks, storage against the budget
  parquet/              Parquet copies of the gold and ops tables
```

How they are produced, in two steps:

1. Spark writes the gold and ops tables to `exports/parquet/` (one Parquet file
   per table, zstd).
2. DuckDB reads only those Parquet files and builds the JSON documents. The
   JSON is therefore a pure function of `parquet/`.

The examples below are real: they come from the demo sample (generated at
2026-12-24T17:38:20Z), when the lake held two days. Long lists are cut to
their first items; the length in that file is given under each example ("In
the real file").

The exports committed since 2026-12-25 (generated at 2026-12-25T19:12:47Z)
have the same shape, for the 32 days the lake holds after the backfill. Their
lengths:

| File | Lists in the exports of 2026-12-25 |
|---|---|
| `meta.json` | `days_present` 32, `days` 32 |
| `overview.json` | `by_event_type` 16, `by_day` 32 |
| `daily_activity.json` | `rows` 896 |
| `hourly_heatmap.json` | `rows` 746 |
| `top_repos.json` | `window` 50, `by_day` 32 days of 20 items |
| `pr_flow.json` | `totals` 2, `rows` 64 |
| `source_health.json` | `baseline.by_hour` 24, `series` 1,090, `monthly` 36, `ingested_days` 32, `ingested` 746 |
| `pipeline.json` | `storage.tables` 11, `runs` 30 (a run that stopped early has fewer than 8 tasks; one of them stopped after `discover` and has no check) |

## Conventions

- UTF-8 JSON, one object per file, written atomically (temporary file, then rename).
- Every file has `generated_at`.
- Timestamps are UTC, ISO 8601 with a `Z` suffix and second precision:
  `2026-12-21T15:00:00Z`. Days are `YYYY-MM-DD` (UTC days). Months are `YYYY-MM`.
- Sizes are bytes (integers). Ratios and shares are fractions between 0 and 1
  (a completeness ratio can exceed 1), rounded to 4 decimals.
- A rounded ratio is a convenience for a reader of the JSON, not a value to
  format: printing 0.6275 as a percentage with one decimal gives 62.8% where
  the counts (69,803,760 / 111,241,592) give 62.7%. The two counts of every
  ratio are in the same file, and the dashboard divides them again
  (`web/lib/ratios.ts`, decision D20).
- `null` means "not known", never zero. Example: `completeness_ratio` is `null`
  for an hour of day that has no baseline.
- Counts are exact. Nothing is sampled or approximated in the aggregates.
- A bot is an account whose login ends with `[bot]` or is in the documented
  list of automation accounts (`KNOWN_BOT_LOGINS` in `pipeline/src/strata/schema.py`).
- Additive changes (new keys) can happen without notice. Renaming or removing a
  key is a breaking change and must be reflected here first.

## meta.json

What the lake holds, and the reconciliation of the layers day by day.

```json
{
  "generated_at": "2026-12-24T17:38:20Z",
  "pipeline_version": "0.1.0",
  "environment": "local",
  "source": {
    "name": "GH Archive",
    "url": "https://www.gharchive.org/"
  },
  "reference_window": {
    "start": "2025-08-01",
    "end": "2025-08-30",
    "days": 30
  },
  "days_present": [
    "2025-09-10",
    "2026-12-21"
  ],
  "row_counts": {
    "bronze_lines": 456138,
    "silver_events": 456136,
    "quarantine": 2,
    "duplicates_removed": 0,
    "gold": {
      "daily_activity": 57,
      "hourly_heatmap": 26,
      "top_repos_daily": 400,
      "pr_flow": 4,
      "source_health": 1112
    }
  },
  "days": [
    {
      "day": "2025-09-10",
      "hours_ingested": 2,
      "hours_missing": 0,
      "bronze_files_retained": 0,
      "bronze_bytes": 187952543,
      "bronze_lines": 331304,
      "silver_rows": 331304,
      "silver_bytes": 10859308,
      "quarantine_rows": 0,
      "duplicates_removed": 0,
      "gold_events": 331304
    },
    {
      "day": "2026-12-21",
      "hours_ingested": 24,
      "hours_missing": 0,
      "bronze_files_retained": 0,
      "bronze_bytes": 123381333,
      "bronze_lines": 124834,
      "silver_rows": 124832,
      "silver_bytes": 4798105,
      "quarantine_rows": 2,
      "duplicates_removed": 0,
      "gold_events": 124832
    }
  ]
}
```

| Key | Type | Meaning |
|---|---|---|
| `pipeline_version` | string | version of the `strata` package that wrote the file |
| `environment` | string | `local`, `r2` or `fs` |
| `reference_window` | object | the window the full backfill covers (`start`, `end`, `days`); it is a target, not what is loaded |
| `days_present` | string[] | days that have rows in `silver.events`, ascending |
| `row_counts.bronze_lines` | int | lines read from the raw files, all days |
| `row_counts.silver_events` | int | rows in `silver.events` |
| `row_counts.quarantine` | int | rows in `silver.quarantine` |
| `row_counts.duplicates_removed` | int | lines dropped because their `event_id` was already seen that day |
| `row_counts.gold.*` | int | rows per gold table |
| `days[]` | object[] | one entry per ingested day, ascending |
| `days[].hours_ingested` | int | hourly files landed for the day (0 to 24) |
| `days[].hours_missing` | int | hours the source answered 404 for |
| `days[].bronze_files_retained` | int | raw files still in bronze (0 once retention purged them) |
| `days[].bronze_bytes` | int | compressed size of the raw files that were ingested |
| `days[].silver_bytes` | int | size of the day's Parquet data files in `silver.events` |
| `days[].gold_events` | int | `sum(events)` of `gold.daily_activity` for the day |

Invariant, checked by the pipeline as a critical data quality check:
`bronze_lines = silver_rows + quarantine_rows + duplicates_removed` for every day.

## overview.json

```json
{
  "generated_at": "2026-12-24T17:38:16Z",
  "window": {
    "first_day": "2025-09-10",
    "last_day": "2026-12-21",
    "days": 2
  },
  "totals": {
    "events": 456136,
    "bot_events": 122897,
    "bot_share": 0.2694,
    "event_types": 16,
    "prs_opened": 27785,
    "prs_closed": 3386,
    "prs_merged": 22537
  },
  "by_event_type": [
    {
      "event_type": "PushEvent",
      "events": 218488,
      "bot_events": 54735,
      "share": 0.479
    },
    {
      "event_type": "PullRequestEvent",
      "events": 66492,
      "bot_events": 22916,
      "share": 0.1458
    }
  ],
  "by_day": [
    {
      "day": "2025-09-10",
      "events": 331304,
      "bot_events": 79321,
      "human_events": 251983,
      "top_event_type": "PushEvent"
    },
    {
      "day": "2026-12-21",
      "events": 124832,
      "bot_events": 43576,
      "human_events": 81256,
      "top_event_type": "PullRequestEvent"
    }
  ]
}
```

In the real file: `by_event_type` has 16 items.

| Key | Type | Meaning |
|---|---|---|
| `window` | object | first and last day present in gold, and how many days |
| `totals.events` | int | events in gold over all days |
| `totals.bot_share` | number | `bot_events / events` |
| `totals.event_types` | int | distinct event types seen |
| `totals.prs_*` | int | sums of `gold.pr_flow` (see pr_flow.json for the definitions) |
| `by_event_type[]` | object[] | one entry per event type, most frequent first; `share` is the type's share of all events |
| `by_day[]` | object[] | one entry per day, ascending; `top_event_type` is the most frequent type that day |

## daily_activity.json

`gold.daily_activity` as is: one row per day, event type and bot flag.

```json
{
  "generated_at": "2026-12-24T17:38:16Z",
  "rows": [
    {
      "day": "2025-09-10",
      "event_type": "CommitCommentEvent",
      "is_bot": false,
      "events": 95,
      "distinct_actors": 65,
      "distinct_repos": 64
    },
    {
      "day": "2025-09-10",
      "event_type": "CommitCommentEvent",
      "is_bot": true,
      "events": 183,
      "distinct_actors": 10,
      "distinct_repos": 90
    }
  ]
}
```

In the real file: `rows` has 57 items.

| Key | Type | Meaning |
|---|---|---|
| `rows[].event_type` | string | GitHub event type, for example `PushEvent` |
| `rows[].is_bot` | bool | events of bot accounts (`true`) or of everyone else (`false`) |
| `rows[].events` | int | events |
| `rows[].distinct_actors` | int | distinct `actor_id` (exact) |
| `rows[].distinct_repos` | int | distinct `repo_id` (exact) |

Sorted by `day`, `event_type`, `is_bot`. Distinct counts cannot be summed across
rows: an actor active in two event types is counted in both.

## hourly_heatmap.json

`gold.hourly_heatmap` as is: one row per day and hour that has events.

```json
{
  "generated_at": "2026-12-24T17:38:16Z",
  "rows": [
    {
      "day": "2025-09-10",
      "hour_utc": 15,
      "events": 166286
    },
    {
      "day": "2025-09-10",
      "hour_utc": 16,
      "events": 165018
    }
  ]
}
```

In the real file: `rows` has 26 items.

`hour_utc` is 0 to 23. An hour with no event has no row (the demo sample only
loads hours 15 and 16 of 2025-09-10). Sorted by `day`, `hour_utc`.

## top_repos.json

`gold.top_repos_daily` keeps the 200 repositories that gained the most stars
each day. This file is a cut of it for display; the full table is in
`parquet/top_repos_daily.parquet`.

```json
{
  "generated_at": "2026-12-24T17:38:16Z",
  "per_day_limit": 20,
  "window_limit": 50,
  "window": [
    {
      "repo_name": "juspay/hyperswitch",
      "stars": 133,
      "forks": 3,
      "prs_opened": 0,
      "pushes": 7,
      "days_in_top": 1
    },
    {
      "repo_name": "pathwaycom/pathway",
      "stars": 130,
      "forks": 8,
      "prs_opened": 0,
      "pushes": 0,
      "days_in_top": 1
    }
  ],
  "by_day": {
    "2025-09-10": [
      {
        "rank": 1,
        "repo_name": "juspay/hyperswitch",
        "stars": 133,
        "forks": 3,
        "prs_opened": 0,
        "pushes": 7
      },
      {
        "rank": 2,
        "repo_name": "pathwaycom/pathway",
        "stars": 130,
        "forks": 8,
        "prs_opened": 0,
        "pushes": 0
      }
    ]
  }
}
```

In the real file: `window` has 50 items; `by_day` has 2 days; `by_day.2025-09-10` has 20 items.

| Key | Type | Meaning |
|---|---|---|
| `per_day_limit` | int | how many repositories `by_day` keeps per day (20) |
| `window_limit` | int | how many repositories `window` keeps (50) |
| `window[]` | object[] | repositories ranked by stars gained over all days present; sums run over the days where the repository was in the daily top 200 |
| `window[].days_in_top` | int | number of days the repository was in the daily top 200 |
| `by_day` | object | day to the top repositories of that day, in rank order |
| `*.stars` | int | `WatchEvent` count (a star) |
| `*.forks` | int | `ForkEvent` count |
| `*.prs_opened` | int | `PullRequestEvent` with action `opened` |
| `*.pushes` | int | `PushEvent` count (always 0 after October 2025: the source no longer carries pushes) |
| `by_day.*[].rank` | int | 1 is the most starred; ties are broken by `repo_name` ascending |

## pr_flow.json

```json
{
  "generated_at": "2026-12-24T17:38:16Z",
  "definitions": {
    "prs_opened": "PullRequestEvent with action opened",
    "prs_closed": "pull requests closed without being merged",
    "prs_merged": "pull requests merged",
    "merge_rate": "prs_merged / (prs_merged + prs_closed)"
  },
  "totals": [
    {
      "is_bot": false,
      "prs_opened": 20178,
      "prs_closed": 2163,
      "prs_merged": 18246,
      "merge_rate": 0.894
    },
    {
      "is_bot": true,
      "prs_opened": 7607,
      "prs_closed": 1223,
      "prs_merged": 4291,
      "merge_rate": 0.7782
    }
  ],
  "rows": [
    {
      "day": "2025-09-10",
      "is_bot": false,
      "prs_opened": 8348,
      "prs_closed": 1754,
      "prs_merged": 7609
    },
    {
      "day": "2025-09-10",
      "is_bot": true,
      "prs_opened": 4199,
      "prs_closed": 767,
      "prs_merged": 2524
    }
  ]
}
```

In the real file: `rows` has 4 items.

| Key | Type | Meaning |
|---|---|---|
| `definitions` | object | the wording to show next to the numbers |
| `totals[]` | object[] | one entry per `is_bot` value over all days, with `merge_rate = prs_merged / (prs_merged + prs_closed)` (`null` when the denominator is 0) |
| `rows[]` | object[] | `gold.pr_flow` as is, sorted by `day`, `is_bot` |

`prs_closed` counts pull requests closed without being merged. A merge is
either `action = closed` with `pull_request.merged = true` (payloads until
autumn 2025) or `action = merged` (payloads seen in December 2026). Known gap:
files of November 2025 carry neither, so merges cannot be told from plain
closes for that period; they would all count as `prs_closed`.

## source_health.json

The pipeline measures the decay of its own source. Each sampled hour is one
HTTP HEAD request for the hourly file: its size, without downloading it.

`completeness_ratio = file_bytes / baseline_bytes(hour of day)`, where the
baseline is the median size of the files of the same hour of day between
2025-01-01 and 2025-09-30, when the feed was healthy. An hour of day has a
baseline only when at least 30 healthy files were sampled for it. A file the
source does not have counts as 0 bytes (`is_missing = true`, ratio 0).

```json
{
  "generated_at": "2026-12-24T17:38:16Z",
  "formula": "completeness_ratio = file_bytes / baseline_bytes(hour of day)",
  "baseline": {
    "definition": "median file size per hour of day over the period, files that existed",
    "period": {
      "start": "2025-01-01",
      "end": "2025-09-30"
    },
    "min_samples": 30,
    "by_hour": [
      {
        "hour_utc": 15,
        "baseline_bytes": 96373591,
        "samples": 273
      }
    ]
  },
  "warn_below_ratio": 0.8,
  "sample_hour_utc": 15,
  "summary": {
    "hours_sampled": 1088,
    "hours_missing": 0,
    "first_hour": "2024-01-01T15:00:00Z",
    "last_hour": "2026-12-23T15:00:00Z",
    "latest_ratio": 0.0476,
    "latest_file_bytes": 4588445,
    "hours_in_table": 1112
  },
  "series": [
    {
      "hour": "2024-01-01T15:00:00Z",
      "file_bytes": 83156149,
      "is_missing": false,
      "completeness_ratio": 0.8629
    },
    {
      "hour": "2024-01-02T15:00:00Z",
      "file_bytes": 107171829,
      "is_missing": false,
      "completeness_ratio": 1.112
    }
  ],
  "monthly": [
    {
      "month": "2024-01",
      "hours_sampled": 31,
      "hours_missing": 0,
      "median_file_bytes": 120287088,
      "median_ratio": 1.2481,
      "min_ratio": 0.6246
    },
    {
      "month": "2024-02",
      "hours_sampled": 29,
      "hours_missing": 0,
      "median_file_bytes": 131789641,
      "median_ratio": 1.3675,
      "min_ratio": 0.6974
    }
  ],
  "ingested_days": [
    {
      "day": "2025-09-10",
      "hours": 2,
      "file_bytes": 187952543,
      "events": 331304,
      "events_per_hour": 165652,
      "gz_bytes_per_event": 567.3,
      "hours_with_baseline": 1,
      "completeness_ratio": 0.9933
    },
    {
      "day": "2026-12-21",
      "hours": 24,
      "file_bytes": 123381333,
      "events": 124832,
      "events_per_hour": 5201,
      "gz_bytes_per_event": 988.4,
      "hours_with_baseline": 1,
      "completeness_ratio": 0.0558
    }
  ],
  "ingested": [
    {
      "hour": "2025-09-10T15:00:00Z",
      "file_bytes": 95732192,
      "events": 166286,
      "baseline_bytes": 96373591,
      "completeness_ratio": 0.9933,
      "gz_bytes_per_event": 575.7
    },
    {
      "hour": "2025-09-10T16:00:00Z",
      "file_bytes": 92220351,
      "events": 165018,
      "baseline_bytes": null,
      "completeness_ratio": null,
      "gz_bytes_per_event": 558.9
    }
  ]
}
```

In the real file: `series` has 1088 items; `monthly` has 36 items; `ingested` has 26 items.

| Key | Type | Meaning |
|---|---|---|
| `baseline.by_hour[]` | object[] | hours of day that have a baseline, with the number of files behind the median. Default sampling covers 15h UTC only; another hour of day appears once the loaded days give it 30 files inside the baseline period (all 24 hours in the exports of 2026-12-25) |
| `warn_below_ratio` | number | threshold of the `completeness_vs_baseline` check (0.8) |
| `sample_hour_utc` | int | the hour of day sampled every day (15) |
| `summary` | object | about the daily series at the sample hour: number of hours, how many are missing, first, last, and the ratio and size of the latest one. `hours_in_table` counts every row of `gold.source_health`, other hours included |
| `series[]` | object[] | one point per day at the sample hour since 2024-01-01, ascending: the long term curve |
| `monthly[]` | object[] | the same series by month: `median_file_bytes`, `median_ratio`, `min_ratio` |
| `ingested_days[]` | object[] | days the pipeline loaded: hours, compressed bytes, events, events per hour, compressed bytes per event, and the day's ratio over the hours that have a baseline (`hours_with_baseline` says how many) |
| `ingested[]` | object[] | hours the pipeline loaded, with their event count. `baseline_bytes` and `completeness_ratio` are `null` for hours of day without a baseline |

## pipeline.json

Recent runs and the state of the storage. This file is also rewritten by the
`retention` task, the last one, so it includes the run that produced it.

```json
{
  "generated_at": "2026-12-24T17:38:20Z",
  "storage": {
    "budget_bytes": 8000000000,
    "used_bytes": 39666008,
    "used_ratio": 0.005,
    "bronze_bytes": 0,
    "warehouse_bytes": 39666008,
    "tables": [
      {
        "table": "gold.daily_activity",
        "rows": 57,
        "data_files": 2,
        "data_bytes": 4803,
        "snapshots": 5
      },
      {
        "table": "gold.hourly_heatmap",
        "rows": 26,
        "data_files": 2,
        "data_bytes": 2017,
        "snapshots": 5
      }
    ]
  },
  "dq_summary": {
    "results": 65,
    "passed": 62,
    "failed_critical": 0,
    "failed_warning": 3
  },
  "runs": [
    {
      "run_id": "manual__2026-12-24T17:37:39.027108+00:00",
      "day": "2026-12-21",
      "started_at": "2026-12-24T17:37:42Z",
      "finished_at": "2026-12-24T17:38:18Z",
      "task_seconds": 33.606,
      "status": "success",
      "tasks_recorded": 8,
      "tasks": [
        {
          "task": "discover",
          "started_at": "2026-12-24T17:37:42Z",
          "duration_s": 12.061,
          "rows_in": 24,
          "rows_out": 24,
          "status": "success",
          "metrics": {
            "source_hours_probed": 2,
            "bytes_available": 123381333,
            "hours_available": 24,
            "hours_requested": 24
          },
          "error": null
        },
        {
          "task": "ingest_bronze",
          "started_at": "2026-12-24T17:37:55Z",
          "duration_s": 4.538,
          "rows_in": 24,
          "rows_out": 124834,
          "status": "success",
          "metrics": {
            "files_complete": 24,
            "already_in_bronze": 0,
            "bytes": 123381333,
            "restored_from_local": 24,
            "lines": 124834,
            "files_missing": 0,
            "downloaded": 0
          },
          "error": null
        }
      ],
      "dq": [
        {
          "check_name": "completeness_vs_baseline",
          "severity": "warning",
          "passed": false,
          "observed": 0.0558,
          "expected": 0.8,
          "comparison": "gte",
          "details": {
            "baseline_bytes": 96373591,
            "file_bytes": 5381351,
            "formula": "sum(file_bytes) / sum(median bytes of the same hours, 2025-01 to 2025-09)",
            "hours_compared": [
              15
            ]
          }
        },
        {
          "check_name": "event_id_unique",
          "severity": "critical",
          "passed": true,
          "observed": 0.0,
          "expected": 0.0,
          "comparison": "eq",
          "details": {
            "distinct_event_ids": 124832,
            "silver_rows": 124832
          }
        }
      ]
    }
  ]
}
```

In the real file: `storage.tables` has 11 items; `runs` has 5 items; `runs[].tasks` has 8 items; `runs[].dq` has 13 items.

| Key | Type | Meaning |
|---|---|---|
| `storage.budget_bytes` | int | `STRATA_STORAGE_BUDGET_GB` in bytes (decimal: 8 GB is 8,000,000,000) |
| `storage.used_bytes` | int | bytes actually stored: `bronze_bytes + warehouse_bytes`. Includes Iceberg metadata and data files still referenced by snapshots that have not expired |
| `storage.used_ratio` | number | `used_bytes / budget_bytes` |
| `storage.tables[]` | object[] | per Iceberg table, from its metadata: live `rows`, `data_files`, `data_bytes`, and number of `snapshots` |
| `dq_summary` | object | all check results recorded so far: `results`, `passed`, `failed_critical`, `failed_warning` |
| `runs[]` | object[] | the 30 most recent runs, newest first |
| `runs[].run_id` | string | Airflow run id, or `<prefix>_<day>__<timestamp>` for CLI runs |
| `runs[].day` | string | the UTC day the run loaded |
| `runs[].task_seconds` | number | sum of the task durations (not the wall time of the run) |
| `runs[].status` | string | `success` when every recorded task succeeded, else `failed` |
| `runs[].tasks[]` | object[] | in execution order: `task`, `started_at`, `duration_s`, `rows_in`, `rows_out`, `status`, `metrics` (string to integer), `error` (`null` on success) |
| `runs[].dq[]` | object[] | checks of the run: `check_name`, `severity` (`critical` or `warning`), `passed`, `observed`, `expected`, `comparison` (`eq`, `gte` or `lte`), `details` (object, depends on the check) |

A failed `critical` check fails its task and stops the run. A failed `warning`
is recorded and the run goes on: this is what `completeness_vs_baseline` does
on 2026 data.

`rows_in` and `rows_out` per task:

| Task | `rows_in` | `rows_out` |
|---|---|---|
| `discover` | hours requested | hours the source has |
| `ingest_bronze` | hours requested | lines in the files landed |
| `bronze_to_silver` | lines read | rows written to `silver.events` |
| `dq_silver`, `dq_gold` | checks run | checks run |
| `build_gold` | silver rows of the day | rows written to the gold tables, `gold.source_health` included |
| `export_serving` | `null` | files written |
| `retention` | `null` | `null` (see `metrics`) |

Checks that can appear in `runs[].dq[]`:

| Check | Severity | Passes when |
|---|---|---|
| `reconciliation` | critical | bronze lines = silver rows + quarantine rows + duplicates removed |
| `event_id_unique` | critical | no `event_id` appears twice in the day |
| `required_not_null` | critical | no null in the required columns |
| `known_event_types` | warning | every `type` is one of the 16 documented types |
| `quarantine_rate` | warning | quarantined lines / lines read is at most 0.001 |
| `hours_present` | warning | every requested hour exists at the source |
| `freshness` | warning | the last event is at most 15 minutes before the end of the last hourly file |
| `completeness_vs_baseline` | warning | bytes published / baseline bytes of the same hours is at least 0.8 |
| `daily_activity_matches_silver` | critical | `sum(events)` of the gold table = silver rows |
| `hourly_heatmap_matches_silver` | critical | same for the heatmap |
| `pr_flow_matches_silver` | critical | opened + closed + merged = pull request transitions in silver |
| `top_repos_rank_valid` | critical | ranks are 1..n without gap or duplicate, at most 200 |
| `duckdb_crosscheck` | critical | DuckDB reads the Iceberg tables and gets the same counts as Spark |

## parquet/

One file per table, zstd compressed. Dates are `date32`, timestamps are
microseconds with a UTC zone.

| File | Rows (demo) | Rows (2026-12-25) | Columns |
|---|---|---|---|
| `daily_activity.parquet` | 57 | 896 | `day` date32, `event_type` string, `is_bot` bool, `events` int64, `distinct_actors` int64, `distinct_repos` int64 |
| `days.parquet` | 2 | 32 | `day` date32, `hours_ingested` int32, `hours_missing` int32, `bronze_files_retained` int32, `bronze_bytes` int64, `bronze_lines` int64, `silver_rows` int64, `silver_bytes` int64, `quarantine_rows` int64, `duplicates_removed` int64, `gold_events` int64 |
| `dq_results.parquet` | 65 | 533 | `run_id` string, `day` date32, `check_name` string, `severity` string, `passed` bool, `observed` double, `expected` double, `comparison` string, `details` string, `checked_at` timestamp |
| `hourly_heatmap.parquet` | 26 | 746 | `day` date32, `hour_utc` int32, `events` int64 |
| `pipeline_runs.parquet` | 40 | 321 | `run_id` string, `day` date32, `task` string, `started_at` timestamp, `finished_at` timestamp, `duration_s` double, `rows_in` int64, `rows_out` int64, `status` string, `metrics` map, `error` string |
| `pr_flow.parquet` | 4 | 64 | `day` date32, `is_bot` bool, `prs_opened` int64, `prs_closed` int64, `prs_merged` int64 |
| `source_health.parquet` | 1,112 | 1,804 | `hour_ts` timestamp, `file_bytes` int64, `is_missing` bool, `events` int64, `baseline_bytes` int64, `completeness_ratio` double |
| `storage.parquet` | 13 | 13 | `kind` string, `name` string, `rows` int64, `data_files` int32, `bytes` int64, `snapshots` int32 |
| `top_repos_daily.parquet` | 400 | 6,400 | `day` date32, `repo_name` string, `stars` int64, `forks` int64, `prs_opened` int64, `pushes` int64, `rank` int32 |

`days.parquet` is the per day reconciliation behind `meta.json`.
`storage.parquet` has one row per Iceberg table (`kind = table`) and one per
physical area of the bucket (`kind = physical`, `name` is `bronze` or
`warehouse`). `dq_results.details` is a JSON string. `pipeline_runs.metrics` is
a map from string to integer.
