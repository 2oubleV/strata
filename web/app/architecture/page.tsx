import type { Metadata } from "next";

import { PipelineDiagram } from "@/components/architecture/PipelineDiagram";
import { PageHeader, Panel, Section, SourceLine, SubHeading } from "@/components/ui/Page";
import { Note, StatusIcon } from "@/components/ui/Status";
import { getDataset } from "@/lib/data";
import { referenceCoverage, sum } from "@/lib/derive";
import {
  bytes,
  dayLabel,
  dayRangeLabel,
  decimal,
  instantLabel,
  int,
  isWeekend,
  megabytes,
  monthLabel,
  percentAuto,
  percentRecorded,
  percentTick,
  plural,
  seconds,
} from "@/lib/format";
import { checkRatio } from "@/lib/ratios";
import packageJson from "@/package.json";

export const metadata: Metadata = {
  title: "Architecture",
  description:
    "How the Strata lakehouse is built: the pipeline from GH Archive to the exports, what has run and what never has, the decisions and their reasons, the measured numbers, the limits, and what changes at 100 times the volume.",
};

// Recorded in docs/DECISIONS.md on 2026-12-24 (sections 6.5 and 6.6): the
// demo sample, and the estimate made for the reference window before it was
// loaded. Measurements of one machine on one day, quoted, not recomputed here.
const RECORDED = {
  on: "2026-12-24",
  machine: "macOS arm64, 11 cores, 18 GB; Spark 4.1.4 on the host, local[4], 3 GB driver",
  windowBytes: 59_843_100_820,
  windowFiles: 720,
  windowDays: 30,
  gzBytesPerEvent: 567.3,
  silverBytesPerEvent: 32.78,
  downloadMbPerSecond: [6.5, 9.1] as const,
  silverMbPerSecond: [33.3, 59.7] as const,
  tempBytesPerLine: 266,
};

// The backfill of the reference window, run once on 2026-12-25 and recorded
// in docs/DECISIONS.md section 6.6. Quoted, not recomputed here. Rows and
// bytes are those of meta.json for the 30 days; task times are sums over the
// successful run of each day in ops.pipeline_runs.
const BACKFILL = {
  on: "2026-12-25",
  days: 30,
  files: 720,
  bronzeLines: 110_785_484,
  bronzeBytes: 59_843_100_820,
  silverRows: 110_785_456,
  silverBytes: 3_939_755_129,
  duplicates: 28,
  eventsPerDay: [3_457_207, 3_823_371] as const,
  // The whole lake at the end: the window and the two days of the demo.
  lakeDays: 32,
  storedBytes: 4_799_208_516,
  // Of which: the 32 current files of silver.events, and six earlier versions
  // of the three days loaded more than once, kept by snapshots for 24 hours
  // (the bucket listed on 2026-12-25).
  silverCurrentBytes: 3_955_412_542,
  silverEarlierBytes: 816_070_322,
  // Seconds inside the eight tasks, and inside the two heaviest ones.
  taskSeconds: 8_100.6,
  ingestSeconds: 5_363.8,
  silverSeconds: 1_434.5,
  // Seconds per day as the command timed them, Spark session start included.
  commandSeconds: 8_347.7,
  taskRuns: 281,
  failedTaskRuns: 6,
};

// From .github/workflows/daily.yml (cron "15 5 * * *").
const CRON = "05:15 UTC daily";

const NBSP = "\u00a0";

function duration(totalSeconds: number): string {
  const minutes = Math.round(totalSeconds / 60);
  if (minutes < 60) return `${minutes}${NBSP}min`;
  const hours = Math.floor(minutes / 60);
  const rest = minutes - hours * 60;
  return `${hours}${NBSP}h${NBSP}${String(rest).padStart(2, "0")}`;
}

function gigabytes(value: number, digits = 1): string {
  return `${decimal(value / 1_000_000_000, digits)}${NBSP}GB`;
}

function rangeText(values: number[], format: (value: number) => string): string {
  if (values.length === 0) return "not known";
  const low = Math.min(...values);
  const high = Math.max(...values);
  return format(low) === format(high) ? format(low) : `${format(low)} to ${format(high)}`;
}

type Decision = { title: string; reason: string; ref: string };

const DECISION_GROUPS: { heading: string; items: Decision[] }[] = [
  {
    heading: "Correctness",
    items: [
      {
        title: "A rerun replaces the day, it never appends",
        reason:
          "A silver day is written with an Iceberg overwrite of that day, the daily gold tables and the quarantine with an overwrite of their partition, the manifest and the probes with MERGE INTO. After a second and a third run, every data table has the same row count and, load timestamps aside, the same content hash: quarantined_at, downloaded_at, updated_at and probed_at record when a run wrote a row, and change on every run.",
        ref: "D8, section 6.4",
      },
      {
        title: "Every line is accounted for, from three independent counts",
        reason:
          "Bronze lines are counted in Python when a file is downloaded, silver and quarantine rows are read back from the tables, duplicates are counted by Spark. The reconciliation check compares them, and it is critical: a mismatch stops the run.",
        ref: "D10",
      },
      {
        title: "An explicit, narrow schema over three payload generations",
        reason:
          "The schema declares only the JSON fields the pipeline uses, so the parser skips the payload gold does not need. Real files showed three shapes of events, not the two the specification expected (2025-09, 2025-11, 2026-12). All three are read.",
        ref: "D6",
      },
      {
        title: "Deduplication does not depend on scheduling",
        reason:
          "The surviving row of a duplicated event id is chosen by a fixed order: creation time, source file, then a hash of the row. Two runs keep the same row.",
        ref: "D9",
      },
      {
        title: "A second engine has to agree",
        reason:
          "DuckDB reads the Iceberg tables directly, from their current metadata file, and compares 11 values per day with what Spark counted: rows, distinct ids and bot rows of silver, rows and totals of the four daily gold tables. The check is critical.",
        ref: "D17",
      },
    ],
  },
  {
    heading: "Source health",
    items: [
      {
        title: "The baseline is per hour of day, and needs 30 files",
        reason:
          "Activity has a strong daily cycle, so a file is compared with the median of the same hour. The minimum of 30 files was added during the build: an hour probed once would otherwise get a baseline of one file and a meaningless ratio of 1.0. Without a baseline the ratio is null, not a guess.",
        ref: "D12",
      },
      {
        title: "Completeness is a warning, not a gate",
        reason:
          "A day that is small because the source shrank is still a true day. The check records the ratio and lets the run finish, where a critical check would refuse to load exactly the data that shows the collapse.",
        ref: "D14",
      },
      {
        title: "The first task also keeps the source sample current",
        reason:
          "discover refreshes the daily sample of file sizes, so the DAG maintains gold.source_health without a ninth task. An hour is final once it was probed at an age of 3 days: the first run issued about 1,100 HEAD requests (36 s measured), later runs two or three.",
        ref: "D12, D13",
      },
    ],
  },
  {
    heading: "Operations and storage",
    items: [
      {
        title: "One implementation, two entry points",
        reason:
          "The DAG tasks call the same eight functions as the command line, in process. A test asserts that the order used by the CLI is the DAG's task order.",
        ref: "D2",
      },
      {
        title: "No scheduler to keep alive",
        reason:
          "airflow dags test runs the whole DAG in one process with a SQLite metadata database: no scheduler, no API server, no executor. It exits with status 1 when a task fails, so a failed critical check fails the job that launched it, and task retries are real.",
        ref: "section 4",
      },
      {
        title: "Spark reads a verified local copy of the raw files",
        reason:
          "The object store keeps the durable bronze copy. Reading it from Spark would need hadoop-aws and a second AWS SDK bundle, several hundred MB, for no benefit in local mode. The Iceberg tables do live in the object store.",
        ref: "D1",
      },
      {
        title: "The budget counts the bytes really stored",
        reason:
          "Bronze plus warehouse, with Iceberg metadata and snapshots that have not expired, not the live size of the tables. Over budget, retention drops the oldest silver days and expires their snapshots at once so the files are really removed. It never drops the newest day and never touches gold.",
        ref: "D15",
      },
      {
        title: "Raw files are purged only when the day is safe",
        reason:
          "The latest result of every critical check of the day must have passed, and the reconciliation must exist. A test tampers with silver and verifies that the gate raises and that the raw files are kept.",
        ref: "D16",
      },
      {
        title: "Everything downloaded is pinned",
        reason:
          "The two Iceberg jars are fetched with a pinned SHA-256 instead of being resolved at run time. The MinIO image is pinned by digest, because the community images were withdrawn in late 2025. The REST catalog is the Iceberg project's reference fixture.",
        ref: "D3, D4, D5",
      },
    ],
  },
];

const VERSIONS: { component: string; version: string; why: string }[] = [
  { component: "PySpark", version: "4.1.4", why: "newest Spark line that has an Iceberg runtime" },
  { component: "Apache Iceberg", version: "1.12.0", why: "ships runtimes for Spark 3.5, 4.0 and 4.1" },
  { component: "Apache Airflow", version: "3.4.1", why: "current Airflow 3 release" },
  { component: "DuckDB", version: "2.0.1", why: "serving and cross-check engine, extensions iceberg and httpfs" },
  { component: "Python", version: "3.12", why: "managed by uv, dependencies locked" },
  { component: "pyarrow", version: "27.0.0", why: "object store access and Parquet exports" },
  { component: "Iceberg REST catalog", version: "1.10.1", why: "reference REST fixture, newest release tag" },
  { component: "MinIO", version: "pinned by digest", why: "Chainguard build, see the decisions above" },
];

const LIMITS: { title: string; text: string }[] = [
  {
    title: "November 2025 pull requests",
    text: "In the payload shape of that period a merge cannot be told from a plain close: the merged flag and the merged action are both absent.",
  },
  {
    title: "Bot detection is a list",
    text: "A login ending with [bot], or one of 17 automation accounts found by profiling one real hour. Automation outside that list counts as people.",
  },
  {
    title: "One writer at a time",
    text: "The local catalog and the Airflow metadata database are SQLite files. Two pipeline processes must not run against the local stack at the same time.",
  },
  {
    title: "Orphan files are not cleaned",
    text: "remove_orphan_files is not called. Files left behind by a crashed write would stay in the bucket and count against the budget.",
  },
  {
    title: "Silver is not sorted",
    text: "No sort order is set on silver.events, and sorting within a day was not tried. The bytes per event measured here are without that tuning.",
  },
  {
    title: "The JSON parser is lenient",
    text: "Spark accepts a valid object followed by trailing garbage, and duplicate keys. Those lines are parsed instead of quarantined.",
  },
  {
    title: "A pinned image can disappear",
    text: "The MinIO digest may stop being pullable one day. Any S3 compatible server would do: only the endpoint matters to the pipeline.",
  },
  {
    title: "The Airflow UI was checked from the outside only",
    text: "The optional container starts within its memory limit and its health endpoint answers. Nobody logged in to look at the pages.",
  },
  {
    title: "Peak disk and memory of a full day are not known",
    text: "They were not measured during the backfill. What is known: 30 days of 3.46 to 3.82 million events each went through with the 3 GB driver.",
  },
  {
    title: "The public site was checked in one browser engine",
    text: "Headless Chromium, at 375 and 1440 px, light and dark. Firefox, Safari and a touch device were not tried.",
  },
];


export default async function ArchitecturePage() {
  const { meta, pipeline, sourceHealth } = await getDataset();
  const { storage, runs } = pipeline;
  const latest = runs[0] ?? null;
  const counts = meta.row_counts;

  const tableNames = storage.tables.map((table) => table.table);
  const goldTables = tableNames.filter((name) => name.startsWith("gold.")).length;
  const opsTables = tableNames.filter((name) => name.startsWith("ops.")).length;
  const exportTask = latest?.tasks.find((task) => task.task === "export_serving");
  const jsonFiles = exportTask?.metrics?.json_files ?? 8;
  const parquetFiles = exportTask?.metrics?.parquet_files ?? 0;
  const goldRows = sum(Object.values(counts.gold));
  const hourlyFiles = sum(meta.days.map((day) => day.hours_ingested));

  const reference = referenceCoverage(meta);
  const windowLabel = dayRangeLabel(meta.reference_window.start, meta.reference_window.end);
  const backfillDone = reference.total > 0 && reference.loaded >= reference.total;

  // Live figures, computed from the exports of this build.
  const silverPerEvent = meta.days.filter((day) => day.silver_rows > 0).map((day) => day.silver_bytes / day.silver_rows);
  const bronzeBytes = sum(meta.days.map((day) => day.bronze_bytes));
  const silverBytes = sum(meta.days.map((day) => day.silver_bytes));
  const gzPerEvent = sourceHealth.ingested_days
    .map((day) => day.gz_bytes_per_event)
    .filter((value): value is number => value !== null);
  // The most recent warning that failed, with the day its run loaded.
  const warnedRun = runs.find((run) => run.dq.some((check) => !check.passed && check.severity === "warning"));
  const failedWarning = warnedRun?.dq.find((check) => !check.passed && check.severity === "warning");
  const failedRatio = failedWarning ? checkRatio(failedWarning) : null;

  // What the baseline of this build rests on, and which loaded days of the
  // baseline period sit under the threshold.
  const { baseline, sample_hour_utc: sampleHour, warn_below_ratio: threshold } = sourceHealth;
  const sampleBaseline = baseline.by_hour.find((hour) => hour.hour_utc === sampleHour);
  const otherBaselines = baseline.by_hour.filter((hour) => hour.hour_utc !== sampleHour);
  const otherSamples = otherBaselines.map((hour) => hour.samples);
  const lowInPeriod = sourceHealth.ingested_days.filter(
    (day) =>
      day.day >= baseline.period.start &&
      day.day <= baseline.period.end &&
      day.hours === 24 &&
      day.completeness_ratio !== null &&
      day.completeness_ratio < threshold,
  );
  const lowWeekend = lowInPeriod.filter((day) => isWeekend(day.day));
  const lowRatios = lowInPeriod.map((day) => day.completeness_ratio as number);

  // The drop of June 2025, inside the baseline period (docs/DECISIONS.md
  // section 5), with the figures of this build.
  const beforeBreak = sourceHealth.monthly.find((month) => month.month === "2025-05" && month.median_file_bytes !== null);
  const afterBreak = sourceHealth.monthly.find((month) => month.month === "2025-06" && month.median_file_bytes !== null);
  const earlierMedians = sourceHealth.monthly
    .filter((month) => month.month <= "2025-05")
    .map((month) => month.median_ratio)
    .filter((value): value is number => value !== null);

  const limits: { title: string; text: string }[] = [
    otherBaselines.length === 0
      ? {
          title: "One hour of day has a baseline",
          text: `Only the ${sampleHour}h UTC file is sampled every day, so a day's completeness compares one file with one baseline. Sampling every hour of the whole period exists as a flag and was not run.`,
        }
      : {
          title: "Most baselines rest on the loaded days themselves",
          text: `The ${sampleHour}h UTC baseline is the median of ${int(sampleBaseline?.samples ?? 0)} files, one a day over the baseline period. The ${plural(otherBaselines.length, "other hour")} of day got a baseline only because loaded days fall inside that period: each is the median of ${rangeText(otherSamples, int)} files, the minimum being ${int(baseline.min_samples)}. For those hours the loaded days of the period are compared with their own median. Sampling every hour of the whole period exists as a flag and was not run.`,
        },
    ...(lowInPeriod.length > 0
      ? [
          {
            title: "A quiet day reads like a damaged one",
            text: `The baseline is a median per hour of day, with no day of the week in it. In this build ${plural(lowInPeriod.length, "full day")} loaded inside the baseline period ${lowInPeriod.length === 1 ? "sits" : "sit"} under the ${percentTick(threshold)} threshold (${rangeText(lowRatios, percentAuto)} of the baseline), ${lowWeekend.length === lowInPeriod.length ? (lowInPeriod.length === 1 ? "a Saturday or a Sunday" : "all of them Saturdays or Sundays") : `${int(lowWeekend.length)} of them Saturdays or Sundays`}. The check cannot tell a weekend from a source that publishes less.`,
          },
        ]
      : []),
    ...(beforeBreak && afterBreak && earlierMedians.length > 0
      ? [
          {
            title: "The baseline period straddles two regimes",
            text: `The median ${sampleHour}h file goes from ${megabytes(beforeBreak.median_file_bytes ?? 0)} in ${monthLabel(beforeBreak.month)} to ${megabytes(afterBreak.median_file_bytes ?? 0)} in ${monthLabel(afterBreak.month)}, inside the baseline period. The months up to ${monthLabel(beforeBreak.month)} therefore sit at ${rangeText(earlierMedians, percentAuto)} of the baseline.`,
          },
        ]
      : []),
    ...LIMITS,
  ];

  // 100 times the reference window, from what the backfill measured.
  const factor = 100;
  const dayBytes = BACKFILL.bronzeBytes / BACKFILL.days;
  const dayEvents = BACKFILL.silverRows / BACKFILL.days;
  const dayLines = BACKFILL.bronzeLines / BACKFILL.days;
  const bigBytes = dayBytes * factor;
  const bigEvents = dayEvents * factor;
  const windowSilverPerEvent = BACKFILL.silverBytes / BACKFILL.silverRows;
  const bigSilver = bigEvents * windowSilverPerEvent;
  const budgetHours = (storage.budget_bytes / bigSilver) * 24;
  const windowMb = BACKFILL.bronzeBytes / 1_000_000;
  const ingestRate = windowMb / BACKFILL.ingestSeconds;
  const silverRate = windowMb / BACKFILL.silverSeconds;

  const scale: { what: string; today: string; then: string; change: string }[] = [
    {
      what: "Volume of a day",
      today: `${decimal(dayEvents / 1_000_000, 1)} million events, ${gigabytes(dayBytes)} compressed`,
      then: `${int(Math.round(bigEvents / 1_000_000))} million events, ${gigabytes(bigBytes, 0)} compressed`,
      change: `The base of everything below: the reference window as it was loaded, divided by its ${BACKFILL.days} days, times 100.`,
    },
    {
      what: "Download",
      today: `${decimal(ingestRate, 1)} MB/s through ingest_bronze over the backfill (${decimal(RECORDED.downloadMbPerSecond[0], 1)} to ${decimal(RECORDED.downloadMbPerSecond[1], 1)} on the demo sample)`,
      then: `${duration((BACKFILL.ingestSeconds / BACKFILL.days) * factor)} for one day at the rate of the backfill`,
      change:
        "One machine on one connection no longer loads a day in a comfortable part of a day. Ingestion has to run next to the object store and in parallel. The rate did not rise between 2 and 8 streams here, so the connection was the limit, not the code.",
    },
    {
      what: "Bronze to silver",
      today: `${decimal(silverRate, 1)} MB/s of compressed input on four cores over the backfill (${decimal(RECORDED.silverMbPerSecond[0], 1)} to ${decimal(RECORDED.silverMbPerSecond[1], 1)} on the benchmark)`,
      then: `${duration((BACKFILL.silverSeconds / BACKFILL.days) * factor)} for one day on the same four cores`,
      change:
        "Still the same Spark job, on a cluster instead of local[4]: the master is already a setting. The decision to read a local copy of the raw files has to be reversed, because a day no longer belongs on one work disk: Spark would read bronze from the object store.",
    },
    {
      what: "Temporary space of the deduplication",
      today: `${int(RECORDED.tempBytesPerLine)} bytes per line read on the benchmark (353 MB for 1.3 million lines)`,
      then: `about ${gigabytes(dayLines * factor * RECORDED.tempBytesPerLine, 0)} of shuffle space for one day`,
      change:
        "Deduplication is a window over the event ids of a whole day. It becomes the largest consumer of temporary disk and has to be planned for. Its peak disk and memory use on a real day were not measured during the backfill.",
    },
    {
      what: "Size of silver",
      today: `${decimal(windowSilverPerEvent, 1)} bytes per event over the window, one Parquet file per day`,
      then: `${gigabytes(bigSilver)} per day, ${gigabytes(bigSilver * BACKFILL.days, 0)} for ${BACKFILL.days} days`,
      change: `The ${bytes(storage.budget_bytes)} budget would hold about ${int(Math.round(budgetHours))} hours of data, so dropping the oldest days stops being a retention policy and storage becomes a real bill. A day needs many files of a target size and a sort order, which is not tuned today.`,
    },
    {
      what: "Catalog and orchestration",
      today: "SQLite behind the REST fixture and behind Airflow, one process, one writer",
      then: "several days loading at once",
      change:
        "A managed REST catalog (the R2 path, which has never run) and an Airflow deployment with a scheduler and a real database, to run days in parallel and to backfill.",
    },
    {
      what: "Checks",
      today: `reconciliation and cross-check read every row of the day (at most ${int(Math.max(0, ...meta.days.map((day) => day.silver_rows)))} rows so far)`,
      then: "the same checks on 100 times the rows",
      change:
        "Their cost grows with the day. Counting distinct ids with a second engine over a day of that size was not measured.",
    },
    {
      what: "Gold, exports and this site",
      today: `${int(goldRows)} gold rows, ${plural(jsonFiles, "JSON file")}`,
      then: "the same grain: one row per day and type, 200 repositories a day",
      change: "Nothing. The aggregates do not grow with the number of events, and the site reads the same files.",
    },
    {
      what: "Source health",
      today: "two or three HEAD requests per run",
      then: "the same",
      change: "Nothing. Probing sizes does not depend on the volume.",
    },
  ];

  const hasRun: { title: string; text: string }[] = [
    {
      title: "The pipeline, locally",
      text: `The demo sample on ${dayLabel(RECORDED.on)}, then the ${BACKFILL.days} days of the reference window (${windowLabel}) on ${dayLabel(BACKFILL.on)}: Spark on the host, the object store and the catalog in Docker. Six task runs failed during the backfill and their days were run again; the detail is under the measured numbers.`,
    },
    {
      title: "The continuous integration workflow",
      text: `ci.yml runs on GitHub Actions at every push. Its first run, on ${dayLabel(BACKFILL.on)}, passed: the pipeline job (setup, lint, tests) took 125 s and the dashboard job (lint, typecheck, unit tests, build) 38 s. Later runs are listed in the repository, not here.`,
    },
    {
      title: "This site, deployed",
      text: "The public site (strata-lakehouse.vercel.app) is built by Vercel from the GitHub repository at every push to the main branch; the build observed took 35 s. STRATA_DATA_URL is not set there, so the pages come from the copy of the exports committed with the code. On that host the four pages were loaded in headless Chromium at 375 and 1440 px, light and dark, with no console message and no horizontal overflow.",
    },
  ];

  const neverRun: { title: string; text: string }[] = [
    {
      title: "Cloudflare R2 and R2 Data Catalog",
      text: "The r2 configuration path follows Cloudflare's PySpark example. There is no account: it was never executed.",
    },
    {
      title: "The daily workflow",
      text: `daily.yml (${CRON}) has never run. It does nothing until the repository variable STRATA_ENABLED is true, and it is written for R2.`,
    },
    {
      title: "Publishing the exports online",
      text: "Writing exports to a public R2 prefix is not implemented. The pipeline writes them to a local directory, and a copy is committed with the code. Reading them from a URL (STRATA_DATA_URL) was tried against a local static server only.",
    },
  ];

  return (
    <>
      <PageHeader
        title="Architecture"
        intro="How the lakehouse is put together, why it is built that way, what was measured, and where it stops."
      />

      <Section id="pipeline" title="From the source to this page">
        <Panel className="p-4 sm:p-5">
          <PipelineDiagram facts={{ goldTables, opsTables, jsonFiles, parquetFiles, cron: CRON }} />
        </Panel>
        <SourceLine className="mt-2">
          <code>docs/SPEC.md</code> section 4 and <code>docs/DECISIONS.md</code>; table and file counts from{" "}
          <code>pipeline.json</code>, {instantLabel(pipeline.generated_at)}
        </SourceLine>

        <div className="mt-8 overflow-x-auto rounded-panel bg-surface ring-1 ring-ring" tabIndex={0} role="region" aria-label="The five stages, in words">
          <table className="data-table">
            <caption className="sr-only">The five stages of the pipeline, what each holds and what writes it</caption>
            <thead>
              <tr>
                <th scope="col">Stage</th>
                <th scope="col">What it holds</th>
                <th scope="col">Written by</th>
                <th scope="col">In this build</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td className="whitespace-nowrap font-medium">GH Archive</td>
                <td className="min-w-[26ch]">One gzip file of JSON lines per UTC hour, public GitHub events</td>
                <td className="min-w-[20ch]">The source: nothing here writes it</td>
                <td className="whitespace-nowrap" data-check="arch.source">
                  {plural(hourlyFiles, "hourly file")} loaded
                </td>
              </tr>
              <tr>
                <td className="whitespace-nowrap font-medium">Bronze</td>
                <td>The raw files as downloaded, and a manifest of every file with its size and line count</td>
                <td>
                  <code>discover</code>, <code>ingest_bronze</code>, with httpx
                </td>
                <td className="whitespace-nowrap" data-check="arch.bronze">
                  {int(counts.bronze_lines)} lines
                </td>
              </tr>
              <tr>
                <td className="whitespace-nowrap font-medium">Silver</td>
                <td>
                  <code>silver.events</code>: typed, deduplicated events partitioned by day.{" "}
                  <code>silver.quarantine</code>: the lines that could not be read, with their raw text
                </td>
                <td>
                  <code>bronze_to_silver</code>, with PySpark
                </td>
                <td className="whitespace-nowrap" data-check="arch.silver">
                  {int(counts.silver_events)} rows, {int(counts.quarantine)} quarantined
                </td>
              </tr>
              <tr>
                <td className="whitespace-nowrap font-medium">Gold</td>
                <td>
                  {plural(goldTables, "aggregate table")} (activity, hours, repositories, pull requests, source health)
                  and {plural(opsTables, "ops table")} (manifest, probes, runs, check results)
                </td>
                <td>
                  <code>build_gold</code>, with Spark SQL
                </td>
                <td className="whitespace-nowrap" data-check="arch.gold">
                  {int(goldRows)} rows in {plural(goldTables, "table")}
                </td>
              </tr>
              <tr>
                <td className="whitespace-nowrap font-medium">Exports</td>
                <td>Compact JSON for this site and Parquet copies of the gold tables</td>
                <td>
                  <code>export_serving</code>, with DuckDB
                </td>
                <td className="whitespace-nowrap" data-check="arch.exports">
                  {plural(jsonFiles, "JSON file")}, {plural(parquetFiles, "Parquet file")}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <SourceLine className="mt-2">
          <code>meta.json</code>, key <code>row_counts</code>; <code>pipeline.json</code>, latest{" "}
          <code>export_serving</code> task
        </SourceLine>
      </Section>

      <Section
        id="serving"
        title="How this site gets its data"
        intro="The pages are rendered ahead of time from eight JSON files. No database, no API, nothing computed in the browser."
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-6 text-body lg:grid-cols-3">
          <div>
            <h3 className="font-semibold">A snapshot, by default</h3>
            <p className="mt-1 text-ink-2">
              Before a build, the files of <code>exports/</code> are copied into the site. The pages of this build were
              rendered from exports generated on {instantLabel(meta.generated_at)}, in the <code>{meta.environment}</code>{" "}
              environment.
            </p>
          </div>
          <div>
            <h3 className="font-semibold">Or a URL</h3>
            <p className="mt-1 text-ink-2">
              When <code>STRATA_DATA_URL</code> is set, the same files are fetched from that address and the pages are
              rendered again at most once an hour. Nothing else changes.
            </p>
          </div>
          <div>
            <h3 className="font-semibold">A contract, checked</h3>
            <p className="mt-1 text-ink-2">
              Every file is validated against a schema when it is loaded. If the pipeline changes a key or a type, the
              build fails with the name of the file and of the key, instead of drawing a wrong chart. A percentage is
              divided again from the two counts of the file, so it is rounded once, when it is printed.
            </p>
          </div>
        </div>
      </Section>

      <Section
        id="never-run"
        rule
        title="What has run, and what never has"
        intro="Said plainly, because a diagram makes everything look finished."
      >
        <SubHeading>Has run</SubHeading>
        <ul className="mt-4 grid grid-cols-1 gap-x-10 gap-y-5 lg:grid-cols-2">
          {hasRun.map((item) => (
            <li key={item.title} className="flex max-w-[64ch] items-start gap-2.5 text-body">
              <span className="mt-[3px] shrink-0">
                <StatusIcon kind="good" />
                <span className="sr-only">Has run: </span>
              </span>
              <span>
                <span className="font-semibold">{item.title}.</span> <span className="text-ink-2">{item.text}</span>
              </span>
            </li>
          ))}
        </ul>
        <div className="mt-10">
          <SubHeading>Has never run</SubHeading>
        </div>
        <ul className="mt-4 grid grid-cols-1 gap-x-10 gap-y-5 lg:grid-cols-2">
          {neverRun.map((item) => (
            <li key={item.title} className="flex max-w-[64ch] items-start gap-2.5 text-body">
              <span className="mt-[3px] shrink-0">
                <StatusIcon kind="idle" />
                <span className="sr-only">Never run: </span>
              </span>
              <span>
                <span className="font-semibold">{item.title}.</span> <span className="text-ink-2">{item.text}</span>
              </span>
            </li>
          ))}
        </ul>
        <SourceLine className="mt-4">
          <code>docs/DECISIONS.md</code> sections 2, 6.6 and 8, as recorded on {dayLabel(BACKFILL.on)}
        </SourceLine>
      </Section>

      <Section
        id="decisions"
        title="Decisions, and why"
        intro="The choices that shape the pipeline. Each one points to the entry of docs/DECISIONS.md that records it."
      >
        <div className="space-y-10">
          {DECISION_GROUPS.map((group) => (
            <div key={group.heading}>
              <SubHeading>{group.heading}</SubHeading>
              <dl className="mt-4 grid grid-cols-1 gap-x-10 gap-y-6 lg:grid-cols-2">
                {group.items.map((item) => (
                  <div key={item.title} className="max-w-[64ch] border-t border-hairline pt-3">
                    <dt className="text-body font-semibold">{item.title}</dt>
                    <dd className="m-0 mt-1 text-body text-ink-2">{item.reason}</dd>
                    <dd className="m-0 mt-1 text-caption text-ink-2">
                      <code>docs/DECISIONS.md</code>, {item.ref}
                    </dd>
                  </div>
                ))}
              </dl>
            </div>
          ))}
        </div>
        {failedWarning && warnedRun ? (
          <div className="mt-8">
            <Note kind="warning">
              The warning described above is live in this build: {int(pipeline.dq_summary.failed_warning)} of the{" "}
              {int(pipeline.dq_summary.results)} check results recorded are warnings that failed. The most recent is on
              the run that loaded {dayLabel(warnedRun.day)}: <code>{failedWarning.check_name}</code> observed{" "}
              {failedRatio === null
                ? "no value"
                : failedRatio.fromCounts
                  ? percentAuto(failedRatio.value)
                  : percentRecorded(failedRatio.value)}{" "}
              where at least {failedWarning.expected === null ? "a threshold" : percentTick(failedWarning.expected)} was
              expected, and the run finished.
            </Note>
          </div>
        ) : null}
      </Section>

      <Section
        id="numbers"
        title="Measured numbers"
        intro="Two kinds, kept apart: what this build reads from the exports, and what was measured once and written down."
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-10 lg:grid-cols-2">
          <div>
            <SubHeading>Read from the exports of this build</SubHeading>
            <div className="mt-3 overflow-x-auto rounded-panel bg-surface ring-1 ring-ring">
              <table className="data-table">
                <caption className="sr-only">Figures computed from the exports</caption>
                <thead>
                  <tr>
                    <th scope="col">Measure</th>
                    <th scope="col" className="num">
                      Value
                    </th>
                  </tr>
                </thead>
                <tbody>
                  <tr>
                    <td>Events in silver, over {plural(meta.days.length, "day")}</td>
                    <td className="num" data-check="arch.events">
                      {int(counts.silver_events)}
                    </td>
                  </tr>
                  <tr>
                    <td>Silver bytes per event (Parquet, zstd)</td>
                    <td className="num">{rangeText(silverPerEvent, (value) => decimal(value, 1))}</td>
                  </tr>
                  <tr>
                    <td>Compressed source bytes per event</td>
                    <td className="num">{rangeText(gzPerEvent, (value) => decimal(value, 1))}</td>
                  </tr>
                  <tr>
                    <td>Silver against the raw files it came from</td>
                    <td className="num">
                      {silverBytes > 0 ? `${decimal(bronzeBytes / silverBytes, 1)} times smaller` : "not known"}
                    </td>
                  </tr>
                  <tr>
                    <td>Task time of the latest run{latest ? `, day ${dayLabel(latest.day)}` : ""}</td>
                    <td className="num">{latest ? seconds(latest.task_seconds) : "no run"}</td>
                  </tr>
                  <tr>
                    <td>Check results passed, every recorded run</td>
                    <td className="num">
                      {int(pipeline.dq_summary.passed)} of {int(pipeline.dq_summary.results)}
                    </td>
                  </tr>
                  <tr>
                    <td>Stored, against the {bytes(storage.budget_bytes)} budget</td>
                    <td className="num" data-check="arch.storage">
                      {bytes(storage.used_bytes)} ({percentAuto(storage.used_bytes / storage.budget_bytes)})
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
            <SourceLine className="mt-2">
              <code>meta.json</code>, <code>source_health.json</code>, <code>pipeline.json</code>, generated{" "}
              {instantLabel(meta.generated_at)}
            </SourceLine>
          </div>

          <div>
            <SubHeading>Measured once, on {dayLabel(RECORDED.on)}</SubHeading>
            <div className="mt-3 overflow-x-auto rounded-panel bg-surface ring-1 ring-ring">
              <table className="data-table">
                <caption className="sr-only">Figures recorded in docs/DECISIONS.md</caption>
                <thead>
                  <tr>
                    <th scope="col">Measure</th>
                    <th scope="col" className="num">
                      Value
                    </th>
                  </tr>
                </thead>
                <tbody>
                  <tr>
                    <td>Demo sample end to end, from an empty lake</td>
                    <td className="num">3 min 19 s</td>
                  </tr>
                  <tr>
                    <td>The same, files already downloaded</td>
                    <td className="num">1 min 09 s</td>
                  </tr>
                  <tr>
                    <td>One day through Airflow (2026-12-21)</td>
                    <td className="num">49 s</td>
                  </tr>
                  <tr>
                    <td>Bronze to silver on four cores, compressed input</td>
                    <td className="num">
                      {decimal(RECORDED.silverMbPerSecond[0], 1)} to {decimal(RECORDED.silverMbPerSecond[1], 1)} MB/s
                    </td>
                  </tr>
                  <tr>
                    <td>The same, in lines read</td>
                    <td className="num">58,600 to 105,200 per second</td>
                  </tr>
                  <tr>
                    <td>Peak temporary space of Spark, 1.3 million lines</td>
                    <td className="num">353 MB</td>
                  </tr>
                  <tr>
                    <td>Download, verify and upload to bronze</td>
                    <td className="num">
                      {decimal(RECORDED.downloadMbPerSecond[0], 1)} to {decimal(RECORDED.downloadMbPerSecond[1], 1)} MB/s
                    </td>
                  </tr>
                  <tr>
                    <td>Docker memory in use: MinIO, REST catalog</td>
                    <td className="num">121 MiB, 185 MiB</td>
                  </tr>
                  <tr>
                    <td>Three runs of the same days</td>
                    <td className="num">same counts, same content hash with load timestamps excluded</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <SourceLine className="mt-2">
              <code>docs/DECISIONS.md</code> section 6. {RECORDED.machine}. Other builds were running, so both a cold
              and a warm figure are given.
            </SourceLine>
          </div>
        </div>

        <div className="mt-10">
          <SubHeading>The reference window, {windowLabel}: estimated, then measured</SubHeading>
          <p className="mt-2 max-w-[72ch] text-body text-ink-2">
            The {BACKFILL.days} days were estimated on {dayLabel(RECORDED.on)} from two afternoon hours of one day, then
            loaded on {dayLabel(BACKFILL.on)} by one command against the local stack.{" "}
            {backfillDone
              ? "The exports of this build hold them."
              : `The exports of this build hold ${reference.loaded} of the ${reference.total} days.`}
          </p>
          <div className="mt-3 overflow-x-auto rounded-panel bg-surface ring-1 ring-ring" tabIndex={0} role="region" aria-label="The reference window, estimated then measured">
            <table className="data-table">
              <caption className="sr-only">The 30 day backfill: what was estimated and what was measured</caption>
              <thead>
                <tr>
                  <th scope="col">Quantity</th>
                  <th scope="col" className="num">
                    Estimated
                  </th>
                  <th scope="col" className="num">
                    Measured
                  </th>
                  <th scope="col">How</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td className="min-w-[18ch]">Compressed size of the {int(BACKFILL.files)} hourly files</td>
                  <td className="num">{gigabytes(RECORDED.windowBytes)}</td>
                  <td className="num">{gigabytes(BACKFILL.bronzeBytes)}</td>
                  <td className="min-w-[34ch] text-ink-2">
                    {int(RECORDED.windowFiles)} HEAD requests beforehand; the {int(BACKFILL.bronzeBytes)} bytes written to
                    bronze are their total, to the byte
                  </td>
                </tr>
                <tr>
                  <td>Events</td>
                  <td className="num">
                    about {int(Math.round(RECORDED.windowBytes / RECORDED.gzBytesPerEvent / 1_000_000))} million
                  </td>
                  <td className="num">{int(BACKFILL.silverRows)}</td>
                  <td className="text-ink-2">
                    {int(BACKFILL.bronzeLines)} lines read, {int(BACKFILL.duplicates)} duplicates removed, none
                    quarantined; every day reconciles
                  </td>
                </tr>
                <tr>
                  <td>Silver</td>
                  <td className="num">about 3.5 GB</td>
                  <td className="num">{gigabytes(BACKFILL.silverBytes, 2)}</td>
                  <td className="text-ink-2">
                    {decimal(RECORDED.silverBytesPerEvent, 2)} bytes per event assumed, {decimal(windowSilverPerEvent, 2)}{" "}
                    measured
                  </td>
                </tr>
                <tr>
                  <td>Stored at the end</td>
                  <td className="num">about 3.5 GB, 43%</td>
                  <td className="num">
                    {gigabytes(BACKFILL.storedBytes, 2)}, {percentAuto(BACKFILL.storedBytes / storage.budget_bytes)}
                  </td>
                  <td className="text-ink-2">
                    the whole lake of {BACKFILL.lakeDays} days against the {bytes(storage.budget_bytes)} budget, raw files
                    purged: {gigabytes(BACKFILL.silverCurrentBytes, 2)} of current silver files,{" "}
                    {gigabytes(BACKFILL.silverEarlierBytes, 2)} of earlier versions of the three days loaded more than
                    once, which the snapshots keep for 24 hours, and 28 MB of metadata and small tables
                  </td>
                </tr>
                <tr>
                  <td>Duration</td>
                  <td className="num">2 h 20 to 3 h 50</td>
                  <td className="num">{duration(BACKFILL.taskSeconds)}</td>
                  <td className="text-ink-2">
                    inside the eight tasks, over the successful run of each day; {duration(BACKFILL.commandSeconds)} as the
                    command timed those runs
                  </td>
                </tr>
                <tr>
                  <td>Peak disk on the machine</td>
                  <td className="num">12 to 15 GB</td>
                  <td className="num">not measured</td>
                  <td className="text-ink-2">lake, raw files of the day, local copy, MinIO trash, Spark temp space</td>
                </tr>
                <tr>
                  <td>Peak memory</td>
                  <td className="num">not estimated</td>
                  <td className="num">not measured</td>
                  <td className="text-ink-2">
                    {BACKFILL.days} days of {decimal(BACKFILL.eventsPerDay[0] / 1_000_000, 2)} to{" "}
                    {decimal(BACKFILL.eventsPerDay[1] / 1_000_000, 2)} million events went through with the 3 GB driver
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
          <SourceLine className="mt-2">
            <code>docs/DECISIONS.md</code> section 6.6; <code>meta.json</code> and <code>ops.pipeline_runs</code> as
            exported on {dayLabel(BACKFILL.on)}
          </SourceLine>
          <div className="mt-5 space-y-4">
            <p className="max-w-[72ch] text-body text-ink-2">
              Where the time went: <code>ingest_bronze</code> (download, verify, upload) took{" "}
              {decimal(BACKFILL.ingestSeconds / 60, 1)} of the {int(Math.round(BACKFILL.taskSeconds / 60))} minutes,{" "}
              <code>bronze_to_silver</code> {decimal(BACKFILL.silverSeconds / 60, 1)}. The command started at 02:42 and
              ended at 20:12 local time, which measures nothing: the laptop slept, lid closed, from about 03:55 to
              18:56.
            </p>
            <Note kind="warning">
              Of the {int(BACKFILL.taskRuns)} task runs of the backfill, {int(BACKFILL.failedTaskRuns)} failed, and
              each day concerned was run again by the same command until it reconciled. Three were the DuckDB cross-check
              on {dayLabel("2025-08-14")}: the object store answered HTTP 403 with <code>RequestTimeTooSkewed</code>{" "}
              when DuckDB read the metadata file of a table, after Spark had read and written the same tables in the same
              runs. The laptop was asleep and waking for seconds at a time, and the Docker clock was measured 571 s
              behind the host at one point. Three were a listing of the whole bucket that timed out after 3 seconds,
              the default of the AWS SDK behind pyarrow: once in <code>retention</code> on{" "}
              {dayLabel("2025-08-14")}, twice in <code>export_serving</code> on {dayLabel("2025-08-25")} and{" "}
              {dayLabel("2025-08-26")}. The timeout is now 60 seconds, and the last five days ran without a failure.
            </Note>
          </div>
        </div>
      </Section>

      <Section id="limits" title="Limits" intro="Known gaps and fragile spots, as the build recorded them.">
        <dl className="grid grid-cols-1 gap-x-10 gap-y-5 lg:grid-cols-2">
          {limits.map((item) => (
            <div key={item.title} className="max-w-[64ch]">
              <dt className="text-body font-semibold">{item.title}</dt>
              <dd className="m-0 mt-1 text-body text-ink-2">{item.text}</dd>
            </div>
          ))}
        </dl>
        <SourceLine className="mt-4">
          <code>docs/DECISIONS.md</code> sections 2, 5 and 8; <code>source_health.json</code>, keys{" "}
          <code>baseline.by_hour</code> and <code>ingested</code>
        </SourceLine>
      </Section>

      <Section
        id="scale"
        title={`What changes at ${factor} times the volume`}
        intro="Nothing in this section was run. It is arithmetic on the numbers measured above, followed by what would have to change."
      >
        <div className="overflow-x-auto rounded-panel bg-surface ring-1 ring-ring" tabIndex={0} role="region" aria-label={`What changes at ${factor} times the volume`}>
          <table className="data-table">
            <caption className="sr-only">
              What was measured, the same at {factor} times the volume of the reference window, and the consequence
            </caption>
            <thead>
              <tr>
                <th scope="col">Dimension</th>
                <th scope="col">Measured</th>
                <th scope="col">At {factor} times</th>
                <th scope="col">What changes</th>
              </tr>
            </thead>
            <tbody>
              {scale.map((row) => (
                <tr key={row.what}>
                  <td className="min-w-[14ch] font-medium">{row.what}</td>
                  <td className="min-w-[22ch]">{row.today}</td>
                  <td className="min-w-[22ch]">{row.then}</td>
                  <td className="min-w-[36ch] text-ink-2">{row.change}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <SourceLine className="mt-2">
          Computed from <code>docs/DECISIONS.md</code> sections 6.5 and 6.6: {gigabytes(BACKFILL.bronzeBytes)} compressed
          and {decimal(BACKFILL.silverRows / 1_000_000, 1)} million events over {BACKFILL.days} days,{" "}
          {decimal(windowSilverPerEvent, 2)} silver bytes per event. An extrapolation, not a benchmark.
        </SourceLine>
      </Section>

      <Section id="versions" title="Versions" intro="Pinned after checking that each pair is a supported combination.">
        <div className="grid grid-cols-1 gap-x-10 gap-y-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,330px)]">
          <div>
            <div className="overflow-x-auto rounded-panel bg-surface ring-1 ring-ring">
              <table className="data-table">
                <caption className="sr-only">Versions of the pipeline components</caption>
                <thead>
                  <tr>
                    <th scope="col">Pipeline</th>
                    <th scope="col">Version</th>
                    <th scope="col">Why this one</th>
                  </tr>
                </thead>
                <tbody>
                  {VERSIONS.map((item) => (
                    <tr key={item.component}>
                      <td className="whitespace-nowrap font-medium">{item.component}</td>
                      <td className="whitespace-nowrap">{item.version}</td>
                      <td className="min-w-[28ch] text-ink-2">{item.why}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <SourceLine className="mt-2">
              <code>docs/DECISIONS.md</code> section 1, checked on {dayLabel(RECORDED.on)}
            </SourceLine>
          </div>
          <div>
            <div className="overflow-x-auto rounded-panel bg-surface ring-1 ring-ring">
              <table className="data-table">
                <caption className="sr-only">Versions of this site&apos;s dependencies</caption>
                <thead>
                  <tr>
                    <th scope="col">This site</th>
                    <th scope="col">Version</th>
                  </tr>
                </thead>
                <tbody>
                  {(
                    [
                      ["Next.js", packageJson.dependencies.next],
                      ["React", packageJson.dependencies.react],
                      ["Tailwind CSS", packageJson.devDependencies.tailwindcss],
                      ["TypeScript", packageJson.devDependencies.typescript],
                      ["zod", packageJson.dependencies.zod],
                      ["d3-scale", packageJson.dependencies["d3-scale"]],
                    ] as const
                  ).map(([name, version]) => (
                    <tr key={name}>
                      <td className="font-medium">{name}</td>
                      <td>{version}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <SourceLine className="mt-2">
              <code>web/package.json</code>
            </SourceLine>
          </div>
        </div>
      </Section>
    </>
  );
}
