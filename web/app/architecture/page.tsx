import type { Metadata } from "next";

import { PipelineDiagram } from "@/components/architecture/PipelineDiagram";
import { PageHeader, Panel, Section, SourceLine, SubHeading } from "@/components/ui/Page";
import { Note, Status, StatusIcon } from "@/components/ui/Status";
import { getDataset } from "@/lib/data";
import { referenceCoverage, sum } from "@/lib/derive";
import {
  bytes,
  dayLabel,
  dayRangeLabel,
  decimal,
  instantLabel,
  int,
  percentAuto,
  percentTick,
  plural,
  seconds,
} from "@/lib/format";
import packageJson from "@/package.json";

export const metadata: Metadata = {
  title: "Architecture",
  description:
    "How the Strata lakehouse is built: the pipeline from GH Archive to the exports, the decisions and their reasons, the measured numbers, what has never run, the limits, and what changes at 100 times the volume.",
};

// Recorded in docs/DECISIONS.md on 2026-12-24 (sections 6.5 and 6.6). These
// are measurements of one machine on one day, quoted, not recomputed here.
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
    title: "One hour of day has a baseline",
    text: "The default mode samples the 15h UTC file once a day, so a day's completeness compares one file with one baseline. Sampling every hour exists as a flag and was not run.",
  },
  {
    title: "The baseline period straddles two regimes",
    text: "The median 15h file goes from 129.0 MB in May 2025 to 88.0 MB in June 2025, inside the baseline period. Months before June 2025 therefore sit around 120 to 150% of the baseline.",
  },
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
  const failedWarning = runs.flatMap((run) => run.dq).find((check) => !check.passed && check.severity === "warning");

  // 100 times the reference window, from the recorded measurements.
  const factor = 100;
  const dayBytes = RECORDED.windowBytes / RECORDED.windowDays;
  const dayEvents = dayBytes / RECORDED.gzBytesPerEvent;
  const bigBytes = dayBytes * factor;
  const bigEvents = dayEvents * factor;
  const bigMb = bigBytes / 1_000_000;
  const bigSilver = bigEvents * RECORDED.silverBytesPerEvent;
  const budgetHours = (storage.budget_bytes / bigSilver) * 24;

  const scale: { what: string; today: string; then: string; change: string }[] = [
    {
      what: "Volume of a day",
      today: `${decimal(dayEvents / 1_000_000, 1)} million events, ${gigabytes(dayBytes)} compressed`,
      then: `${int(Math.round(bigEvents / 1_000_000))} million events, ${gigabytes(bigBytes, 0)} compressed`,
      change: "The base of everything below: the reference window divided by its 30 days, times 100.",
    },
    {
      what: "Download",
      today: `${decimal(RECORDED.downloadMbPerSecond[0], 1)} to ${decimal(RECORDED.downloadMbPerSecond[1], 1)} MB/s on this connection`,
      then: `${duration(bigMb / RECORDED.downloadMbPerSecond[1])} to ${duration(bigMb / RECORDED.downloadMbPerSecond[0])} for one day`,
      change:
        "One machine on one connection no longer loads a day in a comfortable part of a day. Ingestion has to run next to the object store and in parallel. The rate did not rise between 2 and 8 streams here, so the connection was the limit, not the code.",
    },
    {
      what: "Bronze to silver",
      today: `${decimal(RECORDED.silverMbPerSecond[0], 1)} to ${decimal(RECORDED.silverMbPerSecond[1], 1)} MB/s of compressed input on four cores`,
      then: `${duration(bigMb / RECORDED.silverMbPerSecond[1])} to ${duration(bigMb / RECORDED.silverMbPerSecond[0])} for one day on the same four cores`,
      change:
        "Still the same Spark job, on a cluster instead of local[4]: the master is already a setting. The decision to read a local copy of the raw files has to be reversed, because a day no longer belongs on one work disk: Spark would read bronze from the object store.",
    },
    {
      what: "Temporary space of the deduplication",
      today: `${int(RECORDED.tempBytesPerLine)} bytes per line read (353 MB for 1.3 million lines)`,
      then: `about ${gigabytes(bigEvents * RECORDED.tempBytesPerLine, 0)} of shuffle space for one day`,
      change:
        "Deduplication is a window over the event ids of a whole day. It becomes the largest consumer of temporary disk and has to be planned for; its memory use on a full 2025 day was never observed.",
    },
    {
      what: "Size of silver",
      today: `${decimal(RECORDED.silverBytesPerEvent, 1)} bytes per event, one Parquet file per day`,
      then: `${gigabytes(bigSilver)} per day, ${gigabytes(bigSilver * RECORDED.windowDays, 0)} for 30 days`,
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

  const neverRun: { title: string; text: string }[] = [
    {
      title: "Cloudflare R2 and R2 Data Catalog",
      text: "The r2 configuration path follows Cloudflare's PySpark example. There is no account: it was never executed.",
    },
    {
      title: "GitHub Actions",
      text: `Both workflows are written and neither has run. The daily one (${CRON}) does nothing until the repository variable STRATA_ENABLED is true. The action versions are the current major tags; their inputs were not exercised.`,
    },
    ...(backfillDone
      ? []
      : [
          {
            title: `The backfill of the reference window, ${windowLabel}`,
            text: `${reference.loaded} of its ${reference.total} days are loaded. Its size, duration and disk use below are estimates built on two hours of one day and on a benchmark made of copies. A full day at 2025 volume has never been processed end to end.`,
          },
        ]),
    {
      title: "Publishing the exports online",
      text: "Writing exports to a public R2 prefix is not implemented. The pipeline writes them to a local directory, and this site is built from a copy of it.",
    },
    {
      title: "A deployment of this site",
      text: "The dashboard has only been built and served on a local machine.",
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
              build fails with the name of the file and of the key, instead of drawing a wrong chart.
            </p>
          </div>
        </div>
      </Section>

      <Section
        id="never-run"
        rule
        title="What has never run"
        intro="Said plainly, because a diagram makes everything look finished."
      >
        <ul className="grid grid-cols-1 gap-x-10 gap-y-5 lg:grid-cols-2">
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
          <code>docs/DECISIONS.md</code> section 8; <code>meta.json</code>, keys <code>reference_window</code> and{" "}
          <code>days_present</code>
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
        {failedWarning ? (
          <div className="mt-8">
            <Note kind="warning">
              The warning described above is live in this build: <code>{failedWarning.check_name}</code> observed{" "}
              {failedWarning.observed === null ? "no value" : percentAuto(failedWarning.observed)} where at least{" "}
              {failedWarning.expected === null ? "a threshold" : percentTick(failedWarning.expected)} was expected, and
              the run finished.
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

        {backfillDone ? null : (
          <div className="mt-10">
            <SubHeading>Estimate for the reference window, {windowLabel}</SubHeading>
            <p className="mt-2 max-w-[72ch] text-body text-ink-2">
              Not run. The size at the source is measured; everything else is that size multiplied by ratios taken
              from two afternoon hours of one day.
            </p>
            <div className="mt-3 overflow-x-auto rounded-panel bg-surface ring-1 ring-ring">
              <table className="data-table">
                <caption className="sr-only">Estimate for the 30 day backfill</caption>
                <thead>
                  <tr>
                    <th scope="col">Quantity</th>
                    <th scope="col" className="num">
                      Value
                    </th>
                    <th scope="col">Basis</th>
                    <th scope="col">Kind</th>
                  </tr>
                </thead>
                <tbody>
                  <tr>
                    <td>Compressed size at the source</td>
                    <td className="num">{gigabytes(RECORDED.windowBytes)}</td>
                    <td className="min-w-[30ch]">
                      {int(RECORDED.windowFiles)} HEAD requests, {int(RECORDED.windowFiles)} files, none missing
                    </td>
                    <td>
                      <Status kind="good">Measured</Status>
                    </td>
                  </tr>
                  <tr>
                    <td>Events</td>
                    <td className="num">about {int(Math.round(RECORDED.windowBytes / RECORDED.gzBytesPerEvent / 1_000_000))} million</td>
                    <td>{decimal(RECORDED.gzBytesPerEvent, 1)} compressed bytes per event</td>
                    <td>
                      <Status kind="idle">Estimate</Status>
                    </td>
                  </tr>
                  <tr>
                    <td>Silver at the end</td>
                    <td className="num">about 3.5 GB</td>
                    <td>
                      {decimal(RECORDED.silverBytesPerEvent, 2)} silver bytes per event: 43% of the{" "}
                      {bytes(storage.budget_bytes)} budget
                    </td>
                    <td>
                      <Status kind="idle">Estimate</Status>
                    </td>
                  </tr>
                  <tr>
                    <td>Duration</td>
                    <td className="num">about 2 h 20 to 3 h 50</td>
                    <td>the download dominates and depends on the network</td>
                    <td>
                      <Status kind="idle">Estimate</Status>
                    </td>
                  </tr>
                  <tr>
                    <td>Peak disk on the machine</td>
                    <td className="num">about 12 to 15 GB</td>
                    <td>lake, bronze of the day, local copy, MinIO trash, Spark temp space</td>
                    <td>
                      <Status kind="idle">Estimate</Status>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
            <SourceLine className="mt-2">
              <code>docs/DECISIONS.md</code> section 6.6, measured and computed on {dayLabel(RECORDED.on)}
            </SourceLine>
          </div>
        )}
      </Section>

      <Section id="limits" title="Limits" intro="Known gaps and fragile spots, as the build recorded them.">
        <dl className="grid grid-cols-1 gap-x-10 gap-y-5 lg:grid-cols-2">
          {LIMITS.map((item) => (
            <div key={item.title} className="max-w-[64ch]">
              <dt className="text-body font-semibold">{item.title}</dt>
              <dd className="m-0 mt-1 text-body text-ink-2">{item.text}</dd>
            </div>
          ))}
        </dl>
        <SourceLine className="mt-4">
          <code>docs/DECISIONS.md</code> sections 2, 5 and 8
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
              Measured figures, the same at {factor} times the volume of the reference window, and the consequence
            </caption>
            <thead>
              <tr>
                <th scope="col">Dimension</th>
                <th scope="col">Measured or estimated today</th>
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
          Computed from <code>docs/DECISIONS.md</code> sections 6.5 and 6.6: {gigabytes(RECORDED.windowBytes)} compressed
          over {RECORDED.windowDays} days, {decimal(RECORDED.gzBytesPerEvent, 1)} compressed bytes and{" "}
          {decimal(RECORDED.silverBytesPerEvent, 2)} silver bytes per event. An extrapolation, not a benchmark.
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
