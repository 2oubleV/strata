import type { Metadata } from "next";
import { median } from "d3-array";
import Link from "next/link";

import { BarChart } from "@/components/charts/BarChart";
import { Meter, SegmentedBar } from "@/components/charts/figures";
import { Figure, FigureRow } from "@/components/ui/Figure";
import { PageHeader, Section, SourceLine, SubHeading } from "@/components/ui/Page";
import { Note, Status, StatusIcon } from "@/components/ui/Status";
import { TablePanel } from "@/components/ui/Table";
import { getDataset } from "@/lib/data";
import { dayCategories, dayCoverage, sum } from "@/lib/derive";
import {
  bytes,
  clockLabel,
  dayLabel,
  decimal,
  instantDay,
  instantLabel,
  int,
  isWeekend,
  percentAuto,
  plural,
  seconds,
  weekdayName,
} from "@/lib/format";
import type { DqResult, PipelineRun } from "@/lib/schemas";
import { CHECK_INFO, OTHER_COLOR, SERIES_COLORS, TASK_INFO, TASK_ORDER } from "@/lib/site";

export const metadata: Metadata = {
  title: "Pipeline",
  description:
    "How the Strata pipeline ran: runs and task durations, rows per layer and their reconciliation, every data quality check with its result, and storage against the budget.",
};

const ROWS_UP_TO = 7;
const MATRIX_RUNS = 8;

// A number of a check as the file gives it: whole numbers grouped, and a
// fraction with every decimal the pipeline recorded (0.7295 stays 0.7295).
// The run compared that recorded value with the threshold, so it is not
// rounded again here.
function plain(value: number | null): string {
  if (value === null) return "not known";
  if (Number.isInteger(value)) return int(value);
  return value.toLocaleString("en-US", { maximumFractionDigits: 10 });
}

const COMPARISON: Record<DqResult["comparison"], string> = {
  eq: "exactly",
  gte: "at least",
  lte: "at most",
};

function checkStatus(check: DqResult) {
  if (check.passed) return <Status kind="good">Passed</Status>;
  return check.severity === "critical" ? (
    <Status kind="critical">Failed</Status>
  ) : (
    <Status kind="warning">Warning</Status>
  );
}

function runLabel(run: PipelineRun): string {
  return instantLabel(run.started_at);
}

function failedWarnings(run: PipelineRun): DqResult[] {
  return run.dq.filter((check) => !check.passed && check.severity === "warning");
}

function failedCriticals(run: PipelineRun): DqResult[] {
  return run.dq.filter((check) => !check.passed && check.severity === "critical");
}

// How many of the eight tasks of the chain a run recorded. The export calls a
// run a success when every recorded task succeeded, so a run that stopped
// after its first task without recording a failure reads "success" there:
// the table says how many tasks it recorded instead.
function chainTasksRecorded(run: PipelineRun): number {
  return TASK_ORDER.filter((task) => run.tasks.some((item) => item.task === task)).length;
}

// The task a failed run stopped at, unless a failed critical check already
// says why: a run can fail on a timeout with every check passed.
function failedTask(run: PipelineRun): string | null {
  if (failedCriticals(run).length > 0) return null;
  return run.tasks.find((task) => task.status !== "success")?.task ?? null;
}

export default async function PipelinePage() {
  const { meta, pipeline, sourceHealth } = await getDataset();
  const { storage, dq_summary: dq, runs } = pipeline;
  const latest = runs[0] ?? null;
  const counts = meta.row_counts;

  // Runs: newest first in a short list, oldest first along a time axis.
  const asRows = runs.length <= ROWS_UP_TO;
  const chartRuns = asRows ? runs : [...runs].reverse();
  const knownTasks = TASK_ORDER.filter((task) => runs.some((run) => run.tasks.some((item) => item.task === task)));
  const hasOtherTasks = runs.some((run) => run.tasks.some((item) => !(TASK_ORDER as readonly string[]).includes(item.task)));
  const taskSeries = [
    ...knownTasks.map((task) => ({
      key: task,
      label: task,
      color: SERIES_COLORS[(TASK_ORDER as readonly string[]).indexOf(task)],
    })),
    ...(hasOtherTasks ? [{ key: "other", label: "Other tasks", color: OTHER_COLOR }] : []),
  ];
  const runValues = chartRuns.map((run) => {
    const row: number[] = taskSeries.map(() => 0);
    for (const task of run.tasks) {
      const index = knownTasks.indexOf(task.task as (typeof knownTasks)[number]);
      row[index === -1 ? taskSeries.length - 1 : index] += task.duration_s;
    }
    return row;
  });
  const runCategories = chartRuns.map((run) => ({
    key: run.run_id,
    label: runLabel(run),
    short: clockLabel(run.started_at).slice(0, 5),
    group: dayLabel(instantDay(run.started_at)),
    note: `loads ${dayLabel(run.day)}`,
  }));
  // What a run usually takes: the runs that went through the whole chain.
  const completeRuns = runs.filter((run) => run.status === "success" && chainTasksRecorded(run) === TASK_ORDER.length);
  const typicalSeconds = completeRuns.length > 1 ? median(completeRuns, (run) => run.task_seconds) : undefined;
  const slowest = latest ? [...latest.tasks].sort((a, b) => b.duration_s - a.duration_s)[0] : null;

  // Layers.
  const reconciled = counts.bronze_lines === counts.silver_events + counts.quarantine + counts.duplicates_removed;
  const coverage = dayCoverage(meta);
  const layerCategories = dayCategories(meta.days_present, coverage);
  const goldEvents = sum(meta.days.map((day) => day.gold_events));
  const bronzeBytes = sum(meta.days.map((day) => day.bronze_bytes));
  const silverBytes = sum(meta.days.map((day) => day.silver_bytes));

  // Data quality: the checks of the latest run, the failed ones first, and
  // the result of every check in every run.
  const latestChecks = latest
    ? [...latest.dq].sort((a, b) => Number(a.passed) - Number(b.passed) || a.check_name.localeCompare(b.check_name))
    : [];
  const checkNames = [...new Set(runs.flatMap((run) => run.dq.map((check) => check.check_name)))].sort(
    (a, b) => {
      const order = Object.keys(CHECK_INFO);
      const ia = order.indexOf(a);
      const ib = order.indexOf(b);
      return (ia === -1 ? order.length : ia) - (ib === -1 ? order.length : ib) || a.localeCompare(b);
    },
  );
  const failing = runs.flatMap((run) =>
    run.dq.filter((check) => !check.passed).map((check) => ({ run, check })),
  );
  const failingNames = [...new Set(failing.map((item) => item.check.check_name))];
  const latestFailure = failing[0] ?? null;
  // Per failing check: its runs, the days they loaded, and whether the most
  // recent run of each of those days passed it (runs are newest first).
  const failingGroups = failingNames.map((name) => {
    const items = failing.filter((item) => item.check.check_name === name);
    const days = [...new Set(items.map((item) => item.run.day))].sort();
    const recovered = days.every((day) => {
      const lastRun = runs.find((run) => run.day === day);
      return lastRun?.dq.find((check) => check.check_name === name)?.passed === true;
    });
    return { name, items, days, recovered, severity: items[0].check.severity };
  });
  const openCritical = failingGroups.some((group) => group.severity === "critical" && !group.recovered);
  // Said next to the total only when the export holds every critical failure.
  const criticalFailures = failing.filter((item) => item.check.severity === "critical").length;
  const criticalsRecovered = dq.failed_critical > 0 && criticalFailures === dq.failed_critical && !openCritical;
  const failedInAll = dq.failed_critical + dq.failed_warning;
  // A completeness warning means two different things: a day inside the
  // period the baseline is computed from cannot be the source shrinking.
  const baselinePeriod = sourceHealth.baseline.period;
  const failureInBaselinePeriod =
    latestFailure !== null && latestFailure.run.day >= baselinePeriod.start && latestFailure.run.day <= baselinePeriod.end;
  // A matrix of checks by runs stays readable for a handful of runs.
  const matrixRuns = runs.slice(0, MATRIX_RUNS);
  const failingDays = [...new Set(failing.map((item) => item.run.day))].sort();
  // The export keeps the most recent runs only: count the days they loaded.
  const runDays = new Set(runs.map((run) => run.day)).size;

  // Storage.
  const liveBytes = sum(storage.tables.map((table) => table.data_bytes));
  const keptBytes = Math.max(0, storage.warehouse_bytes - liveBytes);
  const tables = [...storage.tables].sort((a, b) => b.data_bytes - a.data_bytes);

  return (
    <>
      <PageHeader
        title="Pipeline"
        intro="What the daily run did, layer by layer: how long each task took, whether every line read is accounted for, what the quality checks said and how much room is left."
      />

      <Section id="summary" title="State of the pipeline">
        <FigureRow>
          <Figure
            check="pipeline.latest_seconds"
            value={latest ? seconds(latest.task_seconds) : "no run"}
            label={latest ? `of task time in the latest run, which loaded ${dayLabel(latest.day)}` : "no run recorded"}
            detail={
              latest ? (
                <>
                  {instantLabel(latest.started_at)}, {plural(latest.tasks_recorded, "task")}, {latest.status}.
                  {typicalSeconds !== undefined
                    ? ` The median of the ${plural(completeRuns.length, "complete run")} is ${seconds(typicalSeconds)}.`
                    : null}
                </>
              ) : undefined
            }
            source={
              <>
                <code>ops.pipeline_runs</code>, {plural(runs.length, "run")} in the export
              </>
            }
          />
          <Figure
            check="pipeline.dq_passed"
            value={`${int(dq.passed)} of ${int(dq.results)}`}
            label="check results passed, over every run recorded"
            detail={`${int(dq.failed_critical)} critical failed${
              criticalsRecovered ? ", all passed when the day was loaded again" : ""
            }; ${int(dq.failed_warning)} warnings failed`}
            source={
              <>
                <code>ops.dq_results</code>, {int(dq.results)} rows
              </>
            }
          />
          <Figure
            check="pipeline.reconciliation"
            value={int(counts.bronze_lines)}
            label={
              counts.bronze_lines === 0
                ? "lines read so far"
                : reconciled
                  ? "lines read, every one accounted for"
                  : "lines read, not all accounted for"
            }
            detail={`${int(counts.silver_events)} in silver, ${int(counts.quarantine)} quarantined, ${int(counts.duplicates_removed)} duplicates removed`}
            source={
              <>
                <code>ops.ingest_manifest</code>, <code>silver.events</code>, <code>silver.quarantine</code>
              </>
            }
          />
          <Figure
            check="pipeline.storage_used"
            value={bytes(storage.used_bytes)}
            label={`stored, of a budget of ${bytes(storage.budget_bytes)}`}
            detail={`${percentAuto(storage.used_bytes / storage.budget_bytes)} of the budget`}
            source={
              <>
                object store listing, {plural(storage.tables.length, "Iceberg table")}
              </>
            }
          />
        </FigureRow>
      </Section>

      <Section
        id="runs"
        rule
        title="Runs and task durations"
        intro={
          <>
            A run loads one UTC day through the eight tasks of the DAG. The time shown is the sum of the task
            durations, not the wall time of the run.
          </>
        }
      >
        {runs.length > 0 ? (
          <div className="grid grid-cols-1 gap-10">
            <BarChart
              title="Task time per run"
              subtitle={
                slowest && latest
                  ? `In the latest run the longest task is ${slowest.task}, ${seconds(slowest.duration_s)} of ${seconds(latest.task_seconds)}.`
                  : undefined
              }
              ariaLabel={`Task durations of the ${plural(runs.length, "run")} recorded, stacked by task.`}
              source={
                <>
                  <code>ops.pipeline_runs</code>, {plural(sum(runs.map((run) => run.tasks.length)), "task record")} over{" "}
                  {plural(runs.length, "run")}
                </>
              }
              categoryHeader="Run started"
              noteHeader="Day loaded"
              categories={runCategories}
              series={taskSeries}
              values={runValues}
              mode="stacked"
              valueFormat="seconds"
              axisFormat="seconds0"
              totalLabel="All tasks"
              checkPrefix="pipeline.run_seconds"
            />

            <div>
              <SubHeading>Every run in the export</SubHeading>
              <div className="mt-3">
                <TablePanel
                  caption="Pipeline runs, newest first"
                  rowNoun="runs"
                  head={
                    <tr>
                      <th scope="col">Started</th>
                      <th scope="col">Day loaded</th>
                      <th scope="col">Result</th>
                      <th scope="col" className="num">
                        Task time
                      </th>
                      <th scope="col" className="num">
                        Tasks
                      </th>
                      <th scope="col" className="num">
                        Checks passed
                      </th>
                      <th scope="col">What failed</th>
                      <th scope="col">Run id</th>
                    </tr>
                  }
                  rows={runs.map((run) => {
                    const warnings = failedWarnings(run).length;
                    const criticals = failedCriticals(run).length;
                    const brokenTask = failedTask(run);
                    return (
                      <tr key={run.run_id}>
                        <td>{runLabel(run)}</td>
                        <td>{dayLabel(run.day)}</td>
                        <td>
                          {run.status !== "success" || criticals > 0 ? (
                            <Status kind="critical">Failed</Status>
                          ) : chainTasksRecorded(run) < TASK_ORDER.length ? (
                            <Status kind="partial">
                              {chainTasksRecorded(run)} of {TASK_ORDER.length} tasks recorded
                            </Status>
                          ) : warnings > 0 ? (
                            <Status kind="warning">
                              Success, {warnings} {warnings === 1 ? "warning" : "warnings"}
                            </Status>
                          ) : (
                            <Status kind="good">Success</Status>
                          )}
                        </td>
                        <td className="num">{seconds(run.task_seconds)}</td>
                        <td className="num">{int(run.tasks_recorded)}</td>
                        <td className="num">
                          {int(run.dq.filter((check) => check.passed).length)} of {int(run.dq.length)}
                        </td>
                        <td>
                          {brokenTask ? (
                            <span className="block whitespace-nowrap">
                              <code>{brokenTask}</code> task
                            </span>
                          ) : null}
                          {run.dq.some((check) => !check.passed) ? (
                            run.dq
                              .filter((check) => !check.passed)
                              .map((check) => (
                                <code key={check.check_name} className="block whitespace-nowrap">
                                  {check.check_name}
                                </code>
                              ))
                          ) : brokenTask ? null : (
                            <span className="text-ink-2">nothing</span>
                          )}
                        </td>
                        <td>
                          <code className="whitespace-nowrap">{run.run_id}</code>
                        </td>
                      </tr>
                    );
                  })}
                />
              </div>
              <SourceLine className="mt-2">
                <code>ops.pipeline_runs</code> and <code>ops.dq_results</code>, the {plural(runs.length, "most recent run")}
              </SourceLine>
            </div>

            {latest ? (
              <div>
                <SubHeading>The latest run, task by task</SubHeading>
                <div className="mt-3">
                  <TablePanel
                    caption={`Tasks of the run started ${runLabel(latest)}`}
                    rowNoun="tasks"
                    head={
                      <tr>
                        <th scope="col">Task</th>
                        <th scope="col">Result</th>
                        <th scope="col" className="num">
                          Duration
                        </th>
                        <th scope="col" className="num">
                          In
                        </th>
                        <th scope="col" className="num">
                          Out
                        </th>
                        <th scope="col">What it does</th>
                      </tr>
                    }
                    rows={latest.tasks.map((task) => {
                      const info = TASK_INFO[task.task];
                      return (
                        <tr key={task.task}>
                          <td>
                            <code>{task.task}</code>
                          </td>
                          <td>
                            {task.status === "success" ? (
                              <Status kind="good">Success</Status>
                            ) : (
                              <Status kind="critical">{task.error ?? task.status}</Status>
                            )}
                          </td>
                          <td className="num">{seconds(task.duration_s)}</td>
                          <td className="num">
                            {task.rows_in === null ? (
                              <span className="text-ink-2">not counted</span>
                            ) : (
                              <>
                                {int(task.rows_in)}
                                {info ? <span className="block font-sans text-ink-2">{info.rowsIn}</span> : null}
                              </>
                            )}
                          </td>
                          <td className="num">
                            {task.rows_out === null ? (
                              <span className="text-ink-2">not counted</span>
                            ) : (
                              <>
                                {int(task.rows_out)}
                                {info ? <span className="block font-sans text-ink-2">{info.rowsOut}</span> : null}
                              </>
                            )}
                          </td>
                          <td className="min-w-[30ch] whitespace-normal">{info?.does ?? ""}</td>
                        </tr>
                      );
                    })}
                  />
                </div>
                <SourceLine className="mt-2">
                  <code>ops.pipeline_runs</code>, run <code>{latest.run_id}</code>, day {dayLabel(latest.day)}
                </SourceLine>
              </div>
            ) : null}
          </div>
        ) : (
          <Note kind="idle">No run is recorded in the exports yet.</Note>
        )}
      </Section>

      <Section
        id="layers"
        title="Rows per layer"
        intro="Every line read from the raw files must end up in exactly one place: a typed row in silver, a quarantined line, or a duplicate that was removed."
      >
        <div className="rounded-panel bg-surface p-5 ring-1 ring-ring sm:p-6">
          <p className="flex flex-wrap items-baseline gap-x-3 gap-y-2 text-lead">
            <span>
              <span className="text-section font-semibold" data-check="layers.bronze_lines">
                {int(counts.bronze_lines)}
              </span>{" "}
              bronze lines
            </span>
            <span aria-hidden="true" className="text-ink-2">
              =
            </span>
            <span className="sr-only">equals</span>
            <span>
              <span className="text-section font-semibold" data-check="layers.silver_events">
                {int(counts.silver_events)}
              </span>{" "}
              silver rows
            </span>
            <span className="text-ink-2">+</span>
            <span>
              <span className="text-section font-semibold" data-check="layers.quarantine">
                {int(counts.quarantine)}
              </span>{" "}
              quarantined
            </span>
            <span className="text-ink-2">+</span>
            <span>
              <span className="text-section font-semibold" data-check="layers.duplicates">
                {int(counts.duplicates_removed)}
              </span>{" "}
              duplicates removed
            </span>
          </p>
          <p className="mt-3 text-body">
            {meta.days.length === 0 ? (
              <Status kind="idle">Nothing to reconcile</Status>
            ) : reconciled ? (
              <Status kind="good">Reconciled</Status>
            ) : (
              <Status kind="critical">
                Not reconciled: {int(counts.bronze_lines - counts.silver_events - counts.quarantine - counts.duplicates_removed)}{" "}
                lines unaccounted for
              </Status>
            )}
            <span className="text-ink-2">
              {" "}
              over {plural(meta.days.length, "day")}. The gold tables count {int(goldEvents)} events, the same as silver
              when the two agree.
            </span>
          </p>
        </div>
        <SourceLine className="mt-2">
          <code>ops.ingest_manifest</code> (bronze lines), <code>silver.events</code>, <code>silver.quarantine</code>,{" "}
          <code>gold.daily_activity</code>
        </SourceLine>

        <div className="mt-8">
          <TablePanel
            caption="Rows per layer, day by day"
            rowNoun="days"
            head={
              <tr>
                <th scope="col">Day</th>
                <th scope="col" className="num">
                  Hours
                </th>
                <th scope="col" className="num">
                  Bronze lines
                </th>
                <th scope="col" className="num">
                  Silver rows
                </th>
                <th scope="col" className="num">
                  Quarantined
                </th>
                <th scope="col" className="num">
                  Duplicates
                </th>
                <th scope="col" className="num">
                  Gold events
                </th>
                <th scope="col">Reconciliation</th>
              </tr>
            }
            rows={meta.days.map((day) => {
              const gap = day.bronze_lines - day.silver_rows - day.quarantine_rows - day.duplicates_removed;
              return (
                <tr key={day.day}>
                  <td>{dayLabel(day.day)}</td>
                  <td className="num">{day.hours_ingested} of 24</td>
                  <td className="num" data-check={`layers.day_bronze.${day.day}`}>
                    {int(day.bronze_lines)}
                  </td>
                  <td className="num">{int(day.silver_rows)}</td>
                  <td className="num">{int(day.quarantine_rows)}</td>
                  <td className="num">{int(day.duplicates_removed)}</td>
                  <td className="num">{int(day.gold_events)}</td>
                  <td>
                    {gap === 0 ? (
                      <Status kind="good">Reconciled</Status>
                    ) : (
                      <Status kind="critical">{int(Math.abs(gap))} lines off</Status>
                    )}
                  </td>
                </tr>
              );
            })}
          />
          <SourceLine className="mt-2">
            <code>meta.json</code>, key <code>days</code>, {plural(meta.days.length, "day")}
          </SourceLine>
        </div>

        <div className="mt-10">
          <BarChart
            title="Size of a day in bronze and in silver"
            subtitle={
              silverBytes > 0
                ? `Compressed JSON as downloaded, against the same events as typed Parquet: ${decimal(bronzeBytes / silverBytes, 1)} times smaller over ${plural(meta.days.length, "day")}.`
                : undefined
            }
            ariaLabel={`Bytes of each loaded day as gzip JSON in bronze and as Parquet in silver, for ${plural(meta.days.length, "day")}.`}
            source={
              <>
                <code>ops.ingest_manifest</code> (bytes downloaded) and <code>silver.events</code> (data files),{" "}
                {plural(meta.days.length, "day")}
              </>
            }
            categoryHeader="Day"
            categories={layerCategories}
            series={[
              { key: "bronze", label: "Bronze, gzip JSON", color: SERIES_COLORS[0] },
              { key: "silver", label: "Silver, Parquet", color: SERIES_COLORS[1] },
            ]}
            values={meta.days.map((day) => [day.bronze_bytes, day.silver_bytes])}
            mode="grouped"
            valueFormat="megabytes"
            axisFormat="megabytes0"
            tableNote="Bronze files are purged once silver is validated: this is what was downloaded, not what is still stored."
          />
        </div>
      </Section>

      <Section
        id="quality"
        title="Data quality checks"
        intro="A failed critical check stops the run. A failed warning is recorded and the run goes on."
      >
        {latestFailure ? (
          <div className="mb-8 rounded-panel bg-surface p-5 ring-1 ring-ring sm:p-6">
            <p className="text-lead font-semibold">
              <span className="mr-2 inline-block align-[-2px]">
                <StatusIcon
                  kind={latestFailure.check.severity === "critical" || openCritical ? "critical" : "warning"}
                  size={18}
                />
              </span>
              {failingNames.length === 1 ? (
                <>
                  <code>{failingNames[0]}</code>{" "}
                  {failingDays.length <= 3
                    ? `fails on ${failingDays.map(dayLabel).join(", ")}`
                    : `fails for ${failingDays.length} of the ${plural(runDays, "day")} these runs loaded, most recently ${dayLabel(failingDays[failingDays.length - 1])}`}
                </>
              ) : (
                <>
                  {plural(failingNames.length, "check")} failed in the {plural(runs.length, "run")} of this export
                </>
              )}
            </p>
            {failingGroups.length > 1 ? (
              <ul className="mt-3 max-w-[72ch] space-y-1.5 text-body">
                {failingGroups.map((group) => (
                  <li key={group.name}>
                    <code>{group.name}</code>, {group.severity}: failed in {plural(group.items.length, "run")}, for{" "}
                    {group.days.length <= 3
                      ? group.days.map(dayLabel).join(", ")
                      : `${group.days.length} days, most recently ${dayLabel(group.days[group.days.length - 1])}`}
                    .{" "}
                    {group.severity === "critical"
                      ? `${group.items.length === 1 ? "The run" : "Each run"} stopped there.${group.recovered ? " The day was loaded again and the check passed." : ""}`
                      : `${group.items.length === 1 ? "The run" : "The runs"} went on.`}
                  </li>
                ))}
              </ul>
            ) : null}
            <p className="mt-3 max-w-[72ch] text-body">
              Latest result: observed{" "}
              <span className="font-medium" data-check="quality.failing_observed">
                {plain(latestFailure.check.observed)}
              </span>
              , expected {COMPARISON[latestFailure.check.comparison]}{" "}
              <span className="font-medium">{plain(latestFailure.check.expected)}</span>, in the run that loaded{" "}
              {dayLabel(latestFailure.run.day)}. {CHECK_INFO[latestFailure.check.check_name] ?? ""}.{" "}
              {latestFailure.check.severity === "warning"
                ? "It is a warning: the result is recorded and the day is loaded anyway."
                : "It is critical: the run stopped there."}
            </p>
            {latestFailure.check.check_name === "completeness_vs_baseline" ? (
              <p className="mt-2 max-w-[72ch] text-body text-ink-2">
                {failureInBaselinePeriod
                  ? `That day lies inside the period the baseline is computed from, so this is not the source shrinking. ${
                      isWeekend(latestFailure.run.day)
                        ? `It is a ${weekdayName(latestFailure.run.day)}, and the baseline is a median per hour of day with no day of the week in it.`
                        : "The baseline is a median over that period: some of its own days sit well below it."
                    } Nothing is wrong with the run.`
                  : "This is the pipeline noticing that its source has shrunk. Nothing is wrong with the run: the day really is that small."}{" "}
                <Link href="/source-health" className="link font-medium text-ink">
                  See the source health report
                </Link>
              </p>
            ) : null}
            <p className="mt-3 text-caption text-ink-2">
              <span className="sr-only">Source: </span>
              <code>ops.dq_results</code>, {plural(failedInAll, "failed result")} out of {int(dq.results)}
              {failing.length < failedInAll
                ? `, ${int(failing.length)} of them in the ${plural(runs.length, "run")} of this export`
                : ""}
            </p>
          </div>
        ) : dq.results > 0 ? (
          <div className="mb-8">
            <Note kind="good">Every check passed in every recorded run.</Note>
          </div>
        ) : (
          <Note kind="idle">No check has run yet.</Note>
        )}

        {latest ? (
          <div>
            <SubHeading>The {plural(latestChecks.length, "check")} of the latest run</SubHeading>
            <div className="mt-3">
              <TablePanel
                caption={`Data quality checks of the run started ${runLabel(latest)}`}
                rowNoun="checks"
                initialRows={20}
                head={
                  <tr>
                    <th scope="col">Check</th>
                    <th scope="col">Result</th>
                    <th scope="col">Severity</th>
                    <th scope="col" className="num">
                      Observed
                    </th>
                    <th scope="col" className="num">
                      Expected
                    </th>
                    <th scope="col">What it measures</th>
                  </tr>
                }
                rows={latestChecks.map((check) => (
                  <tr key={check.check_name}>
                    <td>
                      <code>{check.check_name}</code>
                    </td>
                    <td>{checkStatus(check)}</td>
                    <td>{check.severity === "critical" ? "Critical" : "Warning"}</td>
                    <td className="num">{plain(check.observed)}</td>
                    <td className="num">
                      <span className="font-sans text-ink-2">{COMPARISON[check.comparison]}</span>{" "}
                      {plain(check.expected)}
                    </td>
                    <td className="min-w-[34ch] whitespace-normal">{CHECK_INFO[check.check_name] ?? ""}</td>
                  </tr>
                ))}
              />
            </div>
            <SourceLine className="mt-2">
              <code>ops.dq_results</code>, run <code>{latest.run_id}</code>, day {dayLabel(latest.day)}
            </SourceLine>
          </div>
        ) : null}

        {runs.length > 1 ? (
          <div className="mt-10">
            <SubHeading>
              {matrixRuns.length < runs.length
                ? `Every check in the ${matrixRuns.length} most recent runs`
                : "Every check in every run"}
            </SubHeading>
            <div className="mt-3">
              <TablePanel
                caption="Result of each check in each recorded run"
                rowNoun="checks"
                initialRows={20}
                head={
                  <tr>
                    <th scope="col">Check</th>
                    <th scope="col">Severity</th>
                    {matrixRuns.map((run) => (
                      <th key={run.run_id} scope="col" className="text-center">
                        <span className="block whitespace-nowrap">{dayLabel(run.day)}</span>
                        <span className="block whitespace-nowrap font-normal text-ink-2">
                          run of {clockLabel(run.started_at)}
                        </span>
                      </th>
                    ))}
                  </tr>
                }
                rows={checkNames.map((name) => {
                  const severity = runs.flatMap((run) => run.dq).find((check) => check.check_name === name)?.severity;
                  return (
                    <tr key={name}>
                      <td>
                        <code>{name}</code>
                      </td>
                      <td>{severity === "critical" ? "Critical" : "Warning"}</td>
                      {matrixRuns.map((run) => {
                        const check = run.dq.find((item) => item.check_name === name);
                        const kind = !check
                          ? "idle"
                          : check.passed
                            ? "good"
                            : check.severity === "critical"
                              ? "critical"
                              : "warning";
                        const word = !check
                          ? "Not run"
                          : check.passed
                            ? "Passed"
                            : check.severity === "critical"
                              ? "Failed"
                              : "Warning";
                        return (
                          <td key={run.run_id} className="text-center">
                            <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
                              <StatusIcon kind={kind} />
                              <span className={check && !check.passed ? "font-medium" : "text-ink-2"}>{word}</span>
                            </span>
                          </td>
                        );
                      })}
                    </tr>
                  );
                })}
              />
            </div>
            <SourceLine className="mt-2">
              <code>ops.dq_results</code>, {int(sum(matrixRuns.map((run) => run.dq.length)))} results over{" "}
              {plural(matrixRuns.length, "run")}, newest run first. Run times are UTC.
              {matrixRuns.length < runs.length
                ? ` The table of runs above names the failed checks of all ${runs.length} runs.`
                : ""}
            </SourceLine>
          </div>
        ) : null}
      </Section>

      <Section
        id="storage"
        title="Storage against the budget"
        intro={`The pipeline keeps itself under ${bytes(storage.budget_bytes)}: raw files are purged once silver is validated, old snapshots expire, and the oldest silver days go first if the budget is exceeded.`}
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-8 lg:grid-cols-[minmax(0,330px)_minmax(0,1fr)]">
          <div>
            <p className="text-title font-semibold tracking-[-0.01em]" data-check="storage.used">
              {bytes(storage.used_bytes)}
            </p>
            <p className="mt-1 text-body">
              stored, <span data-check="storage.ratio">{percentAuto(storage.used_bytes / storage.budget_bytes)}</span> of
              the <span data-check="storage.budget">{bytes(storage.budget_bytes)}</span> budget
            </p>
            <div className="mt-4">
              <Meter
                ratio={storage.used_bytes / storage.budget_bytes}
                label={`Storage used: ${bytes(storage.used_bytes)} of ${bytes(storage.budget_bytes)}`}
              />
              <div className="mt-1.5 flex justify-between text-caption text-ink-2">
                <span>0</span>
                <span>{bytes(storage.budget_bytes)}</span>
              </div>
            </div>
            <SourceLine className="mt-3">
              object store listing at export time, {instantLabel(pipeline.generated_at)}
            </SourceLine>
          </div>

          <div>
            <h3 className="text-body font-semibold">What the {bytes(storage.used_bytes)} are made of</h3>
            <div className="mt-3">
              <SegmentedBar
                label="Storage used, by kind"
                parts={[
                  {
                    key: "bronze",
                    label: "Raw files in bronze",
                    value: storage.bronze_bytes,
                    color: SERIES_COLORS[0],
                    display: bytes(storage.bronze_bytes),
                  },
                  {
                    key: "live",
                    label: "Current data files of the tables",
                    value: liveBytes,
                    color: SERIES_COLORS[1],
                    display: bytes(liveBytes),
                  },
                  {
                    key: "kept",
                    label: "Iceberg metadata and files kept by snapshots",
                    value: keptBytes,
                    color: SERIES_COLORS[2],
                    display: bytes(keptBytes),
                  },
                ]}
              />
            </div>
            <p className="mt-3 max-w-[68ch] text-caption text-ink-2">
              {storage.bronze_bytes === 0 && storage.used_bytes > 0
                ? "Bronze is empty because retention purged the raw files after silver was validated. "
                : ""}
              The last part is the difference between the warehouse listing and the current data files: metadata, and
              data files still referenced by snapshots that have not expired.
            </p>
          </div>
        </div>

        <div className="mt-10">
          <TablePanel
            caption="Iceberg tables: rows, files, size and snapshots"
            rowNoun="tables"
            initialRows={20}
            head={
              <tr>
                <th scope="col">Table</th>
                <th scope="col" className="num">
                  Rows
                </th>
                <th scope="col" className="num">
                  Data files
                </th>
                <th scope="col" className="num">
                  Data size
                </th>
                <th scope="col" className="num">
                  Snapshots
                </th>
              </tr>
            }
            rows={tables.map((table) => (
              <tr key={table.table}>
                <td>
                  <code>{table.table}</code>
                </td>
                <td className="num" data-check={`storage.rows.${table.table}`}>
                  {int(table.rows)}
                </td>
                <td className="num">{int(table.data_files)}</td>
                <td className="num">{bytes(table.data_bytes)}</td>
                <td className="num">{int(table.snapshots)}</td>
              </tr>
            ))}
          />
          <SourceLine className="mt-2">
            Iceberg metadata of {plural(storage.tables.length, "table")}, largest first. Rows and sizes are those of the
            current snapshot.
          </SourceLine>
        </div>
      </Section>
    </>
  );
}
