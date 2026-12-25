// Writes a SYNTHETIC set of exports with 32 loaded days, to check that every
// page still reads well once the reference window is loaded (30 full days of
// August 2025 next to the two real demo days).
//
// The 30 August days are invented: the real mix of 2025-09-10 scaled by a
// daily cycle and a deterministic jitter. Only the layout is being tested.
// The result says so itself: its environment is "fixture", which the footer
// of the site prints. Never publish these files as data.
//
//   node scripts/make-fixture.mjs            (reads data/, writes .scratch/fixture/)

import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";

import { option, webRoot } from "./lib.mjs";

const from = path.resolve(webRoot, option("--from", "data"));
const out = path.resolve(webRoot, option("--out", ".scratch/fixture"));

const read = async (name) => JSON.parse(await readFile(path.join(from, name), "utf8"));
const sum = (values) => values.reduce((total, value) => total + value, 0);

// A stable pseudo random number in [0, 1) from a string.
function noise(text) {
  let hash = 2166136261;
  for (const char of text) hash = Math.imul(hash ^ char.charCodeAt(0), 16777619);
  return ((hash >>> 0) % 100000) / 100000;
}

const MODEL_DAY = "2025-09-10";
const GZ_PER_EVENT = 567.3;
const SILVER_PER_EVENT = 32.78;

async function main() {
  const [meta, overview, activity, heatmap, repos, prFlow, health, pipeline] = await Promise.all(
    [
      "meta.json",
      "overview.json",
      "daily_activity.json",
      "hourly_heatmap.json",
      "top_repos.json",
      "pr_flow.json",
      "source_health.json",
      "pipeline.json",
    ].map(read),
  );

  const newDays = [];
  for (let date = 1; date <= 30; date += 1) newDays.push(`2025-08-${String(date).padStart(2, "0")}`);

  const modelRows = activity.rows.filter((row) => row.day === MODEL_DAY);
  const modelTotal = sum(modelRows.map((row) => row.events));
  const modelHours = heatmap.rows.filter((row) => row.day === MODEL_DAY);
  const perHour = sum(modelHours.map((row) => row.events)) / modelHours.length;
  const hourWeight = (hour) => 0.62 + 0.38 * Math.cos(((hour - 15) / 24) * 2 * Math.PI);
  const ratioOf = new Map(health.series.map((point) => [point.hour.slice(0, 10), point.completeness_ratio]));
  const baseline15 = health.baseline.by_hour.find((hour) => hour.hour_utc === 15)?.baseline_bytes ?? null;

  const days = [];
  for (const day of newDays) {
    const weekday = new Date(`${day}T00:00:00Z`).getUTCDay();
    const factor = (weekday === 0 || weekday === 6 ? 0.7 : 1) * (0.94 + 0.12 * noise(day));
    const hours = Array.from({ length: 24 }, (_, hour) => Math.round(perHour * hourWeight(hour) * factor));
    const total = sum(hours);
    const rows = modelRows.map((row) => ({
      ...row,
      day,
      events: Math.round((row.events / modelTotal) * total),
      distinct_actors: Math.round(row.distinct_actors * (total / modelTotal) * 0.6),
      distinct_repos: Math.round(row.distinct_repos * (total / modelTotal) * 0.6),
    }));
    // Keep the two gold tables in agreement, as the pipeline's checks demand.
    rows[0].events += total - sum(rows.map((row) => row.events));
    days.push({ day, hours, total, rows, scale: total / modelTotal });
  }

  // daily_activity, hourly_heatmap
  const activityRows = [...days.flatMap((day) => day.rows), ...activity.rows];
  const heatmapRows = [
    ...days.flatMap((day) => day.hours.map((events, hour) => ({ day: day.day, hour_utc: hour, events }))),
    ...heatmap.rows,
  ];

  // pr_flow
  const modelPrs = prFlow.rows.filter((row) => row.day === MODEL_DAY);
  const prRows = [
    ...days.flatMap((day) =>
      modelPrs.map((row) => ({
        day: day.day,
        is_bot: row.is_bot,
        prs_opened: Math.round(row.prs_opened * day.scale),
        prs_closed: Math.round(row.prs_closed * day.scale),
        prs_merged: Math.round(row.prs_merged * day.scale),
      })),
    ),
    ...prFlow.rows,
  ];
  const prTotals = [false, true].map((isBot) => {
    const rows = prRows.filter((row) => row.is_bot === isBot);
    const opened = sum(rows.map((row) => row.prs_opened));
    const closed = sum(rows.map((row) => row.prs_closed));
    const merged = sum(rows.map((row) => row.prs_merged));
    return {
      is_bot: isBot,
      prs_opened: opened,
      prs_closed: closed,
      prs_merged: merged,
      merge_rate: merged + closed > 0 ? Number((merged / (merged + closed)).toFixed(4)) : null,
    };
  });

  // top_repos
  const modelRepos = repos.by_day[MODEL_DAY];
  const byDay = { ...repos.by_day };
  for (const day of days) {
    byDay[day.day] = modelRepos
      .map((repo) => ({
        ...repo,
        stars: Math.max(1, Math.round(repo.stars * day.scale * (0.6 + 0.8 * noise(day.day + repo.repo_name)))),
        forks: Math.round(repo.forks * day.scale),
        prs_opened: Math.round(repo.prs_opened * day.scale),
        pushes: Math.round(repo.pushes * day.scale),
      }))
      .sort((a, b) => b.stars - a.stars || a.repo_name.localeCompare(b.repo_name))
      .map((repo, index) => ({ ...repo, rank: index + 1 }));
  }
  const windowRepos = new Map();
  for (const list of Object.values(byDay)) {
    for (const repo of list) {
      const entry = windowRepos.get(repo.repo_name) ?? { repo_name: repo.repo_name, stars: 0, forks: 0, prs_opened: 0, pushes: 0, days_in_top: 0 };
      entry.stars += repo.stars;
      entry.forks += repo.forks;
      entry.prs_opened += repo.prs_opened;
      entry.pushes += repo.pushes;
      entry.days_in_top += 1;
      windowRepos.set(repo.repo_name, entry);
    }
  }
  const windowList = [...windowRepos.values()]
    .sort((a, b) => b.stars - a.stars || a.repo_name.localeCompare(b.repo_name))
    .slice(0, repos.window_limit);

  // overview
  const allDays = [...new Set(activityRows.map((row) => row.day))].sort();
  const events = sum(activityRows.map((row) => row.events));
  const botEvents = sum(activityRows.filter((row) => row.is_bot).map((row) => row.events));
  const types = [...new Set(activityRows.map((row) => row.event_type))];
  const byType = types
    .map((type) => {
      const rows = activityRows.filter((row) => row.event_type === type);
      const count = sum(rows.map((row) => row.events));
      return {
        event_type: type,
        events: count,
        bot_events: sum(rows.filter((row) => row.is_bot).map((row) => row.events)),
        share: Number((count / events).toFixed(4)),
      };
    })
    .sort((a, b) => b.events - a.events);
  const byDayOverview = allDays.map((day) => {
    const rows = activityRows.filter((row) => row.day === day);
    const total = sum(rows.map((row) => row.events));
    const bots = sum(rows.filter((row) => row.is_bot).map((row) => row.events));
    const perType = new Map();
    for (const row of rows) perType.set(row.event_type, (perType.get(row.event_type) ?? 0) + row.events);
    const top = [...perType.entries()].sort((a, b) => b[1] - a[1])[0];
    return { day, events: total, bot_events: bots, human_events: total - bots, top_event_type: top ? top[0] : null };
  });

  // meta
  const metaDays = [
    ...days.map((day) => ({
      day: day.day,
      hours_ingested: 24,
      hours_missing: 0,
      bronze_files_retained: 0,
      bronze_bytes: Math.round(day.total * GZ_PER_EVENT),
      bronze_lines: day.total,
      silver_rows: day.total,
      silver_bytes: Math.round(day.total * SILVER_PER_EVENT),
      quarantine_rows: 0,
      duplicates_removed: 0,
      gold_events: day.total,
    })),
    ...meta.days,
  ].sort((a, b) => a.day.localeCompare(b.day));
  const topRows = sum(Object.values(byDay).map((list) => list.length));
  const newMeta = {
    ...meta,
    environment: "fixture",
    days_present: metaDays.map((day) => day.day),
    row_counts: {
      bronze_lines: sum(metaDays.map((day) => day.bronze_lines)),
      silver_events: sum(metaDays.map((day) => day.silver_rows)),
      quarantine: sum(metaDays.map((day) => day.quarantine_rows)),
      duplicates_removed: 0,
      gold: {
        ...meta.row_counts.gold,
        daily_activity: activityRows.length,
        hourly_heatmap: heatmapRows.length,
        top_repos_daily: topRows,
        pr_flow: prRows.length,
      },
    },
    days: metaDays,
  };

  // source_health
  const newHealth = {
    ...health,
    ingested_days: [
      ...days.map((day) => ({
        day: day.day,
        hours: 24,
        file_bytes: Math.round(day.total * GZ_PER_EVENT),
        events: day.total,
        events_per_hour: Math.round(day.total / 24),
        gz_bytes_per_event: GZ_PER_EVENT,
        hours_with_baseline: 1,
        completeness_ratio: ratioOf.get(day.day) ?? null,
      })),
      ...health.ingested_days,
    ],
    ingested: [
      ...days.flatMap((day) =>
        day.hours.map((count, hour) => ({
          hour: `${day.day}T${String(hour).padStart(2, "0")}:00:00Z`,
          file_bytes: Math.round(count * GZ_PER_EVENT),
          events: count,
          baseline_bytes: hour === 15 ? baseline15 : null,
          completeness_ratio: hour === 15 ? (ratioOf.get(day.day) ?? null) : null,
          gz_bytes_per_event: GZ_PER_EVENT,
        })),
      ),
      ...health.ingested,
    ],
  };

  // pipeline: the contract keeps the 30 most recent runs, newest first.
  const modelRun = pipeline.runs.find((run) => run.day === MODEL_DAY) ?? pipeline.runs[0];
  const realStart = Date.parse(pipeline.runs[pipeline.runs.length - 1].started_at);
  const stamp = (ms) => new Date(ms).toISOString().replace(/\.\d{3}Z$/, "Z");
  // Invented seconds for a day of three million events.
  const weights = {
    discover: 3,
    ingest_bronze: 230,
    bronze_to_silver: 46,
    dq_silver: 9,
    build_gold: 14,
    dq_gold: 8,
    export_serving: 5,
    retention: 6,
  };
  const synthetic = days.map((day, index) => {
    const start = realStart - (days.length - index) * 420_000;
    const ratio = ratioOf.get(day.day) ?? null;
    let clock = start;
    const tasks = modelRun.tasks.map((task) => {
      const jitter = 0.9 + 0.2 * noise(day.day + task.task);
      const duration = Number(((weights[task.task] ?? 5) * (day.total / 3_000_000) * jitter).toFixed(3));
      const item = { ...task, started_at: stamp(clock), duration_s: duration };
      clock += duration * 1000;
      return item;
    });
    return {
      run_id: `backfill_${day.day}__${stamp(start)}`,
      day: day.day,
      started_at: stamp(start),
      finished_at: stamp(clock),
      task_seconds: Number(sum(tasks.map((task) => task.duration_s)).toFixed(3)),
      status: "success",
      tasks_recorded: tasks.length,
      tasks,
      dq: modelRun.dq.map((check) =>
        check.check_name === "completeness_vs_baseline" && ratio !== null
          ? { ...check, observed: ratio, passed: ratio >= health.warn_below_ratio }
          : check,
      ),
    };
  });
  const runs = [...pipeline.runs, ...synthetic.reverse()].slice(0, 30);
  const checksAll = [...pipeline.runs, ...synthetic].flatMap((run) => run.dq);
  const silverBytes = sum(metaDays.map((day) => day.silver_bytes));
  const newPipeline = {
    ...pipeline,
    storage: {
      ...pipeline.storage,
      used_bytes: pipeline.storage.used_bytes + Math.round(silverBytes * 1.02),
      warehouse_bytes: pipeline.storage.warehouse_bytes + Math.round(silverBytes * 1.02),
      used_ratio: Number(((pipeline.storage.used_bytes + silverBytes * 1.02) / pipeline.storage.budget_bytes).toFixed(4)),
      tables: pipeline.storage.tables.map((table) => {
        if (table.table === "silver.events") {
          return { ...table, rows: newMeta.row_counts.silver_events, data_files: metaDays.length, data_bytes: silverBytes };
        }
        const key = table.table.replace("gold.", "");
        return table.table.startsWith("gold.") && newMeta.row_counts.gold[key] !== undefined
          ? { ...table, rows: newMeta.row_counts.gold[key], data_bytes: Math.round(table.data_bytes * (metaDays.length / 2)) }
          : table;
      }),
    },
    dq_summary: {
      results: checksAll.length,
      passed: checksAll.filter((check) => check.passed).length,
      failed_critical: checksAll.filter((check) => !check.passed && check.severity === "critical").length,
      failed_warning: checksAll.filter((check) => !check.passed && check.severity === "warning").length,
    },
    runs,
  };

  const files = {
    "meta.json": newMeta,
    "overview.json": {
      ...overview,
      window: { first_day: allDays[0], last_day: allDays[allDays.length - 1], days: allDays.length },
      totals: {
        events,
        bot_events: botEvents,
        bot_share: Number((botEvents / events).toFixed(4)),
        event_types: types.length,
        prs_opened: sum(prRows.map((row) => row.prs_opened)),
        prs_closed: sum(prRows.map((row) => row.prs_closed)),
        prs_merged: sum(prRows.map((row) => row.prs_merged)),
      },
      by_event_type: byType,
      by_day: byDayOverview,
    },
    "daily_activity.json": { ...activity, rows: activityRows },
    "hourly_heatmap.json": { ...heatmap, rows: heatmapRows },
    "top_repos.json": { ...repos, window: windowList, by_day: byDay },
    "pr_flow.json": { ...prFlow, totals: prTotals, rows: prRows },
    "source_health.json": newHealth,
    "pipeline.json": newPipeline,
  };

  await mkdir(out, { recursive: true });
  for (const [name, content] of Object.entries(files)) {
    await writeFile(path.join(out, name), JSON.stringify(content));
  }
  console.log(
    `make-fixture: SYNTHETIC exports written to ${out}: ${metaDays.length} days, ${events.toLocaleString("en-US")} events, ${runs.length} runs`,
  );
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
