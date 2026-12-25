// Checks that figures shown on the pages are the values of the JSON exports.
//
// The pages tag their headline figures with a `data-check` attribute. This
// script opens the site in a headless Chromium, reads those elements, and
// compares their text with strings it formats itself from the JSON files: it
// shares no code with the site, so a formatting or wiring mistake on either
// side shows up as a difference.
//
// Percentages are computed here from the two counts they are made of, never
// from the ratios the files carry rounded to four decimals: a page that
// formatted one of those would round twice, and this check would show it.
//
//   pnpm build && pnpm check-numbers
//
// Options:
//   --base <url>   site to read (default http://127.0.0.1:3101; started on
//                  demand like the screenshot script)
//   --data <dir>   the JSON files the site was built from (default: data)

import { readFile } from "node:fs/promises";
import path from "node:path";

import { chromium } from "playwright";

import { ensureServer, option, settle, webRoot } from "./lib.mjs";

const base = option("--base", "http://127.0.0.1:3101").replace(/\/$/, "");
const dataDir = path.resolve(webRoot, option("--data", "data"));

const load = async (name) => JSON.parse(await readFile(path.join(dataDir, name), "utf8"));

// Independent formatting. Spaces are compared after turning no-break spaces
// into plain ones.
const grouped = (value) => Math.round(value).toLocaleString("en-US");
const fixed = (value, digits) =>
  value.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits });
const pct = (fraction, digits) => `${fixed(fraction * 100, digits)}%`;
const pctAuto = (fraction) => pct(fraction, fraction * 100 < 1 ? 2 : fraction * 100 < 99.95 ? 1 : 0);
const mb = (value) => `${fixed(value / 1e6, 1)} MB`;
// The unit a reader would pick: 39.7 MB, 2.3 GB, 8 GB.
const size = (value) => {
  const units = ["bytes", "KB", "MB", "GB", "TB"];
  let unit = 0;
  let scaled = value;
  while (scaled >= 1000 && unit < units.length - 1) {
    scaled /= 1000;
    unit += 1;
  }
  const whole = unit === 0 || scaled >= 100 || Number.isInteger(scaled);
  return `${fixed(scaled, whole ? 0 : 1)} ${units[unit]}`;
};
const secs = (value) => {
  if (value >= 60) return `${Math.floor(value / 60)} min ${Math.round(value - Math.floor(value / 60) * 60)} s`;
  return `${fixed(value, value < 10 ? 2 : 1)} s`;
};
const utcMinute = (instant) => {
  const date = new Date(instant);
  const month = date.toLocaleString("en-GB", { month: "short", timeZone: "UTC" });
  const two = (number) => String(number).padStart(2, "0");
  return `${date.getUTCDate()} ${month} ${date.getUTCFullYear()}, ${two(date.getUTCHours())}:${two(date.getUTCMinutes())} UTC`;
};

const clean = (text) => text.replace(/\u00a0/g, " ").replace(/\s+/g, " ").trim();

async function main() {
  const [meta, overview, prFlow, sourceHealth, pipeline] = await Promise.all(
    ["meta.json", "overview.json", "pr_flow.json", "source_health.json", "pipeline.json"].map(load),
  );

  // Ratios from the counts (see the note at the top of this file).
  const ratio = (part, whole) => (whole > 0 ? part / whole : null);
  const total = (values) => values.reduce((sum, value) => sum + value, 0);
  const baselineOfHour = new Map(sourceHealth.baseline.by_hour.map((hour) => [hour.hour_utc, hour.baseline_bytes]));
  const lastPoint = [...sourceHealth.series].sort((a, b) => a.hour.localeCompare(b.hour)).at(-1);
  const latestRatio = lastPoint
    ? ratio(lastPoint.file_bytes, baselineOfHour.get(Number(lastPoint.hour.slice(11, 13))) ?? 0)
    : null;
  const dayRatio = (day) => {
    const hours = sourceHealth.ingested.filter((hour) => hour.hour.startsWith(day) && hour.baseline_bytes !== null);
    return ratio(total(hours.map((hour) => hour.file_bytes)), total(hours.map((hour) => hour.baseline_bytes)));
  };
  const leading = overview.by_event_type[0];

  const fewDays = meta.days_present.length <= 7;
  const fewRuns = pipeline.runs.length <= 7;
  const people = prFlow.totals.find((row) => !row.is_bot);
  const failing = pipeline.runs.flatMap((run) => run.dq).find((check) => !check.passed);
  const silverTable = pipeline.storage.tables.find((table) => table.table === "silver.events");

  // [page, key, expected, how to compare, what it is]
  const checks = [
    ["/", "strip.bronze", `${grouped(meta.row_counts.bronze_lines)} lines`, "equals", "meta.row_counts.bronze_lines"],
    ["/", "strip.silver", `${grouped(meta.row_counts.silver_events)} rows`, "equals", "meta.row_counts.silver_events"],
    ["/", "strip.generated", utcMinute(meta.generated_at), "equals", "meta.generated_at"],
    ["/", "hero.latest_ratio", pctAuto(latestRatio), "equals", "source_health: latest file_bytes / baseline_bytes of its hour"],
    ["/", "overview.events", grouped(overview.totals.events), "equals", "overview.totals.events"],
    ["/", "overview.bot_share", pct(ratio(overview.totals.bot_events, overview.totals.events), 1), "equals", "overview.totals.bot_events / events"],
    ["/", "overview.lead_share", pct(ratio(leading.events, overview.totals.events), 1), "equals", `overview: ${leading.event_type} events / totals.events`],
    ["/", "overview.prs_opened", grouped(overview.totals.prs_opened), "equals", "overview.totals.prs_opened"],
    ["/", "overview.event_types", grouped(overview.totals.event_types), "equals", "overview.totals.event_types"],
    ["/", "prs.merge_rate.people", pct(ratio(people.prs_merged, people.prs_merged + people.prs_closed), 1), "equals", "pr_flow.totals[people]: prs_merged / (prs_merged + prs_closed)"],
    ["/source-health", "health.latest_ratio", pctAuto(latestRatio), "equals", "source_health: latest file_bytes / baseline_bytes of its hour"],
    ["/source-health", "health.hours_sampled", grouped(sourceHealth.summary.hours_sampled), "equals", "source_health.summary.hours_sampled"],
    ["/source-health", "health.hours_missing", grouped(sourceHealth.summary.hours_missing), "equals", "source_health.summary.hours_missing"],
    ...sourceHealth.baseline.by_hour.map((hour) => [
      "/source-health",
      `health.baseline.${hour.hour_utc}`,
      mb(hour.baseline_bytes),
      "equals",
      `source_health.baseline.by_hour[${hour.hour_utc}h].baseline_bytes`,
    ]),
    ["/pipeline", "pipeline.storage_used", size(pipeline.storage.used_bytes), "equals", "pipeline.storage.used_bytes"],
    ["/pipeline", "storage.used", size(pipeline.storage.used_bytes), "equals", "pipeline.storage.used_bytes"],
    ["/pipeline", "storage.ratio", pctAuto(pipeline.storage.used_bytes / pipeline.storage.budget_bytes), "equals", "pipeline.storage.used_bytes / budget_bytes"],
    ["/pipeline", "storage.budget", size(pipeline.storage.budget_bytes), "equals", "pipeline.storage.budget_bytes"],
    ["/pipeline", "pipeline.dq_passed", `${grouped(pipeline.dq_summary.passed)} of ${grouped(pipeline.dq_summary.results)}`, "equals", "pipeline.dq_summary"],
    ["/pipeline", "layers.bronze_lines", grouped(meta.row_counts.bronze_lines), "equals", "meta.row_counts.bronze_lines"],
    ["/pipeline", "layers.silver_events", grouped(meta.row_counts.silver_events), "equals", "meta.row_counts.silver_events"],
    ["/pipeline", "layers.quarantine", grouped(meta.row_counts.quarantine), "equals", "meta.row_counts.quarantine"],
    ["/pipeline", "layers.duplicates", grouped(meta.row_counts.duplicates_removed), "equals", "meta.row_counts.duplicates_removed"],
    ["/pipeline", "pipeline.latest_seconds", secs(pipeline.runs[0].task_seconds), "equals", "pipeline.runs[0].task_seconds"],
    ["/pipeline", "storage.rows.silver.events", grouped(silverTable.rows), "equals", "pipeline.storage.tables[silver.events].rows"],
    ["/architecture", "arch.events", grouped(meta.row_counts.silver_events), "equals", "meta.row_counts.silver_events"],
    ["/architecture", "arch.storage", size(pipeline.storage.used_bytes), "starts", "pipeline.storage.used_bytes"],
  ];

  if (failing) {
    // A recorded value is shown with every decimal it has, never rounded again.
    const recorded = failing.observed === null ? "not known" : failing.observed.toLocaleString("en-US", { maximumFractionDigits: 10 });
    checks.push(["/pipeline", "quality.failing_observed", recorded, "equals", "first failed check, observed as recorded"]);
  }

  // Per day figures are drawn as labels only while the days fit in rows.
  if (fewDays) {
    for (const day of overview.by_day) {
      checks.push(["/", `events.${day.day}`, grouped(day.events), "equals", `overview.by_day[${day.day}].events`]);
    }
    for (const day of sourceHealth.ingested_days) {
      if (dayRatio(day.day) === null) continue;
      const expected = pctAuto(dayRatio(day.day));
      checks.push(["/source-health", `health.day_ratio.${day.day}`, expected, "equals", `source_health.ingested[${day.day}]: file_bytes / baseline_bytes`]);
    }
    for (const day of meta.days) {
      checks.push(["/pipeline", `layers.day_bronze.${day.day}`, grouped(day.bronze_lines), "equals", `meta.days[${day.day}].bronze_lines`]);
    }
  }
  // Days far apart get one annotation each on the completeness curve.
  const sortedDays = [...sourceHealth.ingested_days].sort((a, b) => a.day.localeCompare(b.day));
  sortedDays.forEach((day, index) => {
    const gap = (a, b) => Math.round((Date.parse(b) - Date.parse(a)) / 86_400_000);
    const alone =
      (index === 0 || gap(sortedDays[index - 1].day, day.day) > 45) &&
      (index === sortedDays.length - 1 || gap(day.day, sortedDays[index + 1].day) > 45);
    if (alone && dayRatio(day.day) !== null) {
      checks.push(["/", `collapse.mark.${day.day}`, pctAuto(dayRatio(day.day)), "ends", `source_health.ingested[${day.day}]: file_bytes / baseline_bytes`]);
    }
  });
  if (fewRuns) {
    for (const run of pipeline.runs) {
      checks.push(["/pipeline", `pipeline.run_seconds.${run.run_id}`, secs(run.task_seconds), "equals", `pipeline.runs[${run.run_id}].task_seconds`]);
    }
  }

  const stopServer = await ensureServer(base, "check-numbers");
  const browser = await chromium.launch({ headless: true });
  const failures = [];
  let passed = 0;
  try {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const pages = [...new Set(checks.map((check) => check[0]))];
    for (const route of pages) {
      const tab = await context.newPage();
      await tab.goto(base + route, { waitUntil: "networkidle" });
      await settle(tab);
      const shown = await tab.evaluate(() =>
        Object.fromEntries(
          [...document.querySelectorAll("[data-check]")].map((element) => [
            element.getAttribute("data-check"),
            element.textContent ?? "",
          ]),
        ),
      );
      for (const [page, key, expected, mode, what] of checks.filter((check) => check[0] === route)) {
        const actual = shown[key] === undefined ? undefined : clean(shown[key]);
        const ok =
          actual !== undefined &&
          (mode === "equals" ? actual === expected : mode === "starts" ? actual.startsWith(expected) : actual.endsWith(expected));
        const line = `${page.padEnd(15)} ${key.padEnd(52)} ${String(actual ?? "(not on the page)").padEnd(26)} ${what}`;
        if (ok) {
          passed += 1;
          console.log(`ok    ${line}`);
        } else {
          failures.push(`${line}  expected "${expected}"`);
          console.log(`FAIL  ${line}  expected "${expected}"`);
        }
      }
      await tab.close();
    }
  } finally {
    await browser.close();
    stopServer();
  }

  console.log(`check-numbers: ${passed} of ${checks.length} figures on screen equal the values of ${dataDir}`);
  if (failures.length > 0 || passed < 10) process.exit(1);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
