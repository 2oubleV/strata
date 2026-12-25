// The site against the real exports: every file obeys its schema, and what
// the pages derive from them adds up to what the files say.

import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { test } from "node:test";

import {
  botSeries,
  dayCategories,
  dayCoverage,
  eventTypeSeries,
  heatmapRows,
  ingestedMarks,
  loadedDaysSentence,
  prFlowSeries,
  referenceCoverage,
} from "../lib/derive.ts";
import { EXPORT_FILES, exportSchemas, type Dataset } from "../lib/schemas.ts";

const webRoot = path.resolve(import.meta.dirname, "..");
const exportsDir = path.resolve(webRoot, "..", "exports");
const dir = existsSync(path.join(exportsDir, "meta.json")) ? exportsDir : path.join(webRoot, "data");

function load(name: (typeof EXPORT_FILES)[number]) {
  return exportSchemas[name].parse(JSON.parse(readFileSync(path.join(dir, name), "utf8")));
}

const data = {
  meta: load("meta.json"),
  overview: load("overview.json"),
  dailyActivity: load("daily_activity.json"),
  hourlyHeatmap: load("hourly_heatmap.json"),
  topRepos: load("top_repos.json"),
  prFlow: load("pr_flow.json"),
  sourceHealth: load("source_health.json"),
  pipeline: load("pipeline.json"),
} as Dataset;

const days = data.meta.days_present;
const coverage = dayCoverage(data.meta);
const sum = (values: number[]) => values.reduce((total, value) => total + value, 0);

test("the eight export files obey their schema", () => {
  assert.equal(EXPORT_FILES.length, 8);
  assert.ok(days.length > 0);
});

test("a broken file is refused, with the path of the problem", () => {
  const broken = JSON.parse(readFileSync(path.join(dir, "meta.json"), "utf8"));
  delete broken.row_counts.silver_events;
  const result = exportSchemas["meta.json"].safeParse(broken);
  assert.equal(result.success, false);
  assert.deepEqual(result.error?.issues[0]?.path, ["row_counts", "silver_events"]);
});

test("event types, folded to eight series, still add up to each day", () => {
  const { series, values } = eventTypeSeries(data.overview, data.dailyActivity, days);
  assert.ok(series.length <= 8);
  data.overview.by_day.forEach((day) => {
    assert.equal(sum(values[days.indexOf(day.day)]), day.events, day.day);
  });
});

test("bots and people add up to each day", () => {
  const { values } = botSeries(data.overview, days);
  data.overview.by_day.forEach((day) => {
    assert.equal(sum(values[days.indexOf(day.day)]), day.events, day.day);
  });
});

test("pull request series add up to the totals of the file", () => {
  const { values } = prFlowSeries(data.prFlow, days);
  assert.equal(sum(values.map((row) => row[0])), data.overview.totals.prs_opened);
  assert.equal(sum(values.map((row) => row[1])), data.overview.totals.prs_merged);
  assert.equal(sum(values.map((row) => row[2])), data.overview.totals.prs_closed);
});

test("a partial day says so, and a hole between two days is visible", () => {
  const categories = dayCategories(days, coverage);
  data.meta.days.forEach((day, index) => {
    const partial = day.hours_ingested < 24;
    assert.equal(categories[index].partial, partial);
    assert.equal(categories[index].note, partial ? `${day.hours_ingested} of 24 hours` : undefined);
  });
  categories.slice(1).forEach((category, index) => {
    const consecutive = Date.parse(days[index + 1]) - Date.parse(days[index]) === 86_400_000;
    assert.equal(category.gapBefore === undefined, consecutive);
  });
  assert.match(loadedDaysSentence(data.meta), /loaded/);
});

test("the heatmap keeps unloaded hours as unknown, not as zero", () => {
  const rows = heatmapRows(data.hourlyHeatmap, days, coverage);
  data.meta.days.forEach((day, index) => {
    const known = rows[index].hours.filter((value) => value !== null).length;
    assert.equal(known, day.hours_ingested, day.day);
  });
});

test("loaded days far apart get one annotation each, close ones share one", () => {
  const marks = ingestedMarks(data.sourceHealth);
  assert.ok(marks.length >= 1);
  assert.ok(marks.length <= data.sourceHealth.ingested_days.length);
  const close = ingestedMarks(
    {
      ...data.sourceHealth,
      ingested_days: ["2025-08-01", "2025-08-02", "2025-08-03"].map((day) => ({
        ...data.sourceHealth.ingested_days[0],
        day,
        completeness_ratio: 0.9,
      })),
    },
    45,
  );
  assert.equal(close.length, 1);
  assert.equal(close[0].ratio, 0.9);
});

test("the reference window counts only the days inside it", () => {
  const { loaded, total } = referenceCoverage(data.meta);
  const { start, end } = data.meta.reference_window;
  assert.equal(total, data.meta.reference_window.days);
  assert.equal(loaded, days.filter((day) => day >= start && day <= end).length);
});
