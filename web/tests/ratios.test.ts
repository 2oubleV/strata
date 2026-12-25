// One rounding, not two. The exports carry ratios rounded to four decimals;
// a page that formatted them would round a second time. These tests hold the
// case that showed it, and check on the real exports that the ratios taken
// from the counts are the same quantities as the rounded ones of the files.

import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { test } from "node:test";

import { percent, percentAuto, percentRecorded } from "../lib/format.ts";
import {
  checkRatio,
  exactOverview,
  exactPipeline,
  exactPrFlow,
  exactSourceHealth,
  ratioOf,
} from "../lib/ratios.ts";
import {
  overviewSchema,
  pipelineSchema,
  prFlowSchema,
  sourceHealthSchema,
  type DqResult,
  type Overview,
} from "../lib/schemas.ts";

const webRoot = path.resolve(import.meta.dirname, "..");
const exportsDir = path.resolve(webRoot, "..", "exports");
const dir = existsSync(path.join(exportsDir, "meta.json")) ? exportsDir : path.join(webRoot, "data");

function read(name: string): unknown {
  return JSON.parse(readFileSync(path.join(dir, name), "utf8"));
}

// The file holds `exact` rounded to four decimals: half a unit of the fourth
// decimal at most. `slack` is for a statistic of rounded values (a median).
function agrees(exact: number | null, inFile: number | null, what: string, slack = 0) {
  if (exact === null || inFile === null) {
    assert.equal(exact, inFile, `${what}: one side has no value`);
    return;
  }
  assert.ok(
    Math.abs(exact - inFile) <= 0.00005 + slack + 1e-9,
    `${what}: ${exact} from the counts, ${inFile} in the file`,
  );
}

test("a share is taken from the counts: 69,803,760 of 111,241,592 events is 62.7%", () => {
  // overview.json of the 32 day lake, 25 Dec 2026: the true share is
  // 0.62749..., the file says 0.6275.
  const overview: Overview = {
    generated_at: "2026-12-25T19:11:56Z",
    window: { first_day: "2025-08-01", last_day: "2026-12-21", days: 32 },
    totals: {
      events: 111_241_592,
      bot_events: 31_426_197,
      bot_share: 0.2825,
      event_types: 16,
      prs_opened: 4_375_507,
      prs_closed: 874_545,
      prs_merged: 2_951_489,
    },
    by_event_type: [{ event_type: "PushEvent", events: 69_803_760, bot_events: 21_047_904, share: 0.6275 }],
    by_day: [],
  };
  // What formatting the rounded field printed.
  assert.equal(percent(overview.by_event_type[0].share), "62.8%");
  // What the pages print now.
  const exact = exactOverview(overview);
  assert.equal(percent(exact.by_event_type[0].share), "62.7%");
  assert.equal(exact.by_event_type[0].share, 69_803_760 / 111_241_592);
  assert.equal(exact.totals.bot_share, 31_426_197 / 111_241_592);
  // The counts are not touched.
  assert.equal(exact.by_event_type[0].events, 69_803_760);
  assert.equal(exact.totals.events, 111_241_592);
});

test("a ratio without a denominator is unknown, not zero", () => {
  assert.equal(ratioOf(5, 0), null);
  assert.equal(ratioOf(5, null), null);
  assert.equal(ratioOf(5, undefined), null);
  assert.equal(ratioOf(0, 8), 0);
  const empty = exactPrFlow({
    generated_at: "2026-12-25T19:11:56Z",
    definitions: { prs_opened: "", prs_closed: "", prs_merged: "", merge_rate: "" },
    totals: [{ is_bot: false, prs_opened: 3, prs_closed: 0, prs_merged: 0, merge_rate: 0.5 }],
    rows: [],
  });
  assert.equal(empty.totals[0].merge_rate, null);
});

test("event type shares, bot share and merge rates of the real exports come from their counts", () => {
  const overview = overviewSchema.parse(read("overview.json"));
  const exact = exactOverview(overview);
  assert.ok(overview.by_event_type.length > 0);
  overview.by_event_type.forEach((row, index) => {
    assert.equal(exact.by_event_type[index].share, row.events / overview.totals.events);
    agrees(exact.by_event_type[index].share, row.share, `share of ${row.event_type}`);
  });
  agrees(exact.totals.bot_share, overview.totals.bot_share, "bot_share");

  const prFlow = prFlowSchema.parse(read("pr_flow.json"));
  const exactPrs = exactPrFlow(prFlow);
  prFlow.totals.forEach((row, index) => {
    agrees(exactPrs.totals[index].merge_rate, row.merge_rate, `merge_rate, is_bot ${row.is_bot}`);
  });

  const pipeline = pipelineSchema.parse(read("pipeline.json"));
  agrees(exactPipeline(pipeline).storage.used_ratio, pipeline.storage.used_ratio, "used_ratio");
});

test("completeness ratios of the real exports come from the bytes and the baseline", () => {
  const sourceHealth = sourceHealthSchema.parse(read("source_health.json"));
  const exact = exactSourceHealth(sourceHealth);

  assert.ok(sourceHealth.series.length > 0);
  sourceHealth.series.forEach((point, index) => {
    agrees(exact.series[index].completeness_ratio, point.completeness_ratio, `series ${point.hour}`);
  });
  sourceHealth.ingested.forEach((hour, index) => {
    agrees(exact.ingested[index].completeness_ratio, hour.completeness_ratio, `ingested hour ${hour.hour}`);
  });
  sourceHealth.ingested_days.forEach((day, index) => {
    agrees(exact.ingested_days[index].completeness_ratio, day.completeness_ratio, `ingested day ${day.day}`);
  });
  sourceHealth.monthly.forEach((month, index) => {
    // The file takes the median of ratios that were already rounded.
    agrees(exact.monthly[index].median_ratio, month.median_ratio, `median of ${month.month}`, 0.00005);
    agrees(exact.monthly[index].min_ratio, month.min_ratio, `lowest of ${month.month}`);
  });
  agrees(exact.summary.latest_ratio, sourceHealth.summary.latest_ratio, "latest_ratio");

  // Bytes and counts are the ones of the file.
  assert.deepEqual(
    exact.series.map((point) => point.file_bytes),
    sourceHealth.series.map((point) => point.file_bytes),
  );
});

test("a check keeps the value it recorded; a percentage of it comes from its counts when it has them", () => {
  const withCounts: DqResult = {
    check_name: "completeness_vs_baseline",
    severity: "warning",
    passed: false,
    observed: 0.7295,
    expected: 0.8,
    comparison: "gte",
    details: { file_bytes: 1_509_325_120, baseline_bytes: 2_068_957_805 },
  };
  const fromCounts = checkRatio(withCounts);
  assert.deepEqual(fromCounts, { value: 1_509_325_120 / 2_068_957_805, fromCounts: true });
  assert.equal(percentAuto(fromCounts!.value), "73.0%");

  const recordedOnly = checkRatio({ ...withCounts, details: null });
  assert.deepEqual(recordedOnly, { value: 0.7295, fromCounts: false });
  assert.equal(checkRatio({ ...withCounts, observed: null, details: null }), null);

  // A recorded value is printed with the decimals it has.
  assert.equal(percentRecorded(0.7295), "72.95%");
  assert.equal(percentRecorded(0.0558), "5.58%");
  assert.equal(percentRecorded(0.8), "80%");
  assert.equal(percentRecorded(1.0491), "104.91%");
});

test("the loader hands the pages ratios taken from the counts", () => {
  const loader = readFileSync(path.join(webRoot, "lib", "data.ts"), "utf8");
  assert.match(loader, /return exactRatios\(dataset\);/);
});
