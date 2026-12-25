// Every ratio a page prints is taken from the two counts it is made of, and
// is rounded once, when it is formatted.
//
// The exports also carry those ratios already rounded to four decimals
// (`share`, `bot_share`, `merge_rate`, `completeness_ratio`, `median_ratio`,
// `min_ratio`, `latest_ratio`, `used_ratio`). Formatting one of them rounds a
// second time: 69,803,760 PushEvent out of 111,241,592 events is 0.62749...,
// exported as 0.6275, which would print as 62.8% where the counts say 62.7%.
//
// `exactRatios` is applied once, when the dataset is loaded (lib/data.ts): it
// returns the same shape with every such field recomputed from the counts of
// the same files, so no page, chart or sentence can format a rounded ratio.
// The counts themselves are untouched.

import type { Dataset, DqResult, Overview, Pipeline, PrFlow, SourceHealth } from "./schemas.ts";

// part / whole, or null when there is nothing to divide by.
export function ratioOf(part: number, whole: number | null | undefined): number | null {
  return whole != null && whole > 0 ? part / whole : null;
}

function median(values: number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

function sum(values: number[]): number {
  return values.reduce((total, value) => total + value, 0);
}

// "2025-08-17T10:00:00Z" gives 10.
function hourOfDay(instant: string): number {
  return Number(instant.slice(11, 13));
}

export function exactOverview(overview: Overview): Overview {
  const { totals } = overview;
  return {
    ...overview,
    totals: { ...totals, bot_share: ratioOf(totals.bot_events, totals.events) },
    by_event_type: overview.by_event_type.map((row) => ({
      ...row,
      share: ratioOf(row.events, totals.events) ?? 0,
    })),
  };
}

// merge_rate = prs_merged / (prs_merged + prs_closed), as pr_flow.json defines it.
export function exactPrFlow(prFlow: PrFlow): PrFlow {
  return {
    ...prFlow,
    totals: prFlow.totals.map((row) => ({
      ...row,
      merge_rate: ratioOf(row.prs_merged, row.prs_merged + row.prs_closed),
    })),
  };
}

// completeness_ratio = file_bytes / baseline_bytes(hour of day). An hour of
// day without a baseline has no ratio; a missing file counts as 0 bytes.
export function exactSourceHealth(sourceHealth: SourceHealth): SourceHealth {
  const baselines = new Map(sourceHealth.baseline.by_hour.map((hour) => [hour.hour_utc, hour.baseline_bytes]));

  const series = sourceHealth.series.map((point) => ({
    ...point,
    completeness_ratio: ratioOf(point.file_bytes, baselines.get(hourOfDay(point.hour))),
  }));

  const ingested = sourceHealth.ingested.map((hour) => ({
    ...hour,
    completeness_ratio: ratioOf(hour.file_bytes, hour.baseline_bytes),
  }));

  // A loaded day: the bytes of its hours that have a baseline, over the sum
  // of those baselines.
  const hoursOfDay = new Map<string, typeof ingested>();
  for (const hour of ingested) {
    const day = hour.hour.slice(0, 10);
    const hours = hoursOfDay.get(day);
    if (hours) hours.push(hour);
    else hoursOfDay.set(day, [hour]);
  }
  const ingested_days = sourceHealth.ingested_days.map((day) => {
    const compared = (hoursOfDay.get(day.day) ?? []).filter((hour) => hour.baseline_bytes !== null);
    return {
      ...day,
      completeness_ratio: ratioOf(
        sum(compared.map((hour) => hour.file_bytes)),
        sum(compared.map((hour) => hour.baseline_bytes ?? 0)),
      ),
    };
  });

  // A month: median and lowest ratio of its sampled hours.
  const ratiosOfMonth = new Map<string, number[]>();
  for (const point of series) {
    if (point.completeness_ratio === null) continue;
    const month = point.hour.slice(0, 7);
    const ratios = ratiosOfMonth.get(month);
    if (ratios) ratios.push(point.completeness_ratio);
    else ratiosOfMonth.set(month, [point.completeness_ratio]);
  }
  const monthly = sourceHealth.monthly.map((month) => {
    const ratios = ratiosOfMonth.get(month.month) ?? [];
    return {
      ...month,
      median_ratio: median(ratios),
      min_ratio: ratios.length > 0 ? Math.min(...ratios) : null,
    };
  });

  // The latest sampled hour is the last point of the series.
  const last = series.reduce<(typeof series)[number] | null>(
    (latest, point) => (latest === null || point.hour > latest.hour ? point : latest),
    null,
  );

  return {
    ...sourceHealth,
    summary: { ...sourceHealth.summary, latest_ratio: last ? last.completeness_ratio : null },
    series,
    monthly,
    ingested_days,
    ingested,
  };
}

export function exactPipeline(pipeline: Pipeline): Pipeline {
  const { storage } = pipeline;
  return {
    ...pipeline,
    storage: { ...storage, used_ratio: ratioOf(storage.used_bytes, storage.budget_bytes) ?? 0 },
  };
}

export function exactRatios(dataset: Dataset): Dataset {
  return {
    ...dataset,
    overview: exactOverview(dataset.overview),
    prFlow: exactPrFlow(dataset.prFlow),
    sourceHealth: exactSourceHealth(dataset.sourceHealth),
    pipeline: exactPipeline(dataset.pipeline),
  };
}

// The value a check observed is a record of the run: it stays as the
// pipeline wrote it (pipeline.json is not rewritten above). When the check
// kept the two counts of a ratio in its details, a page that prints the
// ratio as a percentage takes it from them; otherwise it gets the recorded
// value, to be printed with all its decimals.
export function checkRatio(check: DqResult): { value: number; fromCounts: boolean } | null {
  const details = check.details as Record<string, unknown> | null | undefined;
  const part = details?.file_bytes;
  const whole = details?.baseline_bytes;
  if (typeof part === "number" && typeof whole === "number" && whole > 0) {
    return { value: part / whole, fromCounts: true };
  }
  return check.observed === null ? null : { value: check.observed, fromCounts: false };
}
