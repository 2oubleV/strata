// Pure transformations from the exports to what the pages draw. Nothing here
// knows a count in advance: the window, the days and the hours all come from
// the files, so the same code serves two demo days and a month.

import { dayLabel, dayRangeLabel, daysBetween, dayShort, dayToUtc, parseDay, percentAuto, plural } from "./format.ts";
import type { DailyActivity, HourlyHeatmap, Meta, Overview, PrFlow, SourceHealth, TopRepos } from "./schemas.ts";
import { EVENT_TYPE_ORDER, OTHER_COLOR, SERIES_COLORS } from "./site.ts";

export type DayCoverage = {
  day: string;
  hoursIngested: number;
  hoursMissing: number;
  partial: boolean;
  // "2 of 24 hours", only for a partial day.
  note?: string;
};

export function dayCoverage(meta: Meta): Map<string, DayCoverage> {
  return new Map(
    meta.days.map((day) => {
      const partial = day.hours_ingested < 24;
      return [
        day.day,
        {
          day: day.day,
          hoursIngested: day.hours_ingested,
          hoursMissing: day.hours_missing,
          partial,
          note: partial ? `${day.hours_ingested} of 24 hours` : undefined,
        },
      ];
    }),
  );
}

export type DayCategory = {
  key: string;
  label: string;
  short: string;
  group: string;
  note?: string;
  partial?: boolean;
  gapBefore?: string;
};

// The loaded days as chart categories, with the caveat of a partial day and
// a marker where two days do not follow each other.
export function dayCategories(days: string[], coverage: Map<string, DayCoverage>): DayCategory[] {
  return days.map((day, index) => {
    const previous = index > 0 ? days[index - 1] : null;
    const skipped = previous ? daysBetween(previous, day) - 1 : 0;
    return {
      key: day,
      label: dayLabel(day),
      short: dayShort(day),
      group: String(parseDay(day).year),
      note: coverage.get(day)?.note,
      partial: coverage.get(day)?.partial ?? false,
      gapBefore: skipped > 0 ? `${plural(skipped, "day")} not loaded` : undefined,
    };
  });
}

export type Series = { key: string; label: string; color: string };

const MAX_TYPE_SERIES = 7;

// The most frequent event types of the window get a colour each, in the fixed
// order of EVENT_TYPE_ORDER; everything else folds into "Other types".
export function eventTypeSeries(
  overview: Overview,
  activity: DailyActivity,
  days: string[],
): { series: Series[]; values: number[][]; folded: number } {
  const ranked = [...overview.by_event_type].sort((a, b) => b.events - a.events);
  const kept = new Set(ranked.slice(0, MAX_TYPE_SERIES).map((item) => item.event_type));
  const order = (type: string) => {
    const index = (EVENT_TYPE_ORDER as readonly string[]).indexOf(type);
    return index === -1 ? EVENT_TYPE_ORDER.length : index;
  };
  const types = [...kept].sort((a, b) => order(a) - order(b) || a.localeCompare(b));
  const folded = ranked.length - types.length;

  const series: Series[] = types.map((type, index) => ({
    key: type,
    label: type.replace(/Event$/, ""),
    color: SERIES_COLORS[index],
  }));
  if (folded > 0) series.push({ key: "other", label: `Other types (${folded})`, color: OTHER_COLOR });

  const dayIndex = new Map(days.map((day, index) => [day, index]));
  const typeIndex = new Map(types.map((type, index) => [type, index]));
  const values = days.map(() => series.map(() => 0));
  for (const row of activity.rows) {
    const d = dayIndex.get(row.day);
    if (d === undefined) continue;
    const s = typeIndex.get(row.event_type) ?? (folded > 0 ? series.length - 1 : undefined);
    if (s === undefined) continue;
    values[d][s] += row.events;
  }
  return { series, values, folded };
}

export function botSeries(overview: Overview, days: string[]): { series: Series[]; values: number[][] } {
  const byDay = new Map(overview.by_day.map((row) => [row.day, row]));
  return {
    series: [
      { key: "human", label: "People", color: SERIES_COLORS[0] },
      { key: "bot", label: "Bots", color: SERIES_COLORS[1] },
    ],
    values: days.map((day) => {
      const row = byDay.get(day);
      return [row?.human_events ?? 0, row?.bot_events ?? 0];
    }),
  };
}

export function prFlowSeries(prFlow: PrFlow, days: string[]): { series: Series[]; values: number[][] } {
  const dayIndex = new Map(days.map((day, index) => [day, index]));
  const values = days.map(() => [0, 0, 0]);
  for (const row of prFlow.rows) {
    const d = dayIndex.get(row.day);
    if (d === undefined) continue;
    values[d][0] += row.prs_opened;
    values[d][1] += row.prs_merged;
    values[d][2] += row.prs_closed;
  }
  return {
    series: [
      { key: "opened", label: "Opened", color: SERIES_COLORS[0] },
      { key: "merged", label: "Merged", color: SERIES_COLORS[1] },
      { key: "closed", label: "Closed without merge", color: SERIES_COLORS[2] },
    ],
    values,
  };
}

export type HeatRow = { key: string; label: string; short: string; note?: string; hours: (number | null)[] };

export function heatmapRows(heatmap: HourlyHeatmap, days: string[], coverage: Map<string, DayCoverage>): HeatRow[] {
  const byDay = new Map<string, (number | null)[]>(days.map((day) => [day, Array<number | null>(24).fill(null)]));
  for (const row of heatmap.rows) {
    const hours = byDay.get(row.day);
    if (hours) hours[row.hour_utc] = row.events;
  }
  const sameYear = new Set(days.map((day) => parseDay(day).year)).size === 1;
  return days.map((day) => ({
    key: day,
    label: dayLabel(day),
    short: sameYear ? dayShort(day) : dayLabel(day),
    note: coverage.get(day)?.note,
    hours: byDay.get(day) ?? [],
  }));
}

export type RepoScope = {
  key: string;
  label: string;
  description: string;
  sourceRows: string;
  note?: string;
  rows: {
    rank: number;
    repo: string;
    stars: number;
    forks: number;
    prsOpened: number;
    pushes: number;
    daysInTop?: number;
  }[];
};

export function repoScopes(topRepos: TopRepos, coverage: Map<string, DayCoverage>): RepoScope[] {
  const days = Object.keys(topRepos.by_day).sort();
  const scopes: RepoScope[] = [];
  if (topRepos.window.length > 0) {
    scopes.push({
      key: "window",
      label: days.length === 1 ? "The loaded day" : `All ${days.length} loaded days`,
      description: days.length === 1 ? `on ${dayLabel(days[0])}` : `over the ${days.length} loaded days`,
      sourceRows: `first ${topRepos.window.length} repositories over ${plural(days.length, "day")}`,
      rows: topRepos.window.map((repo, index) => ({
        rank: index + 1,
        repo: repo.repo_name,
        stars: repo.stars,
        forks: repo.forks,
        prsOpened: repo.prs_opened,
        pushes: repo.pushes,
        daysInTop: repo.days_in_top,
      })),
    });
  }
  for (const day of days) {
    const note = coverage.get(day)?.note;
    scopes.push({
      key: day,
      label: note ? `${dayLabel(day)} (${note})` : dayLabel(day),
      description: `on ${dayLabel(day)}`,
      sourceRows: `first ${topRepos.by_day[day].length} repositories of ${dayLabel(day)}`,
      note: note ? `This day holds ${note}.` : undefined,
      rows: topRepos.by_day[day].map((repo) => ({
        rank: repo.rank,
        repo: repo.repo_name,
        stars: repo.stars,
        forks: repo.forks,
        prsOpened: repo.prs_opened,
        pushes: repo.pushes,
      })),
    });
  }
  return scopes;
}

const DAY_MS = 86_400_000;

export function dayNumber(day: string): number {
  return Math.round(dayToUtc(day) / DAY_MS);
}

export type ProbePoint = [number, number, number | null, 0 | 1];

export function probePoints(sourceHealth: SourceHealth): ProbePoint[] {
  return sourceHealth.series.map((point) => [
    dayNumber(point.hour.slice(0, 10)),
    point.file_bytes,
    point.completeness_ratio,
    point.is_missing ? 1 : 0,
  ]);
}

export function monthPoints(sourceHealth: SourceHealth) {
  return sourceHealth.monthly.map((month) => {
    const [year, index] = month.month.split("-").map(Number);
    return {
      month: month.month,
      from: Math.round(Date.UTC(year, index - 1, 1) / DAY_MS),
      to: Math.round(Date.UTC(year, index, 1) / DAY_MS),
      sampled: month.hours_sampled,
      missing: month.hours_missing,
      medianBytes: month.median_file_bytes,
      median: month.median_ratio,
      lowest: month.min_ratio,
    };
  });
}

function median(values: number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

export type IngestedMark = {
  key: string;
  from: number;
  to: number;
  ratio: number | null;
  label: string;
  detail: string;
};

// Loaded days as annotations of the completeness curve. Days less than
// `joinWithinDays` apart share one annotation, so a month of days reads as
// one range instead of thirty labels.
export function ingestedMarks(sourceHealth: SourceHealth, joinWithinDays = 45): IngestedMark[] {
  const days = [...sourceHealth.ingested_days].sort((a, b) => a.day.localeCompare(b.day));
  const clusters: (typeof days)[] = [];
  for (const day of days) {
    const current = clusters[clusters.length - 1];
    if (current && daysBetween(current[current.length - 1].day, day.day) <= joinWithinDays) current.push(day);
    else clusters.push([day]);
  }
  return clusters.map((cluster) => {
    const first = cluster[0];
    const last = cluster[cluster.length - 1];
    const ratios = cluster.map((day) => day.completeness_ratio).filter((value): value is number => value !== null);
    const ratio = median(ratios);
    if (cluster.length === 1) {
      return {
        key: first.day,
        from: dayNumber(first.day),
        to: dayNumber(first.day),
        ratio,
        label: `${dayLabel(first.day)}: ${ratio === null ? "no baseline" : percentAuto(ratio)}`,
        detail: `${first.hours} of 24 hours`,
      };
    }
    return {
      key: `${first.day}_${last.day}`,
      from: dayNumber(first.day),
      to: dayNumber(last.day),
      ratio,
      label: `${cluster.length} days, ${dayRangeLabel(first.day, last.day)}: ${
        ratio === null ? "no baseline" : `median ${percentAuto(ratio)}`
      }`,
      detail: `one of ${cluster.length} days between ${dayRangeLabel(first.day, last.day)}`,
    };
  });
}

// How much of the reference window (the target of the full backfill) is loaded.
export function referenceCoverage(meta: Meta): { loaded: number; total: number } {
  const { start, end, days } = meta.reference_window;
  const loaded = meta.days_present.filter((day) => day >= start && day <= end).length;
  return { loaded, total: days };
}

// "10 Sep 2025 (2 of 24 hours) and 21 Dec 2026 (24 of 24 hours)", or a count
// and a range when there are too many days to name.
export function loadedDaysSentence(meta: Meta): string {
  const days = meta.days;
  if (days.length === 0) return "No day is loaded yet.";
  const describe = (day: (typeof days)[number]) => `${dayLabel(day.day)} (${day.hours_ingested} of 24 hours)`;
  if (days.length <= 3) {
    const parts = days.map(describe);
    const list = parts.length === 1 ? parts[0] : `${parts.slice(0, -1).join(", ")} and ${parts[parts.length - 1]}`;
    return `${plural(days.length, "day")} loaded: ${list}.`;
  }
  const partial = days.filter((day) => day.hours_ingested < 24).length;
  const range = dayRangeLabel(days[0].day, days[days.length - 1].day);
  return `${plural(days.length, "day")} loaded, ${range}${
    partial > 0 ? `, ${partial} of them partial` : ", all of them complete"
  }.`;
}

export function sum(values: number[]): number {
  return values.reduce((total, value) => total + value, 0);
}
