// Shape of the eight JSON exports, as documented in docs/EXPORTS.md and as the
// pipeline really writes them. Every file is validated against its schema when
// it is loaded: a contract break fails the build instead of drawing a wrong
// chart. Unknown keys are accepted (the contract allows additive changes).

import { z } from "zod";

const isoDay = z.string().regex(/^\d{4}-\d{2}-\d{2}$/, "expected a day, YYYY-MM-DD");
const isoMonth = z.string().regex(/^\d{4}-\d{2}$/, "expected a month, YYYY-MM");
const isoInstant = z
  .string()
  .regex(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/, "expected a UTC timestamp, YYYY-MM-DDTHH:MM:SSZ");
const count = z.number().int().nonnegative();
const ratio = z.number().nonnegative();

export const metaSchema = z.object({
  generated_at: isoInstant,
  pipeline_version: z.string(),
  environment: z.string(),
  source: z.object({ name: z.string(), url: z.string() }),
  reference_window: z.object({ start: isoDay, end: isoDay, days: count }),
  days_present: z.array(isoDay),
  row_counts: z.object({
    bronze_lines: count,
    silver_events: count,
    quarantine: count,
    duplicates_removed: count,
    gold: z.record(z.string(), count),
  }),
  days: z.array(
    z.object({
      day: isoDay,
      hours_ingested: count.max(24),
      hours_missing: count.max(24),
      bronze_files_retained: count,
      bronze_bytes: count,
      bronze_lines: count,
      silver_rows: count,
      silver_bytes: count,
      quarantine_rows: count,
      duplicates_removed: count,
      gold_events: count,
    }),
  ),
});

export const overviewSchema = z.object({
  generated_at: isoInstant,
  window: z.object({
    first_day: isoDay.nullable(),
    last_day: isoDay.nullable(),
    days: count,
  }),
  totals: z.object({
    events: count,
    bot_events: count,
    bot_share: ratio.nullable(),
    event_types: count,
    prs_opened: count,
    prs_closed: count,
    prs_merged: count,
  }),
  by_event_type: z.array(
    z.object({
      event_type: z.string(),
      events: count,
      bot_events: count,
      share: ratio,
    }),
  ),
  by_day: z.array(
    z.object({
      day: isoDay,
      events: count,
      bot_events: count,
      human_events: count,
      top_event_type: z.string().nullable(),
    }),
  ),
});

export const dailyActivitySchema = z.object({
  generated_at: isoInstant,
  rows: z.array(
    z.object({
      day: isoDay,
      event_type: z.string(),
      is_bot: z.boolean(),
      events: count,
      distinct_actors: count,
      distinct_repos: count,
    }),
  ),
});

export const hourlyHeatmapSchema = z.object({
  generated_at: isoInstant,
  rows: z.array(
    z.object({
      day: isoDay,
      hour_utc: z.number().int().min(0).max(23),
      events: count,
    }),
  ),
});

const repoCounts = {
  repo_name: z.string(),
  stars: count,
  forks: count,
  prs_opened: count,
  pushes: count,
};

export const topReposSchema = z.object({
  generated_at: isoInstant,
  per_day_limit: count,
  window_limit: count,
  window: z.array(z.object({ ...repoCounts, days_in_top: count })),
  by_day: z.record(isoDay, z.array(z.object({ rank: count, ...repoCounts }))),
});

export const prFlowSchema = z.object({
  generated_at: isoInstant,
  definitions: z.object({
    prs_opened: z.string(),
    prs_closed: z.string(),
    prs_merged: z.string(),
    merge_rate: z.string(),
  }),
  totals: z.array(
    z.object({
      is_bot: z.boolean(),
      prs_opened: count,
      prs_closed: count,
      prs_merged: count,
      merge_rate: ratio.nullable(),
    }),
  ),
  rows: z.array(
    z.object({
      day: isoDay,
      is_bot: z.boolean(),
      prs_opened: count,
      prs_closed: count,
      prs_merged: count,
    }),
  ),
});

export const sourceHealthSchema = z.object({
  generated_at: isoInstant,
  formula: z.string(),
  baseline: z.object({
    definition: z.string(),
    period: z.object({ start: isoDay, end: isoDay }),
    min_samples: count,
    by_hour: z.array(
      z.object({
        hour_utc: z.number().int().min(0).max(23),
        baseline_bytes: count,
        samples: count,
      }),
    ),
  }),
  warn_below_ratio: ratio,
  sample_hour_utc: z.number().int().min(0).max(23),
  summary: z.object({
    hours_sampled: count,
    hours_missing: count,
    first_hour: isoInstant.nullable(),
    last_hour: isoInstant.nullable(),
    latest_ratio: ratio.nullable(),
    latest_file_bytes: count.nullable(),
    hours_in_table: count,
  }),
  series: z.array(
    z.object({
      hour: isoInstant,
      file_bytes: count,
      is_missing: z.boolean(),
      completeness_ratio: ratio.nullable(),
    }),
  ),
  monthly: z.array(
    z.object({
      month: isoMonth,
      hours_sampled: count,
      hours_missing: count,
      median_file_bytes: count.nullable(),
      median_ratio: ratio.nullable(),
      min_ratio: ratio.nullable(),
    }),
  ),
  ingested_days: z.array(
    z.object({
      day: isoDay,
      hours: count.max(24),
      file_bytes: count,
      events: count,
      events_per_hour: z.number().nonnegative().nullable(),
      gz_bytes_per_event: z.number().nonnegative().nullable(),
      hours_with_baseline: count,
      completeness_ratio: ratio.nullable(),
    }),
  ),
  ingested: z.array(
    z.object({
      hour: isoInstant,
      file_bytes: count,
      events: count.nullable(),
      baseline_bytes: count.nullable(),
      completeness_ratio: ratio.nullable(),
      gz_bytes_per_event: z.number().nonnegative().nullable(),
    }),
  ),
});

export const pipelineSchema = z.object({
  generated_at: isoInstant,
  storage: z.object({
    budget_bytes: count,
    used_bytes: count,
    used_ratio: ratio,
    bronze_bytes: count,
    warehouse_bytes: count,
    tables: z.array(
      z.object({
        table: z.string(),
        rows: count,
        data_files: count,
        data_bytes: count,
        snapshots: count,
      }),
    ),
  }),
  dq_summary: z.object({
    results: count,
    passed: count,
    failed_critical: count,
    failed_warning: count,
  }),
  runs: z.array(
    z.object({
      run_id: z.string(),
      day: isoDay,
      started_at: isoInstant,
      finished_at: isoInstant.nullable(),
      task_seconds: z.number().nonnegative(),
      status: z.string(),
      tasks_recorded: count,
      tasks: z.array(
        z.object({
          task: z.string(),
          started_at: isoInstant,
          duration_s: z.number().nonnegative(),
          rows_in: count.nullable(),
          rows_out: count.nullable(),
          status: z.string(),
          metrics: z.record(z.string(), z.number()).nullable(),
          error: z.string().nullable(),
        }),
      ),
      dq: z.array(
        z.object({
          check_name: z.string(),
          severity: z.enum(["critical", "warning"]),
          passed: z.boolean(),
          observed: z.number().nullable(),
          expected: z.number().nullable(),
          comparison: z.enum(["eq", "gte", "lte"]),
          details: z.record(z.string(), z.unknown()).nullable(),
        }),
      ),
    }),
  ),
});

export const exportSchemas = {
  "meta.json": metaSchema,
  "overview.json": overviewSchema,
  "daily_activity.json": dailyActivitySchema,
  "hourly_heatmap.json": hourlyHeatmapSchema,
  "top_repos.json": topReposSchema,
  "pr_flow.json": prFlowSchema,
  "source_health.json": sourceHealthSchema,
  "pipeline.json": pipelineSchema,
} as const;

export type ExportFile = keyof typeof exportSchemas;
export const EXPORT_FILES = Object.keys(exportSchemas) as ExportFile[];

export type Meta = z.infer<typeof metaSchema>;
export type Overview = z.infer<typeof overviewSchema>;
export type DailyActivity = z.infer<typeof dailyActivitySchema>;
export type HourlyHeatmap = z.infer<typeof hourlyHeatmapSchema>;
export type TopRepos = z.infer<typeof topReposSchema>;
export type PrFlow = z.infer<typeof prFlowSchema>;
export type SourceHealth = z.infer<typeof sourceHealthSchema>;
export type Pipeline = z.infer<typeof pipelineSchema>;
export type PipelineRun = Pipeline["runs"][number];
export type DqResult = PipelineRun["dq"][number];

export type Dataset = {
  meta: Meta;
  overview: Overview;
  dailyActivity: DailyActivity;
  hourlyHeatmap: HourlyHeatmap;
  topRepos: TopRepos;
  prFlow: PrFlow;
  sourceHealth: SourceHealth;
  pipeline: Pipeline;
};
