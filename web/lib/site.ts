import type { Route } from "next";

export const SITE_NAME = "Strata";
export const SITE_TAGLINE = "A batch lakehouse over GH Archive";

export type PageLink = { href: Route; label: string };

export const PAGES: PageLink[] = [
  { href: "/", label: "Overview" },
  { href: "/source-health", label: "Source health" },
  { href: "/pipeline", label: "Pipeline" },
  { href: "/architecture", label: "Architecture" },
];

// The five stages of the provenance strip, in pipeline order.
export type StageKey = "source" | "bronze" | "silver" | "gold" | "exports";

// Which stages feed which page: those are drawn in ink on that page.
export const STAGES_BY_PAGE: Record<string, StageKey[]> = {
  "/": ["gold", "exports"],
  "/source-health": ["source", "gold", "exports"],
  "/pipeline": ["bronze", "silver", "gold", "exports"],
  "/architecture": ["source", "bronze", "silver", "gold", "exports"],
};

// The eight tasks of the DAG, in execution order. Their colours are assigned
// in this fixed order, so a task keeps its colour whatever a run recorded.
export const TASK_ORDER = [
  "discover",
  "ingest_bronze",
  "bronze_to_silver",
  "dq_silver",
  "build_gold",
  "dq_gold",
  "export_serving",
  "retention",
] as const;

// The public GitHub event types, in a fixed order (GitHub's documentation
// lists these 16). Series colours follow this order, never the day's ranking.
export const EVENT_TYPE_ORDER = [
  "PushEvent",
  "PullRequestEvent",
  "CreateEvent",
  "IssueCommentEvent",
  "IssuesEvent",
  "PullRequestReviewEvent",
  "WatchEvent",
  "PullRequestReviewCommentEvent",
  "DeleteEvent",
  "ReleaseEvent",
  "ForkEvent",
  "MemberEvent",
  "PublicEvent",
  "GollumEvent",
  "CommitCommentEvent",
  "DiscussionEvent",
] as const;

export const SERIES_COLORS = [
  "var(--series-1)",
  "var(--series-2)",
  "var(--series-3)",
  "var(--series-4)",
  "var(--series-5)",
  "var(--series-6)",
  "var(--series-7)",
  "var(--series-8)",
] as const;

export const OTHER_COLOR = "var(--series-other)";

// What each task does and what its two row counters mean, as documented in
// docs/EXPORTS.md ("rows_in and rows_out per task").
export const TASK_INFO: Record<string, { does: string; rowsIn: string; rowsOut: string }> = {
  discover: {
    does: "Asks the source which hourly files exist, and how big they are",
    rowsIn: "hours requested",
    rowsOut: "hours the source has",
  },
  ingest_bronze: {
    does: "Downloads the hourly files as they are, checks their integrity",
    rowsIn: "hours requested",
    rowsOut: "lines in the files landed",
  },
  bronze_to_silver: {
    does: "Types the events, removes duplicates, quarantines the lines it cannot read",
    rowsIn: "lines read",
    rowsOut: "rows written to silver.events",
  },
  dq_silver: {
    does: "Runs the checks on the silver table",
    rowsIn: "checks run",
    rowsOut: "checks run",
  },
  build_gold: {
    does: "Rebuilds the day's partition of every gold table",
    rowsIn: "silver rows of the day",
    rowsOut: "rows written to the gold tables",
  },
  dq_gold: {
    does: "Checks the gold tables against silver, and Spark against DuckDB",
    rowsIn: "checks run",
    rowsOut: "checks run",
  },
  export_serving: {
    does: "Writes the JSON and Parquet files this site reads, with DuckDB",
    rowsIn: "not counted",
    rowsOut: "files written",
  },
  retention: {
    does: "Purges raw files, expires snapshots, enforces the storage budget",
    rowsIn: "not counted",
    rowsOut: "not counted",
  },
};

// What each check measures (docs/EXPORTS.md lists them). The threshold is
// not repeated here: the exports carry `expected` and `comparison`.
export const CHECK_INFO: Record<string, string> = {
  reconciliation: "Bronze lines, against silver rows + quarantined lines + duplicates removed",
  event_id_unique: "Event ids that appear more than once in the day",
  required_not_null: "Nulls in the required columns",
  known_event_types: "Events whose type is not one of the documented types",
  quarantine_rate: "Quarantined lines as a share of the lines read",
  hours_present: "Hourly files found at the source, against the hours requested",
  freshness: "Minutes between the last event and the end of the last hourly file",
  completeness_vs_baseline: "Bytes published as a share of the baseline of the same hours",
  daily_activity_matches_silver: "Sum of events in gold.daily_activity, against the silver rows",
  hourly_heatmap_matches_silver: "Sum of events in gold.hourly_heatmap, against the silver rows",
  pr_flow_matches_silver: "Opened + closed + merged, against the pull request transitions in silver",
  top_repos_rank_valid: "Rank errors in gold.top_repos_daily: a gap, a duplicate, too many rows",
  duckdb_crosscheck: "Counts that differ between DuckDB and Spark on the same Iceberg tables",
};
