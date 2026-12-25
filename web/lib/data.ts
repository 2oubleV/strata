// The only place the site reads data from.
//
// Default: the snapshot in web/data/ (copied from ../exports by
// `pnpm sync-data`), read from disk when a page is prerendered.
// With STRATA_DATA_URL set: the same eight files are fetched from that base
// URL and the cached result is refreshed every hour, so a deployed site
// follows the daily pipeline without a rebuild.
//
// Every file is validated against its schema (lib/schemas.ts). A contract
// break throws with the file and the paths that are wrong, which fails the
// build, or keeps the previous pages when it happens during a refresh.
//
// The ratios the files carry rounded to four decimals are then replaced by
// the same ratios taken from the counts (lib/ratios.ts), so a page rounds a
// percentage once, never twice.

import { readFile } from "node:fs/promises";
import path from "node:path";

import { cacheLife } from "next/cache";
import type { z } from "zod";

import { exactRatios } from "./ratios";
import { EXPORT_FILES, exportSchemas, type Dataset, type ExportFile } from "./schemas";

export class ExportContractError extends Error {
  constructor(file: string, origin: string, problems: string[]) {
    super(
      [
        `Exports contract broken in ${file} (${origin}):`,
        ...problems.map((problem) => `  - ${problem}`),
        "See docs/EXPORTS.md. If the pipeline changed the shape on purpose, update web/lib/schemas.ts.",
      ].join("\n"),
    );
    this.name = "ExportContractError";
  }
}

function dataUrl(): string | null {
  const value = process.env.STRATA_DATA_URL?.trim();
  return value ? value : null;
}

async function readRaw(file: ExportFile, base: string | null): Promise<{ raw: unknown; origin: string }> {
  if (base) {
    const url = new URL(file, base.endsWith("/") ? base : `${base}/`);
    let response: Response;
    try {
      response = await fetch(url, { headers: { accept: "application/json" } });
    } catch (error) {
      throw new Error(`Cannot fetch ${url.href} (STRATA_DATA_URL): ${(error as Error).message}`);
    }
    if (!response.ok) {
      throw new Error(`Cannot fetch ${url.href} (STRATA_DATA_URL): HTTP ${response.status}`);
    }
    try {
      return { raw: await response.json(), origin: url.href };
    } catch {
      throw new ExportContractError(file, url.href, ["the response is not valid JSON"]);
    }
  }

  const location = path.join(process.cwd(), "data", file);
  let text: string;
  try {
    text = await readFile(location, "utf8");
  } catch {
    throw new Error(
      `Missing ${location}. Run \`pnpm sync-data\` after the pipeline wrote ../exports, or set STRATA_DATA_URL.`,
    );
  }
  try {
    return { raw: JSON.parse(text), origin: "web/data" };
  } catch {
    throw new ExportContractError(file, "web/data", ["the file is not valid JSON"]);
  }
}

function validate<F extends ExportFile>(
  file: F,
  raw: unknown,
  origin: string,
): z.infer<(typeof exportSchemas)[F]> {
  const result = exportSchemas[file].safeParse(raw);
  if (!result.success) {
    const problems = result.error.issues.slice(0, 12).map((issue) => {
      const where = issue.path.length > 0 ? issue.path.join(".") : "(root)";
      return `${where}: ${issue.message}`;
    });
    const hidden = result.error.issues.length - problems.length;
    if (hidden > 0) problems.push(`and ${hidden} more`);
    throw new ExportContractError(file, origin, problems);
  }
  return result.data as z.infer<(typeof exportSchemas)[F]>;
}

// Checks that involve more than one key or more than one file.
function crossCheck(dataset: Dataset, origin: string): void {
  const problems: string[] = [];
  const { meta, overview, sourceHealth } = dataset;

  const listed = meta.days.map((day) => day.day);
  if (listed.join() !== meta.days_present.join()) {
    problems.push("days[].day does not match days_present");
  }
  if ([...listed].sort().join() !== listed.join()) {
    problems.push("days[] is not sorted by day");
  }
  for (const day of meta.days) {
    if (day.hours_ingested + day.hours_missing > 24) {
      problems.push(`days[${day.day}]: hours_ingested + hours_missing exceeds 24`);
    }
  }
  if (problems.length > 0) throw new ExportContractError("meta.json", origin, problems);

  if (overview.window.days !== overview.by_day.length) {
    throw new ExportContractError("overview.json", origin, [
      `window.days is ${overview.window.days} but by_day has ${overview.by_day.length} entries`,
    ]);
  }
  if (sourceHealth.baseline.by_hour.length === 0 && sourceHealth.series.length > 0) {
    throw new ExportContractError("source_health.json", origin, [
      "baseline.by_hour is empty while series has points",
    ]);
  }
}

async function loadAll(base: string | null): Promise<Dataset> {
  const origin = base ?? "web/data";
  const loaded = await Promise.all(
    EXPORT_FILES.map(async (file) => {
      const { raw, origin: from } = await readRaw(file, base);
      return [file, validate(file, raw, from)] as const;
    }),
  );
  const byFile = Object.fromEntries(loaded) as {
    [F in ExportFile]: z.infer<(typeof exportSchemas)[F]>;
  };
  const dataset: Dataset = {
    meta: byFile["meta.json"],
    overview: byFile["overview.json"],
    dailyActivity: byFile["daily_activity.json"],
    hourlyHeatmap: byFile["hourly_heatmap.json"],
    topRepos: byFile["top_repos.json"],
    prFlow: byFile["pr_flow.json"],
    sourceHealth: byFile["source_health.json"],
    pipeline: byFile["pipeline.json"],
  };
  crossCheck(dataset, origin);
  return exactRatios(dataset);
}

// One cached entry for the whole dataset: the eight files are read together,
// so every page of one render shows the same generation of the exports.
export async function getDataset(): Promise<Dataset> {
  "use cache";
  const base = dataUrl();
  if (base) {
    // Remote exports follow the daily pipeline: refresh every hour.
    cacheLife("hours");
  } else {
    // The local snapshot only changes with a new build.
    cacheLife("max");
  }
  return loadAll(base);
}

export const EXPORT_FILE_COUNT = EXPORT_FILES.length;
