// Copies the pipeline's JSON exports (../exports/*.json) into web/data/, the
// snapshot the site is built from.
//
//   node scripts/sync-data.mjs               fails if ../exports is missing
//   node scripts/sync-data.mjs --if-present  does nothing if ../exports is missing
//
// `dev` and `build` call it with --if-present, so the site still builds from
// the committed snapshot on a machine that never ran the pipeline.

import { copyFile, mkdir, readdir, readFile, stat } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const webRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const source = path.resolve(webRoot, "..", "exports");
const target = path.join(webRoot, "data");
const ifPresent = process.argv.includes("--if-present");

const EXPORT_FILES = [
  "meta.json",
  "overview.json",
  "daily_activity.json",
  "hourly_heatmap.json",
  "top_repos.json",
  "pr_flow.json",
  "source_health.json",
  "pipeline.json",
];

async function exists(file) {
  try {
    await stat(file);
    return true;
  } catch {
    return false;
  }
}

async function main() {
  if (!(await exists(source))) {
    if (ifPresent) {
      console.log(`sync-data: ${source} not found, keeping the snapshot in data/`);
      return;
    }
    throw new Error(`sync-data: ${source} not found. Run the pipeline first (make demo).`);
  }

  const present = new Set(await readdir(source));
  const missing = EXPORT_FILES.filter((name) => !present.has(name));
  if (missing.length > 0) {
    throw new Error(`sync-data: missing in ${source}: ${missing.join(", ")}`);
  }

  await mkdir(target, { recursive: true });
  let bytes = 0;
  for (const name of EXPORT_FILES) {
    const from = path.join(source, name);
    // Parse before copying: a truncated file must not replace a good snapshot.
    JSON.parse(await readFile(from, "utf8"));
    await copyFile(from, path.join(target, name));
    bytes += (await stat(from)).size;
  }
  const meta = JSON.parse(await readFile(path.join(target, "meta.json"), "utf8"));
  console.log(
    `sync-data: ${EXPORT_FILES.length} files, ${bytes.toLocaleString("en-US")} bytes, generated at ${meta.generated_at}`,
  );
}

main().catch((error) => {
  console.error(error.message);
  process.exit(1);
});
