// Shared by the screenshot and the figures checks: command line options, and
// a production server started on demand and stopped by the caller.

import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const webRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

const args = process.argv.slice(2);

export function option(name, fallback) {
  const index = args.indexOf(name);
  return index === -1 ? fallback : args[index + 1];
}

export function flag(name) {
  return args.includes(name);
}

export async function reachable(url) {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(2000) });
    return response.status < 500;
  } catch {
    return false;
  }
}

// Starts `next start` on the host and port of `base` and resolves once it
// answers. The caller stops it with `server.kill("SIGTERM")`.
export async function startServer(base) {
  const { port, hostname } = new URL(base);
  const child = spawn(
    process.execPath,
    [path.join(webRoot, "node_modules", "next", "dist", "bin", "next"), "start", "--port", port, "--hostname", hostname],
    { cwd: webRoot, env: { ...process.env, NEXT_TELEMETRY_DISABLED: "1" }, stdio: ["ignore", "pipe", "pipe"] },
  );
  let log = "";
  child.stdout.on("data", (chunk) => (log += chunk));
  child.stderr.on("data", (chunk) => (log += chunk));
  for (let attempt = 0; attempt < 60; attempt += 1) {
    if (child.exitCode !== null) throw new Error(`next start exited early:\n${log}`);
    if (await reachable(base)) return child;
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  child.kill("SIGTERM");
  throw new Error(`next start did not answer on ${base}:\n${log}`);
}

// Uses the server already listening on `base`, or starts one. Returns a
// function that stops what was started here (and nothing else).
export async function ensureServer(base, label) {
  if (await reachable(base)) return () => {};
  console.log(`${label}: nothing answers on ${base}, starting next start`);
  const server = await startServer(base);
  return () => server.kill("SIGTERM");
}

// Waits until every chart is drawn at the width of its container, then for
// two frames, so nothing is read or captured between two sizes.
export async function settle(tab) {
  await tab.waitForFunction(
    () =>
      [...document.querySelectorAll("[data-plot]")].every((plot) => {
        if (plot.getAttribute("data-plot") !== "ready") return false;
        const svg = plot.querySelector("svg");
        const width = Math.floor(plot.getBoundingClientRect().width);
        return !svg || width === 0 || Number(svg.getAttribute("width")) === width;
      }),
    null,
    { timeout: 10_000 },
  );
  await tab.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
}
