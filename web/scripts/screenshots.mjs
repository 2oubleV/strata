// Captures every page at 1440x900 and 390x844, in light and in dark, with a
// headless Chromium, and fails on anything a visitor's browser would report:
// a console error or warning, a page error, a failed request, a response
// status of 400 or more, a request to another origin, or a page wider than
// its viewport.
//
//   pnpm build && pnpm screenshots
//
// Options:
//   --base <url>   site to capture (default http://127.0.0.1:3101). When
//                  nothing answers there, the script starts `next start` on
//                  that port itself and stops it at the end.
//   --out <dir>    where everything goes (default .scratch/screenshots, gitignored)
//   --docs         also copy the light desktop set to ../docs/screenshots
//   --tiles        also cut each page into viewport sized tiles (for review)
//   --only <name>  one page only: overview, source-health, pipeline, architecture

import { copyFile, mkdir, rm } from "node:fs/promises";
import path from "node:path";

import { chromium } from "playwright";

import { ensureServer, flag, option, settle, webRoot } from "./lib.mjs";

const base = option("--base", "http://127.0.0.1:3101").replace(/\/$/, "");
const outDir = path.resolve(webRoot, option("--out", ".scratch/screenshots"));
const docsDir = path.resolve(webRoot, "..", "docs", "screenshots");
const only = option("--only", null);

const PAGES = [
  { name: "overview", path: "/" },
  { name: "source-health", path: "/source-health" },
  { name: "pipeline", path: "/pipeline" },
  { name: "architecture", path: "/architecture" },
].filter((page) => !only || page.name === only);

const VIEWPORTS = [
  { name: "desktop", width: 1440, height: 900 },
  { name: "mobile", width: 390, height: 844 },
];
const SCHEMES = ["light", "dark"];

async function capture(browser, page, viewport, scheme, problems) {
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    deviceScaleFactor: 1,
    colorScheme: scheme,
    reducedMotion: "reduce",
  });
  const tab = await context.newPage();
  const label = `${page.name} ${viewport.name} ${scheme}`;
  const report = (text) => problems.push(`${label}: ${text}`);

  tab.on("console", (message) => {
    if (message.type() === "error" || message.type() === "warning") {
      report(`console ${message.type()}: ${message.text()}`);
    }
  });
  tab.on("pageerror", (error) => report(`page error: ${error.message}`));
  tab.on("requestfailed", (request) => report(`request failed: ${request.url()} (${request.failure()?.errorText})`));
  tab.on("request", (request) => {
    const url = request.url();
    if (!url.startsWith(base) && !url.startsWith("data:") && !url.startsWith("blob:")) {
      report(`request to another origin: ${url}`);
    }
  });
  tab.on("response", (response) => {
    if (response.status() >= 400) report(`HTTP ${response.status()}: ${response.url()}`);
  });

  await tab.goto(base + page.path, { waitUntil: "networkidle" });
  await tab.evaluate(() => document.fonts.ready);
  await settle(tab);

  const overflow = await tab.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  if (overflow > 0) report(`the page is ${overflow}px wider than the viewport`);

  const file = path.join(outDir, `${page.name}-${viewport.name}-${scheme}.png`);
  await tab.screenshot({ path: file, fullPage: true });

  if (flag("--tiles")) {
    // Tiles are taken by scrolling the real viewport, as a visitor would see
    // them. (A clipped full page capture resizes the viewport for an instant
    // and can catch a chart in the middle of redrawing.)
    const total = await tab.evaluate(() => document.documentElement.scrollHeight);
    const tilesDir = path.join(outDir, "tiles");
    await mkdir(tilesDir, { recursive: true });
    for (let top = 0, index = 0; top < total; top += viewport.height - 80, index += 1) {
      await tab.evaluate((y) => window.scrollTo(0, y), top);
      await settle(tab);
      await tab.screenshot({
        path: path.join(tilesDir, `${page.name}-${viewport.name}-${scheme}-${String(index).padStart(2, "0")}.png`),
      });
    }
  }

  await context.close();
  return file;
}

async function main() {
  await mkdir(outDir, { recursive: true });
  if (flag("--tiles")) await rm(path.join(outDir, "tiles"), { recursive: true, force: true });

  const stopServer = await ensureServer(base, "screenshots");

  const problems = [];
  const files = [];
  const browser = await chromium.launch({ headless: true });
  try {
    for (const page of PAGES) {
      for (const viewport of VIEWPORTS) {
        for (const scheme of SCHEMES) {
          files.push({ page, viewport, scheme, file: await capture(browser, page, viewport, scheme, problems) });
        }
      }
    }
  } finally {
    await browser.close();
    stopServer();
  }

  if (flag("--docs") && problems.length === 0) {
    await mkdir(docsDir, { recursive: true });
    for (const shot of files) {
      if (shot.viewport.name === "desktop" && shot.scheme === "light") {
        await copyFile(shot.file, path.join(docsDir, `${shot.page.name}.png`));
      }
    }
    console.log(`screenshots: light desktop set copied to ${docsDir}`);
  }

  console.log(`screenshots: ${files.length} captures in ${outDir}`);
  if (problems.length > 0) {
    console.error(`screenshots: ${problems.length} problem(s)`);
    for (const problem of problems) console.error(`  - ${problem}`);
    process.exit(1);
  }
  console.log("screenshots: no console error, no console warning, no failed request, no overflow");
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
