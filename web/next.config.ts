import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // Pages are prerendered from the exports; the data loader in lib/data.ts
  // carries the cache lifetime (see "use cache" there).
  cacheComponents: true,
  partialPrefetching: true,
  typedRoutes: true,
  poweredByHeader: false,
  // The repository has its own CLAUDE.md; Next.js must not write agent files into web/.
  agentRules: false,
  experimental: {
    agentUpgrade: false,
  },
  // A second build can live next to the main one (the fixture check uses it).
  distDir: process.env.STRATA_DIST_DIR || ".next",
  // The snapshot is read from disk at build time and again when a cached
  // entry is refreshed, so it has to ship with the server output.
  outputFileTracingIncludes: {
    "/*": ["./data/*.json"],
  },
  turbopack: {
    root: import.meta.dirname,
    rules: {
      "*.css": {
        loaders: ["@tailwindcss/turbopack"],
      },
    },
  },
};

export default nextConfig;
