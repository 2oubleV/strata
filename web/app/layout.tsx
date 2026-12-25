import type { Metadata, Viewport } from "next";
import { IBM_Plex_Mono, IBM_Plex_Sans } from "next/font/google";
import type { ReactNode } from "react";

import { Footer } from "@/components/shell/Footer";
import { Nav } from "@/components/shell/Nav";
import { ProvenanceStrip, type Stage } from "@/components/shell/ProvenanceStrip";
import { ThemeScript } from "@/components/shell/ThemeScript";
import { EXPORT_FILE_COUNT, getDataset } from "@/lib/data";
import { sum } from "@/lib/derive";
import { instantLabel, int, plural } from "@/lib/format";
import type { Dataset } from "@/lib/schemas";
import { SITE_NAME, SITE_TAGLINE } from "@/lib/site";

import "./globals.css";

const plexSans = IBM_Plex_Sans({
  subsets: ["latin"],
  weight: ["400", "500", "600"],
  variable: "--font-plex-sans",
  display: "swap",
});

const plexMono = IBM_Plex_Mono({
  subsets: ["latin"],
  weight: ["400", "500"],
  variable: "--font-plex-mono",
  display: "swap",
});

export const metadata: Metadata = {
  title: {
    default: `${SITE_NAME}: ${SITE_TAGLINE.toLowerCase()}`,
    template: `%s | ${SITE_NAME}`,
  },
  description:
    "Dashboard of Strata, a batch lakehouse over GH Archive built with PySpark, Apache Iceberg, Airflow 3 and DuckDB. Every figure names the table it comes from.",
  applicationName: SITE_NAME,
};

export const viewport: Viewport = {
  themeColor: [
    { media: "(prefers-color-scheme: light)", color: "#f6f6f6" },
    { media: "(prefers-color-scheme: dark)", color: "#121212" },
  ],
};

// The provenance strip: one real figure per stage, read from the exports.
function stagesOf({ meta, pipeline }: Dataset): Stage[] {
  const hourlyFiles = sum(meta.days.map((day) => day.hours_ingested));
  const goldTables = Object.keys(meta.row_counts.gold).length;
  const goldRows = sum(Object.values(meta.row_counts.gold));
  const exportTask = pipeline.runs[0]?.tasks.find((task) => task.task === "export_serving");
  const jsonFiles = exportTask?.metrics?.json_files ?? EXPORT_FILE_COUNT;
  return [
    {
      key: "source",
      name: meta.source.name,
      figure: plural(hourlyFiles, "hourly file"),
      href: "/source-health",
      title: `Hourly files downloaded for the ${plural(meta.days.length, "day")} loaded. Opens Source health.`,
    },
    {
      key: "bronze",
      name: "Bronze",
      figure: `${int(meta.row_counts.bronze_lines)} lines`,
      href: "/pipeline#layers",
      title: "Lines read from the raw files. Opens Pipeline.",
    },
    {
      key: "silver",
      name: "Silver",
      figure: `${int(meta.row_counts.silver_events)} rows`,
      href: "/pipeline#layers",
      title: "Typed, deduplicated events in silver.events. Opens Pipeline.",
    },
    {
      key: "gold",
      name: "Gold",
      figure: `${int(goldRows)} rows in ${goldTables} tables`,
      href: "/pipeline#storage",
      title: "Rows of the aggregate tables. Opens Pipeline.",
    },
    {
      key: "exports",
      name: "Exports",
      figure: plural(jsonFiles, "JSON file"),
      href: "/architecture#serving",
      title: "Files this site is rendered from. Opens Architecture.",
    },
  ];
}

export default async function RootLayout({ children }: { children: ReactNode }) {
  const dataset = await getDataset();
  return (
    <html lang="en" className={`${plexSans.variable} ${plexMono.variable}`} suppressHydrationWarning>
      <body>
        <ThemeScript />
        <a
          href="#content"
          className="sr-only focus:not-sr-only focus:absolute focus:left-4 focus:top-3 focus:z-20 focus:rounded-control focus:bg-surface focus:px-3 focus:py-2 focus:ring-1 focus:ring-ring"
        >
          Skip to the content
        </a>
        <Nav />
        <ProvenanceStrip stages={stagesOf(dataset)} producedAt={instantLabel(dataset.meta.generated_at)} />
        <main id="content" className="mx-auto max-w-[1248px] px-4 sm:px-6">
          {children}
        </main>
        <Footer meta={dataset.meta} pipeline={dataset.pipeline} />
      </body>
    </html>
  );
}
