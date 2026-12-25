import { instantLabel, dayLabel } from "@/lib/format";
import { LINKS } from "@/lib/links";
import type { Meta, Pipeline } from "@/lib/schemas";

export function Footer({ meta, pipeline }: { meta: Meta; pipeline: Pipeline }) {
  const lastRun = pipeline.runs[0];
  const sisters = [
    LINKS.riptide ? { href: LINKS.riptide, label: "Riptide" } : null,
    LINKS.pierre ? { href: LINKS.pierre, label: "Pierre" } : null,
  ].filter((item): item is { href: string; label: string } => item !== null);

  return (
    <footer className="mt-24 border-t border-hairline">
      <div className="mx-auto grid max-w-[1248px] grid-cols-1 gap-x-12 gap-y-6 px-4 py-10 text-caption text-ink-2 sm:px-6 md:grid-cols-3">
        <div className="max-w-[44ch]">
          <h2 className="text-caption font-medium text-ink">Data</h2>
          <p className="mt-1">
            <a className="link" href={meta.source.url}>
              {meta.source.name}
            </a>
            , the public GitHub event timeline recorded hour by hour. Its code is under the MIT licence and its
            website content under CC BY 4.0. The dataset has no licence of its own: the events come from
            GitHub&apos;s public API and may be subject to third party rights.
          </p>
        </div>
        <div className="max-w-[44ch]">
          <h2 className="text-caption font-medium text-ink">Last pipeline run</h2>
          {lastRun ? (
            <p className="mt-1">
              {instantLabel(lastRun.finished_at ?? lastRun.started_at)}, for the day {dayLabel(lastRun.day)}:{" "}
              {lastRun.status}. Pipeline version {meta.pipeline_version}, environment{" "}
              <code>{meta.environment}</code>.
            </p>
          ) : (
            <p className="mt-1">No run is recorded in the exports yet.</p>
          )}
        </div>
        <div className="max-w-[44ch]">
          <h2 className="text-caption font-medium text-ink">Project</h2>
          <p className="mt-1">
            Strata is a portfolio project: a batch lakehouse built with PySpark, Apache Iceberg, Airflow 3 and
            DuckDB.
          </p>
          {LINKS.repo || LINKS.portfolio || sisters.length > 0 ? (
            <ul className="mt-2 flex flex-wrap gap-x-5 gap-y-1">
              {LINKS.repo ? (
                <li>
                  <a className="link" href={LINKS.repo}>
                    Repository
                  </a>
                </li>
              ) : null}
              {LINKS.portfolio ? (
                <li>
                  <a className="link" href={LINKS.portfolio}>
                    Portfolio
                  </a>
                </li>
              ) : null}
              {sisters.map((sister) => (
                <li key={sister.label}>
                  <a className="link" href={sister.href}>
                    {sister.label}
                  </a>
                </li>
              ))}
            </ul>
          ) : null}
        </div>
      </div>
    </footer>
  );
}
