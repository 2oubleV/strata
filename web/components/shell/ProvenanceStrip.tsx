"use client";

import Link from "next/link";
import type { Route } from "next";
import { usePathname } from "next/navigation";

import { STAGES_BY_PAGE, type StageKey } from "@/lib/site";

export type Stage = {
  key: StageKey;
  name: string;
  figure: string;
  href: Route;
  title: string;
};

// The signature of the family: the pipeline's stages in order, each with one
// figure read from the exports. Stages that feed the current page are in ink.
export function ProvenanceStrip({ stages, producedAt }: { stages: Stage[]; producedAt: string }) {
  const pathname = usePathname();
  const active = new Set<StageKey>(STAGES_BY_PAGE[pathname] ?? []);

  return (
    <nav aria-label="Where the data comes from" className="border-b border-hairline bg-page">
      <div className="scroll-quiet mx-auto max-w-[1248px] px-4 sm:px-6">
        <div className="flex min-w-max items-stretch py-2.5">
          <ol className="flex items-stretch">
            {stages.map((stage, index) => {
              const on = active.has(stage.key);
              return (
                <li key={stage.key} className="flex items-stretch">
                  {index > 0 ? (
                    <span aria-hidden="true" className="mx-3 mt-[10px] h-px w-8 shrink-0 bg-axis lg:w-14" />
                  ) : null}
                  <Link
                    href={stage.href}
                    title={stage.title}
                    data-active={on ? "true" : "false"}
                    className={`group flex flex-col whitespace-nowrap text-caption ${on ? "text-ink" : "text-ink-2"}`}
                  >
                    <span className={`leading-5 group-hover:underline ${on ? "font-semibold" : "font-medium"}`}>
                      {stage.name}
                    </span>
                    <span className="leading-5 tabular-nums" data-check={`strip.${stage.key}`}>
                      {stage.figure}
                    </span>
                  </Link>
                </li>
              );
            })}
          </ol>
          <p className="ml-10 flex flex-col whitespace-nowrap text-caption text-ink-2 lg:ml-auto lg:pl-10 lg:text-right">
            <span className="leading-5">Exports generated</span>
            <span className="leading-5 tabular-nums" data-check="strip.generated">
              {producedAt}
            </span>
          </p>
        </div>
      </div>
    </nav>
  );
}
