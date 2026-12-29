import type { ReactNode } from "react";

import { SourceLine } from "./Page";

// A headline number: a figure, its label and its source line. Not a card.
// `size="hero"` is the 48 px figure a page leads with (one per page).
export function Figure({
  value,
  label,
  source,
  size = "regular",
  check,
  detail,
  className,
}: {
  value: string;
  label: ReactNode;
  source: ReactNode;
  size?: "hero" | "regular";
  check?: string;
  detail?: ReactNode;
  className?: string;
}) {
  return (
    <div className={className}>
      <p
        className={`font-semibold tracking-[-0.01em] text-ink ${size === "hero" ? "text-figure" : "text-title"}`}
        data-check={check}
      >
        {value}
      </p>
      <p className={`max-w-[36ch] text-ink ${size === "hero" ? "mt-2 text-lead" : "mt-1 text-body"}`}>{label}</p>
      {detail ? <p className="mt-1 max-w-[40ch] text-caption text-ink-2">{detail}</p> : null}
      <SourceLine className="mt-1.5 max-w-[44ch]">{source}</SourceLine>
    </div>
  );
}

// One column on a phone: a nine digit count is wider than half of a 375 px
// screen and would touch the figure next to it.
export function FigureRow({ children }: { children: ReactNode }) {
  return <div className="grid grid-cols-1 sm:grid-cols-2 gap-x-10 gap-y-8 lg:grid-cols-4">{children}</div>;
}
