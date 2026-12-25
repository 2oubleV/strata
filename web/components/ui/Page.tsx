import type { ReactNode } from "react";

export function PageHeader({ title, intro }: { title: string; intro: ReactNode }) {
  return (
    <header className="pt-10 sm:pt-12">
      <h1 className="text-title">{title}</h1>
      <p className="mt-3 max-w-[68ch] text-lead text-ink-2">{intro}</p>
    </header>
  );
}

// A section of the report. Sections are separated by 56 px of space; pass
// `rule` when the next section is of a different nature.
export function Section({
  id,
  title,
  intro,
  aside,
  rule = false,
  children,
}: {
  id?: string;
  title: string;
  intro?: ReactNode;
  aside?: ReactNode;
  rule?: boolean;
  children: ReactNode;
}) {
  return (
    <section id={id} aria-labelledby={id ? `${id}-title` : undefined} className={`mt-14 ${rule ? "border-t border-hairline pt-14" : ""}`}>
      <div className="flex flex-wrap items-end justify-between gap-x-8 gap-y-3">
        <div>
          <h2 id={id ? `${id}-title` : undefined} className="text-section">
            {title}
          </h2>
          {intro ? <p className="mt-2 max-w-[68ch] text-body text-ink-2">{intro}</p> : null}
        </div>
        {aside}
      </div>
      <div className="mt-6">{children}</div>
    </section>
  );
}

export function SubHeading({ children, id }: { children: ReactNode; id?: string }) {
  return (
    <h3 id={id} className="text-lead font-semibold">
      {children}
    </h3>
  );
}

// The caption under every chart and every headline figure: which table it
// reads, and how many rows or which time range.
export function SourceLine({ children, className = "" }: { children: ReactNode; className?: string }) {
  return (
    <p className={`text-caption text-ink-2 ${className}`}>
      <span className="sr-only">Source: </span>
      {children}
    </p>
  );
}

// A surface: only where a chart or a table needs one.
export function Panel({ children, className = "" }: { children: ReactNode; className?: string }) {
  return (
    <div className={`rounded-panel bg-surface ring-1 ring-ring ${className}`}>{children}</div>
  );
}

export function Prose({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <div className={`max-w-[68ch] space-y-3 text-body ${className}`}>{children}</div>;
}
