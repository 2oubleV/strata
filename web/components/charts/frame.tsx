"use client";

import { useId, useState, type ReactNode } from "react";

import { Note } from "@/components/ui/Status";

// A small two or three way switch. Monochrome: the selected option is ink on
// the page colour, the others secondary ink.
export function Segmented<T extends string>({
  label,
  options,
  value,
  onChange,
}: {
  label: string;
  options: { value: T; label: string }[];
  value: T;
  onChange: (value: T) => void;
}) {
  return (
    <div role="group" aria-label={label} className="inline-flex shrink-0 rounded-control p-0.5 ring-1 ring-hairline">
      {options.map((option) => {
        const selected = option.value === value;
        return (
          <button
            key={option.value}
            type="button"
            aria-pressed={selected}
            onClick={() => onChange(option.value)}
            className={`cursor-pointer rounded-[4px] px-2.5 py-1 text-caption leading-5 ${
              selected ? "bg-page font-medium text-ink" : "text-ink-2 hover:text-ink"
            }`}
          >
            {option.label}
          </button>
        );
      })}
    </div>
  );
}

export type LegendItem = {
  label: string;
  color: string;
  shape?: "rect" | "line" | "dot" | "ring" | "hollow" | "dash" | "empty";
};

function LegendKey({ item }: { item: LegendItem }) {
  const shape = item.shape ?? "rect";
  return (
    <svg width="16" height="12" viewBox="0 0 16 12" aria-hidden="true" className="shrink-0">
      {shape === "rect" ? <rect x="2" y="1" width="12" height="10" rx="2" fill={item.color} /> : null}
      {shape === "line" ? <path d="M1 6h14" stroke={item.color} strokeWidth="2" strokeLinecap="round" /> : null}
      {shape === "dash" ? (
        <path d="M1 6h14" stroke={item.color} strokeWidth="1.5" strokeDasharray="5 3" />
      ) : null}
      {shape === "dot" ? <circle cx="8" cy="6" r="2" fill={item.color} /> : null}
      {shape === "ring" ? (
        <circle cx="8" cy="6" r="4" fill={item.color} stroke="var(--surface)" strokeWidth="2" />
      ) : null}
      {shape === "hollow" ? (
        <circle cx="8" cy="6" r="3" fill="none" stroke={item.color} strokeWidth="1.5" />
      ) : null}
      {shape === "empty" ? (
        <rect x="2.5" y="1.5" width="11" height="9" rx="2" fill="none" stroke={item.color} strokeWidth="1" />
      ) : null}
    </svg>
  );
}

// Text stays in ink; the mark beside it carries the series colour.
export function Legend({ items, className = "" }: { items: LegendItem[]; className?: string }) {
  if (items.length === 0) return null;
  return (
    <ul className={`flex flex-wrap gap-x-4 gap-y-1 text-caption text-ink ${className}`}>
      {items.map((item) => (
        <li key={item.label} className="flex items-center gap-1.5">
          <LegendKey item={item} />
          <span>{item.label}</span>
        </li>
      ))}
    </ul>
  );
}

// The container of every chart: title, optional subtitle and controls, the
// plot, its table twin behind a toggle, and the source line underneath.
export function ChartFrame({
  title,
  subtitle,
  legend,
  controls,
  source,
  table,
  tableNote,
  empty,
  children,
  className = "",
}: {
  title: string;
  subtitle?: ReactNode;
  legend?: ReactNode;
  controls?: ReactNode;
  source: ReactNode;
  table: ReactNode;
  tableNote?: ReactNode;
  // Said in place of the plot, its legend and its controls when there is
  // nothing to draw: bare axes would read as a zero.
  empty?: string;
  children: ReactNode;
  className?: string;
}) {
  const [view, setView] = useState<"chart" | "table">("chart");
  const titleId = useId();

  return (
    <figure className={`m-0 min-w-0 ${className}`} data-chart={title} aria-labelledby={titleId}>
      <div className="rounded-panel bg-surface p-4 ring-1 ring-ring sm:p-5">
        <div className="flex flex-wrap items-start justify-between gap-x-6 gap-y-3">
          <div className="min-w-0 flex-1 basis-64">
            <h3 id={titleId} className="text-body font-semibold leading-[1.3]">
              {title}
            </h3>
            {subtitle ? <p className="mt-1 max-w-[72ch] text-caption text-ink-2">{subtitle}</p> : null}
          </div>
          {empty ? null : (
            <div className="flex flex-wrap items-center gap-2">
              {view === "chart" ? controls : null}
              <Segmented
                label={`${title}: view`}
                options={[
                  { value: "chart", label: "Chart" },
                  { value: "table", label: "Table" },
                ]}
                value={view}
                onChange={setView}
              />
            </div>
          )}
        </div>

        <div hidden={view !== "chart"}>
          {legend && !empty ? <div className="mt-4">{legend}</div> : null}
          <div className="mt-4">{empty ? <Note kind="idle">{empty}</Note> : children}</div>
        </div>

        {view === "table" ? (
          <div className="mt-4">
            <div className="-mx-4 max-h-[26rem] overflow-auto px-4 sm:-mx-5 sm:px-5" tabIndex={0} role="region" aria-label={`${title}: data table`}>
              {table}
            </div>
            {tableNote ? <p className="mt-3 text-caption text-ink-2">{tableNote}</p> : null}
          </div>
        ) : null}
      </div>
      <figcaption className="mt-2 text-caption text-ink-2">
        <span className="sr-only">Source: </span>
        {source}
      </figcaption>
    </figure>
  );
}

// The floating readout of a chart. Values lead, labels follow. It never
// receives the pointer, and everything it shows is also in the table view.
export function TooltipBox({
  x,
  y,
  containerWidth,
  children,
}: {
  x: number;
  y: number;
  containerWidth: number;
  children: ReactNode;
}) {
  const onRight = x < containerWidth / 2;
  const style = onRight
    ? { left: Math.max(0, x + 14), top: Math.max(0, y) }
    : { right: Math.max(0, containerWidth - x + 14), top: Math.max(0, y) };
  return (
    <div
      role="status"
      aria-live="polite"
      className="pointer-events-none absolute z-10 w-max max-w-[min(18rem,80vw)] rounded-control bg-surface px-3 py-2 text-caption text-ink ring-1 ring-axis"
      style={style}
    >
      {children}
    </div>
  );
}

export function TooltipTitle({ children, note }: { children: ReactNode; note?: ReactNode }) {
  return (
    <p className="mb-1 text-ink-2">
      <span className="font-medium text-ink">{children}</span>
      {note ? <span className="block">{note}</span> : null}
    </p>
  );
}

export function TooltipRow({
  color,
  shape = "line",
  label,
  value,
}: {
  color?: string;
  shape?: "line" | "dot";
  label: ReactNode;
  value: ReactNode;
}) {
  return (
    <p className="flex items-baseline justify-between gap-4">
      <span className="flex items-center gap-1.5 text-ink-2">
        {color ? (
          <svg width="12" height="8" viewBox="0 0 12 8" aria-hidden="true" className="shrink-0">
            {shape === "line" ? (
              <path d="M1 4h10" stroke={color} strokeWidth="2" strokeLinecap="round" />
            ) : (
              <circle cx="6" cy="4" r="2.5" fill={color} />
            )}
          </svg>
        ) : null}
        {label}
      </span>
      <span className="font-semibold tabular-nums text-ink">{value}</span>
    </p>
  );
}
