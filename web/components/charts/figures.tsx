import type { ReactNode } from "react";

import { percentAuto } from "@/lib/format";

// A single ratio against a limit. The track is a lighter step of the fill's
// own ramp, so the whole bar reads as one thing.
export function Meter({
  ratio,
  label,
  fill = "var(--series-1)",
}: {
  ratio: number;
  label: string;
  fill?: string;
}) {
  const clamped = Math.max(0, Math.min(1, ratio));
  return (
    <div
      role="meter"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={Math.round(clamped * 1000) / 10}
      aria-valuetext={percentAuto(ratio)}
      className="h-3 w-full overflow-hidden rounded-full"
      // The track is neutral: only the filled part carries the colour, so an
      // almost empty meter cannot be read as a full one.
      style={{ background: "var(--hairline)" }}
    >
      <div
        className="h-full rounded-r-[4px]"
        style={{ width: `max(${clamped > 0 ? 3 : 0}px, ${clamped * 100}%)`, background: fill }}
      />
    </div>
  );
}

export type Part = { key: string; label: string; value: number; color: string; display: string };

// One whole split into a few parts, read at a glance. Each block prints its
// share when it is wide enough; the legend names the parts.
export function SegmentedBar({ parts, label }: { parts: Part[]; label: string }) {
  const total = parts.reduce((sum, part) => sum + part.value, 0);
  const filled = parts.filter((part) => part.value > 0);
  return (
    <div>
      <div
        role="img"
        aria-label={`${label}: ${parts.map((part) => `${part.label} ${part.display}`).join(", ")}.`}
        className="flex h-7 w-full gap-[2px]"
      >
        {filled.map((part) => {
          const share = total > 0 ? part.value / total : 0;
          return (
            <div
              key={part.key}
              title={`${part.label}: ${part.display} (${percentAuto(share)})`}
              className="flex min-w-[3px] items-center overflow-hidden rounded-[4px] px-2 text-caption font-medium"
              // Near black in both themes: white is under 4.5:1 on these hues.
              style={{ width: `${share * 100}%`, background: part.color, color: "#0b0b0b" }}
            >
              {share >= 0.14 ? <span className="tabular-nums">{percentAuto(share)}</span> : null}
            </div>
          );
        })}
      </div>
      <ul className="mt-3 flex flex-wrap gap-x-6 gap-y-1 text-caption text-ink">
        {parts.map((part) => (
          <li key={part.key} className="flex items-center gap-1.5">
            <span aria-hidden="true" className="inline-block size-3 rounded-[2px]" style={{ background: part.color }} />
            <span>{part.label}</span>
            <span className="tabular-nums text-ink-2">{part.display}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}

// The 24 hours of a day as a thin strip: filled when the hour was loaded.
export function HourStrip({ hours, label }: { hours: boolean[]; label: string }) {
  return (
    <span role="img" aria-label={label} className="inline-flex gap-[2px] align-middle">
      {hours.map((loaded, hour) => (
        <span
          key={hour}
          className="inline-block h-3 w-[5px] rounded-[1px] sm:w-[7px]"
          style={
            loaded
              ? { background: "var(--series-1)" }
              : { boxShadow: "inset 0 0 0 1px var(--axis)" }
          }
        />
      ))}
    </span>
  );
}

export function KeyValue({ items }: { items: { term: ReactNode; value: ReactNode }[] }) {
  return (
    <dl className="grid grid-cols-[minmax(0,auto)_minmax(0,1fr)] gap-x-6 gap-y-2 text-body">
      {items.map((item, index) => (
        <div key={index} className="contents">
          <dt className="text-ink-2">{item.term}</dt>
          <dd className="m-0 text-ink">{item.value}</dd>
        </div>
      ))}
    </dl>
  );
}
