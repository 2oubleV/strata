"use client";

import { useState, type ReactNode } from "react";

import { Note } from "./Status";

// A data table on a surface. Wide tables scroll inside their panel, never the
// page. Long ones show their first rows and say how many are folded.
export function TablePanel({
  caption,
  head,
  rows,
  initialRows = 12,
  rowNoun = "rows",
  className = "",
}: {
  caption: string;
  head: ReactNode;
  rows: ReactNode[];
  initialRows?: number;
  rowNoun?: string;
  className?: string;
}) {
  const [open, setOpen] = useState(false);
  const folded = rows.length > initialRows + 3;
  const visible = folded && !open ? rows.slice(0, initialRows) : rows;

  return (
    <div className={`rounded-panel bg-surface ring-1 ring-ring ${className}`}>
      <div className="overflow-x-auto" tabIndex={0} role="region" aria-label={caption}>
        <table className="data-table">
          <caption className="sr-only">{caption}</caption>
          <thead>{head}</thead>
          <tbody>{visible}</tbody>
        </table>
      </div>
      {rows.length === 0 ? (
        <div className="p-3">
          <Note kind="idle">No {rowNoun} yet.</Note>
        </div>
      ) : null}
      {folded ? (
        <div className="border-t border-hairline px-3 py-2">
          <button
            type="button"
            onClick={() => setOpen((value) => !value)}
            aria-expanded={open}
            className="cursor-pointer rounded-control px-1.5 py-1 text-caption font-medium text-ink underline decoration-axis underline-offset-[3px] hover:decoration-ink"
          >
            {open ? `Show the first ${initialRows} ${rowNoun}` : `Show all ${rows.length} ${rowNoun}`}
          </button>
        </div>
      ) : null}
    </div>
  );
}
