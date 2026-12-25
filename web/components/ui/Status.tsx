import type { ReactNode } from "react";

export type StatusKind = "good" | "warning" | "serious" | "critical" | "partial" | "idle";

const COLORS: Record<StatusKind, string> = {
  good: "var(--status-good)",
  warning: "var(--status-warning)",
  serious: "var(--status-serious)",
  critical: "var(--status-critical)",
  partial: "var(--ink-2)",
  idle: "var(--ink-2)",
};

// One glyph per state, so the shape says it even without colour.
export function StatusIcon({ kind, size = 16 }: { kind: StatusKind; size?: number }) {
  const color = COLORS[kind];
  const common = { width: size, height: size, viewBox: "0 0 16 16", "aria-hidden": true, focusable: false } as const;
  switch (kind) {
    case "good":
      return (
        <svg {...common}>
          <circle cx="8" cy="8" r="7" fill={color} />
          <path d="M4.6 8.3l2.2 2.2 4.6-4.9" fill="none" stroke="#ffffff" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
        </svg>
      );
    case "warning":
      return (
        <svg {...common}>
          <path d="M8 1.4 15 14H1L8 1.4Z" fill={color} stroke={color} strokeWidth="1.2" strokeLinejoin="round" />
          <path d="M8 6v4" stroke="#0b0b0b" strokeWidth="1.6" strokeLinecap="round" />
          <circle cx="8" cy="12" r="0.9" fill="#0b0b0b" />
        </svg>
      );
    case "serious":
      return (
        <svg {...common}>
          <rect x="1.5" y="1.5" width="13" height="13" rx="2" fill={color} />
          <path d="M8 4.5v4.5" stroke="#0b0b0b" strokeWidth="1.6" strokeLinecap="round" />
          <circle cx="8" cy="11.4" r="0.9" fill="#0b0b0b" />
        </svg>
      );
    case "critical":
      return (
        <svg {...common}>
          <path d="M5.1 1h5.8L15 5.1v5.8L10.9 15H5.1L1 10.9V5.1L5.1 1Z" fill={color} />
          <path d="M5.5 5.5l5 5M10.5 5.5l-5 5" stroke="#ffffff" strokeWidth="1.6" strokeLinecap="round" />
        </svg>
      );
    case "partial":
      return (
        <svg {...common}>
          <circle cx="8" cy="8" r="6.25" fill="none" stroke={color} strokeWidth="1.5" />
          <path d="M8 1.75a6.25 6.25 0 0 1 0 12.5Z" fill={color} />
        </svg>
      );
    default:
      return (
        <svg {...common}>
          <circle cx="8" cy="8" r="6.25" fill="none" stroke={color} strokeWidth="1.5" strokeDasharray="2.5 2.5" />
        </svg>
      );
  }
}

// A status is always an icon and a word; the text stays in ink.
export function Status({ kind, children }: { kind: StatusKind; children: ReactNode }) {
  return (
    <span className="inline-flex items-center gap-1.5 whitespace-nowrap align-middle text-ink">
      <StatusIcon kind={kind} />
      <span>{children}</span>
    </span>
  );
}

// An honest state: what is missing or partial, said in one or two sentences.
export function Note({ kind = "partial", children }: { kind?: StatusKind; children: ReactNode }) {
  return (
    <p className="flex max-w-[72ch] items-start gap-2 text-body text-ink">
      <span className="mt-[3px] shrink-0">
        <StatusIcon kind={kind} />
      </span>
      <span>{children}</span>
    </p>
  );
}
