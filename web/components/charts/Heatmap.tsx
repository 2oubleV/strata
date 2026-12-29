"use client";

import { useState, type PointerEvent, type ReactNode } from "react";

import { compact, hourLabel, int } from "@/lib/format";

import { ChartFrame, TooltipBox, TooltipRow, TooltipTitle } from "./frame";
import { useActiveIndex, useElementWidth } from "./hooks";

export type HeatmapRow = {
  key: string;
  label: string;
  short: string;
  note?: string;
  // 24 values, one per hour of day. null: the hour was not loaded.
  hours: (number | null)[];
};

type Props = {
  title: string;
  subtitle?: ReactNode;
  source: ReactNode;
  ariaLabel: string;
  rows: HeatmapRow[];
  unit: string;
  defaultWidth?: number;
};

const STEPS = 13;

// Colour steps follow the square root of the count: with a linear scale one
// busy 2025 hour would flatten a whole 2026 day into the lightest step.
function stepOf(value: number, max: number): number {
  if (max <= 0 || value <= 0) return 1;
  return Math.max(1, Math.min(STEPS, Math.ceil(Math.sqrt(value / max) * STEPS)));
}

export function Heatmap({ title, subtitle, source, ariaLabel, rows, unit, defaultWidth = 1110 }: Props) {
  const { ref, width, measured } = useElementWidth<HTMLDivElement>(defaultWidth);
  const { active, setActive, onKeyDown, clear } = useActiveIndex(rows.length * 24, { rowSize: 24 });
  const [pointer, setPointer] = useState<{ x: number; y: number } | null>(null);

  const narrow = width < 560;
  const labelWidth = narrow ? 84 : 112;
  const noteWidth = !narrow && rows.some((row) => row.note) ? 104 : 0;
  const gap = 2;
  const rowHeight = rows.length <= 8 ? 28 : 18;
  const top = 26;
  const gridWidth = width - labelWidth - noteWidth;
  const cell = gridWidth / 24;
  const height = top + rows.length * rowHeight + 4;
  const max = Math.max(0, ...rows.flatMap((row) => row.hours.map((value) => value ?? 0)));
  const hourEvery = cell >= 26 ? 1 : cell >= 13 ? 3 : 6;

  const onMove = (event: PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const px = event.clientX - box.left;
    const py = event.clientY - box.top;
    const column = Math.floor((px - labelWidth) / cell);
    const line = Math.floor((py - top) / rowHeight);
    if (column < 0 || column > 23 || line < 0 || line >= rows.length) {
      clear();
      setPointer(null);
      return;
    }
    setActive(line * 24 + column);
    setPointer({ x: px, y: py });
  };

  const activeRow = active !== null ? rows[Math.floor(active / 24)] : null;
  const activeHour = active !== null ? active % 24 : 0;
  const activeValue = activeRow ? activeRow.hours[activeHour] : null;

  // Legend: the ramp with the count each end stands for.
  const legendStops = [1, 4, 7, 10, 13];

  const table = (
    <table className="data-table">
      <caption className="sr-only">{ariaLabel}</caption>
      <thead>
        <tr>
          <th scope="col">Day</th>
          {Array.from({ length: 24 }, (_, hour) => (
            <th key={hour} scope="col" className="num">
              {hourLabel(hour)}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={row.key}>
            <th scope="row" className="!border-b-hairline whitespace-nowrap !font-normal !text-ink">
              {row.label}
            </th>
            {row.hours.map((value, hour) => (
              <td key={hour} className="num">
                {value === null ? <span className="text-ink-2">not loaded</span> : int(value)}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );

  return (
    <ChartFrame
      title={title}
      subtitle={subtitle}
      source={source}
      table={table}
      empty={rows.length === 0 ? "Nothing to draw yet: no day is loaded." : undefined}
      legend={
        <div className="flex flex-wrap items-center gap-x-6 gap-y-2 text-caption text-ink">
          <div className="flex items-center gap-2">
            <span className="tabular-nums text-ink-2">0</span>
            <svg width={STEPS * 14} height="12" viewBox={`0 0 ${STEPS * 14} 12`} aria-hidden="true">
              {Array.from({ length: STEPS }, (_, index) => (
                <rect key={index} x={index * 14} y="0" width="12" height="12" rx="2" fill={`var(--seq-${index + 1})`} />
              ))}
            </svg>
            <span className="tabular-nums text-ink-2">
              {compact(max)} {unit} an hour
            </span>
          </div>
          <div className="flex items-center gap-1.5">
            <svg width="16" height="12" viewBox="0 0 16 12" aria-hidden="true">
              <rect x="2.5" y="0.5" width="11" height="11" rx="2" fill="none" stroke="var(--axis)" />
            </svg>
            <span>Hour not loaded</span>
          </div>
          <span className="sr-only">
            Steps at {legendStops.map((step) => compact(Math.round((step / STEPS) ** 2 * max))).join(", ")} {unit}.
          </span>
        </div>
      }
    >
      <div ref={ref} data-plot={measured ? "ready" : "pending"} className="relative" style={{ height }}>
        <svg
          className="chart-svg"
          width={width}
          height={height}
          viewBox={`0 0 ${width} ${height}`}
          role="img"
          aria-label={ariaLabel}
          tabIndex={0}
          onKeyDown={onKeyDown}
          onBlur={() => {
            clear();
            setPointer(null);
          }}
          onPointerMove={onMove}
          onPointerLeave={() => {
            clear();
            setPointer(null);
          }}
        >
          <text x={0} y={14}>
            {narrow ? "UTC" : "Hour, UTC"}
          </text>
          {Array.from({ length: 24 }, (_, hour) =>
            hour % hourEvery === 0 ? (
              <text key={hour} className="tick" x={labelWidth + hour * cell + (cell - gap) / 2} y={14} textAnchor="middle">
                {hour}
              </text>
            ) : null,
          )}

          {rows.map((row, line) => {
            const y = top + line * rowHeight;
            return (
              <g key={row.key}>
                <text className="label" x={0} y={y + (rowHeight - gap) / 2 + 4.5}>
                  {narrow ? row.short : row.label}
                </text>
                {row.hours.map((value, hour) => {
                  const x = labelWidth + hour * cell;
                  const w = Math.max(1, cell - gap);
                  const h = rowHeight - gap;
                  return value === null ? (
                    <rect
                      key={hour}
                      x={x + 0.5}
                      y={y + 0.5}
                      width={Math.max(0.5, w - 1)}
                      height={h - 1}
                      rx={2}
                      fill="none"
                      stroke="var(--axis)"
                      strokeWidth={1}
                    />
                  ) : (
                    <rect key={hour} x={x} y={y} width={w} height={h} rx={2} fill={`var(--seq-${stepOf(value, max)})`} />
                  );
                })}
                {noteWidth > 0 && row.note ? (
                  <text x={labelWidth + gridWidth + 10} y={y + (rowHeight - gap) / 2 + 4.5}>
                    {row.note}
                  </text>
                ) : null}
              </g>
            );
          })}

          {active !== null ? (
            <rect
              x={labelWidth + activeHour * cell - 1}
              y={top + Math.floor(active / 24) * rowHeight - 1}
              width={Math.max(1, cell - gap) + 2}
              height={rowHeight - gap + 2}
              rx={3}
              fill="none"
              stroke="var(--ink)"
              strokeWidth={2}
            />
          ) : null}
        </svg>

        {activeRow ? (
          <TooltipBox
            x={pointer ? pointer.x : labelWidth + activeHour * cell + cell / 2}
            y={(pointer ? pointer.y : top + Math.floor((active ?? 0) / 24) * rowHeight) + 14}
            containerWidth={width}
          >
            <TooltipTitle note={activeRow.note}>
              {activeRow.label}, {hourLabel(activeHour)} to {hourLabel((activeHour + 1) % 24)} UTC
            </TooltipTitle>
            {activeValue === null ? (
              <p className="text-ink-2">This hour was not loaded.</p>
            ) : (
              <TooltipRow label={unit.charAt(0).toUpperCase() + unit.slice(1)} value={int(activeValue)} />
            )}
          </TooltipBox>
        ) : null}
      </div>
    </ChartFrame>
  );
}
