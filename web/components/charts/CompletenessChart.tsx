"use client";

import { useState, type PointerEvent, type ReactNode } from "react";
import { scaleLinear } from "d3-scale";
import { bisector } from "d3-array";

import { bytes, int, monthLabel, monthShort, percentAuto, percentTick } from "@/lib/format";

import { freeSpan, placeRailLabels } from "./axis";
import { ChartFrame, Legend, TooltipBox, TooltipRow, TooltipTitle } from "./frame";
import { useActiveIndex, useElementWidth } from "./hooks";

// A probe: [day number since 1970-01-01 UTC, file bytes, ratio or null, 1 if the file is missing].
export type ProbePoint = [number, number, number | null, 0 | 1];

export type MonthPoint = {
  month: string;
  // Day numbers: first day of the month, first day of the next one.
  from: number;
  to: number;
  sampled: number;
  missing: number;
  medianBytes: number | null;
  median: number | null;
  lowest: number | null;
};

// Days the pipeline loaded, grouped when they are close in time.
export type IngestedMark = {
  key: string;
  from: number;
  to: number;
  ratio: number | null;
  label: string;
  detail: string;
};

type Props = {
  title: string;
  subtitle?: ReactNode;
  source: ReactNode;
  ariaLabel: string;
  variant: "compact" | "full";
  points: ProbePoint[];
  months: MonthPoint[];
  marks: IngestedMark[];
  threshold: number;
  sampleHour: number;
  baseline?: { from: number; to: number; label: string };
  defaultWidth?: number;
};

function dayNumberLabel(day: number): string {
  const date = new Date(day * 86_400_000);
  return `${date.getUTCDate()}\u00a0${monthShort(date.getUTCMonth())}\u00a0${date.getUTCFullYear()}`;
}

const byDay = bisector<ProbePoint, number>((point) => point[0]).center;

const BASELINE_LABEL = "Baseline, 100%";

export function CompletenessChart({
  title,
  subtitle,
  source,
  ariaLabel,
  variant,
  points,
  months,
  marks,
  threshold,
  sampleHour,
  baseline,
  defaultWidth = 1110,
}: Props) {
  const { ref, width, measured } = useElementWidth<HTMLDivElement>(defaultWidth);
  const { active, setActive, onKeyDown, clear } = useActiveIndex(points.length);
  const [pointerY, setPointerY] = useState<number | null>(null);

  const compact = variant === "compact";
  const narrow = width < 560;
  const plotHeight = compact ? 190 : narrow ? 260 : 320;
  const left = 46;
  const right = 12;

  const first = points.length > 0 ? points[0][0] : 0;
  const last = points.length > 0 ? points[points.length - 1][0] : 1;
  const x = scaleLinear()
    .domain([first, Math.max(last, first + 1)])
    .range([left, width - right]);

  // Annotation rail above the plot: labels of the ingested days, laid out in
  // as many rows as they need so they never sit on the data or on each other.
  const charWidth = 6.7;
  const ordered = [...marks].sort((a, b) => a.from - b.from);
  const centers = ordered.map((mark) => (x(mark.from) + x(mark.to)) / 2);
  const placed = placeRailLabels(
    ordered.map((mark, index) => ({ cx: centers[index], width: mark.label.length * charWidth + 10 })),
    width,
  );
  const rail = ordered.map((mark, index) => ({ mark, cx: centers[index], slot: placed.slots[index] }));
  const railRows = Math.max(placed.rows, marks.length > 0 ? 1 : 0);
  const baselineBand = baseline && !compact ? 26 : 0;
  const top = railRows * 20 + baselineBand + 10;
  const bottom = top + plotHeight;
  const height = bottom + 28;

  const maxRatio = Math.max(1.05, threshold, ...points.map((point) => point[2] ?? 0), ...months.map((m) => m.median ?? 0));
  const y = scaleLinear().domain([0, maxRatio]).nice(4).range([bottom, top]);
  const yTicks = y.ticks(compact ? 4 : 5);

  // Time axis: a label every six months when there is room, else every year.
  const monthStep = width >= 760 ? 6 : 12;
  const xTicks: { day: number; label: string }[] = [];
  let tickYear = new Date(first * 86_400_000).getUTCFullYear();
  let tickMonth = 0;
  for (let guard = 0; guard < 400; guard += 1) {
    const day = Date.UTC(tickYear, tickMonth, 1) / 86_400_000;
    if (day > last) break;
    if (day >= first) {
      xTicks.push({
        day,
        label: monthStep === 12 ? String(tickYear) : `${monthShort(tickMonth)}\u00a0${tickYear}`,
      });
    }
    tickMonth += monthStep;
    if (tickMonth >= 12) {
      tickMonth -= 12;
      tickYear += 1;
    }
  }

  // Monthly median as a step line: flat across each month, a riser between.
  let stepPath = "";
  let pen = false;
  months.forEach((month) => {
    if (month.median === null) {
      pen = false;
      return;
    }
    const x0 = Math.max(left, x(Math.max(month.from, first)));
    const x1 = Math.min(width - right, x(Math.min(month.to, last)));
    if (x1 <= x0) return;
    const yy = y(month.median);
    stepPath += pen ? `V${yy}H${x1}` : `M${x0},${yy}H${x1}`;
    pen = true;
  });

  const monthOf = (day: number) => months.find((month) => day >= month.from && day < month.to);
  const markOf = (day: number) => marks.find((mark) => day >= mark.from && day <= mark.to);

  const onMove = (event: PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const px = event.clientX - box.left;
    if (points.length === 0 || px < left - 6 || px > width - right + 6) {
      clear();
      return;
    }
    setActive(byDay(points, x.invert(px)));
    setPointerY(event.clientY - box.top);
  };

  const activePoint = active !== null ? points[active] : null;
  const activeMonth = activePoint ? monthOf(activePoint[0]) : undefined;
  const activeMark = activePoint ? markOf(activePoint[0]) : undefined;

  const thresholdLabel = `Warning below ${percentTick(threshold)}`;

  // No line may run through a label. The leaders of the rail are the only
  // vertical lines of the chart: the labels written inside it step aside, or
  // are left out when they cannot (the legend names the same things).
  const leaders = rail
    .filter((item) => item.slot !== null)
    .map((item) => ({ cx: item.cx, until: item.mark.ratio === null ? bottom : y(item.mark.ratio) }));
  const directLabelFree = (text: string, baselineY: number) => {
    const end = width - right - 8;
    const start = end - text.length * charWidth;
    return leaders.every((leader) => leader.until < baselineY - 14 || leader.cx < start - 4 || leader.cx > end + 4);
  };
  const baselineText = baseline ? (narrow ? "Baseline period" : baseline.label) : "";
  const bracketFrom = baseline ? x(Math.max(baseline.from, first)) : 0;
  const bracketTo = baseline ? x(Math.min(baseline.to, last)) : 0;
  const baselineTextWidth = baselineText.length * charWidth;
  // Centred on its bracket when it can be, never further than its own width.
  const baselineLabelX = baseline
    ? freeSpan(
        (bracketFrom + bracketTo) / 2 - baselineTextWidth / 2,
        baselineTextWidth,
        Math.max(0, bracketFrom - baselineTextWidth + 24),
        Math.min(width, bracketTo + baselineTextWidth - 24),
        leaders.map((leader) => leader.cx),
      )
    : null;

  const table = compact ? (
    <table className="data-table">
      <caption className="sr-only">{ariaLabel}</caption>
      <thead>
        <tr>
          <th scope="col">Month</th>
          <th scope="col" className="num">
            Files sampled
          </th>
          <th scope="col" className="num">
            Median size
          </th>
          <th scope="col" className="num">
            Median share of baseline
          </th>
          <th scope="col" className="num">
            Lowest share
          </th>
        </tr>
      </thead>
      <tbody>
        {months.map((month) => (
          <tr key={month.month}>
            <td>{monthLabel(month.month)}</td>
            <td className="num">{int(month.sampled)}</td>
            <td className="num">{month.medianBytes === null ? "not known" : bytes(month.medianBytes)}</td>
            <td className="num">{month.median === null ? "not known" : percentAuto(month.median)}</td>
            <td className="num">{month.lowest === null ? "not known" : percentAuto(month.lowest)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  ) : (
    <table className="data-table">
      <caption className="sr-only">{ariaLabel}</caption>
      <thead>
        <tr>
          <th scope="col">Day ({sampleHour}h UTC file)</th>
          <th scope="col" className="num">
            File size
          </th>
          <th scope="col" className="num">
            Share of baseline
          </th>
          <th scope="col" className="num">
            Median of its month
          </th>
          <th scope="col">Ingested</th>
        </tr>
      </thead>
      <tbody>
        {[...points].reverse().map((point) => {
          const month = monthOf(point[0]);
          const mark = markOf(point[0]);
          return (
            <tr key={point[0]}>
              <td>{dayNumberLabel(point[0])}</td>
              <td className="num">{point[3] ? "missing at the source" : bytes(point[1])}</td>
              <td className="num">{point[2] === null ? "no baseline" : percentAuto(point[2])}</td>
              <td className="num">{month?.median == null ? "" : percentAuto(month.median)}</td>
              <td>{mark ? "yes" : ""}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );

  return (
    <ChartFrame
      title={title}
      subtitle={subtitle}
      source={source}
      table={table}
      empty={points.length === 0 ? "Nothing to draw yet: the source has not been probed." : undefined}
      tableNote={
        compact
          ? "One row per month. The daily values are on the Source health page."
          : `${int(points.length)} rows, newest first.`
      }
      legend={
        <Legend
          items={[
            { label: `One hourly file a day (${sampleHour}h UTC)`, color: "var(--ink-2)", shape: "dot" },
            { label: "Monthly median", color: "var(--series-1)", shape: "line" },
            { label: thresholdLabel, color: "var(--ink-2)", shape: "dash" },
            ...(marks.length > 0
              ? [{ label: "Days the pipeline loaded", color: "var(--ink)", shape: "ring" as const }]
              : []),
          ]}
        />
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
          onBlur={clear}
          onPointerMove={onMove}
          onPointerLeave={clear}
        >
          {yTicks.map((tick) => (
            <g key={tick}>
              <line
                x1={left}
                x2={width - right}
                y1={y(tick)}
                y2={y(tick)}
                stroke={tick === 0 ? "var(--axis)" : "var(--hairline)"}
              />
              <text className="tick" x={left - 8} y={y(tick) + 4.5} textAnchor="end">
                {tick === 0 ? "0" : percentTick(tick)}
              </text>
            </g>
          ))}

          {xTicks.map((tick) => (
            <g key={tick.day}>
              <line x1={x(tick.day)} x2={x(tick.day)} y1={bottom} y2={bottom + 5} stroke="var(--axis)" />
              <text className="tick" x={x(tick.day)} y={bottom + 20} textAnchor={x(tick.day) < left + 30 ? "start" : "middle"}>
                {tick.label}
              </text>
            </g>
          ))}


          <g fill="var(--ink-2)" opacity={0.42}>
            {points.map((point) =>
              point[2] === null ? null : <circle key={point[0]} cx={x(point[0])} cy={y(point[2])} r={1.4} />,
            )}
          </g>

          <line
            x1={left}
            x2={width - right}
            y1={y(threshold)}
            y2={y(threshold)}
            stroke="var(--ink-2)"
            strokeWidth={1.5}
            strokeDasharray="6 4"
          />

          <path d={stepPath} fill="none" stroke="var(--series-1)" strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />

          {rail.map(({ mark, cx, slot }) => {
            const x0 = x(mark.from);
            const x1 = x(mark.to);
            const markerY = mark.ratio === null ? bottom : y(mark.ratio);
            const railBottom = railRows * 20 + 2;
            return (
              <g key={mark.key}>
                {slot ? (
                  <line
                    x1={cx}
                    x2={cx}
                    y1={14 + slot.row * 20 + 5}
                    y2={markerY}
                    stroke="var(--ink)"
                    strokeWidth={1}
                    opacity={0.55}
                  />
                ) : null}
                {x1 - x0 >= 4 ? (
                  <line x1={x0} x2={x1} y1={railBottom} y2={railBottom} stroke="var(--ink)" strokeWidth={2} />
                ) : null}
                <circle cx={cx} cy={markerY} r={5} fill="var(--ink)" stroke="var(--surface)" strokeWidth={2} />
              </g>
            );
          })}
          {baseline && !compact ? (
            <g>
              <path
                d={`M${x(Math.max(baseline.from, first))},${top - 4}v-6H${x(Math.min(baseline.to, last))}v6`}
                fill="none"
                stroke="var(--ink-2)"
                strokeWidth={1.25}
              />
              {baselineLabelX !== null ? (
                <text x={baselineLabelX} y={top - 19} className="halo">
                  {baselineText}
                </text>
              ) : null}
            </g>
          ) : null}
          {/* Labels last, with a halo, so a leader never strikes through one. */}
          {!narrow && directLabelFree(thresholdLabel, y(threshold) - 7) ? (
            <text className="halo" x={width - right - 8} y={y(threshold) - 7} textAnchor="end">
              {thresholdLabel}
            </text>
          ) : null}
          {!compact && !narrow && directLabelFree(BASELINE_LABEL, y(1) - 7) ? (
            <text className="halo" x={width - right - 8} y={y(1) - 7} textAnchor="end">
              {BASELINE_LABEL}
            </text>
          ) : null}
          {rail.map(({ mark, slot }) =>
            slot ? (
              <text
                key={mark.key}
                className="strong halo"
                x={slot.x}
                y={14 + slot.row * 20}
                data-check={`collapse.mark.${mark.key}`}
              >
                {mark.label}
              </text>
            ) : null,
          )}

          {activePoint ? (
            <g>
              <line x1={x(activePoint[0])} x2={x(activePoint[0])} y1={top} y2={bottom} stroke="var(--ink-2)" strokeWidth={1} />
              {activePoint[2] !== null ? (
                <circle
                  cx={x(activePoint[0])}
                  cy={y(activePoint[2])}
                  r={4}
                  fill="var(--ink-2)"
                  stroke="var(--surface)"
                  strokeWidth={2}
                />
              ) : null}
              {activeMonth?.median != null ? (
                <circle
                  cx={x(activePoint[0])}
                  cy={y(activeMonth.median)}
                  r={4}
                  fill="var(--series-1)"
                  stroke="var(--surface)"
                  strokeWidth={2}
                />
              ) : null}
            </g>
          ) : null}
        </svg>

        {activePoint ? (
          <TooltipBox x={x(activePoint[0])} y={Math.max(top, (pointerY ?? top) - 60)} containerWidth={width}>
            <TooltipTitle note={activeMark ? `Loaded by the pipeline: ${activeMark.detail}` : undefined}>
              {dayNumberLabel(activePoint[0])}, {sampleHour}h UTC
            </TooltipTitle>
            <TooltipRow
              color="var(--ink-2)"
              shape="dot"
              label="Share of baseline"
              value={activePoint[2] === null ? "no baseline" : percentAuto(activePoint[2])}
            />
            <TooltipRow label="File size" value={activePoint[3] ? "missing" : bytes(activePoint[1])} />
            <TooltipRow
              color="var(--series-1)"
              label="Monthly median"
              value={activeMonth?.median == null ? "not known" : percentAuto(activeMonth.median)}
            />
          </TooltipBox>
        ) : null}
      </div>
    </ChartFrame>
  );
}
