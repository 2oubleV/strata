"use client";

import type { PointerEvent, ReactNode } from "react";
import { scaleLinear } from "d3-scale";

import { FORMATTERS, type FormatKey } from "@/lib/format";

import { axisLabels, columnLayout } from "./axis";
import type { BarCategory, BarSeries } from "./BarChart";
import { ChartFrame, Legend, TooltipBox, TooltipRow, TooltipTitle } from "./frame";
import { useActiveIndex, useElementWidth } from "./hooks";

type Props = {
  title: string;
  subtitle?: ReactNode;
  source: ReactNode;
  ariaLabel: string;
  categoryHeader: string;
  categories: BarCategory[];
  series: BarSeries[];
  values: (number | null)[][];
  valueFormat?: FormatKey;
  axisFormat?: FormatKey;
  defaultWidth?: number;
  plotHeight?: number;
};

// A line per series over the loaded days. Days that do not follow each other
// are not joined: the line breaks where the lake has a hole.
export function DayLines({
  title,
  subtitle,
  source,
  ariaLabel,
  categoryHeader,
  categories,
  series,
  values,
  valueFormat = "int",
  axisFormat = "compact",
  defaultWidth = 1110,
  plotHeight = 260,
}: Props) {
  const { ref, width, measured } = useElementWidth<HTMLDivElement>(defaultWidth);
  const { active, setActive, onKeyDown, clear } = useActiveIndex(categories.length);
  const format = FORMATTERS[valueFormat];
  const formatAxis = FORMATTERS[axisFormat];
  const hasNotes = categories.some((category) => category.note);

  const narrow = width < 560;
  const left = 46;
  const top = 12;
  const hasGroups = categories.some((category) => category.group);
  const bottomBand = hasGroups ? 42 : 26;
  const height = top + plotHeight + bottomBand;
  const base = top + plotHeight;

  const max = Math.max(1e-9, ...values.flat().map((value) => value ?? 0));
  const y = scaleLinear().domain([0, max]).nice(5).range([base, top]);
  const ticks = y.ticks(5);

  // Direct labels at the line ends, only when they sit well apart; the room
  // on the right is kept for them only then.
  const lastIndex = categories.length - 1;
  const ends = series
    .map((item, s) => ({ item, value: lastIndex >= 0 ? values[lastIndex][s] : null }))
    .filter((end): end is { item: BarSeries; value: number } => end.value !== null)
    .sort((a, b) => y(a.value) - y(b.value));
  const endsApart = ends.every((end, index) => index === 0 || y(end.value) - y(ends[index - 1].value) >= 16);
  const directLabels = !narrow && endsApart;
  const longest = Math.max(0, ...series.map((item) => item.label.length));
  const right = directLabels ? Math.min(150, longest * 6.8 + 18) : 12;

  const { step, breakWidth, centers } = columnLayout(categories, left, width - right);

  // A line needs two days; a day that stands alone between two breaks (or
  // two days without a value) is drawn as a point.
  const connected = (index: number, s: number) => index >= 0 && index < categories.length && values[index][s] !== null;
  const paths: string[] = [];
  const lonePoints: { key: string; cx: number; cy: number; color: string }[] = [];
  series.forEach((item, s) => {
    let d = "";
    let pen = false;
    categories.forEach((category, index) => {
      const value = values[index][s];
      if (value === null || (index > 0 && category.gapBefore)) pen = false;
      if (value === null) return;
      d += `${pen ? "L" : "M"}${centers[index]},${y(value)}`;
      const joinsNext = connected(index + 1, s) && !categories[index + 1].gapBefore;
      if (!pen && !joinsNext && index !== lastIndex) {
        lonePoints.push({ key: `${item.key}-${category.key}`, cx: centers[index], cy: y(value), color: item.color });
      }
      pen = true;
    });
    paths.push(d);
  });

  const onMove = (event: PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const px = event.clientX - box.left;
    let best = 0;
    centers.forEach((center, index) => {
      if (Math.abs(center - px) < Math.abs(centers[best] - px)) best = index;
    });
    setActive(categories.length === 0 || px < left - 6 ? null : best);
  };

  const axis = axisLabels(categories, centers, [0, width]);

  const table = (
    <table className="data-table">
      <caption className="sr-only">{ariaLabel}</caption>
      <thead>
        <tr>
          <th scope="col">{categoryHeader}</th>
          {hasNotes ? <th scope="col">Coverage</th> : null}
          {series.map((item) => (
            <th key={item.key} scope="col" className="num">
              {item.label}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {categories.map((category, index) => (
          <tr key={category.key}>
            <td>{category.label}</td>
            {hasNotes ? <td>{category.note ?? ""}</td> : null}
            {series.map((item, s) => (
              <td key={item.key} className="num">
                {values[index][s] === null ? "not known" : format(values[index][s] as number)}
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
      legend={
        series.length > 1 ? (
          <Legend items={series.map((item) => ({ label: item.label, color: item.color, shape: "line" as const }))} />
        ) : undefined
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
          {ticks.map((tick) => (
            <g key={tick}>
              <line x1={left} x2={width - right} y1={y(tick)} y2={y(tick)} stroke={tick === 0 ? "var(--axis)" : "var(--hairline)"} />
              <text className="tick" x={left - 8} y={y(tick) + 4.5} textAnchor="end">
                {formatAxis(tick)}
              </text>
            </g>
          ))}

          {categories.map((category, index) => {
            const labelled = axis.labelled[index];
            const groupChanged = axis.groupShown[index];
            const cx = centers[index];
            return (
              <g key={category.key}>
                {index > 0 && category.gapBefore ? (
                  <g stroke="var(--ink-2)" strokeWidth={1.25}>
                    <line x1={cx - step / 2 - breakWidth / 2 - 5} x2={cx - step / 2 - breakWidth / 2 - 1} y1={base + 5} y2={base - 5} />
                    <line x1={cx - step / 2 - breakWidth / 2 + 1} x2={cx - step / 2 - breakWidth / 2 + 5} y1={base + 5} y2={base - 5} />
                  </g>
                ) : null}
                {labelled ? (
                  <>
                    <text className="tick" x={axis.x[index]} y={base + 18} textAnchor="middle">
                      {category.short ?? category.label}
                    </text>
                    {groupChanged ? (
                      <text className="tick" x={axis.x[index]} y={base + 34} textAnchor="middle">
                        {category.group}
                      </text>
                    ) : null}
                  </>
                ) : null}
              </g>
            );
          })}

          {active !== null ? (
            <line x1={centers[active]} x2={centers[active]} y1={top} y2={base} stroke="var(--ink-2)" strokeWidth={1} />
          ) : null}

          {series.map((item, s) => (
            <path key={item.key} d={paths[s]} fill="none" stroke={item.color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
          ))}

          {lonePoints.map((point) => (
            <circle key={point.key} cx={point.cx} cy={point.cy} r={4} fill={point.color} stroke="var(--surface)" strokeWidth={2} />
          ))}

          {ends.map((end) => (
            <g key={end.item.key}>
              <circle cx={centers[lastIndex]} cy={y(end.value)} r={4} fill={end.item.color} stroke="var(--surface)" strokeWidth={2} />
              {directLabels ? (
                <text className="label" x={centers[lastIndex] + 10} y={y(end.value) + 4.5}>
                  {end.item.label}
                </text>
              ) : null}
            </g>
          ))}

          {active !== null
            ? series.map((item, s) => {
                const value = values[active][s];
                return value === null ? null : (
                  <circle key={item.key} cx={centers[active]} cy={y(value)} r={4} fill={item.color} stroke="var(--surface)" strokeWidth={2} />
                );
              })
            : null}
        </svg>

        {active !== null ? (
          <TooltipBox x={centers[active]} y={top} containerWidth={width}>
            <TooltipTitle note={categories[active].note}>{categories[active].label}</TooltipTitle>
            {series.map((item, s) => (
              <TooltipRow
                key={item.key}
                color={item.color}
                label={item.label}
                value={values[active][s] === null ? "not known" : format(values[active][s] as number)}
              />
            ))}
          </TooltipBox>
        ) : null}
      </div>
    </ChartFrame>
  );
}
