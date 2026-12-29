"use client";

import { useState, type PointerEvent, type ReactNode } from "react";
import { scaleLinear } from "d3-scale";

import { FORMATTERS, type FormatKey } from "@/lib/format";

import { ChartFrame, Legend, Segmented, TooltipBox, TooltipRow, TooltipTitle } from "./frame";
import { axisLabels, columnLayout } from "./axis";
import { useActiveIndex, useElementWidth } from "./hooks";

export type BarCategory = {
  key: string;
  // Full label ("10 Sep 2025"), used in rows, tooltips and the table.
  label: string;
  // Short label for a crowded axis ("10 Sep").
  short?: string;
  // A second axis line shown when it changes ("2025").
  group?: string;
  // An honest caveat about the category ("2 of 24 hours").
  note?: string;
  // The category holds less than a full period: marked on a column axis.
  partial?: boolean;
  // Set when this category does not directly follow the previous one
  // ("466 days not loaded"): the chart leaves a visible break.
  gapBefore?: string;
};

export type BarSeries = { key: string; label: string; color: string };
export type ReferenceLine = { value: number; label: string };

type Props = {
  title: string;
  subtitle?: ReactNode;
  source: ReactNode;
  ariaLabel: string;
  categoryHeader: string;
  noteHeader?: string;
  categories: BarCategory[];
  series: BarSeries[];
  // values[category][series]; null means "not known", never zero.
  values: (number | null)[][];
  mode?: "stacked" | "grouped";
  // "auto": rows for a handful of categories, columns for a time series.
  orientation?: "auto" | "rows" | "columns";
  valueFormat?: FormatKey;
  axisFormat?: FormatKey;
  totalLabel?: string;
  tipFormat?: FormatKey;
  allowShare?: boolean;
  reference?: ReferenceLine[];
  domainMax?: number;
  defaultWidth?: number;
  columnsHeight?: number;
  tableNote?: ReactNode;
  // Tags the total of each category for the automated figures check.
  checkPrefix?: string;
};

const ROWS_UP_TO = 7;

function rightRounded(x: number, y: number, w: number, h: number): string {
  const r = Math.max(0, Math.min(4, w / 2, h / 2));
  return `M${x},${y}h${w - r}a${r},${r} 0 0 1 ${r},${r}v${h - 2 * r}a${r},${r} 0 0 1 ${-r},${r}h${-(w - r)}Z`;
}

function topRounded(x: number, y: number, w: number, h: number): string {
  const r = Math.max(0, Math.min(4, w / 2, h / 2));
  return `M${x},${y + h}v${-(h - r)}a${r},${r} 0 0 1 ${r},${-r}h${w - 2 * r}a${r},${r} 0 0 1 ${r},${r}v${h - r}Z`;
}

export function BarChart({
  title,
  subtitle,
  source,
  ariaLabel,
  categoryHeader,
  noteHeader = "Coverage",
  categories,
  series,
  values,
  mode = "stacked",
  orientation = "auto",
  valueFormat = "int",
  axisFormat = "compact",
  totalLabel = "Total",
  tipFormat,
  allowShare = false,
  reference = [],
  domainMax,
  defaultWidth = 1110,
  columnsHeight = 260,
  tableNote,
  checkPrefix,
}: Props) {
  const { ref, width, measured } = useElementWidth<HTMLDivElement>(defaultWidth);
  const [unit, setUnit] = useState<"count" | "share">("count");
  const { active, setActive, onKeyDown, clear } = useActiveIndex(categories.length);
  const [pointer, setPointer] = useState<{ x: number; y: number } | null>(null);

  const share = allowShare && unit === "share";
  const stacked = mode === "stacked";
  const layout = orientation === "auto" ? (categories.length <= ROWS_UP_TO ? "rows" : "columns") : orientation;
  const format = FORMATTERS[valueFormat];
  const formatAxis = share ? FORMATTERS.percent0 : FORMATTERS[axisFormat];
  const formatTip = FORMATTERS[tipFormat ?? valueFormat];
  const hasNotes = categories.some((category) => category.note);

  const totals = values.map((row) => row.reduce<number>((sum, value) => sum + (value ?? 0), 0));
  const shown = values.map((row, index) =>
    row.map((value) => {
      if (value === null) return null;
      if (!share) return value;
      return totals[index] > 0 ? value / totals[index] : 0;
    }),
  );
  const extent = share
    ? 1
    : (domainMax ??
      Math.max(
        1e-9,
        ...reference.map((line) => line.value),
        ...(stacked ? totals : values.flat().map((value) => value ?? 0)),
      ));

  const legendItems = series.length > 1 ? series.map((item) => ({ label: item.label, color: item.color })) : [];
  const partialLegend =
    layout === "columns" && categories.some((category) => category.partial)
      ? [{ label: "Partial day", color: "var(--ink)", shape: "hollow" as const }]
      : [];
  const referenceLegend = reference.map((line) => ({
    label: line.label,
    color: "var(--ink-2)",
    shape: "dash" as const,
  }));

  function tooltipFor(index: number) {
    const category = categories[index];
    return (
      <>
        <TooltipTitle note={category.note}>{category.label}</TooltipTitle>
        {series.map((item, s) => {
          const value = values[index][s];
          const part = totals[index] > 0 && value !== null ? value / totals[index] : null;
          return (
            <TooltipRow
              key={item.key}
              color={item.color}
              label={item.label}
              value={
                value === null
                  ? "not known"
                  : stacked && series.length > 1 && part !== null
                    ? `${format(value)} (${FORMATTERS.percentAuto(part)})`
                    : format(value)
              }
            />
          );
        })}
        {stacked && series.length > 1 ? <TooltipRow label={totalLabel} value={format(totals[index])} /> : null}
      </>
    );
  }

  const table = (
    <table className="data-table">
      <caption className="sr-only">{ariaLabel}</caption>
      <thead>
        <tr>
          <th scope="col">{categoryHeader}</th>
          {hasNotes ? <th scope="col">{noteHeader}</th> : null}
          {series.map((item) => (
            <th key={item.key} scope="col" className="num">
              {item.label}
            </th>
          ))}
          {stacked && series.length > 1 ? (
            <th scope="col" className="num">
              {totalLabel}
            </th>
          ) : null}
        </tr>
      </thead>
      <tbody>
        {categories.map((category, index) => (
          <tr key={category.key}>
            <th scope="row" className="!border-b-hairline !font-normal !text-ink">
              {category.label}
            </th>
            {hasNotes ? <td>{category.note ?? ""}</td> : null}
            {series.map((item, s) => (
              <td key={item.key} className="num">
                {values[index][s] === null ? "not known" : format(values[index][s] as number)}
              </td>
            ))}
            {stacked && series.length > 1 ? <td className="num">{format(totals[index])}</td> : null}
          </tr>
        ))}
      </tbody>
    </table>
  );

  let plot: ReactNode;
  let plotHeight: number;

  if (layout === "rows") {
    const narrow = width < 560;
    const labelWidth = narrow ? 0 : Math.min(168, Math.round(width * 0.24));
    const showTips = !share;
    const tipWidth = showTips ? 78 : 14;
    const x0 = labelWidth;
    const x1 = Math.max(x0 + 40, width - tipWidth);
    const barHeight = stacked ? 20 : 12;
    const groupHeight = stacked ? barHeight : series.length * barHeight + (series.length - 1) * 2;
    const labelAbove = narrow ? 22 : 0;
    const rowHeight = Math.max(groupHeight, hasNotes && !narrow ? 36 : 0) + labelAbove;
    const rowGap = 16;
    const breakGap = 24;
    const top = reference.length > 0 ? 22 : 2;

    const offsets: number[] = [];
    let cursor = top;
    categories.forEach((category, index) => {
      if (index > 0) cursor += category.gapBefore ? rowGap + breakGap : rowGap;
      offsets.push(cursor);
      cursor += rowHeight;
    });
    const bottom = cursor + 6;
    plotHeight = bottom + 22;

    const x = scaleLinear().domain([0, extent]).range([x0, x1]);
    if (!share && domainMax === undefined) x.nice(narrow ? 3 : 5);
    const ticks = x.ticks(narrow ? 3 : 5);

    const onMove = (event: PointerEvent<SVGSVGElement>) => {
      const box = event.currentTarget.getBoundingClientRect();
      const py = event.clientY - box.top;
      let found: number | null = null;
      offsets.forEach((offset, index) => {
        if (py >= offset - rowGap / 2 && py <= offset + rowHeight + rowGap / 2) found = index;
      });
      setActive(found);
      setPointer({ x: event.clientX - box.left, y: py });
    };

    plot = (
      <svg
        className="chart-svg"
        width={width}
        height={plotHeight}
        viewBox={`0 0 ${width} ${plotHeight}`}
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
        {active !== null ? (
          <rect
            x={0}
            y={offsets[active] - rowGap / 2}
            width={width}
            height={rowHeight + rowGap}
            rx={4}
            fill="var(--hairline)"
            opacity={0.55}
          />
        ) : null}

        {ticks.map((tick) => (
          <text key={tick} className="tick" x={x(tick)} y={bottom + 16} textAnchor={tick === 0 ? "start" : "middle"}>
            {formatAxis(tick)}
          </text>
        ))}

        {categories.map((category, index) => {
          const y = offsets[index] + labelAbove;
          const blockHeight = rowHeight - labelAbove;
          const barTop = y + (blockHeight - groupHeight) / 2;
          let accumulated = 0;
          const lastFilled = shown[index].reduce<number>((last, value, s) => ((value ?? 0) > 0 ? s : last), -1);
          return (
            <g key={category.key}>
              {category.gapBefore ? (
                <text x={x0 + 8} y={offsets[index] - rowGap / 2 - breakGap / 2 + 4}>
                  {category.gapBefore}
                </text>
              ) : null}
              {narrow ? (
                <text x={0} y={offsets[index] + 13}>
                  <tspan className="strong">{category.label}</tspan>
                  {category.note ? <tspan dx={8}>{category.note}</tspan> : null}
                </text>
              ) : (
                <>
                  <text className="strong" x={0} y={y + blockHeight / 2 + (category.note ? -3 : 4.5)}>
                    {category.label}
                  </text>
                  {category.note ? (
                    <text x={0} y={y + blockHeight / 2 + 14}>
                      {category.note}
                    </text>
                  ) : null}
                </>
              )}

              {stacked
                ? shown[index].map((value, s) => {
                    if (value === null || value <= 0) return null;
                    const start = x(accumulated);
                    accumulated += value;
                    const end = x(accumulated);
                    const isLast = s === lastFilled;
                    const w = Math.max(0.5, end - start - (isLast ? 0 : 2));
                    return isLast ? (
                      <path key={series[s].key} d={rightRounded(start, barTop, w, barHeight)} fill={series[s].color} />
                    ) : (
                      <rect key={series[s].key} x={start} y={barTop} width={w} height={barHeight} fill={series[s].color} />
                    );
                  })
                : shown[index].map((value, s) => {
                    if (value === null) return null;
                    const w = Math.max(value > 0 ? 1 : 0, x(value) - x0);
                    const by = barTop + s * (barHeight + 2);
                    return (
                      <g key={series[s].key}>
                        <path d={rightRounded(x0, by, w, barHeight)} fill={series[s].color} />
                        {showTips && series.length > 1 ? (
                          <text className="tick label" x={x0 + w + 6} y={by + barHeight / 2 + 4.5}>
                            {formatTip(values[index][s] as number)}
                          </text>
                        ) : null}
                      </g>
                    );
                  })}

              {showTips && (stacked || series.length === 1) ? (
                <text
                  className="tick label"
                  x={x(stacked ? totals[index] : (shown[index][0] ?? 0)) + 6}
                  y={barTop + groupHeight / 2 + 4.5}
                  data-check={checkPrefix ? `${checkPrefix}.${category.key}` : undefined}
                >
                  {stacked
                    ? formatTip(totals[index])
                    : values[index][0] === null
                      ? "not known"
                      : formatTip(values[index][0] as number)}
                </text>
              ) : null}
            </g>
          );
        })}

        <line x1={x0} x2={x0} y1={top - 2} y2={bottom} stroke="var(--axis)" />

        {reference.map((line) => (
          <g key={line.label}>
            <line
              x1={x(line.value)}
              x2={x(line.value)}
              y1={top - 4}
              y2={bottom}
              stroke="var(--ink-2)"
              strokeWidth={1.5}
              strokeDasharray="6 4"
            />
            <text x={x(line.value) + 6} y={top - 8} textAnchor={x(line.value) > width - 150 ? "end" : "start"} dx={x(line.value) > width - 150 ? -12 : 0}>
              {line.label}
            </text>
          </g>
        ))}
      </svg>
    );
  } else {
    const right = 10;
    const hasGroups = categories.some((category) => category.group);
    const top = 18;
    const bottomBand = hasGroups ? 42 : 26;
    plotHeight = top + columnsHeight + bottomBand;
    const y = scaleLinear().domain([0, extent]).range([top + columnsHeight, top]);
    if (!share && domainMax === undefined) y.nice(5);
    const ticks = y.ticks(5);
    const base = y(0);

    // Room for the longest tick label ("2,500 MB"), so it stays in the panel.
    const left = Math.max(46, Math.ceil(Math.max(...ticks.map((tick) => formatAxis(tick).length)) * 7.8) + 8);
    const { step, breakWidth, centers } = columnLayout(categories, left, width - right);

    const groupCount = stacked ? 1 : series.length;
    const barWidth = stacked
      ? Math.max(2, Math.min(24, step * 0.68))
      : Math.max(2, Math.min(12, (step * 0.78 - (groupCount - 1) * 2) / groupCount));
    const groupWidth = stacked ? barWidth : groupCount * barWidth + (groupCount - 1) * 2;

    const showTips = !share && stacked && categories.length <= 12;

    const onMove = (event: PointerEvent<SVGSVGElement>) => {
      const box = event.currentTarget.getBoundingClientRect();
      const px = event.clientX - box.left;
      let best = 0;
      centers.forEach((center, index) => {
        if (Math.abs(center - px) < Math.abs(centers[best] - px)) best = index;
      });
      setActive(px < left - 4 ? null : best);
      setPointer({ x: px, y: event.clientY - box.top });
    };

    const axis = axisLabels(categories, centers, [0, width]);

    // A reference line is named at its right end only when no bar stands
    // there; the legend names it in every case.
    const labelFits = (line: ReferenceLine) => {
      const from = width - right - line.label.length * 6.8 - 10;
      const lineY = y(line.value);
      return categories.every((_, index) => {
        if (centers[index] + groupWidth / 2 < from) return true;
        const tallest = stacked ? totals[index] : Math.max(0, ...shown[index].map((value) => value ?? 0));
        return y(share ? 1 : tallest) > lineY + 4;
      });
    };

    plot = (
      <svg
        className="chart-svg"
        width={width}
        height={plotHeight}
        viewBox={`0 0 ${width} ${plotHeight}`}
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
        {ticks.map((tick) => (
          <g key={tick}>
            <line x1={left} x2={width - right} y1={y(tick)} y2={y(tick)} stroke={tick === 0 ? "var(--axis)" : "var(--hairline)"} />
            <text className="tick" x={left - 8} y={y(tick) + 4.5} textAnchor="end">
              {formatAxis(tick)}
            </text>
          </g>
        ))}

        {active !== null ? (
          <rect
            x={centers[active] - step / 2}
            y={top - 6}
            width={step}
            height={columnsHeight + 6}
            fill="var(--hairline)"
            opacity={0.55}
          />
        ) : null}

        {categories.map((category, index) => {
          const cx = centers[index];
          let accumulated = 0;
          const lastFilled = shown[index].reduce<number>((last, value, s) => ((value ?? 0) > 0 ? s : last), -1);
          const labelled = axis.labelled[index];
          const groupChanged = axis.groupShown[index];
          return (
            <g key={category.key}>
              {index > 0 && category.gapBefore ? (
                <g stroke="var(--ink-2)" strokeWidth={1.25}>
                  <line x1={cx - step / 2 - breakWidth / 2 - 5} x2={cx - step / 2 - breakWidth / 2 - 1} y1={base + 5} y2={base - 5} />
                  <line x1={cx - step / 2 - breakWidth / 2 + 1} x2={cx - step / 2 - breakWidth / 2 + 5} y1={base + 5} y2={base - 5} />
                </g>
              ) : null}

              {stacked
                ? shown[index].map((value, s) => {
                    if (value === null || value <= 0) return null;
                    const y0 = y(accumulated);
                    accumulated += value;
                    const y1 = y(accumulated);
                    const isLast = s === lastFilled;
                    const h = Math.max(0.5, y0 - y1 - (isLast ? 0 : 2));
                    const bx = cx - barWidth / 2;
                    return isLast ? (
                      <path key={series[s].key} d={topRounded(bx, y0 - h, barWidth, h)} fill={series[s].color} />
                    ) : (
                      <rect key={series[s].key} x={bx} y={y0 - h} width={barWidth} height={h} fill={series[s].color} />
                    );
                  })
                : shown[index].map((value, s) => {
                    if (value === null) return null;
                    const h = Math.max(value > 0 ? 1 : 0, base - y(value));
                    const bx = cx - groupWidth / 2 + s * (barWidth + 2);
                    return <path key={series[s].key} d={topRounded(bx, base - h, barWidth, h)} fill={series[s].color} />;
                  })}

              {category.partial ? (
                <circle
                  cx={cx}
                  cy={y(stacked ? totals[index] : Math.max(0, ...shown[index].map((value) => value ?? 0))) - (showTips ? 26 : 9)}
                  r={3}
                  fill="var(--surface)"
                  stroke="var(--ink)"
                  strokeWidth={1.5}
                />
              ) : null}

              {showTips ? (
                <text
                  className="tick label"
                  x={cx}
                  y={y(totals[index]) - 6}
                  textAnchor="middle"
                  data-check={checkPrefix ? `${checkPrefix}.${category.key}` : undefined}
                >
                  {formatTip(totals[index])}
                </text>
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

        {reference.map((line) => (
          <g key={line.label}>
            <line
              x1={left}
              x2={width - right}
              y1={y(line.value)}
              y2={y(line.value)}
              stroke="var(--ink-2)"
              strokeWidth={1.5}
              strokeDasharray="6 4"
            />
            {labelFits(line) ? (
              <text x={width - right} y={y(line.value) - 6} textAnchor="end">
                {line.label}
              </text>
            ) : null}
          </g>
        ))}
      </svg>
    );
  }

  return (
    <ChartFrame
      title={title}
      subtitle={subtitle}
      source={source}
      table={table}
      tableNote={tableNote}
      empty={categories.length === 0 ? "Nothing to draw yet: no data is loaded." : undefined}
      legend={
        legendItems.length + referenceLegend.length + partialLegend.length > 0 ? (
          <Legend items={[...legendItems, ...referenceLegend, ...partialLegend]} />
        ) : undefined
      }
      controls={
        allowShare ? (
          <Segmented
            label={`${title}: unit`}
            options={[
              { value: "count", label: "Counts" },
              { value: "share", label: "Shares" },
            ]}
            value={unit}
            onChange={setUnit}
          />
        ) : undefined
      }
    >
      <div ref={ref} data-plot={measured ? "ready" : "pending"} className="relative" style={{ height: plotHeight }}>
        {plot}
        {active !== null ? (
          <TooltipBox
            x={pointer ? pointer.x : width / 2}
            y={pointer ? Math.max(0, pointer.y - 12) : 0}
            containerWidth={width}
          >
            {tooltipFor(active)}
          </TooltipBox>
        ) : null}
      </div>
    </ChartFrame>
  );
}
