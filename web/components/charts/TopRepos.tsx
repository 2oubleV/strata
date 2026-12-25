"use client";

import { useId, useState, type PointerEvent, type ReactNode } from "react";
import { scaleLinear } from "d3-scale";

import { int } from "@/lib/format";

import { ChartFrame, TooltipBox, TooltipRow, TooltipTitle } from "./frame";
import { useActiveIndex, useElementWidth } from "./hooks";

export type RepoRow = {
  rank: number;
  repo: string;
  stars: number;
  forks: number;
  prsOpened: number;
  pushes: number;
  daysInTop?: number;
};

export type RepoScope = {
  key: string;
  label: string;
  // Sentence fragment for the subtitle and the source line.
  description: string;
  sourceRows: string;
  note?: string;
  rows: RepoRow[];
};

type Props = {
  title: string;
  subtitle?: ReactNode;
  scopes: RepoScope[];
  shown?: number;
  defaultWidth?: number;
};

function rightRounded(x: number, y: number, w: number, h: number): string {
  const r = Math.max(0, Math.min(4, w / 2, h / 2));
  return `M${x},${y}h${w - r}a${r},${r} 0 0 1 ${r},${r}v${h - 2 * r}a${r},${r} 0 0 1 ${-r},${r}h${-(w - r)}Z`;
}

// Ranked bars, one hue: the repositories are compared on one measure.
export function TopRepos({ title, subtitle, scopes, shown = 15, defaultWidth = 1110 }: Props) {
  const [scopeKey, setScopeKey] = useState(scopes[0]?.key ?? "");
  const scope = scopes.find((item) => item.key === scopeKey) ?? scopes[0];
  const rows = scope ? scope.rows.slice(0, shown) : [];
  const { ref, width, measured } = useElementWidth<HTMLDivElement>(defaultWidth);
  const { active, setActive, onKeyDown, clear } = useActiveIndex(rows.length);
  const [pointerX, setPointerX] = useState<number | null>(null);
  const selectId = useId();

  const narrow = width < 620;
  const labelWidth = narrow ? 0 : Math.min(300, Math.round(width * 0.3));
  const tipWidth = 56;
  const pitch = narrow ? 40 : 28;
  const barHeight = narrow ? 10 : 14;
  const height = rows.length * pitch + 4;
  const max = Math.max(1, ...rows.map((row) => row.stars));
  const x = scaleLinear()
    .domain([0, max])
    .range([labelWidth, Math.max(labelWidth + 40, width - tipWidth)]);
  const hasDaysInTop = rows.some((row) => row.daysInTop !== undefined);

  const onMove = (event: PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const line = Math.floor((event.clientY - box.top) / pitch);
    setActive(line >= 0 && line < rows.length ? line : null);
    setPointerX(event.clientX - box.left);
  };

  const activeRow = active !== null ? rows[active] : null;

  const table = (
    <table className="data-table">
      <caption className="sr-only">
        {title}: {scope?.description}
      </caption>
      <thead>
        <tr>
          <th scope="col" className="num">
            Rank
          </th>
          <th scope="col">Repository</th>
          <th scope="col" className="num">
            Stars gained
          </th>
          <th scope="col" className="num">
            Forks
          </th>
          <th scope="col" className="num">
            Pull requests opened
          </th>
          <th scope="col" className="num">
            Pushes
          </th>
          {hasDaysInTop ? (
            <th scope="col" className="num">
              Days in the daily top 200
            </th>
          ) : null}
        </tr>
      </thead>
      <tbody>
        {(scope?.rows ?? []).map((row) => (
          <tr key={row.repo}>
            <td className="num">{row.rank}</td>
            <td className="break-all">{row.repo}</td>
            <td className="num">{int(row.stars)}</td>
            <td className="num">{int(row.forks)}</td>
            <td className="num">{int(row.prsOpened)}</td>
            <td className="num">{int(row.pushes)}</td>
            {hasDaysInTop ? <td className="num">{row.daysInTop === undefined ? "" : int(row.daysInTop)}</td> : null}
          </tr>
        ))}
      </tbody>
    </table>
  );

  if (!scope) return null;

  return (
    <div>
      {scopes.length > 1 ? (
        <div className="mb-3 flex flex-wrap items-center gap-2 text-caption">
          <label htmlFor={selectId} className="text-ink-2">
            Period
          </label>
          <select
            id={selectId}
            value={scope.key}
            onChange={(event) => {
              setScopeKey(event.target.value);
              clear();
            }}
            className="max-w-full cursor-pointer rounded-control bg-surface py-1.5 pl-2.5 pr-8 text-caption text-ink ring-1 ring-ring"
          >
            {scopes.map((item) => (
              <option key={item.key} value={item.key}>
                {item.label}
              </option>
            ))}
          </select>
        </div>
      ) : null}

      <ChartFrame
        title={title}
        subtitle={
          <>
            {subtitle} {scope.note ? scope.note : null}
          </>
        }
        source={
          <>
            <code>gold.top_repos_daily</code>, {scope.sourceRows}
          </>
        }
        table={table}
        tableNote={`${int(scope.rows.length)} repositories, ${scope.description}. The chart shows the first ${int(rows.length)}.`}
      >
        <div ref={ref} data-plot={measured ? "ready" : "pending"} className="relative" style={{ height }}>
          <svg
            className="chart-svg"
            width={width}
            height={height}
            viewBox={`0 0 ${width} ${height}`}
            role="img"
            aria-label={`${title}, ${scope.description}: ${rows.length} repositories ranked by stars gained.`}
            tabIndex={0}
            onKeyDown={onKeyDown}
            onBlur={clear}
            onPointerMove={onMove}
            onPointerLeave={clear}
          >
            {active !== null ? (
              <rect x={0} y={active * pitch} width={width} height={pitch} rx={4} fill="var(--hairline)" opacity={0.55} />
            ) : null}
            {rows.map((row, index) => {
              const y = index * pitch;
              const barY = narrow ? y + 22 : y + (pitch - barHeight) / 2;
              const w = Math.max(1, x(row.stars) - labelWidth);
              return (
                <g key={row.repo}>
                  <text className="tick" x={0} y={narrow ? y + 14 : y + pitch / 2 + 4.5}>
                    {row.rank}
                  </text>
                  <text className="label" x={26} y={narrow ? y + 14 : y + pitch / 2 + 4.5}>
                    {clip(row.repo, narrow ? Math.floor((width - 30) / 7) : Math.floor((labelWidth - 38) / 7))}
                  </text>
                  <path d={rightRounded(labelWidth, barY, w, barHeight)} fill="var(--series-1)" />
                  <text className="tick label" x={labelWidth + w + 6} y={barY + barHeight / 2 + 4.5}>
                    {int(row.stars)}
                  </text>
                </g>
              );
            })}
            <line x1={labelWidth} x2={labelWidth} y1={0} y2={height - 4} stroke="var(--axis)" />
          </svg>

          {activeRow ? (
            <TooltipBox x={pointerX ?? width / 2} y={(active ?? 0) * pitch + pitch} containerWidth={width}>
              <TooltipTitle>{activeRow.repo}</TooltipTitle>
              <TooltipRow color="var(--series-1)" label="Stars gained" value={int(activeRow.stars)} />
              <TooltipRow label="Forks" value={int(activeRow.forks)} />
              <TooltipRow label="Pull requests opened" value={int(activeRow.prsOpened)} />
              <TooltipRow label="Pushes" value={int(activeRow.pushes)} />
              {activeRow.daysInTop !== undefined ? (
                <TooltipRow label="Days in the daily top 200" value={int(activeRow.daysInTop)} />
              ) : null}
            </TooltipBox>
          ) : null}
        </div>
      </ChartFrame>
    </div>
  );
}

// Long names are shortened in the chart; the table and the tooltip keep them whole.
function clip(text: string, maxChars: number): string {
  if (text.length <= maxChars) return text;
  return `${text.slice(0, Math.max(4, maxChars - 1))}\u2026`;
}
