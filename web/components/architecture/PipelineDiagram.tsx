import type { ReactNode } from "react";

// The pipeline as a diagram, in the tokens of the design system. Two layouts
// of the same content: a wide one read left to right, a narrow one read top
// to bottom. A solid outline is something that runs locally today; a dashed
// outline is written from the documentation and has never run.

export type DiagramFacts = {
  goldTables: number;
  opsTables: number;
  jsonFiles: number;
  parquetFiles: number;
  cron: string;
};

type Node = { key: string; title: string; lines: string[] };

// The caption lines of a stage on one line. A line that starts a new count
// ("5 gold tables", "4 ops tables") is set apart by a comma.
function joinLines(lines: string[]): string {
  return lines.reduce((text, line) => (text === "" ? line : /^\d/.test(line) ? `${text}, ${line}` : `${text} ${line}`), "");
}

function nodes(facts: DiagramFacts): Node[] {
  return [
    { key: "source", title: "GH Archive", lines: ["hourly .json.gz", "public events"] },
    { key: "bronze", title: "Bronze", lines: ["raw files, as is", "+ manifest"] },
    { key: "silver", title: "Silver", lines: ["typed events", "+ quarantine"] },
    { key: "gold", title: "Gold", lines: [`${facts.goldTables} gold tables`, `${facts.opsTables} ops tables`] },
    { key: "exports", title: "Exports", lines: [`${facts.jsonFiles} JSON files`, `${facts.parquetFiles} Parquet files`] },
  ];
}

// What happens between two stages: the DAG tasks and the engine that runs them.
const STEPS = [
  { tasks: ["discover", "ingest_bronze"], engine: "httpx" },
  { tasks: ["bronze_to_silver", "dq_silver"], engine: "PySpark" },
  { tasks: ["build_gold", "dq_gold"], engine: "Spark SQL" },
  { tasks: ["export_serving"], engine: "DuckDB" },
];

function Box({
  x,
  y,
  w,
  h,
  dashed = false,
  quiet = false,
}: {
  x: number;
  y: number;
  w: number;
  h: number;
  dashed?: boolean;
  quiet?: boolean;
}) {
  return (
    <rect
      x={x + 0.5}
      y={y + 0.5}
      width={w - 1}
      height={h - 1}
      rx={8}
      className={dashed ? "d-dashed" : quiet ? "d-quiet" : "d-box"}
    />
  );
}

function Arrow({ d, marker }: { d: string; marker: string }) {
  return <path d={d} className="d-arrow" markerEnd={`url(#${marker})`} />;
}

function Marker({ id }: { id: string }) {
  return (
    <defs>
      <marker id={id} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
        <path d="M0.5,0.8 L7,4 L0.5,7.2 Z" className="d-head" />
      </marker>
    </defs>
  );
}

function Lines({
  x,
  y,
  lines,
  anchor = "start",
  className,
  step = 18,
}: {
  x: number;
  y: number;
  lines: ReactNode[];
  anchor?: "start" | "middle" | "end";
  className?: string;
  step?: number;
}) {
  return (
    <>
      {lines.map((line, index) => (
        <text key={index} x={x} y={y + index * step} textAnchor={anchor} className={className}>
          {line}
        </text>
      ))}
    </>
  );
}

function Wide({ facts, label }: { facts: DiagramFacts; label: string }) {
  const W = 1160;
  const nodeW = 136;
  const pitch = 204.8;
  const flowTop = 196;
  const flowH = 80;
  const center = (index: number) => index * pitch + nodeW / 2;
  const list = nodes(facts);

  const storeLeft = pitch;
  const storeRight = 3 * pitch + nodeW;
  const cellW = 200;
  const cellA = storeRight - 2 * cellW - 10;
  const cellB = storeRight - cellW;
  const row1 = 330;
  const row2 = 388;
  const rowH = 48;

  return (
    <svg viewBox={`0 0 ${W} 452`} width="100%" role="img" aria-label={label} className="diagram hidden min-[1180px]:block">
      <Marker id="arrow-wide" />

      {/* Triggers */}
      <Box x={0} y={0} w={300} h={48} />
      <text x={14} y={21} className="d-title">
        By hand, locally
      </text>
      <text x={14} y={39}>
        <tspan className="d-mono">make dag-test</tspan>: runs today
      </text>
      <Box x={320} y={0} w={300} h={48} dashed />
      <text x={334} y={21} className="d-title">
        GitHub Actions cron
      </text>
      <text x={334} y={39}>{facts.cron}: written, never run</text>
      <Arrow d="M150,48 V64" marker="arrow-wide" />
      <Arrow d="M470,48 V64" marker="arrow-wide" />

      {/* The DAG: its tasks sit above the stage they produce. */}
      <Box x={0} y={66} w={W} h={106} quiet />
      <text x={14} y={90} className="d-title">
        Airflow 3 DAG <tspan className="d-mono">gharchive_daily</tspan>
      </text>
      <text x={W - 14} y={90} textAnchor="end">
        eight tasks in order, one process, no scheduler. The <tspan className="d-mono">strata</tspan> CLI runs the same
        eight functions.
      </text>
      {STEPS.map((step, index) => {
        const cx = center(index + 1);
        const top = step.tasks.length === 1 ? 142 : 124;
        return (
          <g key={step.engine}>
            <Lines x={cx} y={top} lines={step.tasks} anchor="middle" className="d-mono" />
            <path d={`M${cx},152 V${flowTop - 2}`} className="d-tick" />
          </g>
        );
      })}
      <text x={center(5)} y={124} textAnchor="middle" className="d-mono">
        retention
      </text>
      <text x={center(5)} y={142} textAnchor="middle">
        on the storage below
      </text>

      {/* The five stages */}
      {list.map((node, index) => {
        const x = index * pitch;
        return (
          <g key={node.key}>
            <Box x={x} y={flowTop} w={nodeW} h={flowH} />
            <text x={x + 12} y={flowTop + 26} className="d-title">
              {node.title}
            </text>
            <Lines x={x + 12} y={flowTop + 47} lines={node.lines} />
            {index < list.length - 1 ? (
              <>
                <Arrow d={`M${x + nodeW + 4},${flowTop + 44} H${x + pitch - 4}`} marker="arrow-wide" />
                <text x={x + nodeW + (pitch - nodeW) / 2} y={flowTop + 34} textAnchor="middle">
                  {STEPS[index].engine}
                </text>
              </>
            ) : null}
          </g>
        );
      })}

      {/* Storage: bronze, silver and gold live in the same object store. */}
      <path
        d={`M${center(1)},${flowTop + flowH} V292 H${center(3)} V${flowTop + flowH} M${center(2)},${flowTop + flowH} V292 M${center(2)},292 V306`}
        className="d-tick"
      />
      <text x={cellA + cellW / 2} y={322} textAnchor="middle">
        Local: runs today
      </text>
      <text x={cellB + cellW / 2} y={322} textAnchor="middle">
        Online: never run
      </text>
      <Lines x={storeLeft} y={row1 + 21} lines={["Object store", "S3 API"]} className="d-ink" step={17} />
      <Box x={cellA} y={row1} w={cellW} h={rowH} />
      <text x={cellA + 12} y={row1 + 29} className="d-ink">
        MinIO, in Docker
      </text>
      <Box x={cellB} y={row1} w={cellW} h={rowH} dashed />
      <text x={cellB + 12} y={row1 + 29} className="d-ink">
        Cloudflare R2
      </text>
      <Lines x={storeLeft} y={row2 + 21} lines={["Iceberg REST", "catalog"]} className="d-ink" step={17} />
      <Box x={cellA} y={row2} w={cellW} h={rowH} />
      <text x={cellA + 12} y={row2 + 29} className="d-ink">
        REST fixture, SQLite
      </text>
      <Box x={cellB} y={row2} w={cellW} h={rowH} dashed />
      <text x={cellB + 12} y={row2 + 29} className="d-ink">
        R2 Data Catalog
      </text>

      {/* DuckDB reads what Spark wrote. */}
      <Box x={0} y={row1} w={164} h={row2 + rowH - row1} />
      <text x={12} y={row1 + 26} className="d-title">
        DuckDB
      </text>
      <Lines x={12} y={row1 + 48} lines={["cross-check: reads", "the Iceberg tables,", "same counts as Spark"]} />
      <Arrow d={`M${storeLeft - 6},${row1 + 53} H170`} marker="arrow-wide" />

      {/* The dashboard, built from the exports. */}
      <Arrow d={`M${center(4)},${flowTop + flowH + 2} V${row1 - 4}`} marker="arrow-wide" />
      <text x={center(4) + 10} y={306}>
        next build
      </text>
      <Box x={4 * pitch - 30} y={row1} w={W - 4 * pitch + 30} h={rowH} />
      <text x={4 * pitch - 18} y={row1 + 21} className="d-title">
        This dashboard
      </text>
      <text x={4 * pitch - 18} y={row1 + 39}>
        Next.js, static pages from the JSON files
      </text>

      {/* Legend */}
      <Box x={4 * pitch - 30} y={row2 + 8} w={34} h={18} />
      <text x={4 * pitch + 12} y={row2 + 22}>
        runs locally today
      </text>
      <Box x={4 * pitch - 30} y={row2 + 34} w={34} h={18} dashed />
      <text x={4 * pitch + 12} y={row2 + 48}>
        written from the documentation, never run
      </text>
    </svg>
  );
}

// Geometry shared by the two layouts used below 1180 px: the flow is a column
// 320 units wide; the storage block is another one, set under it on a phone
// and beside it on a tablet or a small laptop.
const COL = 320;
const HALF = 154;
const NODE_H = 58;
const GAP_H = 62;
const FLOW_TOP = 146;
const SIDE_H = 372;
const nodeTop = (index: number) => FLOW_TOP + index * (NODE_H + GAP_H);
const flowHeight = (count: number) => nodeTop(count - 1) + NODE_H + 44 + NODE_H;

// Triggers, the DAG, the five stages with the tasks between them, the site.
function FlowColumn({ facts, marker }: { facts: DiagramFacts; marker: string }) {
  const W = COL;
  const list = nodes(facts);
  const afterFlow = nodeTop(list.length - 1) + NODE_H;
  const siteY = afterFlow + 44;

  return (
    <g>
      {/* Triggers */}
      <Box x={0} y={0} w={HALF} h={52} />
      <text x={12} y={22} className="d-title">
        By hand
      </text>
      <text x={12} y={41} className="d-mono">
        make dag-test
      </text>
      <Box x={W - HALF} y={0} w={HALF} h={52} dashed />
      <text x={W - HALF + 12} y={22} className="d-title">
        GitHub Actions
      </text>
      <text x={W - HALF + 12} y={41}>
        cron: never run
      </text>
      <Arrow d="M77,52 V70" marker={marker} />
      <Arrow d={`M${W - 77},52 V70`} marker={marker} />

      {/* The DAG */}
      <Box x={0} y={72} w={W} h={56} quiet />
      <text x={12} y={95} className="d-title">
        Airflow 3 DAG <tspan className="d-mono">gharchive_daily</tspan>
      </text>
      <text x={12} y={115}>
        eight tasks in order, one process
      </text>
      <path d={`M24,128 V${FLOW_TOP - 2}`} className="d-tick" />

      {/* The five stages, the tasks between them */}
      {list.map((node, index) => {
        const y = nodeTop(index);
        return (
          <g key={node.key}>
            <Box x={0} y={y} w={W} h={NODE_H} />
            <text x={12} y={y + 24} className="d-title">
              {node.title}
            </text>
            <text x={12} y={y + 44}>
              {joinLines(node.lines)}
            </text>
            {index < list.length - 1 ? (
              <>
                <Arrow d={`M24,${y + NODE_H + 3} V${y + NODE_H + GAP_H - 4}`} marker={marker} />
                <Lines
                  x={44}
                  y={y + NODE_H + (STEPS[index].tasks.length === 1 ? 36 : 27)}
                  lines={STEPS[index].tasks}
                  className="d-mono"
                />
                <text x={W - 4} y={y + NODE_H + 36} textAnchor="end">
                  {STEPS[index].engine}
                </text>
              </>
            ) : null}
          </g>
        );
      })}

      {/* The dashboard */}
      <Arrow d={`M24,${afterFlow + 3} V${siteY - 4}`} marker={marker} />
      <text x={44} y={afterFlow + 27}>
        next build
      </text>
      <Box x={0} y={siteY} w={W} h={NODE_H} />
      <text x={12} y={siteY + 24} className="d-title">
        This dashboard
      </text>
      <text x={12} y={siteY + 44}>
        Next.js, static pages from the JSON files
      </text>
    </g>
  );
}

// Where the tables live, the cross-check and the legend. `y` is the baseline
// of its title.
function SideColumn({ x, y }: { x: number; y: number }) {
  const W = COL;
  return (
    <g transform={`translate(${x} ${y})`}>
      {/* Storage */}
      <text x={0} y={0} className="d-title">
        Where bronze, silver and gold live
      </text>
      <text x={0} y={28} className="d-ink">
        Object store, S3 API
      </text>
      <Box x={0} y={38} w={HALF} h={52} />
      <text x={12} y={60} className="d-ink">
        MinIO, in Docker
      </text>
      <text x={12} y={78}>
        runs today
      </text>
      <Box x={W - HALF} y={38} w={HALF} h={52} dashed />
      <text x={W - HALF + 12} y={60} className="d-ink">
        Cloudflare R2
      </text>
      <text x={W - HALF + 12} y={78}>
        never run
      </text>
      <text x={0} y={118} className="d-ink">
        Iceberg REST catalog
      </text>
      <Box x={0} y={128} w={HALF} h={52} />
      <text x={12} y={150} className="d-ink">
        REST fixture, SQLite
      </text>
      <text x={12} y={168}>
        runs today
      </text>
      <Box x={W - HALF} y={128} w={HALF} h={52} dashed />
      <text x={W - HALF + 12} y={150} className="d-ink">
        R2 Data Catalog
      </text>
      <text x={W - HALF + 12} y={168}>
        never run
      </text>

      <text x={0} y={208}>
        <tspan className="d-mono">retention</tspan>, the last task, works here:
      </text>
      <text x={0} y={226}>
        it purges bronze, expires snapshots and
      </text>
      <text x={0} y={244}>
        keeps the lake under its budget.
      </text>

      {/* DuckDB */}
      <Box x={0} y={262} w={W} h={76} />
      <text x={12} y={286} className="d-title">
        DuckDB cross-check
      </text>
      <text x={12} y={306}>
        reads the Iceberg tables and must get
      </text>
      <text x={12} y={324}>
        the same counts as Spark
      </text>

      {/* Legend */}
      <Box x={0} y={352} w={30} h={16} />
      <text x={38} y={365}>
        runs today
      </text>
      <Box x={130} y={352} w={30} h={16} dashed />
      <text x={168} y={365}>
        written, never run
      </text>
    </g>
  );
}

// Under 768 px: one column, the storage block under the flow.
function Narrow({ facts, label }: { facts: DiagramFacts; label: string }) {
  const storeY = flowHeight(nodes(facts).length) + 40;
  return (
    <svg
      viewBox={`0 0 ${COL} ${storeY + SIDE_H}`}
      width="100%"
      role="img"
      aria-label={label}
      className="diagram block max-w-[460px] md:hidden"
    >
      <Marker id="arrow-narrow" />
      <FlowColumn facts={facts} marker="arrow-narrow" />
      <SideColumn x={0} y={storeY} />
    </svg>
  );
}

// From 768 px to 1179 px: the same two blocks side by side. The storage block
// sits next to the three stages that live in it, and a bracket ties them.
function Medium({ facts, label }: { facts: DiagramFacts; label: string }) {
  const gap = 40;
  const sideX = COL + gap;
  const sideY = nodeTop(1) + 16;
  const height = Math.max(flowHeight(nodes(facts).length), sideY + SIDE_H);
  const middle = (index: number) => nodeTop(index) + NODE_H / 2;
  const railX = COL + gap / 2;
  return (
    <svg
      viewBox={`0 0 ${sideX + COL} ${height}`}
      width="100%"
      role="img"
      aria-label={label}
      className="diagram hidden max-w-[820px] md:max-[1180px]:block"
    >
      <Marker id="arrow-medium" />
      <FlowColumn facts={facts} marker="arrow-medium" />
      <path
        d={`M${COL + 2},${middle(1)} H${railX} M${COL + 2},${middle(2)} H${railX} M${COL + 2},${middle(3)} H${railX} M${railX},${middle(1)} V${middle(3)} M${railX},${middle(2)} H${sideX - 6}`}
        className="d-tick"
      />
      <SideColumn x={sideX} y={sideY} />
    </svg>
  );
}

export function PipelineDiagram({ facts }: { facts: DiagramFacts }) {
  const label =
    "Architecture of the pipeline. GH Archive publishes hourly files; the tasks discover and ingest_bronze land them in bronze; bronze_to_silver and dq_silver write typed, deduplicated events to silver with PySpark; build_gold and dq_gold build the aggregate tables with Spark SQL; export_serving writes JSON and Parquet files with DuckDB, and this dashboard is built from them. The eight tasks are one Airflow 3 DAG, run by hand locally today and by a GitHub Actions cron that has never run. Bronze, silver and gold live in an object store behind an Iceberg REST catalog: MinIO and a REST fixture locally, Cloudflare R2 and R2 Data Catalog online, never run. DuckDB also reads the Iceberg tables to cross-check the counts of Spark.";
  return (
    <>
      <Wide facts={facts} label={label} />
      <Medium facts={facts} label={label} />
      <Narrow facts={facts} label={label} />
    </>
  );
}
