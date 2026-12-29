import type { Metadata } from "next";
import Link from "next/link";

import { BarChart } from "@/components/charts/BarChart";
import { CompletenessChart } from "@/components/charts/CompletenessChart";
import { DayLines } from "@/components/charts/DayLines";
import { Heatmap } from "@/components/charts/Heatmap";
import { TopRepos } from "@/components/charts/TopRepos";
import { Figure, FigureRow } from "@/components/ui/Figure";
import { PageHeader, Panel, Section } from "@/components/ui/Page";
import { Note } from "@/components/ui/Status";
import { getDataset } from "@/lib/data";
import {
  botSeries,
  dayCategories,
  dayCoverage,
  eventTypeSeries,
  heatmapRows,
  ingestedMarks,
  loadedDaysSentence,
  monthPoints,
  prFlowSeries,
  probePoints,
  referenceCoverage,
  repoScopes,
} from "@/lib/derive";
import {
  dayLabel,
  dayRangeLabel,
  hourInstantLabel,
  instantDay,
  int,
  percent,
  percentAuto,
  percentTick,
  plural,
} from "@/lib/format";

import { SITE_NAME } from "@/lib/site";

export const metadata: Metadata = {
  // The template of the root layout does not apply to the page of its own
  // segment, so the full title is written here.
  title: { absolute: `Overview | ${SITE_NAME}` },
  description:
    "What the Strata lakehouse holds: the collapse of GH Archive measured by the pipeline, then events by type, bots, hours, repositories and pull requests for the loaded days.",
};

const ROWS_UP_TO = 7;

export default async function OverviewPage() {
  const { meta, overview, dailyActivity, hourlyHeatmap, topRepos, prFlow, sourceHealth } = await getDataset();

  const days = meta.days_present;
  const coverage = dayCoverage(meta);
  const categories = dayCategories(days, coverage);
  const partialDays = meta.days.filter((day) => day.hours_ingested < 24);
  const reference = referenceCoverage(meta);
  const gold = meta.row_counts.gold;
  const dayCount = plural(days.length, "day");

  const { summary, baseline, warn_below_ratio: threshold } = sourceHealth;
  const latest = summary.latest_ratio;
  const collapsed = latest !== null && latest < threshold;
  const marks = ingestedMarks(sourceHealth);
  const ratios = sourceHealth.ingested_days
    .map((day) => day.completeness_ratio)
    .filter((value): value is number => value !== null);

  const types = eventTypeSeries(overview, dailyActivity, days);
  const bots = botSeries(overview, days);
  const prs = prFlowSeries(prFlow, days);
  const scopes = repoScopes(topRepos, coverage);
  const probeRange =
    summary.first_hour && summary.last_hour
      ? dayRangeLabel(instantDay(summary.first_hour), instantDay(summary.last_hour))
      : "no probe yet";

  return (
    <>
      <PageHeader
        title="Overview"
        intro="What this lakehouse holds today, starting with what the pipeline measured about its own source."
      />

      <Section
        id="source"
        title={
          latest === null
            ? "The source has not been measured yet"
            : collapsed
              ? "The source this lakehouse reads is collapsing"
              : "The source is close to its baseline"
        }
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-8 lg:grid-cols-[minmax(0,330px)_minmax(0,1fr)]">
          <div>
            {latest !== null && summary.last_hour ? (
              <Figure
                size="hero"
                check="hero.latest_ratio"
                value={percentAuto(latest)}
                label={
                  <>
                    of the baseline file size, in the latest hourly file sampled ({hourInstantLabel(summary.last_hour)}).
                  </>
                }
                source={
                  <>
                    <code>gold.source_health</code>, {int(summary.hours_sampled)} hourly probes, {probeRange}
                  </>
                }
              />
            ) : (
              <Note kind="idle">The source has not been probed yet, so there is no completeness figure.</Note>
            )}
            <div className="mt-6 max-w-[44ch] space-y-3 text-body">
              {summary.hours_sampled > 0 ? (
                <p>
                  GH Archive still publishes its hourly files:{" "}
                  <span data-check="hero.missing">
                    {int(summary.hours_missing)} of the {int(summary.hours_sampled)}
                  </span>{" "}
                  sampled are missing. {collapsed ? "They have shrunk instead." : null} The baseline is the median size
                  of the same hour of day between {dayLabel(baseline.period.start)} and {dayLabel(baseline.period.end)}.
                </p>
              ) : null}
              {ratios.length > 0 ? (
                <p>
                  The {dayCount} loaded here sit{" "}
                  {ratios.length === 1
                    ? `at ${percentAuto(ratios[0])}`
                    : `between ${percentAuto(Math.min(...ratios))} and ${percentAuto(Math.max(...ratios))}`}{" "}
                  of that baseline. The pipeline checks it on every run and records a warning under{" "}
                  {percentTick(threshold)}.
                </p>
              ) : null}
              <p>
                <Link href="/source-health" className="link font-medium">
                  Read the source health report
                </Link>
              </p>
            </div>
          </div>

          <CompletenessChart
            variant="compact"
            title="Size of the hourly file against its baseline, since 2024"
            subtitle={`One file a day, the ${sourceHealth.sample_hour_utc}h UTC one, as a share of the baseline. The marked days are the ones this lakehouse holds.`}
            ariaLabel={`Completeness of GH Archive since 2024: the monthly median share of the baseline, with the ${dayCount} loaded by the pipeline marked.`}
            source={
              <>
                <code>gold.source_health</code>, {int(sourceHealth.series.length)} daily points and{" "}
                {int(sourceHealth.monthly.length)} months, {probeRange}
              </>
            }
            points={probePoints(sourceHealth)}
            months={monthPoints(sourceHealth)}
            marks={marks}
            threshold={threshold}
            sampleHour={sourceHealth.sample_hour_utc}
            defaultWidth={784}
          />
        </div>
      </Section>

      <Section
        id="activity"
        rule
        title="Activity in the loaded days"
        intro={
          <>
            {loadedDaysSentence(meta)} The reference window, {dayRangeLabel(meta.reference_window.start, meta.reference_window.end)},
            has {reference.loaded} of its {reference.total} days loaded.
          </>
        }
      >
        {partialDays.length > 0 ? (
          <div className="mb-8">
            <Note kind="partial">
              {partialDays.length === 1
                ? `${dayLabel(partialDays[0].day)} is partial: ${partialDays[0].hours_ingested} of 24 hours ingested.`
                : `${plural(partialDays.length, "day")} are partial (fewer than 24 hours ingested).`}{" "}
              A partial day is not a full day: compare its mix with the other days, not its totals.
            </Note>
          </div>
        ) : null}

        <FigureRow>
          <Figure
            check="overview.events"
            value={int(overview.totals.events)}
            label={`events in ${dayCount}`}
            source={
              <>
                <code>gold.daily_activity</code>, {int(gold.daily_activity ?? dailyActivity.rows.length)} rows
              </>
            }
          />
          <Figure
            check="overview.bot_share"
            value={overview.totals.bot_share === null ? "not known" : percent(overview.totals.bot_share)}
            label="of events come from bots"
            detail={`${int(overview.totals.bot_events)} events by accounts flagged as automation`}
            source={
              <>
                <code>gold.daily_activity</code>, column <code>is_bot</code>
              </>
            }
          />
          <Figure
            check="overview.prs_opened"
            value={int(overview.totals.prs_opened)}
            label="pull requests opened"
            detail={`${int(overview.totals.prs_merged)} merged, ${int(overview.totals.prs_closed)} closed without merge`}
            source={
              <>
                <code>gold.pr_flow</code>, {int(gold.pr_flow ?? prFlow.rows.length)} rows
              </>
            }
          />
          <Figure
            check="overview.event_types"
            value={int(overview.totals.event_types)}
            label="event types seen"
            detail={
              overview.by_event_type[0] ? (
                <>
                  {overview.by_event_type[0].event_type} leads with{" "}
                  <span data-check="overview.lead_share">{percent(overview.by_event_type[0].share)}</span>
                </>
              ) : undefined
            }
            source={
              <>
                <code>gold.daily_activity</code>, column <code>event_type</code>
              </>
            }
          />
        </FigureRow>

        <div className="mt-10 grid grid-cols-1 gap-10">
          <BarChart
            title="Events per day by type"
            subtitle={
              types.folded > 0
                ? `The ${types.series.length - 1} most frequent types of the window; the ${types.folded} others are folded together.`
                : undefined
            }
            ariaLabel={`Events per day for ${dayCount}, stacked by event type.`}
            source={
              <>
                <code>gold.daily_activity</code>, {int(gold.daily_activity ?? dailyActivity.rows.length)} rows, {dayCount}
              </>
            }
            categoryHeader="Day"
            categories={categories}
            series={types.series}
            values={types.values}
            mode="stacked"
            totalLabel="All events"
            allowShare
            checkPrefix="events"
          />

          <BarChart
            title="Bots against people"
            subtitle="A bot is an account whose login ends with [bot] or is on the pipeline's list of automation accounts."
            ariaLabel={`Events per day for ${dayCount}, split between people and bots.`}
            source={
              <>
                <code>gold.daily_activity</code> summed over <code>is_bot</code>, {dayCount}
              </>
            }
            categoryHeader="Day"
            categories={categories}
            series={bots.series}
            values={bots.values}
            mode="stacked"
            totalLabel="All events"
            allowShare
          />
        </div>
      </Section>

      <Section
        id="hours"
        title="Hour by hour"
        intro="When the events of each day happened, in UTC. An empty cell is an hour that was not loaded, not an hour without events."
      >
        <Heatmap
          title="Events per hour of day"
          ariaLabel={`Events per hour of day in UTC for ${dayCount}.`}
          subtitle="Colour steps follow the square root of the count, so a quiet day stays readable next to a busy one."
          source={
            <>
              <code>gold.hourly_heatmap</code>, {int(gold.hourly_heatmap ?? hourlyHeatmap.rows.length)} rows, {dayCount}
            </>
          }
          rows={heatmapRows(hourlyHeatmap, days, coverage)}
          unit="events"
        />
      </Section>

      <Section
        id="repositories"
        title="Repositories gaining stars"
        intro={`A star is a WatchEvent. The gold table ranks the repositories that gained the most stars each day; the export carries the first ${int(topRepos.per_day_limit)} of each day and the first ${int(topRepos.window_limit)} of the whole window.`}
      >
        {scopes.length > 0 ? (
          <TopRepos
            title="Stars gained"
            subtitle="Ranked by stars gained; ties are broken by name."
            scopes={scopes}
          />
        ) : (
          <Panel className="p-5">
            <Note kind="idle">No repository is ranked yet: the lake has no loaded day.</Note>
          </Panel>
        )}
      </Section>

      <Section
        id="pull-requests"
        title="Pull request flow"
        intro="Pull requests opened, merged and closed per day, as the source reports them."
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-8 lg:grid-cols-[minmax(0,330px)_minmax(0,1fr)]">
          <div>
            <h3 className="text-body font-semibold">Definitions</h3>
            <dl className="mt-2 space-y-2 text-body">
              {(
                [
                  ["Opened", prFlow.definitions.prs_opened],
                  ["Merged", prFlow.definitions.prs_merged],
                  ["Closed without merge", prFlow.definitions.prs_closed],
                  ["Merge rate", prFlow.definitions.merge_rate],
                ] as const
              ).map(([term, definition]) => (
                <div key={term}>
                  <dt className="font-medium">{term}</dt>
                  <dd className="m-0 text-ink-2">{definition}</dd>
                </div>
              ))}
            </dl>

            <h3 className="mt-6 text-body font-semibold">Totals over {dayCount}</h3>
            <div className="mt-2 overflow-x-auto">
              <table className="data-table data-table-tight">
                <caption className="sr-only">Pull request totals for people and bots over {dayCount}</caption>
                <thead>
                  <tr>
                    <th scope="col">
                      <span className="sr-only">Who</span>
                    </th>
                    <th scope="col" className="num">
                      Opened
                    </th>
                    <th scope="col" className="num">
                      Merged
                    </th>
                    <th scope="col" className="num">
                      Merge rate
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {prFlow.totals.map((row) => (
                    <tr key={String(row.is_bot)}>
                      <td>{row.is_bot ? "Bots" : "People"}</td>
                      <td className="num">{int(row.prs_opened)}</td>
                      <td className="num">{int(row.prs_merged)}</td>
                      <td className="num" data-check={`prs.merge_rate.${row.is_bot ? "bots" : "people"}`}>
                        {row.merge_rate === null ? "not known" : percent(row.merge_rate)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <p className="mt-2 text-caption text-ink-2">
              <span className="sr-only">Source: </span>
              <code>gold.pr_flow</code>, {int(gold.pr_flow ?? prFlow.rows.length)} rows
            </p>
          </div>

          {days.length <= ROWS_UP_TO ? (
            <BarChart
              title="Pull requests per day"
              ariaLabel={`Pull requests opened, merged and closed without merge per day for ${dayCount}.`}
              source={
                <>
                  <code>gold.pr_flow</code> summed over <code>is_bot</code>, {dayCount}
                </>
              }
              categoryHeader="Day"
              categories={categories}
              series={prs.series}
              values={prs.values}
              mode="grouped"
              defaultWidth={784}
            />
          ) : (
            <DayLines
              title="Pull requests per day"
              ariaLabel={`Pull requests opened, merged and closed without merge per day for ${dayCount}.`}
              source={
                <>
                  <code>gold.pr_flow</code> summed over <code>is_bot</code>, {dayCount}
                </>
              }
              categoryHeader="Day"
              categories={categories}
              series={prs.series}
              values={prs.values}
              defaultWidth={784}
            />
          )}
        </div>
      </Section>
    </>
  );
}
