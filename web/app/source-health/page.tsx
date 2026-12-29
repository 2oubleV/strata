import type { Metadata } from "next";

import { BarChart } from "@/components/charts/BarChart";
import { CompletenessChart } from "@/components/charts/CompletenessChart";
import { HourStrip, KeyValue } from "@/components/charts/figures";
import { Figure, FigureRow } from "@/components/ui/Figure";
import { PageHeader, Section, SourceLine } from "@/components/ui/Page";
import { Note, Status } from "@/components/ui/Status";
import { TablePanel } from "@/components/ui/Table";
import { getDataset } from "@/lib/data";
import { dayCategories, dayCoverage, dayNumber, ingestedMarks, monthPoints, probePoints } from "@/lib/derive";
import {
  bytes,
  dayLabel,
  dayRangeLabel,
  decimal,
  hourInstantLabel,
  hourLabel,
  instantDay,
  int,
  megabytes,
  monthLabel,
  monthShort,
  percentAuto,
  percentTick,
  plural,
} from "@/lib/format";
import { SERIES_COLORS } from "@/lib/site";

export const metadata: Metadata = {
  title: "Source health",
  description:
    "How complete GH Archive is, measured by the pipeline since 2024: the size of the hourly file against its baseline, the warning threshold, the loaded days and the missing hours.",
};

export default async function SourceHealthPage() {
  const { meta, sourceHealth } = await getDataset();
  const { summary, baseline, warn_below_ratio: threshold, sample_hour_utc: sampleHour } = sourceHealth;

  const coverage = dayCoverage(meta);
  const probeRange =
    summary.first_hour && summary.last_hour
      ? dayRangeLabel(instantDay(summary.first_hour), instantDay(summary.last_hour))
      : "no probe yet";
  const latest = summary.latest_ratio;
  const belowThreshold = sourceHealth.series.filter(
    (point) => point.completeness_ratio !== null && point.completeness_ratio < threshold,
  ).length;
  const sampleBaseline = baseline.by_hour.find((hour) => hour.hour_utc === sampleHour) ?? null;
  const hoursWithBaseline = baseline.by_hour.map((hour) => hour.hour_utc);
  // Hours of day other than the sampled one get a baseline only from loaded
  // days that fall inside the baseline period.
  const otherBaselines = baseline.by_hour.filter((hour) => hour.hour_utc !== sampleHour);
  const otherSamplesLow = Math.min(...otherBaselines.map((hour) => hour.samples));
  const otherSamplesHigh = Math.max(...otherBaselines.map((hour) => hour.samples));

  // The last month whose median is still at or above the threshold, and the
  // first one after it: where the curve breaks, read from the data.
  const months = sourceHealth.monthly.filter((month) => month.median_ratio !== null);
  let lastHealthy: (typeof months)[number] | null = null;
  for (const month of months) if ((month.median_ratio as number) >= threshold) lastHealthy = month;
  const firstBroken = lastHealthy
    ? (months.find((month) => month.month > lastHealthy!.month && (month.median_ratio as number) < threshold) ?? null)
    : null;
  const latestMonth = months[months.length - 1] ?? null;

  // Month by month, in bytes, against the baseline of the sampled hour.
  const monthCategories = sourceHealth.monthly.map((month) => {
    const [year, index] = month.month.split("-").map(Number);
    return {
      key: month.month,
      label: monthLabel(month.month),
      short: monthShort(index - 1),
      group: String(year),
      note: month.hours_missing > 0 ? `${plural(month.hours_missing, "file")} missing` : undefined,
    };
  });

  // The loaded days.
  const ingestedDays = [...sourceHealth.ingested_days].sort((a, b) => a.day.localeCompare(b.day));
  const dayKeys = ingestedDays.map((day) => day.day);
  const ingestedCategories = dayCategories(dayKeys, coverage);
  const metaDay = new Map(meta.days.map((day) => [day.day, day]));
  const hoursByDay = new Map<string, boolean[]>(dayKeys.map((day) => [day, Array<boolean>(24).fill(false)]));
  for (const hour of sourceHealth.ingested) {
    const strip = hoursByDay.get(instantDay(hour.hour));
    if (strip) strip[Number(hour.hour.slice(11, 13))] = true;
  }
  const missingProbes = sourceHealth.series.filter((point) => point.is_missing);
  const daysUnder = ingestedDays.filter(
    (day) => day.completeness_ratio !== null && day.completeness_ratio < threshold,
  ).length;

  return (
    <>
      <PageHeader
        title="Source health"
        intro="GH Archive is the only input of this lakehouse. Every run asks it how big its hourly files are and compares the answer with what a healthy feed used to publish."
      />

      <Section id="completeness" title="Completeness since 2024">
        <FigureRow>
          <Figure
            size="hero"
            className="sm:col-span-2 lg:col-span-1"
            check="health.latest_ratio"
            value={latest === null ? "not known" : percentAuto(latest)}
            label={
              summary.last_hour
                ? `of the baseline in the latest file sampled, ${hourInstantLabel(summary.last_hour)}`
                : "no file sampled yet"
            }
            detail={
              summary.latest_file_bytes !== null && sampleBaseline
                ? `${bytes(summary.latest_file_bytes)} against a baseline of ${bytes(sampleBaseline.baseline_bytes)}`
                : undefined
            }
            source={
              <>
                <code>gold.source_health</code>, latest of {int(summary.hours_sampled)} hourly probes
              </>
            }
          />
          <Figure
            check="health.hours_sampled"
            value={int(summary.hours_sampled)}
            label={`hourly files sampled, one a day at ${hourLabel(sampleHour)} UTC`}
            detail={probeRange}
            source={
              <>
                <code>gold.source_health</code>, {int(summary.hours_in_table)} rows in the table
              </>
            }
          />
          <Figure
            check="health.below_threshold"
            value={int(belowThreshold)}
            label={`of them under the ${percentTick(threshold)} warning threshold`}
            detail={
              sourceHealth.series.length > 0
                ? `${percentAuto(belowThreshold / sourceHealth.series.length)} of the sampled files`
                : undefined
            }
            source={
              <>
                <code>gold.source_health</code>, column <code>completeness_ratio</code>
              </>
            }
          />
          <Figure
            check="health.hours_missing"
            value={int(summary.hours_missing)}
            label="sampled files missing at the source"
            detail="A missing file counts as 0 bytes."
            source={
              <>
                <code>gold.source_health</code>, column <code>is_missing</code>
              </>
            }
          />
        </FigureRow>

        <div className="mt-10">
          <CompletenessChart
            variant="full"
            title={`Size of the ${hourLabel(sampleHour)} UTC file as a share of its baseline`}
            subtitle="Each dot is one hourly file, measured with an HTTP HEAD request, without downloading it. The line is the median of each month."
            ariaLabel={`Completeness of GH Archive, ${probeRange}: one hourly file a day as a share of the baseline, the monthly median, the warning threshold and the days loaded by the pipeline.`}
            source={
              <>
                <code>gold.source_health</code>, {int(sourceHealth.series.length)} daily points and{" "}
                {int(sourceHealth.monthly.length)} months, {probeRange}
              </>
            }
            points={probePoints(sourceHealth)}
            months={monthPoints(sourceHealth)}
            marks={ingestedMarks(sourceHealth)}
            threshold={threshold}
            sampleHour={sampleHour}
            baseline={{
              from: dayNumber(baseline.period.start),
              to: dayNumber(baseline.period.end),
              label: "Baseline period",
            }}
          />
        </div>

        {lastHealthy && firstBroken && latestMonth ? (
          <div className="mt-8 max-w-[72ch] space-y-3 text-body">
            <p>
              {monthLabel(lastHealthy.month)} is the last month whose median file reaches the threshold (
              {percentAuto(lastHealthy.median_ratio as number)} of the baseline). In {monthLabel(firstBroken.month)} the
              median is {percentAuto(firstBroken.median_ratio as number)}, and in {monthLabel(latestMonth.month)} it is{" "}
              {percentAuto(latestMonth.median_ratio as number)}.
            </p>
            <p className="text-ink-2">
              The dots under the threshold before that are mostly weekends: the baseline is a median over all days of
              the week, and a Saturday file is smaller than a Tuesday one. The threshold is a warning, not a verdict
              on a single day.
            </p>
          </div>
        ) : null}
      </Section>

      <Section
        id="baseline"
        title="How the ratio is computed"
        intro="Formula, baseline and threshold exactly as the export states them."
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,420px)]">
          <div>
            <KeyValue
              items={[
                { term: "Formula", value: <code>{sourceHealth.formula}</code> },
                { term: "Baseline", value: baseline.definition },
                {
                  term: "Baseline period",
                  value: `${dayLabel(baseline.period.start)} to ${dayLabel(baseline.period.end)}`,
                },
                {
                  term: "Samples needed",
                  value: `at least ${int(baseline.min_samples)} files for an hour of day to have a baseline`,
                },
                {
                  term: "Warning",
                  value: `a ratio under ${percentTick(threshold)} is recorded as a failed warning, and the run goes on`,
                },
                { term: "Sampled hour", value: `${hourLabel(sampleHour)} UTC, every day` },
                { term: "Missing file", value: "counts as 0 bytes, ratio 0" },
              ]}
            />
            <SourceLine className="mt-3">
              <code>source_health.json</code>, keys <code>formula</code>, <code>baseline</code>,{" "}
              <code>warn_below_ratio</code>
            </SourceLine>
          </div>

          <div>
            <div className="overflow-x-auto">
              <table className="data-table">
                <caption className="sr-only">Baseline file size per hour of day</caption>
                <thead>
                  <tr>
                    <th scope="col">Hour of day, UTC</th>
                    <th scope="col" className="num">
                      Baseline size
                    </th>
                    <th scope="col" className="num">
                      Files in the median
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {baseline.by_hour.map((hour) => (
                    <tr key={hour.hour_utc}>
                      <td>{hourLabel(hour.hour_utc)}</td>
                      <td className="num" data-check={`health.baseline.${hour.hour_utc}`}>
                        {megabytes(hour.baseline_bytes)}
                      </td>
                      <td className="num">{int(hour.samples)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <SourceLine className="mt-2">
              <code>gold.source_health</code>, column <code>baseline_bytes</code>
            </SourceLine>
            {hoursWithBaseline.length < 24 ? (
              <div className="mt-4">
                <Note kind="partial">
                  {plural(hoursWithBaseline.length, "hour")} of day out of 24{" "}
                  {hoursWithBaseline.length === 1 ? "has" : "have"} a baseline: the pipeline samples one file a day, so
                  the other hours never gather the {int(baseline.min_samples)} files they would need.
                </Note>
              </div>
            ) : null}
            {sampleBaseline && otherBaselines.length > 0 ? (
              <div className="mt-4">
                <Note kind="partial">
                  Only the {hourLabel(sampleHour)} UTC file is sampled every day: its baseline is the median of{" "}
                  {int(sampleBaseline.samples)} files. The {plural(otherBaselines.length, "other hour")} of day got a
                  baseline from the loaded days that fall inside the baseline period,{" "}
                  {otherSamplesLow === otherSamplesHigh
                    ? int(otherSamplesLow)
                    : `${int(otherSamplesLow)} to ${int(otherSamplesHigh)}`}{" "}
                  files each. For those hours, these days are compared with their own median.
                </Note>
              </div>
            ) : null}
          </div>
        </div>
      </Section>

      <Section
        id="months"
        title="Month by month"
        intro={`The median size of the ${hourLabel(sampleHour)} UTC file each month, in bytes this time, so the drop is not an effect of the ratio.`}
      >
        <BarChart
          title={`Median size of the ${hourLabel(sampleHour)} UTC file, by month`}
          ariaLabel={`Median size of the sampled hourly file for each of ${int(sourceHealth.monthly.length)} months, against the baseline size.`}
          source={
            <>
              <code>gold.source_health</code>, {int(sourceHealth.monthly.length)} months from{" "}
              {int(summary.hours_sampled)} hourly probes
            </>
          }
          categoryHeader="Month"
          noteHeader="Missing files"
          categories={monthCategories}
          series={[{ key: "median", label: "Median file size", color: SERIES_COLORS[0] }]}
          values={sourceHealth.monthly.map((month) => [month.median_file_bytes])}
          orientation="columns"
          valueFormat="megabytes"
          axisFormat="megabytes0"
          reference={sampleBaseline ? [{ value: sampleBaseline.baseline_bytes, label: `Baseline ${megabytes(sampleBaseline.baseline_bytes)}` }] : []}
        />
      </Section>

      <Section
        id="loaded-days"
        title="The loaded days against the baseline"
        intro={
          ingestedDays.length === 0
            ? "No day is loaded yet."
            : `${plural(ingestedDays.length, "day")} loaded, ${daysUnder} of them under the warning threshold.`
        }
      >
        {ingestedDays.length > 0 ? (
          <div className="grid grid-cols-1 gap-10">
            <BarChart
              title="Share of the baseline, per loaded day"
              subtitle={
                hoursWithBaseline.length < 24
                  ? `A day is compared over the hours that have a baseline: here its ${hoursWithBaseline.map(hourLabel).join(", ")} UTC file.`
                  : undefined
              }
              ariaLabel={`Completeness ratio of each of the ${plural(ingestedDays.length, "day")} loaded, against the warning threshold.`}
              source={
                <>
                  <code>gold.source_health</code> joined to the loaded hours, {plural(ingestedDays.length, "day")}
                </>
              }
              categoryHeader="Day"
              categories={ingestedCategories}
              series={[{ key: "ratio", label: "Share of the baseline", color: SERIES_COLORS[0] }]}
              values={ingestedDays.map((day) => [day.completeness_ratio])}
              valueFormat="percentAuto"
              axisFormat="percentTick"
              reference={[{ value: threshold, label: `Warning below ${percentTick(threshold)}` }]}
              checkPrefix="health.day_ratio"
            />

            <div>
              <TablePanel
                caption="Loaded days: volume, density and completeness"
                rowNoun="days"
                head={
                  <tr>
                    <th scope="col">Day</th>
                    <th scope="col" className="num">
                      Hours loaded
                    </th>
                    <th scope="col" className="num">
                      Compressed size
                    </th>
                    <th scope="col" className="num">
                      Events
                    </th>
                    <th scope="col" className="num">
                      Events per hour
                    </th>
                    <th scope="col" className="num">
                      Bytes per event
                    </th>
                    <th scope="col" className="num">
                      Share of baseline
                    </th>
                    <th scope="col">Against the threshold</th>
                  </tr>
                }
                rows={ingestedDays.map((day) => (
                  <tr key={day.day}>
                    <td>{dayLabel(day.day)}</td>
                    <td className="num">{day.hours} of 24</td>
                    <td className="num">{megabytes(day.file_bytes)}</td>
                    <td className="num">{int(day.events)}</td>
                    <td className="num">{day.events_per_hour === null ? "not known" : int(day.events_per_hour)}</td>
                    <td className="num">
                      {day.gz_bytes_per_event === null ? "not known" : decimal(day.gz_bytes_per_event, 1)}
                    </td>
                    <td className="num">
                      {day.completeness_ratio === null ? "no baseline" : percentAuto(day.completeness_ratio)}
                    </td>
                    <td>
                      {day.completeness_ratio === null ? (
                        <Status kind="idle">Not compared</Status>
                      ) : day.completeness_ratio < threshold ? (
                        <Status kind="warning">Under {percentTick(threshold)}</Status>
                      ) : (
                        <Status kind="good">{percentTick(threshold)} or more</Status>
                      )}
                    </td>
                  </tr>
                ))}
              />
              <SourceLine className="mt-2">
                <code>gold.source_health</code> and <code>ops.ingest_manifest</code>, {int(sourceHealth.ingested.length)}{" "}
                loaded hours. Bytes per event is the compressed size divided by the events of the same hours. The share
                uses the baselines of this build over every loaded hour of the day; the check a run recorded compared
                the hours that had a baseline at that time, so the two can differ.
              </SourceLine>
            </div>
          </div>
        ) : (
          <Note kind="idle">Load a day with the pipeline and it appears here with its ratio.</Note>
        )}
      </Section>

      <Section
        id="missing-hours"
        title="Missing hours"
        intro="Two different things: a file the source does not have, and an hour this lakehouse did not ask for."
      >
        <div className="grid grid-cols-1 gap-x-10 gap-y-8 lg:grid-cols-[minmax(0,330px)_minmax(0,1fr)]">
          <div className="space-y-3 text-body">
            <p>
              <span className="font-medium">At the source.</span>{" "}
              {summary.hours_sampled === 0
                ? "No file has been sampled yet."
                : missingProbes.length === 0
                  ? `None of the ${int(summary.hours_sampled)} files sampled since ${
                      summary.first_hour ? dayLabel(instantDay(summary.first_hour)) : "the start"
                    } is missing: the files are still published, only smaller.`
                  : `${plural(missingProbes.length, "sampled file")} out of ${int(summary.hours_sampled)} ${
                      missingProbes.length === 1 ? "is" : "are"
                    } missing at the source.`}
            </p>
            {missingProbes.length > 0 ? (
              <p className="text-ink-2">
                {missingProbes.length <= 8
                  ? `Missing: ${missingProbes.map((point) => hourInstantLabel(point.hour)).join(", ")}.`
                  : `The first is ${hourInstantLabel(missingProbes[0].hour)}, the latest ${hourInstantLabel(
                      missingProbes[missingProbes.length - 1].hour,
                    )}.`}
              </p>
            ) : null}
            <p>
              <span className="font-medium">In this lakehouse.</span> A day can be loaded for a few hours only. Those
              hours are not missing at the source: they were not requested.
            </p>
            <SourceLine>
              <code>gold.source_health</code>, column <code>is_missing</code>; <code>ops.ingest_manifest</code>
            </SourceLine>
          </div>

          {ingestedDays.length > 0 ? (
            <div>
              <TablePanel
                caption="Hours of each loaded day"
                rowNoun="days"
                head={
                  <tr>
                    <th scope="col">Day</th>
                    <th scope="col">Hours 0 to 23, UTC</th>
                    <th scope="col" className="num">
                      Loaded
                    </th>
                    <th scope="col" className="num">
                      Missing at the source
                    </th>
                    <th scope="col" className="num">
                      Not requested
                    </th>
                  </tr>
                }
                rows={ingestedDays.map((day) => {
                  const facts = metaDay.get(day.day);
                  const loaded = facts?.hours_ingested ?? day.hours;
                  const missing = facts?.hours_missing ?? 0;
                  return (
                    <tr key={day.day}>
                      <td>{dayLabel(day.day)}</td>
                      <td>
                        <HourStrip
                          hours={hoursByDay.get(day.day) ?? []}
                          label={`${loaded} of 24 hours loaded on ${dayLabel(day.day)}`}
                        />
                      </td>
                      <td className="num">{loaded}</td>
                      <td className="num">{missing}</td>
                      <td className="num">{Math.max(0, 24 - loaded - missing)}</td>
                    </tr>
                  );
                })}
              />
              <SourceLine className="mt-2">
                <code>ops.ingest_manifest</code>, {int(sourceHealth.ingested.length)} loaded hours over{" "}
                {plural(ingestedDays.length, "day")}. A filled cell is an hour loaded.
              </SourceLine>
            </div>
          ) : null}
        </div>
      </Section>
    </>
  );
}
