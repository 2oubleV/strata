// Formatting used across the site. Everything is deterministic (no Intl, no
// locale, no time zone of the machine): the server and the browser must write
// the same string, and every time is UTC because the exports are.
//
// Conventions: thousands separated by a comma, a no-break space before a unit
// or a percent sign, decimal byte units (8 GB is 8,000,000,000 bytes, as in
// the exports).

const NBSP = "\u00a0";

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function int(value: number): string {
  const rounded = Math.round(value);
  const sign = rounded < 0 ? "-" : "";
  return sign + String(Math.abs(rounded)).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
}

// Moves the decimal point of a number without going through a floating point
// multiplication: 0.8135 shifted by 2 is 81.35, not 81.34999999999999.
function shift(value: number, places: number): number {
  const [mantissa, exponent = "0"] = String(value).split("e");
  return Number(`${mantissa}e${Number(exponent) + places}`);
}

// Rounds half up on the decimal value, as a reader would (81.35 gives 81.4).
// Number.prototype.toFixed alone rounds the binary value, and gives 81.3.
function roundTo(value: number, digits: number): number {
  return shift(Math.round(shift(value, digits)), -digits);
}

export function decimal(value: number, digits: number): string {
  const rounded = roundTo(Math.abs(value), digits);
  const fixed = rounded.toFixed(digits);
  const [whole, fraction] = fixed.split(".");
  const sign = value < 0 && rounded !== 0 ? "-" : "";
  const grouped = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return sign + (fraction ? `${grouped}.${fraction}` : grouped);
}

// 1,284 / 12.9K / 4.2M: for axis ticks and tight labels.
export function compact(value: number): string {
  const abs = Math.abs(value);
  if (abs < 10_000) return int(value);
  if (abs < 1_000_000) return `${trimZero((value / 1_000).toFixed(abs < 100_000 ? 1 : 0))}K`;
  if (abs < 1_000_000_000) return `${trimZero((value / 1_000_000).toFixed(abs < 100_000_000 ? 1 : 0))}M`;
  return `${trimZero((value / 1_000_000_000).toFixed(1))}B`;
}

function trimZero(text: string): string {
  return text.replace(/\.0$/, "");
}

// A fraction as a percentage: 0.0558 gives "5.6%". No space before the
// sign: the English convention, shared by the three sister dashboards. Real
// units keep their space (39.7 MB, 33.6 s).
export function percent(fraction: number, digits = 1): string {
  return `${decimal(shift(fraction, 2), digits)}%`;
}

// Fewer digits as the number grows: 0.48%, 5.6%, 99%, 137%.
export function percentAuto(fraction: number): string {
  const value = fraction * 100;
  const digits = value < 1 ? 2 : value < 99.95 ? 1 : 0;
  return percent(fraction, digits);
}

// A fraction that was recorded already rounded (the observed value of a
// check, kept to four decimals) as a percentage with every decimal it has:
// 0.7295 gives "72.95%". Nothing is rounded a second time.
export function percentRecorded(fraction: number): string {
  return `${shift(fraction, 2).toLocaleString("en-US", { maximumFractionDigits: 10 })}%`;
}

// For axis ticks and thresholds: a whole percentage loses its decimals
// (80%, not 80.0%), anything else reads as percentAuto.
export function percentTick(fraction: number): string {
  const value = fraction * 100;
  return Math.abs(value - Math.round(value)) < 1e-6 ? percent(fraction, 0) : percentAuto(fraction);
}

export function bytes(value: number): string {
  const units = ["bytes", "KB", "MB", "GB", "TB"];
  let scaled = value;
  let unit = 0;
  while (Math.abs(scaled) >= 1000 && unit < units.length - 1) {
    scaled /= 1000;
    unit += 1;
  }
  if (unit === 0) return `${int(scaled)}${NBSP}${units[0]}`;
  // A round figure keeps no decimal: 8 GB, not 8.0 GB.
  const digits = Math.abs(scaled) >= 100 || Number.isInteger(scaled) ? 0 : 1;
  return `${decimal(scaled, digits)}${NBSP}${units[unit]}`;
}

export function megabytes(value: number, digits = 1): string {
  return `${decimal(value / 1_000_000, digits)}${NBSP}MB`;
}

export function seconds(value: number): string {
  if (value >= 60) {
    const minutes = Math.floor(value / 60);
    const rest = Math.round(value - minutes * 60);
    return `${minutes}${NBSP}min${NBSP}${rest}${NBSP}s`;
  }
  return `${decimal(value, value < 10 ? 2 : 1)}${NBSP}s`;
}

export function plural(value: number, singular: string, pluralForm = `${singular}s`): string {
  return `${int(value)}${NBSP}${value === 1 ? singular : pluralForm}`;
}

// Days are UTC days, "YYYY-MM-DD".
export function parseDay(day: string): { year: number; month: number; date: number } {
  const [year, month, date] = day.split("-").map(Number);
  return { year, month, date };
}

export function dayToUtc(day: string): number {
  const { year, month, date } = parseDay(day);
  return Date.UTC(year, month - 1, date);
}

// "10 Sep 2025"
export function dayLabel(day: string): string {
  const { year, month, date } = parseDay(day);
  return `${date}${NBSP}${MONTHS[month - 1]}${NBSP}${year}`;
}

const WEEKDAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"] as const;

// "Saturday", for a UTC day such as "2025-08-30".
export function weekdayName(day: string): (typeof WEEKDAYS)[number] {
  return WEEKDAYS[new Date(`${day}T00:00:00Z`).getUTCDay()];
}

export function isWeekend(day: string): boolean {
  const name = weekdayName(day);
  return name === "Saturday" || name === "Sunday";
}

// "10 Sep"
export function dayShort(day: string): string {
  const { month, date } = parseDay(day);
  return `${date}${NBSP}${MONTHS[month - 1]}`;
}

// "Sep 2025" from "2025-09"
export function monthLabel(month: string): string {
  const [year, index] = month.split("-").map(Number);
  return `${MONTHS[index - 1]}${NBSP}${year}`;
}

export function monthShort(index: number): string {
  return MONTHS[index];
}

// "15h" as the pipeline docs write an hour of day.
export function hourLabel(hour: number): string {
  return `${hour}h`;
}

function pad(value: number): string {
  return String(value).padStart(2, "0");
}

// "24 Dec 2026, 17:38 UTC" from "2026-12-24T17:38:20Z"
export function instantLabel(instant: string): string {
  const date = new Date(instant);
  return `${date.getUTCDate()}${NBSP}${MONTHS[date.getUTCMonth()]}${NBSP}${date.getUTCFullYear()}, ${pad(
    date.getUTCHours(),
  )}:${pad(date.getUTCMinutes())}${NBSP}UTC`;
}

// "17:38 UTC"
export function timeLabel(instant: string): string {
  const date = new Date(instant);
  return `${pad(date.getUTCHours())}:${pad(date.getUTCMinutes())}${NBSP}UTC`;
}

// "17:38:20"
export function clockLabel(instant: string): string {
  const date = new Date(instant);
  return `${pad(date.getUTCHours())}:${pad(date.getUTCMinutes())}:${pad(date.getUTCSeconds())}`;
}

// "23 Dec 2026, 15h UTC" for an hourly file.
export function hourInstantLabel(instant: string): string {
  const date = new Date(instant);
  return `${date.getUTCDate()}${NBSP}${MONTHS[date.getUTCMonth()]}${NBSP}${date.getUTCFullYear()}, ${date.getUTCHours()}h${NBSP}UTC`;
}

export function instantDay(instant: string): string {
  return instant.slice(0, 10);
}

// "1 to 30 Aug 2025", "28 Aug to 10 Sep 2025", "10 Sep 2025 to 21 Dec 2026".
export function dayRangeLabel(first: string, last: string): string {
  if (first === last) return dayLabel(first);
  const a = parseDay(first);
  const b = parseDay(last);
  if (a.year === b.year && a.month === b.month) {
    return `${a.date} to ${dayLabel(last)}`;
  }
  if (a.year === b.year) return `${dayShort(first)} to ${dayLabel(last)}`;
  return `${dayLabel(first)} to ${dayLabel(last)}`;
}

export function daysBetween(first: string, last: string): number {
  return Math.round((dayToUtc(last) - dayToUtc(first)) / 86_400_000);
}

// Formatters by name: chart components are Client Components and can only
// receive serialisable props, so a page names the format instead of passing
// a function.
export type FormatKey =
  | "int"
  | "compact"
  | "percent"
  | "percentAuto"
  | "percent0"
  | "percentTick"
  | "megabytes0"
  | "seconds0"
  | "seconds"
  | "bytes"
  | "megabytes";

export const FORMATTERS: Record<FormatKey, (value: number) => string> = {
  int,
  compact,
  percent: (value) => percent(value, 1),
  percentAuto,
  percent0: (value) => percent(value, 0),
  percentTick,
  megabytes0: (value) => megabytes(value, 0),
  seconds0: (value) => `${int(value)}\u00a0s`,
  seconds,
  bytes,
  megabytes: (value) => megabytes(value, 1),
};
