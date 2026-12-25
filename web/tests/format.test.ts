import assert from "node:assert/strict";
import { test } from "node:test";

import {
  bytes,
  compact,
  dayLabel,
  dayRangeLabel,
  daysBetween,
  decimal,
  instantLabel,
  int,
  isWeekend,
  percent,
  percentAuto,
  percentTick,
  plural,
  seconds,
  weekdayName,
} from "../lib/format.ts";

const plain = (text: string) => text.replace(/\u00a0/g, " ");

test("integers are grouped by thousands", () => {
  assert.equal(int(456138), "456,138");
  assert.equal(int(0), "0");
  assert.equal(int(999), "999");
});

test("decimals round half up on the decimal value", () => {
  // 81.35 is stored as 81.3499..., toFixed alone would print 81.3.
  assert.equal(decimal(81.35, 1), "81.4");
  assert.equal(decimal(1.005, 2), "1.01");
  assert.equal(decimal(1234.5, 0), "1,235");
  assert.equal(decimal(-0.04, 1), "0.0");
});

test("percentages keep the digits their size needs", () => {
  assert.equal(plain(percent(0.8135)), "81.4%");
  assert.equal(plain(percentAuto(0.0476)), "4.8%");
  assert.equal(plain(percentAuto(0.0558)), "5.6%");
  assert.equal(plain(percentAuto(0.9933)), "99.3%");
  assert.equal(plain(percentAuto(0.005)), "0.50%");
  assert.equal(plain(percentAuto(1.18)), "118%");
  assert.equal(plain(percentTick(0.8)), "80%");
  assert.equal(plain(percentTick(0.825)), "82.5%");
});

test("bytes use decimal units, without a decimal on round figures", () => {
  assert.equal(plain(bytes(8_000_000_000)), "8 GB");
  assert.equal(plain(bytes(39_666_008)), "39.7 MB");
  assert.equal(plain(bytes(2_307_100_000)), "2.3 GB");
  assert.equal(plain(bytes(0)), "0 bytes");
  assert.equal(plain(bytes(123_381_333)), "123 MB");
});

test("durations and compact counts", () => {
  assert.equal(plain(seconds(33.606)), "33.6 s");
  assert.equal(plain(seconds(104.25)), "1 min 44 s");
  assert.equal(plain(seconds(2.054)), "2.05 s");
  assert.equal(compact(331304), "331K");
  assert.equal(compact(2_500_000), "2.5M");
  assert.equal(compact(865), "865");
});

test("dates are written in UTC, whatever the machine", () => {
  assert.equal(plain(dayLabel("2025-09-10")), "10 Sep 2025");
  assert.equal(plain(instantLabel("2026-12-24T17:38:20Z")), "24 Dec 2026, 17:38 UTC");
  assert.equal(plain(dayRangeLabel("2025-08-01", "2025-08-30")), "1 to 30 Aug 2025");
  assert.equal(plain(dayRangeLabel("2025-09-10", "2026-12-21")), "10 Sep 2025 to 21 Dec 2026");
  assert.equal(daysBetween("2025-09-10", "2026-12-21"), 467);
});

test("plurals", () => {
  assert.equal(plain(plural(1, "day")), "1 day");
  assert.equal(plain(plural(32, "day")), "32 days");
});

test("the day of the week of a UTC day", () => {
  assert.equal(weekdayName("2025-08-30"), "Saturday");
  assert.equal(weekdayName("2025-08-03"), "Sunday");
  assert.equal(weekdayName("2026-12-21"), "Monday");
  assert.equal(isWeekend("2025-08-30"), true);
  assert.equal(isWeekend("2026-12-21"), false);
});
