import assert from "node:assert/strict";
import { test } from "node:test";

import { axisLabels, columnLayout, freeSpan, placeRailLabels } from "../components/charts/axis.ts";

const days = (count: number, breaksBefore: number[] = []) =>
  Array.from({ length: count }, (_, index) => ({
    label: `day ${index + 1}`,
    short: `${index + 1} Aug`,
    gapBefore: breaksBefore.includes(index) ? "days not loaded" : undefined,
  }));

test("two days share the width evenly, with a break between them", () => {
  const { step, breakWidth, centers } = columnLayout(days(2, [1]), 0, 270);
  assert.equal(Math.round(step), 100);
  assert.equal(Math.round(breakWidth), 70);
  assert.deepEqual(centers.map(Math.round), [50, 220]);
});

test("a day alone between two breaks keeps room for its label on a phone", () => {
  const categories = days(32, [30, 31]);
  const { step, centers } = columnLayout(categories, 46, 346);
  assert.ok(step > 4, `step ${step}`);
  assert.ok(centers[31] - centers[30] >= 51.9, `gap ${centers[31] - centers[30]}`);
  assert.ok(centers[30] - centers[29] >= 51.9);
  assert.ok(centers[31] + step / 2 <= 346.001);

  const axis = axisLabels(categories, centers, [0, 356]);
  assert.equal(axis.labelled[0], true);
  assert.equal(axis.labelled[30], true);
  assert.equal(axis.labelled[31], true);
});

test("labels never overlap and never leave the drawing", () => {
  const categories = days(60);
  const { centers } = columnLayout(categories, 46, 346);
  const axis = axisLabels(categories, centers, [0, 356]);
  const shown = centers.filter((_, index) => axis.labelled[index]);
  shown.slice(1).forEach((cx, index) => assert.ok(cx - shown[index] >= 52));
  axis.x.forEach((x) => assert.ok(x >= 0 && x <= 356));
});

// A leader runs from its label down to the plot, through every lower row.
function leaderCrossesLabel(
  items: { cx: number; width: number }[],
  slots: ({ x: number; row: number } | null)[],
): boolean {
  return items.some((upper, a) => {
    const from = slots[a];
    if (!from) return false;
    return items.some((lower, b) => {
      const to = slots[b];
      return a !== b && to !== null && to.row > from.row && upper.cx >= to.x && upper.cx <= to.x + lower.width;
    });
  });
}

test("on a phone the two loaded days are labelled without a leader through a label", () => {
  // 10 Sep 2025 at 57% of a 250 px plot, 21 Dec 2026 at its right end.
  const items = [
    { cx: 188, width: 137 },
    { cx: 299, width: 124 },
  ];
  const { slots, rows } = placeRailLabels(items, 309);
  assert.ok(slots[0] && slots[1]);
  assert.equal(rows, 2);
  assert.equal(leaderCrossesLabel(items, slots), false);
  slots.forEach((slot, index) => assert.ok(slot!.x >= 0 && slot!.x + items[index].width <= 309));
});

test("with room, labels share one row to the right of their leader", () => {
  const items = [
    { cx: 640, width: 137 },
    { cx: 1098, width: 124 },
  ];
  const { slots, rows } = placeRailLabels(items, 1110);
  assert.equal(rows, 1);
  assert.equal(slots[0]!.x, 646);
  assert.equal(slots[1]!.x, 1110 - 124);
});

test("a label that cannot be kept clear is left out, not struck", () => {
  const items = [
    { cx: 100, width: 280 },
    { cx: 150, width: 280 },
    { cx: 200, width: 280 },
  ];
  const { slots } = placeRailLabels(items, 300);
  assert.equal(leaderCrossesLabel(items, slots), false);
  assert.ok(slots.some((slot) => slot !== null));
});

test("a label steps aside from a vertical line, or gives up", () => {
  assert.equal(freeSpan(112, 100, 55, 270, [190, 299]), 84);
  assert.equal(freeSpan(112, 100, 55, 270, []), 112);
  assert.equal(freeSpan(10, 100, 0, 120, [60]), null);
});
