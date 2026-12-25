// Shared geometry of a day axis: where each category sits, and which ones
// are labelled.

type AxisCategory = { label: string; short?: string; group?: string; gapBefore?: string };

const LABEL_GAP = 52;
const CHAR_WIDTH = 6.4;

// Positions of the categories between two x coordinates. A break in the axis
// (days that are not loaded) takes 0.7 of a step, or more when a day stands
// alone between two breaks, so that its label has room next to the one of
// the day after it.
export function columnLayout(
  categories: AxisCategory[],
  from: number,
  to: number,
): { step: number; breakWidth: number; centers: number[] } {
  const count = Math.max(1, categories.length);
  const room = Math.max(1, to - from);
  const anchors = categories.flatMap((category, index) => (index === 0 || category.gapBefore ? [index] : []));
  const breaks = Math.max(0, anchors.length - 1);
  // The smallest number of categories between two labels that must be shown.
  const closest = anchors.slice(1).reduce((least, index, at) => Math.min(least, index - anchors[at]), count);

  let step = room / (count + breaks * 0.7);
  let breakWidth = step * 0.7;
  if (breaks > 0 && closest * step + breakWidth < LABEL_GAP && room > breaks * LABEL_GAP && count > breaks * closest) {
    step = (room - breaks * LABEL_GAP) / (count - breaks * closest);
    breakWidth = LABEL_GAP - closest * step;
  }

  const centers: number[] = [];
  let cursor = from;
  categories.forEach((category, index) => {
    if (index > 0 && category.gapBefore) cursor += breakWidth;
    centers.push(cursor + step / 2);
    cursor += step;
  });
  return { step, breakWidth, centers };
}

// Which categories of the axis get a label. The first one and every category
// that follows a break always do (an isolated day must be named); the others
// are labelled from left to right wherever there is room. A label that would
// leave the drawing is pulled back inside it.
export function axisLabels(
  categories: AxisCategory[],
  centers: number[],
  bounds: [number, number],
): { labelled: boolean[]; groupShown: boolean[]; x: number[] } {
  const labelled = categories.map(() => false);
  const placed: number[] = [];

  function place(index: number, gap: number) {
    if (labelled[index]) return;
    const cx = centers[index];
    for (const other of placed) if (Math.abs(other - cx) < gap) return;
    labelled[index] = true;
    placed.push(cx);
  }

  for (let index = 0; index < categories.length; index += 1) {
    if (index === 0 || categories[index].gapBefore) place(index, LABEL_GAP - 8);
  }
  for (let index = 0; index < categories.length; index += 1) place(index, LABEL_GAP);

  // The second line (a year, a date) is written where it changes.
  const groupShown: boolean[] = [];
  let lastGroup: string | undefined;
  for (let index = 0; index < categories.length; index += 1) {
    const group = categories[index].group;
    groupShown.push(labelled[index] && group !== undefined && group !== lastGroup);
    if (labelled[index]) lastGroup = group;
  }

  const x = categories.map((category, index) => {
    const text = category.short ?? category.label;
    const longest = Math.max(text.length, groupShown[index] ? (category.group ?? "").length : 0);
    const half = (longest * CHAR_WIDTH) / 2;
    return Math.min(Math.max(centers[index], bounds[0] + half), bounds[1] - half);
  });
  return { labelled, groupShown, x };
}

// Labels of an annotation rail above a plot. Each label hangs from a vertical
// leader at `cx`; a label in a higher row has a leader that runs down through
// the rows under it. Rows and sides (right or left of the leader) are chosen
// so that no label overlaps another and no leader runs through a label.
// A label that cannot be placed that way gets null: better no label than a
// struck one.
export type RailSlot = { x: number; row: number } | null;

export function placeRailLabels(
  items: { cx: number; width: number }[],
  limit: number,
): { slots: RailSlot[]; rows: number } {
  type Placed = { index: number; start: number; end: number; row: number; cx: number };
  const clear = 4;
  const apart = 10;

  function attempt(order: number[]): Placed[] {
    const placed: Placed[] = [];
    for (const index of order) {
      const { cx, width } = items[index];
      if (width > limit) continue;
      const clamp = (start: number) => Math.max(0, Math.min(start, limit - width));
      const starts = [clamp(cx + 6), clamp(cx - 6 - width)];
      let found: Placed | null = null;
      for (let row = 0; row < items.length && !found; row += 1) {
        for (const start of starts) {
          const end = start + width;
          const free = placed.every((other) => {
            if (other.row === row) return start >= other.end + apart || end + apart <= other.start;
            // The leader of the upper label must stay out of the lower one.
            return other.row > row
              ? cx < other.start - clear || cx > other.end + clear
              : other.cx < start - clear || other.cx > end + clear;
          });
          if (free) {
            found = { index, start, end, row, cx };
            break;
          }
        }
      }
      if (found) placed.push(found);
    }
    return placed;
  }

  const ascending = items.map((_, index) => index).sort((a, b) => items[a].cx - items[b].cx);
  const rowsOf = (placed: Placed[]) => placed.reduce((most, item) => Math.max(most, item.row + 1), 0);
  const candidates = [attempt(ascending), attempt([...ascending].reverse())];
  const best = candidates.reduce((chosen, candidate) =>
    candidate.length > chosen.length || (candidate.length === chosen.length && rowsOf(candidate) < rowsOf(chosen))
      ? candidate
      : chosen,
  );

  const slots: RailSlot[] = items.map(() => null);
  for (const item of best) slots[item.index] = { x: item.start, row: item.row };
  return { slots, rows: rowsOf(best) };
}

// A start position for a label of the given width, as close as possible to
// `preferred`, inside [from, to], that no vertical line at one of `lines`
// runs through. Null when there is none.
export function freeSpan(
  preferred: number,
  width: number,
  from: number,
  to: number,
  lines: number[],
): number | null {
  const clear = 4;
  const fits = (start: number) =>
    start >= from && start + width <= to && lines.every((line) => line < start - clear || line > start + width + clear);
  for (let delta = 0; delta <= to - from; delta += 2) {
    if (fits(preferred - delta)) return preferred - delta;
    if (fits(preferred + delta)) return preferred + delta;
  }
  return null;
}
