# Dashboard design system (shared by Strata, Riptide and Pierre)

The three dashboards are one family: a visitor who opens two of them must see
the same hand. This file is identical in the three repositories. Follow it
exactly where it is specific; where it is silent, decide in its spirit.

Audience: data engineer recruiters and engineers. They scan for a minute, then
read closely if the first minute earned it. The job of each dashboard: show
that a real pipeline produced these numbers, and let the visitor check it.

## 1. Principles

1. **Colour means data.** The interface itself is monochrome: ink, paper,
   hairlines. Every hue on screen is a data series or a status. No accent
   colour in the shell, no coloured buttons, no gradient, no decorative tint.
2. **Every number shows where it comes from.** This is the signature of the
   family (section 4): a provenance strip under the navigation, and a source
   line under every figure.
3. **A report, not a card grid.** A page is a centred sheet whose sections
   are left aligned. Do not chop content into identical rounded cards. Panels
   exist only where a chart needs a surface.
4. **Honest states.** Empty, stale, partial and offline states are designed,
   never hidden: say what is missing, why, and what the visitor can still see.
5. **Restraint.** No entrance animation, no hover lift, no shadow. Motion only
   answers an action or shows live data arriving. `prefers-reduced-motion` is
   respected.

## 2. Tokens

Define them as CSS custom properties on `:root`, dark values under both
`@media (prefers-color-scheme: dark)` (guarded by `:not([data-theme="light"])`)
and `:root[data-theme="dark"]`. A theme toggle in the navigation sets
`data-theme` and remembers the choice; the default follows the system.

| Role | Light | Dark |
|---|---|---|
| Page | `#f6f6f6` | `#121212` |
| Surface (chart panels, tables) | `#ffffff` | `#191919` |
| Ink | `#191919` | `#efefef` |
| Ink secondary (axis, legends, captions) | `#666666` | `#9c9c9c` |
| Hairline (borders, gridlines) | `#e7e7e7` | `#303030` |
| Axis and baseline | `#c2c2c2` | `#474747` |
| Border ring on panels | `rgba(11,11,11,0.10)` | `rgba(255,255,255,0.10)` |
| Focus ring | ink, 2 px, 2 px offset | same |

Categorical series, in this fixed order, never cycled, never reassigned when a
filter changes the number of series:

| Slot | Light | Dark |
|---|---|---|
| 1 blue | `#257de0` | `#338ced` |
| 2 orange | `#f47230` | `#e76624` |
| 3 aqua | `#00b894` | `#00a888` |
| 4 yellow | `#f2a600` | `#d28e05` |
| 5 magenta | `#ee7fac` | `#e24d8b` |
| 6 green | `#008a17` | `#0aac23` |
| 7 violet | `#6a4ce2` | `#9887ef` |
| 8 red | `#ec4647` | `#eb6263` |

More than eight series: fold the rest into "Other". Scatter plots, maps and
small multiples: three hues at most.

Sequential (magnitude, heatmaps, choropleth): one hue, blue, light to dark:
`#cce3fd #b6d5f8 #9dc8f7 #84b9f3 #6aabf1 #519ced #338ced #257de0 #2370cd #1b64be #1757ac #0f4a96 #0e3d7e`.
Diverging: blue and red arms around a neutral grey midpoint (`#efefef` light,
`#383838` dark). Never a rainbow.

Status, always with an icon and a word, never colour alone, never reused as a
series: good `#0aac23`, warning `#fbb315`, serious `#f18a59`, critical `#dc3c3d`.

These values come from the `dataviz` skill's validated palette
(`references/palette.md`). Load that skill before the first chart and follow
its procedure. If you change any colour or surface, run its
`scripts/validate_palette.js` and keep the output in your report.

## 3. Type

- **IBM Plex Sans** (400, 500, 600) for everything, charts included, through
  `next/font/google`. **IBM Plex Mono** (400, 500) only for code: SQL, table
  and column names (`gold.daily_activity`), commands, identifiers.
- Scale (px): 13 caption, 15 body, 17 lead, 22 section title, 32 page title,
  48 headline figure. Line height 1.5 for text, 1.15 for titles and figures.
  Titles 600, tight tracking (-0.01em). Body 400.
- Sentence case everywhere. No all caps labels, no tracked out eyebrow above
  headings, no single word of a title in another colour or weight.
- Numbers: proportional figures for large standalone values;
  `font-variant-numeric: tabular-nums` in tables and axis ticks. Thousands are
  separated with a thin space or a comma, consistently on one site. Always a
  unit.
- Text lines stay under 75 characters.

## 4. Shell (identical structure on the three sites)

```
+--------------------------------------------------------------------------+
| [mark] Project   Page  Page  Page  Page          Portfolio  GitHub  [th] |
+--------------------------------------------------------------------------+
| source ---- stage ---- stage ---- stage ---- serving     (provenance)    |
|  1.2 M rows  331 304    331 304    1 320      8 files     as of 17:38 UTC|
+--------------------------------------------------------------------------+
| Page title                                                               |
| One sentence that says what this page shows and why it matters.          |
|                                                                          |
| section ...                                                              |
+--------------------------------------------------------------------------+
| Data: source and licence. Last pipeline run. Repository. Sister projects.|
+--------------------------------------------------------------------------+
```

- **Navigation**: one bar, 56 px, hairline below. Left: the project mark (a
  small monochrome SVG glyph: three stacked strokes for Strata, a wave for
  Riptide, a cut block for Pierre) and the project name. Then the pages as
  text links: the current page is ink 600 with a 2 px ink underline, the
  others secondary ink. Right: "Portfolio" and "GitHub" as text links, then
  the theme toggle. On narrow screens the page links scroll horizontally under
  the bar; no hamburger menu.
- **Provenance strip**: directly under the navigation, on every page. The
  stages of this project's pipeline in order, each with its name, one real
  figure read from the data (rows, events per second, files) and, on the
  right, when the data was produced. The stages that feed the current page are
  in ink; the others in secondary ink. It is a sequence, so a thin connecting
  line between stages is legitimate. Each stage links to the page that
  explains it (Pipeline or Architecture). On narrow screens it scrolls
  horizontally.
- **Source line**: under every chart and every headline figure, one caption
  in secondary ink naming the table or endpoint it reads, in Plex Mono, and
  the row count or time range, for example: `gold.daily_activity`, 57 rows,
  2 days. This is the family's signature: do not drop it.
- **Footer**: data source with its licence and attribution, last pipeline run
  time, link to the repository, links to the two sister projects.
- Content column: max width 1200 px of content (1248 px with its padding),
  centred in the viewport, text and sections left aligned inside it, 24 px
  side padding (16 px under 640 px). Navigation, provenance strip and footer
  share that column; their backgrounds and hairlines run the full width.
  Sections separated by 56 px of space; a hairline only when two sections
  are of a different nature.
- Radii: panels 8 px, controls 6 px, data marks 4 px on the free end only.
  Borders are hairlines. No shadow.

## 5. Charts

Follow the `dataviz` skill: pick the form from the job of the data, colour
last. In short:

- One y axis per chart. Two measures of different scale: two charts or an
  index to a common base.
- Lines 2 px, markers at least 8 px, bars with a 2 px surface gap, rounded
  4 px on the data end and square on the baseline. Gridlines are hairlines,
  horizontal only. Axes recede.
- Legend for two or more series, plus direct labels at line ends when they do
  not collide. Text is always ink, never the series colour.
- Hover on every chart: a crosshair and tooltip on lines and areas, a per mark
  tooltip on bars and cells. Hit targets larger than the mark. Keyboard
  reachable where practical.
- Every chart has a "Table" toggle that shows the same data as an accessible
  table.
- Dark mode uses the dark column of the palette, not an inverted light chart.
- A headline number is a figure with a label and its source line. Not a card.
- Build charts as React SVG components with the d3 modules you need
  (`d3-scale`, `d3-shape`, `d3-array`, `d3-time`, `d3-format`). Specialised
  libraries only where this project's brief names one.

## 6. Writing

- English interface. Plain verbs, sentence case, no filler, no selling.
- Name things as a visitor understands them first ("Events per day"), then
  give the technical name in the source line.
- Page intro: one sentence. Chart title: what it shows. Chart subtitle, only
  if needed: how to read it or the caveat.
- Empty and error states say what happened and what to do, in one or two
  sentences.
- Never: the em dash character (U+2014), meta strings joined with middle
  dots, an arrow glyph appended to links, "WORD: fragment" kickers above
  headings, exclamation marks.

## 7. Quality floor

- Works from 375 px to 1600 px wide. No horizontal page scroll.
- Light and dark both checked. Contrast: text at least 4.5:1.
- Visible keyboard focus, logical tab order, landmarks, `alt` or
  `aria-label` on every chart (one sentence stating what it shows).
- No console error or warning, no layout shift when data arrives.
- Each page has a title and a description (`metadata`), and the site has a
  favicon derived from the project mark.
