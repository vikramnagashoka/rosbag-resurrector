import { CellType } from './types'

// Per-cell-type inline guides, shown by the ? toggle in the cell header.
// CONTRACT: every line here describes what the cell actually does today —
// when a cell's behavior changes, its guide changes in the same PR. No
// aspirational docs.

export interface CellGuide {
  what: string
  rows: { label: string; text: string }[]
}

export const CELL_GUIDES: Partial<Record<CellType, CellGuide>> = {
  plot: {
    what: 'Line chart of the topic’s numeric fields. A topic with more messages than the chart has pixels is drawn by its lows and highs, each at its own time; the legend says when that happens.',
    rows: [
      { label: 'Topic', text: 'Header dropdown — any non-image topic. Numeric fields become lines; fields that can’t be drawn are named under the chart.' },
      { label: 'Lines', text: 'Click a name to hide or show its line. Header stamps and sequence numbers start hidden: on the same axis they flatten every signal.' },
      { label: 'Time axis', text: 'Seconds from the start of the bag, here and in every other cell. A topic that starts late starts late on the axis.' },
      { label: 'Hover', text: 'Moves the time cursor. On Shared time it drives every linked cell (plots, images, sync).' },
      { label: 'Shared / Own time', text: 'Header pill. Own time detaches this cell from the shared cursor.' },
      { label: 'Drag', text: 'Brushes a time window → toolbar with ✦ Explain (grounded explanation of the window: rates, gaps, health findings — AI narrative when the copilot extra + key are installed, rule-based otherwise), Export range (self-contained incident-report HTML), and Clear.' },
    ],
  },
  transform: {
    what: 'Derives a new signal from one numeric column and plots it live (from every message).',
    rows: [
      { label: 'Common tab', text: 'Derivative (d/dt) · Integral · Moving average (window N samples) · Low-pass (alpha 0.01–1; smaller = smoother) · Scale (factor) · Absolute value · Shift (±periods).' },
      { label: 'Expression tab', text: 'Free-form Polars — pl.col(), pl.lit(), arithmetic, chained methods (.abs(), .diff(), .rolling_mean(N), .pow(2), .sqrt()…). Imports, dunders, and IO are rejected server-side.' },
      { label: 'Column', text: 'Any numeric field of the selected topic.' },
      { label: 'vs Query cell', text: 'Transform live-previews while you tweak; the Query cell runs on demand and adds a data table.' },
    ],
  },
  stats: {
    what: 'min / mean / max / σ for every numeric field of the topic.',
    rows: [
      { label: 'Messages', text: 'Computed by the server from every message of the topic, not from plotted points. A field’s count leaves out missing and NaN values.' },
    ],
  },
  health: {
    what: 'The bag’s health report: 0–100 score, per-check breakdown, and the top issues.',
    rows: [
      { label: 'Score ring', text: 'Overall score. ≥90 good · 80–89 warn · <80 bad (same buckets as the rail dots).' },
      { label: 'Checks', text: 'One row per check dimension (rate stability, gaps, ordering…). A dimension’s score is its WORST topic — a single bad topic can’t hide in an average.' },
      { label: 'Issues', text: 'Individual findings with severity and the affected topic.' },
    ],
  },
  sync: {
    what: 'Aligns two or more topics in time and shows the aligned rows.',
    rows: [
      { label: 'Topics', text: '× leaves one out, Add topic brings one in.' },
      { label: 'Anchor', text: 'Each message on this topic supplies a row and its timestamp; with a camera that’s a row per frame. Auto picks the topic with the most messages. Removing the anchor switches back to Auto.' },
      { label: 'Method', text: 'nearest takes the closest message (ties prefer the later one), interpolate computes the value in between, sample and hold keeps the last one.' },
      { label: 'Tolerance', text: 'The largest time difference that counts as a match. Empty: 50 ms for nearest, no limit for the other two.' },
      { label: 'Rows', text: '50 aligned rows at a time with every column, under its name in Python. Scroll sideways for more. A note says where sample_and_hold repeats a topic’s last value after it ends.' },
      { label: 'Time', text: 'Seconds from the bag’s start; hover a row for the exact nanosecond timestamp.' },
      { label: 'Cursor', text: 'On Shared time, the row nearest the linked cursor is highlighted, and the table moves to the rows around it.' },
    ],
  },
  image: {
    what: 'Frame viewer for a camera topic (Image / CompressedImage), decoded server-side.',
    rows: [
      { label: 'Scrubber', text: 'On Own time, the slider steps through frames 0…N−1 (message index).' },
      { label: 'Shared time', text: 'Shows the frame recorded nearest the linked cursor — hover a plot, watch the camera track it. The slider disables while following.' },
      { label: 'Topic', text: 'Header dropdown appears when the bag has multiple camera topics.' },
    ],
  },
  scene: {
    what: 'Live 3D render of a point-cloud topic plus TF frame triads, at the bag’s mid-time snapshot.',
    rows: [
      { label: 'Navigate', text: 'Drag to orbit · scroll to zoom · right-drag to pan.' },
      { label: 'Points', text: 'Sampled to ≤8,000 points for the cell (the caption shows the count actually drawn).' },
      { label: 'Time', text: 'Renders one snapshot at the bag’s midpoint — it does not yet follow the linked cursor. The classic Explorer’s Scene tab (/classic) has playback and per-topic controls.' },
      { label: 'TF', text: 'Frame axes come from /tf + /tf_static resolved at the snapshot time.' },
    ],
  },
  search: {
    what: 'Natural-language search over camera frames using local CLIP (ViT-B/32) embeddings.',
    rows: [
      { label: 'Prerequisites', text: 'The [vision] extra installed, then index frames once per bag, after scan: resurrector index-frames <bag>. Scan alone doesn’t make frames searchable. The cell tells you which step is missing.' },
      { label: 'Query', text: 'Describe the moment (“gripper near the table”, “bright outdoor scene”). The best 24 frames show first, with how many matched in all and their time into the bag.' },
      { label: 'Min similarity', text: 'Slider 0–0.50 sets which frames count as a match. CLIP scores are relative — 0.25+ is usually a real match; tune per bag.' },
      { label: 'Open frame →', text: 'Adds an image cell pinned to that frame.' },
    ],
  },
  compare: {
    what: 'Overlays one topic across several bags on a shared relative-time axis — one series per bag.',
    rows: [
      { label: 'Bags', text: 'Click chips to include 2+ bags. Topics every chosen bag recorded come first; the rest say how many bags have them.' },
      { label: 'Value', text: 'Which numeric column to overlay. Defaults to the first column whose values actually vary (never a timestamp).' },
      { label: 'Time', text: 'Seconds from each bag’s own start, so runs align at their beginnings and a topic that starts late still starts late.' },
    ],
  },
  query: {
    what: 'Free-form exploration: write any Polars expression over the topic and run it on demand.',
    rows: [
      { label: 'Columns', text: 'The topic’s numeric fields as chips — click to insert pl.col("…") at the cursor.' },
      { label: 'Run', text: 'Button or ⌘⏎ / Ctrl+⏎, over every message. The result is a chart plus the first 8 values as a table; an aggregate such as .mean() is one value.' },
      { label: 'Allowed', text: 'pl.col(), pl.lit(), arithmetic, chained methods (.abs(), .diff(), .rolling_mean(N), .pow(2)…). Imports, dunders, and IO are rejected server-side — errors surface right in the cell.' },
      { label: 'Scope', text: 'One topic per query today. Cross-topic joins: use the sync cell or bf.sync() in Python.' },
    ],
  },
}
