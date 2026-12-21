# Volume heatmap view

**Why.** The 16-colour state map only says whether the running volume sum below/above a price is
above average; it throws away *how much* volume sits at each price. The user wants to see where
volume actually clusters over time (including inside lime/brown bands) and check by eye that
price moves slowly through clusters and fast through thin areas.

**What.** A separate "Volume" window built like the lookback window: one chart (tick index across,
price up) plus a dropdown of the same variants (Today only + every lookback). Each cell = volume at
that price as of that tick, drawn as opacity of a single colour on white (thin = clear, cluster =
solid). Price line on top, plus two thin lines for the transition-zone edges (lime's bottom,
brown's top) so lime/brown bands can be read against the volume. The two dropdowns are linked:
picking a lookback in either window switches both.

## Approaches (picked: A)

- **A. Volume heatmap view** (picked). Shows clustering over time directly; reuses the per-row
  image path.
- B. Side histogram of the profile at the hovered tick. Exact shape, but one moment at a time.
- C. Binned chart of price speed vs prior volume at that price. A number, not something to watch;
  worth running later as a cross-check (eyeballing a heatmap fools easily).

## Decisions

- **Data.** `Delta_analysis` keeps only the current `aggdf_buy/sell`, not per-row history. Row r's
  profile = current aggdf minus the ticks after r (each `ltpdf` row adds its buy/sell delta at
  `int(ltp)`). The cache reconstructs once, then adds one tick per new row. Lookbacks start from
  their folded history, so row 0 already shows the prior days' volume.
- **No look-ahead.** Each row uses only volume up to its own tick, same as the state map.
- **Scale (my call).** Per row: volume / that row's max, square-rooted, to uint8. Per-row so early
  rows aren't washed out as volume grows; sqrt so small clusters inside lime/brown stay visible.
  Single-hue map: white = none, dark = most. Price line switches to a contrasting colour.
- **Side.** Total / Buy / Sell, a second dropdown on the volume window.
- **Windows (user's call).** Separate volume window, same structure as the lookback window
  (`variant_window`), dropdowns linked both ways. Opens wherever the lookback window opens (live
  `delta_graph`, `show_static` / notebook). The state windows are unchanged.
- **Memory (my call).** Store only the side on screen (total by default) as uint8, same footprint as
  the state map; rebuild on a side switch. The volume window has its own row cache per instance.

## Non-goals

- No speed measurement (that's C, later).
- No change to the state colours, the alignment rule, or the feature tape.
- No POC/value-area lines in this pass.

## Left to the builder

Where the reconstruction helper lives (`delta_graph.py` unless it outgrows it), how `variant_window` is
shared between the two windows, and one small self-check that a reconstructed
last row equals the current aggdf.
