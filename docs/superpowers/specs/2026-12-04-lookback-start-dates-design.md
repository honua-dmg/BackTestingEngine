# Lookback windows from chosen start dates

## Intent

Today every instance folds fixed lookbacks of the last 5/10/15/20 trading days.
The user wants to pick the windows by date instead: give an end date (the day
whose ticks are parsed and shown) and a set of start dates; each start date is
one window covering `[start, end)` as folded history, with the end date's ticks
parsed on top. No start dates given → current 5/10/15/20 behaviour.

## Goals / non-goals

- Goal: windows defined by start dates, in both the notebook and live.
- Goal: default unchanged when nothing is specified.
- Non-goal: arbitrary non-contiguous day sets (user chose ranges).
- Non-goal: a past end date in live. Live's end date is always today.

## Approaches

- **Ranges ending at a shared end date (chosen).** Each start date → one
  window `[start, end)`. Matches how the user thinks about it ("run from said
  dates till Oct 24th").
- Hand-picked day sets per window: more flexible, user didn't need it.
- Ranges + single dates mixed: covers both, ~10 extra lines; dropped with the
  above.

## Design

- `app/live/multiday.py`
  - New `range_dates(start, end, has_data)`: trading dates in `[start, end)`,
    oldest first; same weekday + `has_data` test as `lookback_dates`. No
    `MAX_CALENDAR_LOOKBACK` cap (the range bounds it). `start >= end` raises
    `ValueError`.
  - `fold_lookbacks` takes `{label: dates}` and folds each. The default path
    builds that dict from `lookback_dates` + `LOOKBACKS`, so default output is
    unchanged.
  - Label for a start-date window: `"<start> → <end> (<n> days)"`.
  - `start_multiday(starts=None, today=None)`: `starts` empty/None → default
    lookbacks, else one window per start date ending today.
  - `read_starts(path)`: parses a text file, one ISO date per line, blank lines
    and `#` comments ignored; missing file → `[]`. Bad line → `ValueError`
    naming the line.
- Live: `delta_main` reads `lookback_starts.txt` at the repo root via
  `read_starts` and passes it to `start_multiday`. `run.py` needs no change: it
  already launches `delta_main` from the repo checkout. The file is added to
  `.gitignore` because `run.py` pulls main on start and a tracked, locally
  edited file would block the pull.
- Notebook (`all_in_one_v2.ipynb`): `LOOKBACK_STARTS = []` next to `END_DATE`;
  empty → default lookbacks, else one window per start date ending at
  `END_DATE`.
- Dates in a window that are weekends or missing from S3 are skipped silently
  (as now); the folded range is logged per window (as now).

## Test

One test in `app/tests/test_multiday.py`: `range_dates` includes start,
excludes end, skips weekends and a holiday; plus `read_starts` on a temp file
with a comment and blank line. Existing default-lookback tests keep passing.

## Left to the builder

- Exact label wording.
- Whether `fold_lookbacks` keeps its name.

---

## Addendum (2026-12-04): draw yesterday in every lookback plot

**Intent.** Folded history shapes the volume profile but draws no rows, so a
lookback plot shows today's session only. The user wants every lookback plot
to show yesterday's session followed by today's. The daily (today-only)
scene is unchanged.

**Approach.** Each window folds all its days except the last (yesterday) as
stored aggdfs, then replays yesterday's ticks (heatmap rows), then today's.
This restores what `REPLAY_DAYS = 1` did before `369fff6`, for every window.
Rejected: replay yesterday once and copy it into each window. A row depends on
the volume folded before it, which differs per window, so copies would be wrong.

**Design.**
- `multiday.py`: `start_day(instance, date_str)` resets the cleaner's volume
  baseline (`volume_traded` is cumulative per day) and records
  `instance.day_starts[date_str] = instance.curr_time_idx`. `fold_lookbacks`
  folds `days[:-1]` and replays `days[-1]` through `start_day`. An empty window
  has no yesterday: today only.
- Live: `MultiDayFeed.attach` calls `start_day(instance, today)` before it
  replays the buffered ticks.
- Notebook: lookback instances call `start_day(inst, END_DATE)` before
  parsing END_DATE's ticks. The today-only instance doesn't.
- Graph: the lookback window draws one dashed vertical line, labelled with the
  date, at each day start of the instance it shows (old `sync_day_lines`
  style). The lines are redrawn when the dropdown switches instance.
- The window's total volume is unchanged: yesterday is counted once, now as
  rows instead of folded.

**Costs.** About 2x heatmap rows per lookback instance, so expect more memory
(measure peak RSS before and after). Seeding parses about 7.7k extra ticks
per window in the background thread.

**Test.** `fold_lookbacks` folds all but the last day and replays the last
with a day start recorded. `start_day` resets the cleaner baseline.
