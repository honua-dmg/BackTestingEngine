# Lookback Start Dates Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Lookback windows defined by start dates (`[start, end)` folded, end date's ticks on top), with 5/10/15/20 trading days as the default.

**Architecture:** `fold_lookbacks` switches from counts to a `{label: dates}` dict. Two builders produce that dict: `default_windows` (today's count-based behaviour) and `range_windows` (one window per start date). Live reads start dates from `lookback_starts.txt` at the repo root (end = today); the notebook uses its own `LOOKBACK_STARTS` list (end = `END_DATE`).

**Tech Stack:** Python 3.11, pandas, pytest. No new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-04-lookback-start-dates-design.md`

## Global Constraints

- No start dates (missing/empty file, empty list) → exactly today's behaviour: windows of `LOOKBACKS = [5, 10, 15, 20]` trading days, labels `lookback_label(n)`.
- Window = trading days in `[start, end)`; start included, end excluded; a trading day is a weekday that `has_data(date_str)` accepts.
- No `MAX_CALENDAR_LOOKBACK` cap on start-date windows.
- `start >= end` → `ValueError`, raised at startup (before the seed thread), message names the date.
- `lookback_starts.txt`: one ISO date (`YYYY-MM-DD`) per line, blank lines and `#` comments ignored, missing file → `[]`; bad line → `ValueError` naming the line. File is gitignored.
- Live end date is always today. `run.py` is unchanged.
- Run tests from `app/`: `cd app && ../.venv/bin/python -m pytest tests/test_multiday.py -v`.

## Review Focus

- **Windows line endings / stray spaces** (`run.py` runs on Windows): `"2026-10-03\r\n"`, `"  2026-10-03  "` parse fine. → Task 1 test.
- **Duplicate start dates** in the file: one window, not two entries or a crash. → Task 1 test.
- **Dropdown order**: shortest window first, like the default (5 before 20) — i.e. latest start first, regardless of file order. → Task 1 test.
- **Start date = today in live** (or after `END_DATE` in notebook): fails at startup with a clear message, not silently inside the seed thread. → Task 2 test.
- **Start on a weekend / holiday**: window begins at the next trading day; no error. → Task 1 test.

---

### Task 1: Date ranges, labels, file parsing

**Files:**
- Modify: `app/live/multiday.py` (add functions after `lookback_dates`, ~line 52)
- Test: `app/tests/test_multiday.py`

**Interfaces:**
- Produces:
  - `range_dates(start: dt.date, end: dt.date, has_data) -> list[str]` — ISO strings, oldest first. Raises `ValueError(f"lookback start {start} is not before end {end}")` if `start >= end`.
  - `range_label(start: dt.date, end: dt.date) -> str` — `f"{start} → {end}"`. (No day count: feeds are labelled before `has_data` runs.)
  - `parse_starts(lines) -> list[dt.date]` — strips, skips blank and `#` lines, dedupes, sorted **newest first**. Bad line → `ValueError(f"lookback_starts.txt line {i}: {raw!r} is not YYYY-MM-DD")` (1-based line number).
  - `read_starts(path) -> list[dt.date]` — `[]` if the file doesn't exist, else `parse_starts(open(path).readlines())`.
  - `STARTS_FILE = Path(__file__).resolve().parents[2] / "lookback_starts.txt"`

- [ ] **Step 1: Write the failing tests**

```python
def test_range_includes_start_excludes_end_skips_weekends_and_holidays():
    # 2026-10-30 Fri, 10-31 Sat, 11-01 Sun, 11-02 Mon, 11-03 holiday, 11-05 Thu = end
    holiday = {"2026-11-03"}
    assert md.range_dates(dt.date(2026, 10, 30), THU, lambda d: d not in holiday) == [
        "2026-10-30", "2026-11-02", "2026-11-04",
    ]

def test_range_starting_on_a_weekend_begins_next_trading_day():
    assert md.range_dates(dt.date(2026, 10, 31), THU, _all_days)[0] == "2026-11-02"

def test_range_start_not_before_end_raises():
    with pytest.raises(ValueError, match="2026-11-05"):
        md.range_dates(THU, THU, _all_days)

def test_parse_starts_ignores_comments_blanks_crlf_and_dupes_newest_first():
    lines = ["# windows\n", "2026-10-03\r\n", "\n", "  2026-10-17  \n", "2026-10-03\n"]
    assert md.parse_starts(lines) == [dt.date(2026, 10, 17), dt.date(2026, 10, 3)]

def test_parse_starts_bad_line_names_line_number():
    with pytest.raises(ValueError, match="line 2"):
        md.parse_starts(["2026-10-03", "oct 24"])

def test_read_starts_missing_file_is_empty(tmp_path):
    assert md.read_starts(tmp_path / "nope.txt") == []
```

Add `import pytest` to the test file imports.

- [ ] **Step 2: Run tests, verify they fail**

Run: `cd app && ../.venv/bin/python -m pytest tests/test_multiday.py -v -k "range or starts"`
Expected: FAIL, `AttributeError: module 'live.multiday' has no attribute 'range_dates'` (etc.)

- [ ] **Step 3: Implement the five names above in `app/live/multiday.py`**

`parse_starts` uses `dt.date.fromisoformat` on the stripped line; dedupe with `set`, then `sorted(..., reverse=True)`.

- [ ] **Step 4: Run tests, verify they pass**

Run: `cd app && ../.venv/bin/python -m pytest tests/test_multiday.py -v`
Expected: all PASS (old tests untouched).

- [ ] **Step 5: Commit**

```bash
git add app/live/multiday.py app/tests/test_multiday.py
git commit -m "feat: date-range lookbacks and lookback_starts.txt parsing"
```

---

### Task 2: Windows dict, live wiring

**Files:**
- Modify: `app/live/multiday.py` — `fold_lookbacks` (~line 112), `_seed_worker` (~158), `start_multiday` (~172), module docstring (mention start dates)
- Modify: `app/live/delta_main.py:50-51`
- Modify: `.gitignore` (add `lookback_starts.txt`)
- Test: `app/tests/test_multiday.py` (update `test_each_lookback_folds_its_own_tail_of_history`)

**Interfaces:**
- Consumes: Task 1's `range_dates`, `range_label`, `read_starts`, `STARTS_FILE`.
- Produces:
  - `default_windows(today: dt.date, has_data, lookbacks=LOOKBACKS) -> dict[str, list[str]]` — `{lookback_label(n): last n of lookback_dates(today, max(lookbacks), has_data)}`, same slicing as today's `fold_lookbacks`.
  - `range_windows(starts: list[dt.date], end: dt.date, has_data) -> dict[str, list[str]]` — `{range_label(s, end): range_dates(s, end, has_data)}`, in `starts` order.
  - `fold_lookbacks(windows: dict[str, list[str]]) -> dict[str, Delta_analysis]` — folds each, keeps the existing per-window log line.
  - `start_multiday(starts=None, today=None) -> (dict[str, MultiDayFeed], Thread)` — labels from `range_label(s, today)` if `starts` else `lookback_label(n)`. If any `s >= today`, raise `ValueError` **before** starting the thread (same message as `range_dates`). `_seed_worker(feeds, starts, today)` builds windows with `range_windows` or `default_windows` using `s3_key_exists`.

- [ ] **Step 1: Write/update failing tests**

Replace `test_each_lookback_folds_its_own_tail_of_history` with:

```python
def test_default_windows_take_each_tail_of_history(monkeypatch):
    history = [f"d{i}" for i in range(7)]
    monkeypatch.setattr(md, "lookback_dates", lambda today, n, has: history)
    out = md.default_windows(THU, _all_days, [2, 5, 10])
    assert out == {md.lookback_label(2): history[-2:],
                   md.lookback_label(5): history[-5:],
                   md.lookback_label(10): history}  # 10 > 7: all of it

def test_range_windows_one_per_start_in_given_order():
    starts = [dt.date(2026, 11, 2), dt.date(2026, 10, 30)]
    out = md.range_windows(starts, THU, _all_days)
    assert list(out) == [md.range_label(s, THU) for s in starts]
    assert out[md.range_label(starts[0], THU)] == ["2026-11-02", "2026-11-03", "2026-11-04"]

def test_fold_lookbacks_folds_each_window(monkeypatch):
    monkeypatch.setattr(md, "fold_days", len)
    assert md.fold_lookbacks({"a": ["x"], "b": ["x", "y"]}) == {"a": 1, "b": 2}

def test_start_multiday_rejects_start_on_or_after_today_before_threading(monkeypatch):
    monkeypatch.setattr(md.threading, "Thread", MagicMock())
    with pytest.raises(ValueError, match="2026-11-05"):
        md.start_multiday(starts=[THU], today=THU)
    md.threading.Thread.assert_not_called()

def test_start_multiday_labels_feeds_by_start(monkeypatch):
    monkeypatch.setattr(md.threading, "Thread", MagicMock())
    feeds, _ = md.start_multiday(starts=[dt.date(2026, 11, 2)], today=THU)
    assert list(feeds) == [md.range_label(dt.date(2026, 11, 2), THU)]
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `cd app && ../.venv/bin/python -m pytest tests/test_multiday.py -v`
Expected: FAIL on the five tests above (`default_windows`/`range_windows` missing, `start_multiday` has no `starts`).

- [ ] **Step 3: Implement the Produces block in `app/live/multiday.py`**

- [ ] **Step 4: Wire live** — in `delta_main.run()` replace `start_multiday()` with `start_multiday(starts=read_starts(STARTS_FILE))`, log the starts (`[MAIN] lookback starts: ...` or `default 5/10/15/20`), and update the comment on line 50. Add `lookback_starts.txt` to `.gitignore`.

- [ ] **Step 5: Run the full suite**

Run: `cd app && ../.venv/bin/python -m pytest tests -v`
Expected: all PASS (`test_delta_main_lock.py` included — it imports `delta_main`).

- [ ] **Step 6: Commit**

```bash
git add app/live/multiday.py app/live/delta_main.py app/tests/test_multiday.py .gitignore
git commit -m "feat: live lookback windows from lookback_starts.txt"
```

---

### Task 3: Notebook variable

**Files:**
- Modify: `app/all_in_one_v2.ipynb` — the cell importing `from live.multiday import LOOKBACKS, fold_lookbacks, lookback_dates`

**Interfaces:**
- Consumes: Task 2's `default_windows`, `range_windows`, `fold_lookbacks(windows)`.

The working copy has the user's **uncommitted** notebook changes (mostly cell outputs). Commit only this cell's source change; leave their outputs unstaged.

- [ ] **Step 1: Edit the cell** (both HEAD copy and working copy, via a small `json` script in the scratchpad) so it reads:

```python
from live.multiday import default_windows, fold_lookbacks, range_windows

# END_DATE is the "current day". Each window folds its days as stored aggdfs
# (no past rows computed), then parses END_DATE's ticks.
# LOOKBACK_STARTS: one window per start date, [start, END_DATE). Empty -> last 5/10/15/20 trading days.
LOOKBACK_STARTS = []  # e.g. [dt.date(2026, 10, 3), dt.date(2026, 10, 10)]

today = END_DATE.isoformat()
if LOOKBACK_STARTS:
    windows = range_windows(sorted(LOOKBACK_STARTS, reverse=True), END_DATE, s3_key_exists)
else:
    windows = default_windows(END_DATE, s3_key_exists)
```

…keeping the rest of the cell, with `lookbacks = fold_lookbacks(windows)` and the final print reporting `{label: (first, last, len)}` per window instead of `history[0]..history[-1]`.

- [ ] **Step 2: Stage only the source change**: write the edited HEAD copy to a blob (`git hash-object -w`) and `git update-index --cacheinfo 100644,<sha>,app/all_in_one_v2.ipynb`. Verify `git diff --cached app/all_in_one_v2.ipynb` shows only this cell's source lines.

- [ ] **Step 3: Smoke-check the cell's logic** outside Jupyter: `cd app && ../.venv/bin/python -c "..."` calling `default_windows(dt.date(2026,10,13), s3_key_exists)` and `range_windows([dt.date(2026,10,1)], dt.date(2026,10,13), s3_key_exists)`; expected: 4 default labels; one range window whose dates are within 2026-10-01..2026-10-12 and skip the weekend. (Needs S3 credentials from `.env`; if absent, say so and skip.)

- [ ] **Step 4: Commit**

```bash
git commit -m "feat: notebook LOOKBACK_STARTS for date-range lookbacks"
```

---

### Task 4: End-to-end check and finish

- [ ] **Step 1: Full suite** — `cd app && ../.venv/bin/python -m pytest tests -v`; expected all PASS.
- [ ] **Step 2: Live seeding smoke** — with a temp `lookback_starts.txt` (two start dates within the last month), run in `app/`: `../.venv/bin/python -c "import logging; logging.basicConfig(level=logging.INFO); from live.multiday import *; f,t=start_multiday(read_starts(STARTS_FILE)); t.join(); print({k: v.instance is not None for k,v in f.items()})"`. Expected: two labels `YYYY-MM-DD → <today>`, both `True`, `[MULTIDAY] ... folded` lines in log. Then delete the temp file and rerun: four default labels. (Needs S3; skip with a note if unavailable.)
- [ ] **Step 3: Finish branch** — superpowers:finishing-a-development-branch. Per user memory: merge into main and push both.
