# Replay Yesterday in Lookbacks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every lookback plot shows yesterday's session rows followed by today's. Older days are still folded, and the daily scene is unchanged.

**Architecture:** `fold_lookbacks` folds `days[:-1]` and replays `days[-1]` tick by tick after `start_day`, which resets the cleaner's per-day volume baseline and records the row where the day starts in `instance.day_starts`. Live `MultiDayFeed.attach` and the notebook call `start_day` for today. The lookback window draws a dashed vertical line per `day_starts` entry.

**Tech Stack:** Python 3.11, numpy, pandas, pyqtgraph, pytest.

**Spec:** `docs/superpowers/specs/2026-12-04-lookback-start-dates-design.md` (Addendum section)

## Global Constraints

- Daily (today-only) instance and scene are unchanged: no `start_day`, no day lines.
- Yesterday's volume is counted once: it is replayed instead of folded, not as well as folded.
- Window with no days: today only (no fold, no replay, no S3 call).
- Day line: `pg.InfiniteLine`, angle 90, grey `(80, 80, 80)` dashed pen width 1, label = date string, `labelOpts={"position": 0.04, "color": (60, 60, 60)}` (old `sync_day_lines` style).
- Tests: `cd app && QT_QPA_PLATFORM=offscreen ../.venv/bin/python -m pytest tests -q`.

## Review Focus

- **Replayed rows must equal a full replay.** Yesterday's and today's rows in a window match an instance that parsed every day tick by tick. → Task 1 test.
- **Yesterday with no ticks in S3/local** (empty tick file): no day start recorded, no crash, window still has today. → Task 1 test.
- **Dropdown switch:** lines belong to the shown instance. Switching to "Today only" removes them; switching back restores them. → Task 2 test.
- **Live ticks buffered before attach** are parsed after today's `start_day` (cleaner reset happens before them, not after). → Task 1 test.
- **Memory:** peak RSS for live seeding measured before and after and reported to the user. → Task 3.

---

### Task 1: Replay the last window day; mark day starts

**Files:**
- Modify: `app/StockAnalyser.py` (`Delta_analysis.__init__`: add `self.day_starts = {}`)
- Modify: `app/live/multiday.py` (`day_profile`, `fold_lookbacks`, `MultiDayFeed.attach`, `_seed_worker`, module docstring)
- Test: `app/tests/test_multiday.py`

**Interfaces:**
- Produces:
  - `start_day(instance, date_str: str) -> None`: sets `instance.cleaner.last_traded_vol = 0`, `instance.cleaner.last_ltp = None`, `instance.day_starts[date_str] = instance.curr_time_idx`.
  - `day_ticks(date_str: str) -> list[dict]`: `download_file` + `get_all_tick_data` (imports inside the function, as `day_profile` does now). Returns `[]` if empty or None. `day_profile` reuses it for uncached days.
  - `fold_lookbacks(windows) -> {label: Delta_analysis}`: `fold_days(days[:-1])`, then for `days[-1]`: `ticks = day_ticks(d)`, and if there are ticks, `start_day(inst, d)` and parse each. Empty `days` → `fold_days([])`, no `day_ticks` call. Log the replayed day and its row count.
  - `MultiDayFeed.attach(instance, today_str: str)`: `start_day(instance, today_str)` under the lock, before replaying `_pending`. `_seed_worker` passes `today.isoformat()`.

- [ ] **Step 1: Write the failing tests** (update `test_feed_buffers_until_attached_then_replays_in_order` to call `feed.attach(inst, "2026-11-05")`, using `inst = MagicMock()` with `inst.day_starts = {}` and `inst.curr_time_idx = 0`)

```python
def test_start_day_resets_cleaner_baseline_and_marks_row():
    inst = Delta_analysis()
    for t in _day(1, start=500.0)[:10]:
        inst.parse(t)
    md.start_day(inst, "2026-11-05")
    assert inst.cleaner.last_traded_vol == 0 and inst.cleaner.last_ltp is None
    assert inst.day_starts == {"2026-11-05": inst.curr_time_idx}


def test_window_replays_its_last_day_and_matches_a_full_replay(monkeypatch):
    days = [_day(1, start=500.0), _day(2, start=470.0), _day(3, start=530.0)]  # last = today
    names = ["d0", "d1"]
    monkeypatch.setattr(md, "day_profile", lambda d: volume_profile(days[names.index(d)]))
    monkeypatch.setattr(md, "day_ticks", lambda d: days[names.index(d)])

    full = Delta_analysis()  # every day parsed tick by tick
    for i, d in enumerate(days):
        md.start_day(full, str(i))
        for t in d:
            full.parse(t)
    y_start = full.day_starts["1"]

    [inst] = md.fold_lookbacks({"w": names}).values()
    md.start_day(inst, "today")
    for t in days[2]:
        inst.parse(t)

    assert inst.day_starts["d1"] == 0
    assert inst.curr_time_idx == full.curr_time_idx - y_start  # yesterday + today rows
    lo = max(full.base_ltp, inst.base_ltp)
    hi = min(full.base_ltp + full.WIDTH, inst.base_ltp + inst.WIDTH) - 1
    for a, b in zip(_rows_by_price(full, y_start, lo, hi), _rows_by_price(inst, 0, lo, hi)):
        assert np.array_equal(a, b, equal_nan=True)


def test_empty_window_is_today_only(monkeypatch):
    monkeypatch.setattr(md, "day_ticks", lambda d: pytest.fail("no day to replay"))
    [inst] = md.fold_lookbacks({"w": []}).values()
    assert inst.curr_time_idx == 0 and inst.day_starts == {}


def test_last_day_without_ticks_records_no_day_start(monkeypatch):
    monkeypatch.setattr(md, "fold_days", lambda days: Delta_analysis())
    monkeypatch.setattr(md, "day_ticks", lambda d: [])
    [inst] = md.fold_lookbacks({"w": ["d0", "d1"]}).values()
    assert inst.day_starts == {}


def test_attach_starts_today_before_replaying_buffered_ticks():
    feed = MultiDayFeed()
    ticks = _day(1, start=500.0)[:5]
    for t in ticks:
        feed.parse(t)
    inst = Delta_analysis()
    for t in _day(2, start=470.0):  # yesterday's rows already in
        inst.parse(t)
    y_rows = inst.curr_time_idx
    feed.attach(inst, "2026-11-05")
    assert inst.day_starts == {"2026-11-05": y_rows}
    assert inst.curr_time_idx > y_rows
```

- [ ] **Step 2: Run, verify they fail**

Run: `cd app && ../.venv/bin/python -m pytest tests/test_multiday.py -q`
Expected: the new tests FAIL (`start_day` missing; `attach()` takes 2 positional arguments).

- [ ] **Step 3: Implement the Produces block plus `self.day_starts = {}` in `Delta_analysis.__init__`**

- [ ] **Step 4: Run the full suite**

Run: `cd app && QT_QPA_PLATFORM=offscreen ../.venv/bin/python -m pytest tests -q`
Expected: all PASS.

- [ ] **Step 5: Commit**: `feat: replay yesterday in every lookback window`

---

### Task 2: Day-start lines in the lookback window

**Files:**
- Modify: `app/live/delta_graph.py` (`variant_window` `draw()`, new `_sync_day_lines`)
- Test: `app/tests/test_delta_graph.py`

**Interfaces:**
- Consumes: `instance.day_starts: dict[str, int]` (Task 1).
- Produces: `_sync_day_lines(w, day_starts: dict) -> None`. It keeps `w["day_lines"]: dict[str, pg.InfiniteLine]` matching `day_starts` exactly: lines for missing dates are removed from `w["p_combined"]`, and new dates get a line at `pos=float(idx)` styled per Global Constraints. It's called in `draw()` after `render`, with `inst.day_starts`, and with `{}` while loading.

- [ ] **Step 1: Write the failing test**

```python
def test_day_lines_follow_the_shown_instance():
    import pyqtgraph as pg
    from live.delta_graph import _sync_day_lines
    pg.mkQApp()
    w = {"p_combined": pg.PlotItem(), "day_lines": {}}
    _sync_day_lines(w, {"2026-11-04": 0, "2026-11-05": 7000})
    assert {d: l.value() for d, l in w["day_lines"].items()} == {"2026-11-04": 0, "2026-11-05": 7000}
    _sync_day_lines(w, {})  # switched to "Today only"
    assert w["day_lines"] == {}
    assert not [i for i in w["p_combined"].items if isinstance(i, pg.InfiniteLine)]
```

- [ ] **Step 2: Run, verify it fails**: `cd app && QT_QPA_PLATFORM=offscreen ../.venv/bin/python -m pytest tests/test_delta_graph.py -q`. Expected: ImportError for `_sync_day_lines`.

- [ ] **Step 3: Implement `_sync_day_lines`, initialise `w["day_lines"] = {}` in `variant_window`, and call it in `draw()`**

- [ ] **Step 4: Full suite passes** (same command as Task 1 Step 4).

- [ ] **Step 5: Commit**: `feat: day-start lines in the lookback window`

---

### Task 3: Notebook, live smoke, memory

**Files:**
- Modify: `app/all_in_one_v2.ipynb` (lookback cell). Commit the source change only; the user's uncommitted outputs stay unstaged (same HEAD-copy + `git update-index` method as before).

- [ ] **Step 1: Notebook cell**: import `start_day` from `live.multiday`. Before the tick loop, call `start_day(inst, today)` for each lookback instance only (`instance`, the today-only one, is not touched). Commit: `feat: notebook lookbacks mark END_DATE's start`.
- [ ] **Step 2: Memory before/after**: on `git stash`-free checkouts of the base commit and HEAD (use `git worktree add` in the scratchpad for the base), run live seeding with defaults and print peak RSS (`resource.getrusage(...).ru_maxrss`) and seed time. Expected: HEAD seeds 4 windows, each with `day_starts` holding yesterday at row 0. Report both numbers to the user.
- [ ] **Step 3: Live check with start dates**: a temporary `lookback_starts.txt` with one start, then seed. Expected: that window's `day_starts` holds its last day at row 0. Delete the file afterwards.
