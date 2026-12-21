# Volume Heatmap Window Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A separate "Volume" window, built like the lookback window, that draws volume at each price as of each tick (opacity of one colour), with the price line and lime-bottom / brown-top lines, its lookback dropdown linked to the state lookback window's.

**Architecture:** `_VolumeCache` (in `live/delta_graph.py`) rebuilds per-row volume profiles from the instance's current aggdf minus later ticks, then adds one tick per new row, storing a per-row-normalised uint8 image (like `_RowCache` does for state codes). `variant_window(..., volume=True)` builds a volume scene instead of the state scene and draws it with `render_volume`; `_lookback_windows` makes both windows and links their dropdowns. `delta_graph()` and `show_static()` call it.

**Tech Stack:** Python, numpy, pyqtgraph (Qt), pytest. Run tests from the repo root with `QT_QPA_PLATFORM=offscreen .venv/bin/python -m pytest app/tests/test_delta_graph.py -q`.

**Spec:** `docs/superpowers/specs/2026-12-21-volume-heatmap-view-design.md`

## Global Constraints

- Row r uses only volume up to and including tick r (same as the state map): no look-ahead.
- Scale per row: `sqrt(v / row_max) * 255` cast to uint8 (floor); a row whose max is 0 is all 0.
- Colour: single hue `(20, 40, 140)` on white background, alpha = cell value (LUT of 256 rows, alpha 0..255).
- Sides: `'total'`, `'buy'`, `'sell'`; default `'total'`.
- State windows (`build_windows`, `render`, `_RowCache`) keep their behaviour; existing tests stay green.
- Both lookback windows list the same variants (Today only + every lookback); picking one in either switches both.

## Review Focus

1. Price range widens after many rows (breakout up and down): old rows get 0 in new columns and the image rect matches the state map's `[lo, hi]` → covered in Task 1's growth test.
2. Side switch late in the session: a fresh cache for the new side must equal what incremental updates would have produced → Task 1 test `test_volume_cache_fresh_equals_incremental`.
3. Today-only instance with rows but a zero-volume row / all-zero row: no divide-by-zero warning, row stays 0 → Task 1 test `test_scale_rows`.
4. A lookback still loading (`inst is None` or 0 rows) when chosen in the linked dropdown: volume window shows "(loading history...)" and doesn't crash → Task 2 test `test_volume_window_loading_and_switch`.
5. Ticks with no lime or no brown: edge lines must break (NaN), not drop to price 0 → Task 2 test asserts the edge curves get NaN, and they're built with `connect='finite'`.

Accepted ceiling (no test): live, the render thread copies aggdf while the parse thread may be mid-tick, so a base can be off by one tick's volume. Mark with `# ponytail:` comment at the base computation; upgrade path = take the base under the parse lock if it ever shows.

---

### Task 1: `_VolumeCache` and `_scale_rows`

**Files:**
- Modify: `app/live/delta_graph.py` (add after `_RowCache`)
- Test: `app/tests/test_delta_graph.py`

**Interfaces:**
- Produces:
  - `_scale_rows(vol: np.ndarray) -> np.ndarray` — 2-D float (rows, prices) → uint8 per Global Constraints.
  - `class _VolumeCache(side: str)` with `update(inst, rows_used: int, min_idx: int, max_idx: int) -> None` and attributes `rows`, `lo`, `hi` (prices of first/last column, same meaning as `_RowCache`), `img` (uint8, (capacity, hi-lo+1)), `running` (float64, (hi-lo+1,): the side's volume per price after the last cached row), `lime_lo`, `brown_hi` (float64, (rows,): per-row edges in price, NaN where the colour is absent).
- Edges: for new rows only, `zone_edges(_combined_codes(*arrs), inst.base_ltp + first_col)` (from `live.align_signals`), `arrs` sliced exactly as `_RowCache.update` does; append to `lime_lo` / `brown_hi`. No full state image is kept.
- Data: tick i adds `inst.ltpdf[i, 1]` (buy) / `inst.ltpdf[i, 2]` (sell) at column `int(inst.ltpdf[i, 0]) - inst.base_ltp`; total = buy + sell. First update: `running = side_aggdf[cols] - sum of rows [0, rows_used)`, then replay rows 0..rows_used-1 adding each tick and storing `_scale_rows` of the snapshot. Later updates replay only new rows. Widening pads `running` and old `img` rows with 0 (mirror `_RowCache._realloc`).

- [ ] **Step 1: Write the failing tests** in `app/tests/test_delta_graph.py`

```python
def test_scale_rows():
    import numpy as np, warnings
    from live.delta_graph import _scale_rows
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        out = _scale_rows(np.array([[0., 1., 4.], [0., 0., 0.]]))
    assert out.dtype == np.uint8
    assert out.tolist() == [[0, 127, 255], [0, 0, 0]]


def _volume_ticks(seed=3):
    # same random walk shape as the _RowCache test: widens up, then far down
    import numpy as np
    from tests.test_multiday import _tick
    rng = np.random.default_rng(seed)
    ltps = 500 + np.concatenate([np.cumsum(rng.normal(0.5, 2, 120)), np.cumsum(rng.normal(-1.5, 2, 120)) + 60])
    vols = np.cumsum(rng.integers(1, 50, ltps.size))
    return [_tick(int(v), float(p), bool(rng.integers(2))) for v, p in zip(vols, ltps)]


def test_volume_cache_matches_direct_profiles(monkeypatch):
    # folded history first (like a lookback), then ticks; render every 17 ticks
    # expected row r = scale(history + ticks 0..r) for each side; last running == aggdf
    ...
    for side in ('total', 'buy', 'sell'):
        # after each update (edges: compare with zone_edges on the full combined codes):
        assert np.array_equal(cache.lime_lo, exp_lime, equal_nan=True) and np.array_equal(cache.brown_hi, exp_brown, equal_nan=True)
        assert (cache.lo, cache.hi) == (inst.base_ltp + lo, inst.base_ltp + hi)
        assert np.array_equal(cache.img[:n], expected_img[:n])
        assert np.allclose(cache.running, side_aggdf[lo:hi + 1])
    assert inst.HEIGHT > 40 and cache.hi - cache.lo > 40   # both growth paths ran


def test_volume_cache_fresh_equals_incremental(monkeypatch):
    # incremental cache (update every 17 ticks) vs a fresh cache built once at the end
    assert np.array_equal(fresh.img[:n], inc.img[:n]) and np.allclose(fresh.running, inc.running)
```

Build the expected image independently of `_VolumeCache`: dense matrix of per-tick contributions over `[lo, hi]`, `np.cumsum(axis=0)` plus the folded history row, then `_scale_rows`. Folded history: `inst.add_aggdf([490, 495, 500], [10, 0, 30], [0, 20, 5])` before parsing. Set `StockAnalyser.INITIAL_HEIGHT = 40` via monkeypatch to force row growth.

- [ ] **Step 2: Run to verify they fail**

Run: `QT_QPA_PLATFORM=offscreen .venv/bin/python -m pytest app/tests/test_delta_graph.py -q -k "scale_rows or volume_cache"`
Expected: FAIL with `ImportError: cannot import name '_scale_rows'`

- [ ] **Step 3: Implement `_scale_rows` and `_VolumeCache`** in `app/live/delta_graph.py` per the Interfaces block. Add the `# ponytail:` race comment at the base computation (see Review Focus).

- [ ] **Step 4: Run the whole file**

Run: `QT_QPA_PLATFORM=offscreen .venv/bin/python -m pytest app/tests/test_delta_graph.py -q`
Expected: all pass (5 old + 3 new)

- [ ] **Step 5: Commit**

```bash
git add app/live/delta_graph.py app/tests/test_delta_graph.py
git commit -m "feat: per-row volume profile cache for the volume heatmap"
```

### Task 2: volume scene, `render_volume`, `variant_window(volume=True)`

**Files:**
- Modify: `app/live/delta_graph.py` (`variant_window`, new `build_volume_window`, `render_volume`)
- Test: `app/tests/test_delta_graph.py`

**Interfaces:**
- Consumes: `_VolumeCache` (image, `running`, `lime_lo`, `brown_hi`), `_active_price_bounds`, `_fit_rows`, `_sync_day_lines`.
- Produces:
  - `build_volume_window(title: str = "Volume") -> dict` — keys `app`, `windows` (1-tuple), `p_combined` (PlotItem, so `_sync_day_lines` works), `img` (ImageItem with the alpha LUT), `ltp_line` (red `(220, 0, 0)`, width 2), `lime_line` (`(110, 170, 0)`, width 1.5), `brown_line` (`(139, 69, 19)`, width 1.5), both `connect='finite'`, `caches` ({} keyed by `id(inst)` → `_VolumeCache`; replaced by a fresh one when its `side` differs from `w['side']`, so only the side on screen is kept), `side` ('total').
  - `render_volume(instance, w) -> None` — updates the volume cache for `w['side']`; sets image + rect `QRectF(0, lo, rows, hi - lo + 1)`, the price line, the edge lines, and `setYRange(lo, hi, padding=0)`.
  - `variant_window(variants, title="Lookback", align=None, volume=False) -> dict` — `volume=True` builds with `build_volume_window(title)`, draws with `render_volume`, ignores `align`, adds a second `QComboBox` (`Total`, `Buy`, `Sell`) stored as `w['side_combo']` that sets `w['side']` (lowercase) and redraws. Returned dict keeps `combo`, `box`, `draw` as today.

- [ ] **Step 1: Write the failing tests**

```python
def test_volume_window_loading_and_switch():
    # variants: "Today only" -> parsed instance, "Lookback A" -> None (still loading)
    vw = variant_window(variants, title="Volume", volume=True)
    vw["combo"].setCurrentText("Lookback A")
    assert "loading" in vw["p_combined"].titleLabel.text
    vw["combo"].setCurrentText("Today only")
    assert vw["img"].image is not None
    before = vw["img"].image.copy()
    vw["side_combo"].setCurrentText("Buy")
    assert vw["side"] == "buy" and not np.array_equal(vw["img"].image, before)


def test_volume_edge_lines_break_where_colour_missing():
    # instance whose early rows have no brown (only buys above): brown_line y has NaN there, never 0
    _, ys = vw["brown_line"].getData()
    assert np.isnan(ys).any() and not (ys == 0).any()
```

- [ ] **Step 2: Run to verify they fail**

Run: `QT_QPA_PLATFORM=offscreen .venv/bin/python -m pytest app/tests/test_delta_graph.py -q -k "volume_window_loading or volume_edge"`
Expected: FAIL (`variant_window() got an unexpected keyword argument 'volume'`)

- [ ] **Step 3: Implement** `build_volume_window`, `render_volume`, and the `volume` branch of `variant_window`. Title when drawn: `f"{label} Volume ({side})"`; loading title unchanged.

- [ ] **Step 4: Run the whole file** — Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add app/live/delta_graph.py app/tests/test_delta_graph.py
git commit -m "feat: volume heatmap window with price and zone-edge lines"
```

### Task 3: linked dropdowns, wire into live and static

**Files:**
- Modify: `app/live/delta_graph.py` (`delta_graph`, `show_static`, new `_lookback_windows`)
- Test: `app/tests/test_delta_graph.py`

**Interfaces:**
- Consumes: `variant_window(..., volume=...)` from Task 2.
- Produces: `_lookback_windows(variants, align=None) -> tuple[dict, dict]` — `(state_w, volume_w)`; each combo's `currentTextChanged` sets the other's current text (Qt emits nothing when the text is unchanged, so no loop).
- `delta_graph()`: replace the single `variant_window` call with `_lookback_windows`; the existing `vtimer` calls both `draw`s; keep both dicts referenced on `w` (`w["multiday"]`, `w["volume"]`).
- `show_static()`: same, stored on `w["others"]` and `w["volume"]`.

- [ ] **Step 1: Write the failing test**

```python
def test_lookback_dropdowns_are_linked():
    state_w, vol_w = _lookback_windows(variants)        # 3 variants, all parsed instances
    state_w["combo"].setCurrentText("Lookback B")
    assert vol_w["combo"].currentText() == "Lookback B"
    vol_w["combo"].setCurrentText("Today only")
    assert state_w["combo"].currentText() == "Today only"
```

- [ ] **Step 2: Run to verify it fails** — Expected: `ImportError: cannot import name '_lookback_windows'`

- [ ] **Step 3: Implement** `_lookback_windows` and wire `delta_graph()` / `show_static()`.

- [ ] **Step 4: Run all app tests**

Run: `QT_QPA_PLATFORM=offscreen .venv/bin/python -m pytest app/tests -q`
Expected: all pass.

- [ ] **Step 5: Eyeball it** — open `show_static` on a stored day with its lookbacks (notebook path or a one-off script in the scratchpad), screenshot both windows, confirm: clusters visible inside lime/brown, dropdowns switch together, side dropdown works.

- [ ] **Step 6: Commit**

```bash
git add app/live/delta_graph.py app/tests/test_delta_graph.py
git commit -m "feat: open the volume window beside the lookback window, linked dropdowns"
```
