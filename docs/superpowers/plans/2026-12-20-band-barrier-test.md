# Band Barrier Test Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure whether each lookback's transition band turns price back more often than fake bands at meaningless prices, split solo vs shared.

**Architecture:** Two pure functions (band edges per tick, visit scanner) plus fake-band offsets, wired into the existing per-day worker in `regime_layout.py`; per-visit rows go to `band_visits.csv` and a summary prints at the end.

**Tech Stack:** Python 3.11, numpy, pandas (project `.venv`), pytest.

**Spec:** `docs/superpowers/specs/2026-12-20-band-barrier-test-design.md`

## Global Constraints

- Turn = 15 points; touch distance = 5 points (constants `TURN = 15`, `TOUCH = 5`).
- Band at a tick = [brown's top edge, lime's bottom edge] in price; NaN when brown or lime is missing or brown is not below lime.
- Fake offset = day's median band width + U(30, 100), one up and one down, U from a hash of (date, lookback, direction).
- Lookbacks 1-4 weeks only (no today-only).
- Run: `cd app && ../.venv/bin/python -m backtest.regime_layout --workers 9`; outputs under `{OUT_DIR}/hold{min_run}/`.

## Review Focus

- Band missing (NaN) mid-visit: visit stays open, tick skipped; never resolves against NaN edges.
- Price opens inside the band: no visit until it has been more than 5 points outside.
- Price gaps from far outside straight into or through the band in one tick: still one visit, resolved by the normal rules.
- A visit open at the close: outcome `unresolved`, excluded from return rate.
- Edges moving toward price (band drifts onto a stationary LTP): counts as a visit; same rules.

---

### Task 1: Band edges and visit scanner

**Files:**
- Modify: `app/backtest/regime_layout.py` (new functions near `row_zones`)
- Test: `app/tests/test_regime_layout.py`

**Interfaces:**
- Produces: `band_edges(inst) -> tuple[np.ndarray, np.ndarray]` (bottom, top) float price arrays per row; `scan_visits(ltp, bot, top, touch=TOUCH, turn=TURN) -> list[dict]` with keys `tick` (int), `side` ('above'|'below'), `outcome` ('edge_rejection'|'stall_return'|'pass_through'|'unresolved'), `max_depth` (float, points inside the band, 0 if never inside), `ticks` (int, start to resolution).

- [ ] **Step 1: Write the failing tests** `test_scan_visits_outcomes` and `test_scan_visits_review_focus`:

```python
def _flat(n, lo=100.0, hi=120.0):
    return np.full(n, lo), np.full(n, hi)

def test_scan_visits_outcomes():
    from backtest.regime_layout import scan_visits
    bot, top = _flat(6)
    # from above: touch 124, back to 136 -> edge rejection
    v = scan_visits(np.array([140., 124., 130., 136., 136., 136.]), bot, top)
    assert [(x['side'], x['outcome']) for x in v] == [('above', 'edge_rejection')]
    # from above: into 110 (10 deep), back out to 135 -> stall then return
    v = scan_visits(np.array([140., 118., 110., 125., 135., 135.]), bot, top)
    assert v[0]['outcome'] == 'stall_return' and v[0]['max_depth'] == 10
    # from below: through to 136 -> pass-through
    v = scan_visits(np.array([80., 96., 110., 125., 136., 136.]), bot, top)
    assert [(x['side'], x['outcome']) for x in v] == [('below', 'pass_through')]
    # touched, never resolves -> unresolved
    v = scan_visits(np.array([140., 123., 126., 126., 126., 126.]), bot, top)
    assert v[0]['outcome'] == 'unresolved'

def test_scan_visits_review_focus():
    from backtest.regime_layout import scan_visits
    bot, top = _flat(7)
    bot[2] = top[2] = np.nan                        # band missing mid-visit: skipped
    v = scan_visits(np.array([140., 124., 100., 136., 136., 136., 136.]), bot, top)
    assert v[0]['outcome'] == 'edge_rejection'
    bot, top = _flat(5)                             # opens inside: no visit until >5 outside
    assert scan_visits(np.array([110., 112., 123., 110., 112.]), bot, top) == []
    bot, top = _flat(4)                             # gap straight through in one tick
    v = scan_visits(np.array([140., 80., 80., 80.]), bot, top)
    assert [(x['side'], x['outcome']) for x in v] == [('above', 'pass_through')]
    bot, top = np.array([100., 105., 110.]), np.array([120., 125., 131.])   # band drifts onto LTP
    assert scan_visits(np.array([128., 128., 128.]), bot, top)[0]['side'] == 'above'
```

- [ ] **Step 2: Run** `cd app && QT_QPA_PLATFORM=offscreen ../.venv/bin/python -m pytest -q tests/test_regime_layout.py -k scan_visits` — expect FAIL (ImportError).

- [ ] **Step 3: Implement `band_edges` and `scan_visits`.** `band_edges` reuses the lime/brown logic of `row_zones` (bottom = `base_ltp + brown_hi`, top = `base_ltp + lime_lo`). Scanner state machine, per tick, skipping ticks where `bot`/`top` is NaN:
  - *unarmed*: arm on side `above` if `ltp > top + touch`, `below` if `ltp < bot - touch`.
  - *armed(side)*: start a visit when price is within `touch` of the near edge or beyond it (`ltp <= top + touch` for above). Starting tick is evaluated in the same tick, so a gap straight through resolves immediately.
  - *in visit*: depth = `top - ltp` (above) or `ltp - bot` (below), track max (floor 0). Resolve: return if back `turn` beyond the near edge; pass-through if `turn` beyond the far edge. Return is `edge_rejection` if max depth <= `touch`, else `stall_return`. After resolving, go to *armed* on whichever side price now is.
  - End of array with a visit open: `unresolved`.

- [ ] **Step 4: Run** the same pytest command — expect PASS.

- [ ] **Step 5: Commit** `feat: band edges and visit scanner for the barrier test`.

### Task 2: Fake bands, solo/shared, wiring and summary

**Files:**
- Modify: `app/backtest/regime_layout.py` (`run_day`, `main`, new helpers)
- Test: `app/tests/test_regime_layout.py`

**Interfaces:**
- Consumes: `band_edges`, `scan_visits` (Task 1).
- Produces: `fake_offset(date: str, weeks: int, direction: int, width_med: float) -> float` (direction +1 up / -1 down; returns signed offset, magnitude in [width_med + 30, width_med + 100)); `is_shared(t: int, ltp: float, bands: dict[int, tuple], exclude: int) -> bool` (True if any lookback other than `exclude` has `bot - TOUCH <= ltp <= top + TOUCH` at tick t); `band_visits(E, ltp, bands) -> list[dict]` adding `date, weeks, kind ('real'|'fake_up'|'fake_down'), shared` to each scanner row. `run_day` returns `(rows, events, visits)`.

- [ ] **Step 1: Write the failing test** `test_fake_offset_and_shared`:

```python
def test_fake_offset_and_shared():
    from backtest.regime_layout import fake_offset, is_shared
    up = fake_offset('2026-12-15', 2, +1, 40.0)
    assert 70 <= up < 140 and up == fake_offset('2026-12-15', 2, +1, 40.0)
    assert fake_offset('2026-12-15', 2, -1, 40.0) < 0
    bands = {1: (np.array([100.]), np.array([120.])), 3: (np.array([200.]), np.array([220.]))}
    assert is_shared(0, 124.0, bands, exclude=3) is True
    assert is_shared(0, 124.0, bands, exclude=1) is False
```

- [ ] **Step 2: Run** `... pytest -q tests/test_regime_layout.py -k fake_offset` — expect FAIL.

- [ ] **Step 3: Implement.** `fake_offset` uses `hashlib.md5(f"{date}|{weeks}|{direction}".encode())` to a uniform in [0,1). In `run_day`, keep `bands[W] = band_edges(inst)` for W in 1-4; after the loop call `band_visits`, which for each W scans the real band and the two fake copies (`bot + off, top + off`, offset from that day's `np.nanmedian(top - bot)`, skipped if all NaN) and sets `shared` with `is_shared(tick, ltp[tick], bands, exclude=W)` (real bands only). `main` writes `{out}/band_visits.csv` and prints, per weeks x kind (fake_up and fake_down pooled as `fake`) x shared: visits, days, outcome shares, return rate = (edge_rejection + stall_return) / resolved.

- [ ] **Step 4: Run** the full test file — expect all PASS; then smoke `cd app && ../.venv/bin/python -m backtest.regime_layout --limit 2 --workers 2` — expect `band_visits.csv` with real and fake rows.

- [ ] **Step 5: Commit** `feat: band barrier test with fake-band baseline`; then full run with `--workers 9`.
