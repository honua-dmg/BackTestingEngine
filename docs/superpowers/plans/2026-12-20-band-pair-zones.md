# Band Pair Zones Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split band-visit reactions by each other lookback's zone, pair by pair, using a symmetric back/in outcome.

**Architecture:** Extend `scan_visits` with `outcome_sym`; tag visits in `band_visits` with every lookback's zone at the visit tick; a `pair_table` aggregates per (A, B, state, real/fake).

**Tech Stack:** Python 3.11, numpy, pandas, pytest (project `.venv`).

**Spec:** `docs/superpowers/specs/2026-12-20-band-barrier-test-design.md` (Addendum)

## Global Constraints
- TURN = 15 points; symmetric outcome against edges frozen at the visit's first tick.
- States: `same`, `opposite`, `in_band`, `other`; from above, B lime = same, B brown = opposite; from below the reverse.
- Fakes near a real band excluded; fake_up/fake_down pooled as `fake`.
- Interval: ±1.96·sqrt(p(1-p)/n), n = back + in.

## Review Focus
- Lookback B missing on that day (no zones): state `other`, not a crash.
- Visit at a tick beyond B's zone array length: state `other`.
- Cell with n = 0: back rate NaN, not a division error.

---

### Task 1: Symmetric outcome and zone relation

**Files:** Modify `app/backtest/regime_layout.py`; Test `app/tests/test_regime_layout.py`

**Interfaces — Produces:** each `scan_visits` row gains `outcome_sym` ∈ {'back','in','unresolved'}; `zone_relation(side: str, zone: str) -> str` returning same/opposite/in_band/other (zone ∈ lime/brown/transition/other/none).

- [ ] Test `test_outcome_sym_and_zone_relation`:
```python
bot, top = np.full(4, 100.), np.full(4, 120.)
assert scan_visits(np.array([140., 124., 104., 104.]), bot, top)[0]['outcome_sym'] == 'in'
assert scan_visits(np.array([140., 124., 136., 136.]), bot, top)[0]['outcome_sym'] == 'back'
assert scan_visits(np.array([80., 96., 85., 85.]), bot, top)[0]['outcome_sym'] == 'back'
assert zone_relation('above', 'lime') == 'same' and zone_relation('above', 'brown') == 'opposite'
assert zone_relation('below', 'lime') == 'opposite' and zone_relation('below', 'transition') == 'in_band'
assert zone_relation('below', 'none') == 'other'
```
- [ ] Run, expect ImportError/KeyError; implement; run, expect pass; commit `feat: symmetric back/in outcome and zone relation`.

### Task 2: Tag visits and pair table

**Files:** Modify `app/backtest/regime_layout.py` (`band_visits`, `run_day`, `main`, new `pair_table`); Test same file.

**Interfaces — Consumes:** `zone_relation`, `outcome_sym`. **Produces:** `band_visits(E, ltp, bands, zones)` with `zones: dict[int, np.ndarray]` (row_zones zone arrays) adding `z_1..z_4` (zone names, 'none' if missing/out of range); `pair_table(bv) -> DataFrame` columns `A, B, state, kind, n, days, back_rate, ci`.

- [ ] Test `test_pair_table_counts_back_rate_per_pair_state`: build a 4-row `bv` DataFrame by hand (A=1, side above, z_2 lime/brown, kinds real/fake_up, outcome_sym back/in, near_real False, plus one near_real True fake that must be ignored) and assert the (1, 2, same, real) cell has n and back_rate as constructed, the near_real fake is absent, and a state with no back/in rows yields NaN back_rate.
- [ ] Run, expect failure; implement; full test file passes; smoke `--limit 2 --workers 2`; commit `feat: pair-by-pair zone split of band reactions`; full run.
