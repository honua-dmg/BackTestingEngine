import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np

from backtest.regime_layout import flips, runs


def test_runs_counts_contiguous_bands_per_row():
    m = np.array([[0, 1, 1, 0, 1], [1, 1, 1, 1, 1], [0, 0, 0, 0, 0]], dtype=bool)
    assert runs(m).tolist() == [2, 1, 0]


def test_flips_ignores_time_in_between():
    assert flips(np.array([1, 0, 0, 1, 0, -1, -1, 0, 1])) == 2
    assert flips(np.array([0, 0, 1, 1])) == 0


def test_week_start_counts_wednesdays_strictly_before():
    from backtest.regime_layout import week_start
    assert week_start('2026-12-15', 1) == '2026-12-09'   # Tue -> last Wed
    assert week_start('2026-12-16', 1) == '2026-12-09'   # Wed -> the one before
    assert week_start('2026-12-17', 1) == '2026-12-16'   # Thu -> yesterday
    assert week_start('2026-12-15', 4) == '2026-11-18'


def test_flips_by_direction():
    z = np.array([-1, 0, 1, 1, 0, -1, 0, 0, 1])   # brown->lime, lime->brown, brown->lime
    assert flips(z, to=1) == 2 and flips(z, to=-1) == 1


def test_nested_events_uses_established_stays_only():
    from backtest.regime_layout import nested_events, MIN_RUN
    L, B, T = 1, -1, 0
    # L x400 | flicker G2 L3 G1 L2 G4 | G x250 | flicker L1 G3 | L x300
    z1 = np.r_[np.full(400, L), [T]*2, [L]*3, [T], [L]*2, [T]*4, np.full(250, T), [L], [T]*3, np.full(300, L)].astype(np.int8)
    n = len(z1)
    z2 = np.full(n, T, dtype=np.int8)
    d2 = np.zeros(n)
    ev = nested_events('2026-12-15', {1: (z1, np.zeros(n)), 2: (z2, d2)})
    assert len(ev) == 1
    e = ev[0]
    assert e['from'] == 'lime' and e['tick'] == 408 and e['run_gap'] == 254
    assert e['settled_next'] == 'lime' and e['next_zone'] == 'transition'


def test_gap_trend_and_empty_bins():
    from backtest.regime_layout import gap_trend, empty_bins
    w = np.r_[np.full(5, np.nan), np.linspace(60, 20, 100)]
    g = gap_trend(w)
    assert g['gap_first'] > 55 and g['gap_last'] < 25 and g['gap_time_corr'] < -0.99
    assert empty_bins(np.array([0, 3, 0, 0, 2, 1, 0])) == 2


def test_flips_ignore_visits_shorter_than_min_run():
    from backtest.regime_layout import run_lengths
    z = np.r_[np.full(200, -1), np.full(5, 1), np.full(10, -1), np.zeros(30), np.full(300, 1)].astype(np.int8)
    assert flips(z, to=1) == 2                      # raw: the 5-tick blip counts
    assert flips(z, to=1, min_run=120) == 1         # held: only the 300-tick stay
    assert flips(z, to=-1, min_run=120) == 0
    assert run_lengths(np.array([3, 3, 0, 0, 0, 3])).tolist() == [2, 2, 3, 3, 3, 1]
