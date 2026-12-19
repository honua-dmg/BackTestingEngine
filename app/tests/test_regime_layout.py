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


def test_nested_events_reads_longer_lookback_at_entry_tick():
    from backtest.regime_layout import nested_events
    L, B, T, O = 1, -1, 0, 2
    z1 = np.array([B, B, T, T, L, T, B], dtype=np.int8)     # entries at ticks 2 (from brown) and 5 (from lime)
    z2 = np.array([B, B, T, B, B, L, L], dtype=np.int8)
    d2 = np.array([-5, -5, 0, -3, -3, 4, 4], dtype=float)
    ev = nested_events('2026-12-15', {1: (z1, np.zeros(7)), 2: (z2, d2)})
    assert [(e['tick'], e['from'], e['next_zone'], e['next_dist']) for e in ev] == \
        [(2, 'brown', 'transition', 0.0), (5, 'lime', 'lime', 4.0)]
    assert abs(ev[0]['base_next_trans'] - 1 / 7) < 1e-9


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
