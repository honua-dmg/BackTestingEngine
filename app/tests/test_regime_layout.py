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
