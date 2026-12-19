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
