import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np

from backtest.zone_dynamics import change_events


def test_change_events_first_tick_of_each_drop_episode():
    x = np.array([100, 100, 100, 70, 65, 64, 64, 64, 64, 64, 40, 40], dtype=float)
    # k=2: relative change over 2 ticks <= -25%: ticks 3, 4 (one episode), then 10
    assert change_events(x, k=2, thr=-0.25).tolist() == [3, 10]
    # jumps: thr > 0
    assert change_events(x[::-1].copy(), k=2, thr=0.25).tolist() == [2, 9]


def test_change_events_ignores_nan_and_zero_base():
    x = np.array([np.nan, 0, 0, 5, 5], dtype=float)
    assert change_events(x, k=1, thr=-0.25).tolist() == []
