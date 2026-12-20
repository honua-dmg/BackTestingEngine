import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np

from backtest.align_rule import align_events, trade_to


def _tape(ltp, lime_lo, brown_hi):
    t = {'ltp': np.asarray(ltp, float)}
    for W in (1, 2, 3, 4):
        t[f'w{W}_lime_lo'] = np.asarray(lime_lo[W], float)
        t[f'w{W}_brown_hi'] = np.asarray(brown_hi[W], float)
    return t


def test_align_events_side_and_targets():
    n = 40
    ltp = np.full(n, 100.0); ltp[35:] = 130.0        # jumps above every lime bottom at tick 35
    lime = {1: np.full(n, 120.), 2: np.full(n, 110.), 3: np.full(n, 125.), 4: np.full(n, 105.)}
    brown = {W: np.full(n, 90.) for W in (1, 2, 3, 4)}
    ev = align_events(_tape(ltp, lime, brown), k=4, quiet=30)
    assert len(ev) == 1 and ev[0]['tick'] == 35 and ev[0]['side'] == 'short'
    assert ev[0]['tgt_A'] == 125.0 and ev[0]['tgt_2'] == 110.0     # A = nearest lime bottom below price


def test_trade_to_target_stop_and_skip():
    mid = np.array([130., 129., 126., 124., 124.])
    r = trade_to(mid, mid, 0, long=False, tgt_px=125.0, stop=20, max_hold=100)
    assert r['reason'] == 'target' and r['pnl'] == 129 - 124
    mid = np.array([130., 129., 140., 150., 150.])
    r = trade_to(mid, mid, 0, long=False, tgt_px=125.0, stop=20, max_hold=100)
    assert r['reason'] == 'stop' and r['pnl'] == 129 - 150
    mid = np.array([130., 124., 120.])
    assert trade_to(mid, mid, 0, long=False, tgt_px=125.0, stop=20, max_hold=100)['reason'] == 'skip'
