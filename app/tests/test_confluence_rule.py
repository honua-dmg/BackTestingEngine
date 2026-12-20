import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import numpy as np

from backtest.confluence_rule import trade, simulate


def _book(mid, half=1.0):
    mid = np.asarray(mid, dtype=float)
    return mid - half, mid + half


def test_long_hits_target_fills_at_ask_exits_at_bid():
    bid, ask = _book([105, 104, 110, 131, 131])
    # signal at row 0, level 100: enter row 1 at ask 105, target 105+25=130, stop 100-10=90
    r = trade(bid, ask, 0, True, 100.0, target=25, stop=10, max_hold=100)
    assert r['reason'] == 'target' and r['exit_row'] == 3 and r['pnl'] == 130 - 105


def test_short_stops_beyond_level_and_time_exit():
    bid, ask = _book([95, 96, 100, 111, 111])
    # short from below level 100: enter row 1 at bid 95, stop 100+10=110 -> ask 112 at row 3
    r = trade(bid, ask, 0, False, 100.0, target=25, stop=10, max_hold=100)
    assert r['reason'] == 'stop' and r['exit_row'] == 3 and r['pnl'] == 95 - 112
    bid, ask = _book([105, 104, 106, 107, 108])
    r = trade(bid, ask, 0, True, 100.0, target=50, stop=10, max_hold=2)
    assert r['reason'] == 'time' and r['exit_row'] == 3 and r['pnl'] == bid[3] - ask[1]


def test_skip_when_entry_already_past_the_stop_and_one_position_at_a_time():
    bid, ask = _book([105, 85, 86, 87])
    assert trade(bid, ask, 0, True, 100.0, target=25, stop=10, max_hold=100)['reason'] == 'skip'
    bid, ask = _book([105, 104, 110, 131, 131, 104, 131, 131])
    ev = [{'tick': 0, 'side': 'above', 'level': 100.0}, {'tick': 2, 'side': 'above', 'level': 100.0},
          {'tick': 4, 'side': 'above', 'level': 100.0}]
    trades = simulate(ev, bid, ask, target=25, stop=10, max_hold=100)
    assert [t['tick'] for t in trades] == [0, 4]          # tick-2 signal arrives while in a trade


def test_select_edge_confirmation_shifts_entry_and_drops_short_stays():
    import pandas as pd
    from backtest.confluence_rule import select
    ev = pd.DataFrame([dict(date='d', weeks=1, side='above', agree=2, tick=100, run=50, level=1.0),
                       dict(date='d', weeks=4, side='above', agree=0, tick=300, run=200, level=1.0)])
    s = select(ev, dict(agree=1, weeks=0, confirm=60))
    assert s.empty                                   # agree=2 one stayed only 50 ticks
    s = select(ev, dict(agree=0, weeks=4, confirm=60))
    assert s.tick.tolist() == [360]


def test_select_daily_maps_zone_to_direction():
    import pandas as pd
    from backtest.confluence_rule import select
    ev = pd.DataFrame([dict(date='d', weeks=2, minute=30, row=500, ltp=100.0, zone='lime'),
                       dict(date='e', weeks=2, minute=30, row=400, ltp=90.0, zone='transition'),
                       dict(date='f', weeks=2, minute=30, row=450, ltp=95.0, zone='bottom')])
    s = select(ev, dict(minute=30, weeks=2, mode='trend'))
    assert s[['tick', 'side', 'level']].values.tolist() == [[500, 'above', 100.0], [450, 'below', 95.0]]
    assert select(ev, dict(minute=30, weeks=2, mode='revert')).side.tolist() == ['below', 'above']
