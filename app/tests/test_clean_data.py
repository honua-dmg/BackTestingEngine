import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from cleanData import Algo1


def _tick(vol, ltp=100.0):
    t = {'timestamp': '09:15:00', 'last_price': ltp, 'volume_traded': vol}
    for i in range(1, 6):
        t[f'buy_price_{i}'] = ltp - i
        t[f'sell_price_{i}'] = ltp + i
    return t


def test_volume_going_backwards_is_dropped_not_counted():
    # volume_traded is cumulative for the day; a lower value means a replayed
    # tick (e.g. ws history resent on reconnect) and must not be drawn again.
    c = Algo1()
    assert c.transform(_tick(100))['delta'] == 100
    assert c.transform(_tick(200))['delta'] == 100
    assert c.transform(_tick(150)) is None
    assert c.transform(_tick(120)) is None
    assert c.transform(_tick(200)) is None
    # baseline stayed at the high-water mark, so the next real tick is +50
    assert c.transform(_tick(250))['delta'] == 50


def test_new_day_reset_still_accepts_low_volume():
    c = Algo1()
    c.transform(_tick(5000))
    c.last_traded_vol = 0  # what a new trading day needs (volume_traded is cumulative per day)
    c.last_ltp = None
    assert c.transform(_tick(10))['delta'] == 10
