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
    c.new_day()  # volume_traded is cumulative per day
    assert c.transform(_tick(10))['delta'] == 10


def _book(vol, ltp, bid, ask):
    t = {'timestamp': '09:15:00', 'last_price': ltp, 'volume_traded': vol}
    for i in range(1, 6):
        t[f'buy_price_{i}'] = bid - (i - 1)
        t[f'sell_price_{i}'] = ask + (i - 1)
    return t


def test_side_is_ltp_vs_mid_of_the_book_before_the_trade():
    c = Algo1()
    c.transform(_book(10, 100.5, 100, 101))                              # sets book, mid 100.5
    assert c.transform(_book(20, 101, 101, 102))['ltp_type'] == 'b'     # lifted the old ask; book since moved up
    assert c.transform(_book(30, 101, 100, 101))['ltp_type'] == 's'     # hit the old bid (prev mid 101.5)


def test_quote_only_ticks_update_the_book():
    c = Algo1()
    c.transform(_book(10, 100.5, 100, 101))
    assert c.transform(_book(10, 100.5, 104, 105)) is None               # no trade, book moved up
    assert c.transform(_book(20, 104, 104, 105))['ltp_type'] == 's'     # at the new bid, not above the old mid


def test_at_the_mid_falls_back_to_tick_direction():
    c = Algo1()
    c.transform(_book(10, 100.0, 100, 101))
    assert c.transform(_book(20, 100.5, 100, 101))['ltp_type'] == 'b'   # at mid, uptick
    assert c.transform(_book(30, 100.5, 100, 101))['ltp_type'] == 'b'   # at mid, no tick: keep last side
    assert c.transform(_book(40, 100.0, 99, 101))['ltp_type'] == 's'    # below mid 100.5


def test_new_day_forgets_yesterdays_book():
    c = Algo1()
    c.transform(_book(10, 200.5, 200, 201))
    c.new_day()
    assert c.transform(_book(5, 100, 99, 101))['ltp_type'] == 's'       # no book, no last price: default
    assert c.transform(_book(6, 101, 100, 102))['ltp_type'] == 'b'     # above today's mid 100
