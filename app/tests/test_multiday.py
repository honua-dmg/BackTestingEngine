import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import datetime as dt
from unittest.mock import MagicMock

from live.multiday import lookback_dates, MultiDayFeed

# 2026-11-05 is a Thursday.
THU = dt.date(2026, 11, 5)


def _all_days(_):
    return True


def test_tuesday_lookback_runs_from_last_tuesday_to_yesterday():
    assert lookback_dates(THU, "tuesday", _all_days) == ["2026-11-03", "2026-11-04"]


def test_tuesday_lookback_on_a_tuesday_reaches_the_previous_week():
    tue = dt.date(2026, 11, 10)
    assert lookback_dates(tue, "tuesday", _all_days) == [
        "2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06", "2026-11-09",
    ]


def test_tuesday_lookback_skips_days_without_data():
    holiday = {"2026-11-03"}
    assert lookback_dates(THU, "tuesday", lambda d: d not in holiday) == ["2026-11-04"]


def test_trading_day_lookback_skips_weekends_and_holidays():
    holiday = {"2026-11-03"}
    assert lookback_dates(THU, 5, lambda d: d not in holiday) == [
        "2026-10-28", "2026-10-29", "2026-10-30", "2026-11-02", "2026-11-04",
    ]


def test_feed_buffers_until_attached_then_replays_in_order():
    feed = MultiDayFeed()
    feed.parse({"n": 1})
    feed.parse({"n": 2})

    inst = MagicMock()
    inst.curr_time_idx = 7
    feed.attach(inst, {"2026-11-04": 0}, "2026-11-05")

    # today's start recorded and the cleaner reset before the replay
    assert feed.day_starts == {"2026-11-04": 0, "2026-11-05": 7}
    assert inst.cleaner.last_traded_vol == 0
    assert inst.cleaner.last_ltp is None

    feed.parse({"n": 3})
    assert [c.args[0]["n"] for c in inst.parse.call_args_list] == [1, 2, 3]


def test_failed_feed_drops_ticks():
    feed = MultiDayFeed()
    feed.parse({"n": 1})
    feed.fail()
    feed.parse({"n": 2})
    assert feed._pending == []


def test_wednesday_lookback_runs_from_last_wednesday_to_yesterday():
    assert lookback_dates(THU, "wednesday", _all_days) == ["2026-11-04"]


# --- aggdf seeding ---------------------------------------------------------
import numpy as np
from StockAnalyser import Delta_analysis
from live.multiday import volume_profile, _start_new_day


def _tick(vol, ltp, sell_side):
    # sell_side: book sits closer to the asks -> cleaner tags 's'
    t = {'timestamp': '09:15:00', 'last_price': ltp, 'volume_traded': vol}
    for i in range(1, 6):
        t[f'buy_price_{i}'] = ltp - (3 * i if sell_side else i * 0.1)
        t[f'sell_price_{i}'] = ltp + (i * 0.1 if sell_side else 3 * i)
    return t


def _day(seed, n=60, start=500.0):
    rng = np.random.default_rng(seed)
    ltps = start + np.cumsum(rng.normal(0, 2, n))
    vols = np.cumsum(rng.integers(1, 50, n))
    return [_tick(int(v), float(p), bool(rng.integers(2))) for v, p in zip(vols, ltps)]


def _rows_by_price(inst, start_row, lo, hi):
    cols = slice(lo - inst.base_ltp, hi - inst.base_ltp + 1)
    rows = slice(start_row, inst.curr_time_idx)
    return [m[k][rows, cols] for m in (inst.lowHigh, inst.highLow) for k in ('buy', 'sell')]


def test_folded_aggdf_gives_same_rows_as_replaying_the_past():
    days = [_day(1, start=500.0), _day(2, start=470.0), _day(3, start=530.0)]

    full = Delta_analysis()  # old way: replay every tick
    starts = {}
    for i, d in enumerate(days):
        _start_new_day(full, starts, str(i))
        for t in d:
            full.parse(t)

    seeded = Delta_analysis()  # new way: fold the past, replay the last day
    for d in days[:-1]:
        p = volume_profile(d)
        seeded.add_aggdf(p['ltp'], p['buy'], p['sell'])
    for t in days[-1]:
        seeded.parse(t)

    lo = max(full.base_ltp, seeded.base_ltp)
    hi = min(full.base_ltp + full.WIDTH, seeded.base_ltp + seeded.WIDTH) - 1
    for a, b in zip(_rows_by_price(full, starts['2'], lo, hi), _rows_by_price(seeded, 0, lo, hi)):
        assert np.array_equal(a, b, equal_nan=True)
    assert seeded.curr_time_idx == len(days[-1])  # only the last day's rows
    assert np.isclose(seeded.aggdf_buy.sum() + seeded.aggdf_sell.sum(),
                      full.aggdf_buy.sum() + full.aggdf_sell.sum())


def test_add_aggdf_grows_the_price_range_both_ways():
    inst = Delta_analysis()
    inst.add_aggdf([1000], [5.0], [0.0])
    inst.add_aggdf([10, 5000], [1.0, 2.0], [3.0, 4.0])
    assert inst.aggdf_buy[1000 - inst.base_ltp] == 5.0
    assert inst.aggdf_buy[10 - inst.base_ltp] == 1.0
    assert inst.aggdf_sell[5000 - inst.base_ltp] == 4.0
    assert inst.lowHigh['buy'].shape[1] == inst.WIDTH == inst.aggdf_buy.size
