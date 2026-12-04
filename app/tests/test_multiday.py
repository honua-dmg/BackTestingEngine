import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import datetime as dt
from unittest.mock import MagicMock

import numpy as np
import pytest

import live.multiday as md
from live.multiday import lookback_dates, MultiDayFeed, volume_profile
from StockAnalyser import Delta_analysis

# 2026-11-05 is a Thursday.
THU = dt.date(2026, 11, 5)


def _all_days(_):
    return True


def test_trading_day_lookback_skips_weekends_and_holidays():
    holiday = {"2026-11-03"}
    assert lookback_dates(THU, 5, lambda d: d not in holiday) == [
        "2026-10-28", "2026-10-29", "2026-10-30", "2026-11-02", "2026-11-04",
    ]


def test_four_week_lookback_fits_in_the_calendar_window():
    assert len(lookback_dates(THU, 20, _all_days)) == 20


def test_range_includes_start_excludes_end_skips_weekends_and_holidays():
    # 2026-10-30 Fri, 10-31 Sat, 11-01 Sun, 11-02 Mon, 11-03 holiday, 11-05 Thu = end
    holiday = {"2026-11-03"}
    assert md.range_dates(dt.date(2026, 10, 30), THU, lambda d: d not in holiday) == [
        "2026-10-30", "2026-11-02", "2026-11-04",
    ]


def test_range_starting_on_a_weekend_begins_next_trading_day():
    assert md.range_dates(dt.date(2026, 10, 31), THU, _all_days)[0] == "2026-11-02"


def test_range_start_not_before_end_raises():
    with pytest.raises(ValueError, match="2026-11-05"):
        md.range_dates(THU, THU, _all_days)


def test_parse_starts_ignores_comments_blanks_crlf_and_dupes_newest_first():
    lines = ["# windows\n", "2026-10-03\r\n", "\n", "  2026-10-17  \n", "2026-10-03\n"]
    assert md.parse_starts(lines) == [dt.date(2026, 10, 17), dt.date(2026, 10, 3)]


def test_parse_starts_bad_line_names_line_number():
    with pytest.raises(ValueError, match="line 2"):
        md.parse_starts(["2026-10-03", "oct 24"])


def test_read_starts_missing_file_is_empty(tmp_path):
    assert md.read_starts(tmp_path / "nope.txt") == []


def test_feed_buffers_until_attached_then_replays_in_order():
    feed = MultiDayFeed()
    feed.parse({"n": 1})
    feed.parse({"n": 2})

    inst = MagicMock()
    inst.day_starts = {}
    inst.curr_time_idx = 0
    feed.attach(inst, "2026-11-05")
    feed.parse({"n": 3})
    assert [c.args[0]["n"] for c in inst.parse.call_args_list] == [1, 2, 3]


def test_failed_feed_drops_ticks():
    feed = MultiDayFeed()
    feed.parse({"n": 1})
    feed.fail()
    feed.parse({"n": 2})
    assert feed._pending == []


def test_default_windows_take_each_tail_of_history(monkeypatch):
    history = [f"d{i}" for i in range(7)]
    monkeypatch.setattr(md, "lookback_dates", lambda today, n, has: history)
    out = md.default_windows(THU, _all_days, [2, 5, 10])
    assert out == {md.lookback_label(2): history[-2:],
                   md.lookback_label(5): history[-5:],
                   md.lookback_label(10): history}  # 10 > 7: all of it


def test_range_windows_one_per_start_in_given_order():
    starts = [dt.date(2026, 11, 2), dt.date(2026, 10, 30)]
    out = md.range_windows(starts, THU, _all_days)
    assert list(out) == [md.range_label(s, THU) for s in starts]
    assert out[md.range_label(starts[0], THU)] == ["2026-11-02", "2026-11-03", "2026-11-04"]


def test_fold_lookbacks_folds_all_but_the_last_day_of_each_window(monkeypatch):
    folded, loaded = [], []
    monkeypatch.setattr(md, "fold_days", lambda days: folded.append(list(days)) or Delta_analysis())
    monkeypatch.setattr(md, "day_ticks", lambda d: loaded.append(d) or [])
    out = md.fold_lookbacks({"a": ["x"], "b": ["w", "x"]})
    assert list(out) == ["a", "b"]
    assert folded == [[], ["w"]]
    assert loaded == ["x"]  # shared yesterday loaded once


def test_start_multiday_rejects_start_on_or_after_today_before_threading(monkeypatch):
    monkeypatch.setattr(md.threading, "Thread", MagicMock())
    with pytest.raises(ValueError, match="2026-11-05"):
        md.start_multiday(starts=[THU], today=THU)
    md.threading.Thread.assert_not_called()


def test_start_multiday_labels_feeds_by_start(monkeypatch):
    monkeypatch.setattr(md.threading, "Thread", MagicMock())
    feeds, _ = md.start_multiday(starts=[dt.date(2026, 11, 2)], today=THU)
    assert list(feeds) == [md.range_label(dt.date(2026, 11, 2), THU)]


# --- aggdf folding ---------------------------------------------------------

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
    for d in days:
        today_start = full.curr_time_idx
        full.cleaner.last_traded_vol = 0  # volume_traded is cumulative per day
        full.cleaner.last_ltp = None
        for t in d:
            full.parse(t)

    seeded = Delta_analysis()  # new way: fold the past, parse only today
    for d in days[:-1]:
        p = volume_profile(d)
        seeded.add_aggdf(p['ltp'], p['buy'], p['sell'])
    for t in days[-1]:
        seeded.parse(t)

    lo = max(full.base_ltp, seeded.base_ltp)
    hi = min(full.base_ltp + full.WIDTH, seeded.base_ltp + seeded.WIDTH) - 1
    for a, b in zip(_rows_by_price(full, today_start, lo, hi), _rows_by_price(seeded, 0, lo, hi)):
        assert np.array_equal(a, b, equal_nan=True)
    assert seeded.curr_time_idx == full.curr_time_idx - today_start  # only today's rows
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


def test_float32_heatmap_matches_float64_signs(monkeypatch):
    import StockAnalyser
    days = [_day(4, n=300), _day(5, n=300, start=480.0)]

    def run(dtype):
        monkeypatch.setattr(StockAnalyser, "HEATMAP_DTYPE", dtype)
        inst = Delta_analysis()
        for d in days:
            inst.cleaner.last_traded_vol = 0
            for t in d:
                inst.parse(t)
        return inst

    a, b = run(np.float64), run(np.float32)
    assert b.lowHigh['buy'].dtype == np.float32
    for m in ('lowHigh', 'highLow'):
        for k in ('buy', 'sell'):
            x, y = getattr(a, m)[k], getattr(b, m)[k]
            assert np.array_equal(np.isnan(x), np.isnan(y))
            assert np.array_equal(x >= 0, y >= 0)  # what the heatmap codes use
            assert np.allclose(x, y, rtol=1e-5, atol=1e-4, equal_nan=True)


def test_time_axis_grows_past_initial_height(monkeypatch):
    import StockAnalyser
    monkeypatch.setattr(StockAnalyser, "INITIAL_HEIGHT", 50)
    inst = Delta_analysis()
    for t in _day(6, n=120):
        inst.parse(t)
    assert inst.HEIGHT >= inst.curr_time_idx > 50
    assert inst.lowHigh['buy'].dtype == np.float32  # np.pad keeps the dtype


@pytest.mark.parametrize("encoding", ["utf-8-sig", "utf-16"])  # Notepad BOM, PowerShell 5.1 `>`
def test_read_starts_handles_bom_files_from_windows(tmp_path, encoding):
    p = tmp_path / "lookback_starts.txt"
    p.write_text("2026-10-03\r\n2026-10-17\r\n", encoding=encoding)
    assert md.read_starts(p) == [dt.date(2026, 10, 17), dt.date(2026, 10, 3)]


def _no_s3(_):
    raise AssertionError("S3 called for a locally cached day")


def test_has_day_uses_local_files_before_s3(tmp_path, monkeypatch):
    import backtest.export_mark_stats as ems
    monkeypatch.setattr(md, "_profile_path", lambda d: str(tmp_path / f"agg-{d}.csv"))
    monkeypatch.setattr(md, "_tick_path", lambda d: str(tmp_path / f"tick-{d}.csv"))
    (tmp_path / "agg-2026-11-02.csv").write_text("ltp,buy,sell\n")
    (tmp_path / "tick-2026-11-03.csv").write_text("x\n")
    monkeypatch.setattr(ems, "s3_key_exists", _no_s3)
    assert md.has_day("2026-11-02") and md.has_day("2026-11-03")

    asked = []
    monkeypatch.setattr(ems, "s3_key_exists", lambda d: asked.append(d) or False)
    assert md.has_day("2026-11-04") is False
    assert asked == ["2026-11-04"]


def test_range_windows_check_each_date_once_across_overlapping_starts():
    asked = []
    starts = [dt.date(2026, 11, 2), dt.date(2026, 10, 26)]
    out = md.range_windows(starts, THU, lambda d: asked.append(d) or True)
    assert sorted(asked) == sorted(set(asked))  # no date checked twice
    assert out[md.range_label(starts[0], THU)] == ["2026-11-02", "2026-11-03", "2026-11-04"]
    assert out[md.range_label(starts[1], THU)][0] == "2026-10-26"
    assert len(out[md.range_label(starts[1], THU)]) == 8


# --- yesterday replayed in every lookback ------------------------------------

def test_start_day_resets_cleaner_baseline_and_marks_row():
    inst = Delta_analysis()
    for t in _day(1, start=500.0)[:10]:
        inst.parse(t)
    md.start_day(inst, "2026-11-05")
    assert inst.cleaner.last_traded_vol == 0 and inst.cleaner.last_ltp is None
    assert inst.day_starts == {"2026-11-05": inst.curr_time_idx}


def test_window_replays_its_last_day_and_matches_a_full_replay(monkeypatch):
    days = [_day(1, start=500.0), _day(2, start=470.0), _day(3, start=530.0)]  # last = today
    names = ["d0", "d1"]
    monkeypatch.setattr(md, "day_profile", lambda d: volume_profile(days[names.index(d)]))
    monkeypatch.setattr(md, "day_ticks", lambda d: days[names.index(d)])

    full = Delta_analysis()  # every day parsed tick by tick
    for i, d in enumerate(days):
        md.start_day(full, str(i))
        for t in d:
            full.parse(t)
    y_start = full.day_starts["1"]

    [inst] = md.fold_lookbacks({"w": names}).values()
    md.start_day(inst, "today")
    for t in days[2]:
        inst.parse(t)

    assert inst.day_starts["d1"] == 0
    assert inst.curr_time_idx == full.curr_time_idx - y_start  # yesterday + today rows
    lo = max(full.base_ltp, inst.base_ltp)
    hi = min(full.base_ltp + full.WIDTH, inst.base_ltp + inst.WIDTH) - 1
    for a, b in zip(_rows_by_price(full, y_start, lo, hi), _rows_by_price(inst, 0, lo, hi)):
        assert np.array_equal(a, b, equal_nan=True)


def test_empty_window_is_today_only(monkeypatch):
    monkeypatch.setattr(md, "day_ticks", lambda d: pytest.fail("no day to replay"))
    [inst] = md.fold_lookbacks({"w": []}).values()
    assert inst.curr_time_idx == 0 and inst.day_starts == {}


def test_last_day_without_ticks_records_no_day_start(monkeypatch):
    monkeypatch.setattr(md, "fold_days", lambda days: Delta_analysis())
    monkeypatch.setattr(md, "day_ticks", lambda d: [])
    [inst] = md.fold_lookbacks({"w": ["d0", "d1"]}).values()
    assert inst.day_starts == {}


def test_attach_starts_today_before_replaying_buffered_ticks():
    feed = MultiDayFeed()
    for t in _day(1, start=500.0)[:5]:
        feed.parse(t)
    inst = Delta_analysis()
    for t in _day(2, start=470.0):  # yesterday's rows already in
        inst.parse(t)
    y_rows = inst.curr_time_idx
    feed.attach(inst, "2026-11-05")
    assert inst.day_starts == {"2026-11-05": y_rows}
    assert inst.curr_time_idx > y_rows
