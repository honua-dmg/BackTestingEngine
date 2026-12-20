import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import datetime as dt

import numpy as np
import pytest

from live.align_signals import AlignRule, wednesday_starts, zone_edges

NAN = np.nan


def _step_all(rule, rows):
    """rows: (ltp, px, lime_lo{W}, brown_hi{W}); returns all events."""
    out = []
    for i, (ltp, px, lime, brown) in enumerate(rows):
        out += rule.step(i, ltp, px, lime, brown)
    return out + rule.finish(len(rows) - 1, rows[-1][1])


def _quiet(n, ltp=100.0):
    lime = {W: 120.0 for W in (1, 2, 3, 4)}
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    return [(ltp, ltp, lime, brown)] * n


def test_wednesday_starts():
    assert wednesday_starts(dt.date(2026, 12, 15)) == [dt.date(2026, 12, 9), dt.date(2026, 12, 2),
                                                        dt.date(2026, 11, 25), dt.date(2026, 11, 18)]
    assert wednesday_starts(dt.date(2026, 12, 16))[0] == dt.date(2026, 12, 9)   # Wednesday -> week before


def test_zone_edges_and_inverted():
    codes = np.array([[10, 10, 0, 5, 5], [5, 0, 10, 10, 16]], dtype=np.uint8)
    lime_lo, brown_hi = zone_edges(codes, base=100)
    assert lime_lo.tolist() == [103, 100] and brown_hi.tolist() == [101, 103]   # row 2 inverted


def test_short_entry_target_exit():
    lime = {W: 110.0 for W in (1, 2, 3, 4)}
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    rows = _quiet(30) + [(115.0, 115.0, lime, brown),        # row 30: all 4 lime -> short signal
                         (114.0, 114.0, lime, brown),        # entry at 114, target 110
                         (112.0, 112.0, lime, brown),
                         (109.0, 109.0, lime, brown)]        # exit at target
    ev = _step_all(AlignRule(min_dist=None, early=None, cutoff=None), rows)
    assert [(e['type'], e['row']) for e in ev] == [('entry', 31), ('exit', 33)]
    assert ev[0]['side'] == 'short' and ev[0]['target'] == 110.0 and ev[0]['stop'] == 164.0   # 50-point default stop
    assert ev[1]['reason'] == 'target' and ev[1]['pnl'] == 114.0 - 109.0


def test_no_signal_inside_quiet_window_and_skip_past_target():
    lime = {W: 110.0 for W in (1, 2, 3, 4)}
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    hit = (115.0, 115.0, lime, brown)
    assert _step_all(AlignRule(min_dist=None, early=None, cutoff=None), _quiet(10) + [hit] * 3) == []              # row < 30
    rows = _quiet(30) + [hit, (109.0, 109.0, lime, brown), (109.0, 109.0, lime, brown)]
    assert [e for e in _step_all(AlignRule(min_dist=None, early=None, cutoff=None), rows) if e['type'] == 'entry'] == []   # entry already past target


def test_stop_time_cap_and_inverted_flag():
    lime = {W: 110.0 for W in (1, 2, 3, 4)}
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    rule = AlignRule(max_hold=5, max_minutes=None, cap=1, min_dist=None, early=None, cutoff=None)
    rows = _quiet(30) + [(115.0, 115.0, lime, brown)] + [(116.0, 116.0, lime, brown)] * 8
    rows += _quiet(40) + [(115.0, 115.0, lime, brown)] * 3      # 2nd signal: blocked by cap
    ev = _step_all(rule, rows)
    assert [(e['type'], e.get('reason')) for e in ev] == [('entry', None), ('exit', 'time')]
    inv_lime = {1: 70.0, 2: 110.0, 3: 110.0, 4: 110.0}           # 1-week lime bottom below its brown top
    ev = _step_all(AlignRule(min_dist=None, early=None, cutoff=None), _quiet(30) + [(115.0, 115.0, inv_lime, brown), (114.0, 114.0, inv_lime, brown)])
    assert ev[0]['inverted'] == [1]


TRADES = '/Users/gurusai/data/kite/experiments/align_cases/trades.csv'


@pytest.mark.skipif(not os.path.exists(TRADES), reason='needs the saved backtest trades and tapes')
def test_rule_reproduces_the_backtest_trades():
    import pandas as pd
    from backtest.zone_dynamics import load_tapes
    from backtest.confluence_rule import day_book
    want = pd.read_csv(TRADES)
    tapes = load_tapes()
    got = []
    days = sorted(want.date.unique())[:15]                       # 15 days keeps the test fast
    for d in days:
        tp = tapes[d]
        _, b, k = day_book(d)
        mid = (b + k) / 2
        rule = AlignRule(stop=100.0, max_hold=3000, max_minutes=None, min_dist=None, early=None, cutoff=None)   # the settings backtested
        ws = [W for W in (1, 2, 3, 4) if f'w{W}_lime_lo' in tp]
        for t in range(len(tp['ltp'])):
            for e in rule.step(t, tp['ltp'][t], mid[t], {W: tp[f'w{W}_lime_lo'][t] for W in ws},
                               {W: tp[f'w{W}_brown_hi'][t] for W in ws}):
                if e['type'] == 'exit':
                    got.append((d, e['entry_row'], e['row'], e['side'], round(e['pnl'], 2)))
        for e in rule.finish(len(tp['ltp']) - 1, mid[-1]):
            got.append((d, e['entry_row'], e['row'], e['side'], round(e['pnl'], 2)))
    w = want[want.date.isin(days)]
    exp = [(r.date, r.entry_row, r.exit_row, r.side, round(r.gross, 2)) for r in w.itertuples()]
    assert got == exp


def test_live_setup_merges_wednesdays_and_maps_feeds():
    from live.align_signals import with_wednesdays, feeds_by_week
    from live.multiday import range_label
    today = dt.date(2026, 12, 15)
    starts = with_wednesdays([dt.date(2026, 11, 29), dt.date(2026, 12, 9)], today)
    assert starts == [dt.date(2026, 12, 9), dt.date(2026, 12, 2), dt.date(2026, 11, 29),
                      dt.date(2026, 11, 25), dt.date(2026, 11, 18)]        # deduped, newest first
    feeds = {range_label(s, today): f'feed{s}' for s in starts}
    assert feeds_by_week(feeds, today) == {1: 'feed2026-12-09', 2: 'feed2026-12-02',
                                           3: 'feed2026-11-25', 4: 'feed2026-11-18'}


def _stub_feeds(offsets, n_today, monkeypatch):
    """Four lookback stubs whose today-rows start at different offsets; lime/brown
    per today-row: quiet until row 30, then all four lime (short signal at 30)."""
    from types import SimpleNamespace
    import live.align_signals as A
    lime = np.full(200, 120.0); lime[30:] = 110.0
    brown = np.full(200, 80.0)
    ltp = np.full(200, 100.0); ltp[30:] = 115.0; ltp[31] = 114.0
    insts = {}
    for W, off in zip((1, 2, 3, 4), offsets):
        full_ltp = np.r_[np.full(off, 50.0), ltp]
        insts[W] = SimpleNamespace(day_starts={'d': off}, curr_time_idx=off + n_today, base_ltp=0,
                                   ltpdf=np.c_[full_ltp, np.zeros((len(full_ltp), 3))], off=off)
    monkeypatch.setattr(A, '_edges_for', lambda inst, rows: (lime[rows.start - inst.off:rows.stop - inst.off],
                                                              brown[rows.start - inst.off:rows.stop - inst.off]))
    return insts, {W: SimpleNamespace(instance=i) for W, i in insts.items()}


def test_align_live_steps_each_new_row_once(monkeypatch):
    from live.align_signals import AlignLive
    insts, feeds = _stub_feeds((0, 100, 100, 100), 0, monkeypatch)   # 1-week window replayed no yesterday
    live = AlignLive(feeds, 'd', min_dist=None, early=None, cutoff=None)
    for n in range(1, 40):
        for i in insts.values():
            i.curr_time_idx = i.off + n
        live.parse(None)
        live.parse(None)                              # quote-only tick: no new row, no step
    entries = [e for e in live.events if e['type'] == 'entry']
    assert [(e['row'], e['price'], e['live']) for e in entries] == [(31, 114.0, True)]    # fills at t+1


def test_align_live_catches_up_after_a_late_attach(monkeypatch):
    from live.align_signals import AlignLive
    insts, feeds = _stub_feeds((5, 5, 5, 5), 40, monkeypatch)        # history loaded at today-row 40
    live = AlignLive(feeds, 'd', min_dist=None, early=None, cutoff=None)
    live.parse(None)
    assert [(e['type'], e['row'], e['live']) for e in live.events] == [('entry', 31, False)]
    assert live.next_row == 40


def test_finish_drops_a_trade_entered_on_the_last_row():
    lime = {W: 110.0 for W in (1, 2, 3, 4)}
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    rule = AlignRule(min_dist=None, early=None, cutoff=None)
    rows = _quiet(30) + [(115.0, 115.0, lime, brown), (114.0, 114.0, lime, brown)]
    ev = []
    for t, (l, p, a, b) in enumerate(rows):
        ev += rule.step(t, l, p, a, b)
    assert rule.finish(len(rows) - 1, 114.0) == [] and rule.pos is None    # backtest: 'skip'


def test_defaults():
    rule = AlignRule()
    assert (rule.stop, rule.max_minutes, rule.max_hold) == (50.0, 180, None)
    assert rule.min_dist == 20.0 and rule.early == (5, 20.0) and rule.cutoff == 12 * 3600 + 15 * 60


def _signal_rows(target=110.0, ltp=135.0, after=()):
    lime = {W: 100.0 for W in (1, 2, 3, 4)}
    lime[3] = target
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    return _quiet(30) + [(ltp, ltp, lime, brown)] + [(p, p, lime, brown) for p in after]


def _run(rule, rows, t0=10 * 3600, dt_s=60):
    ev = []
    for i, (l, p, a, b) in enumerate(rows):
        ev += rule.step(i, l, p, a, b, now=t0 + i * dt_s)
    return ev


def test_min_target_distance_skips_close_targets():
    rule = AlignRule(early=None, cutoff=None)
    assert _run(rule, _signal_rows(target=120.0, ltp=135.0, after=[134.0])) == []          # 15 pts away: skip
    ev = _run(AlignRule(early=None, cutoff=None), _signal_rows(target=110.0, ltp=135.0, after=[134.0]))
    assert [e['type'] for e in ev] == ['entry']                                              # 25 pts: trade


def test_early_exit_when_20_against_within_5_minutes():
    rows = _signal_rows(after=[134.0, 140.0, 155.0])      # short from 134; +21 against at the 2nd row after entry
    ev = _run(AlignRule(cutoff=None), rows)
    assert [(e['type'], e.get('reason')) for e in ev] == [('entry', None), ('exit', 'early')]
    assert ev[1]['pnl'] == 134.0 - 155.0


def test_no_entries_after_the_cutoff():
    rows = _signal_rows(after=[134.0])
    assert _run(AlignRule(early=None), rows, t0=11 * 3600 + 30 * 60) != []      # signal (row 30) at 12:00
    assert _run(AlignRule(early=None), rows, t0=11 * 3600 + 50 * 60) == []      # signal at 12:20


def test_time_limit_in_minutes_uses_the_row_clock():
    lime = {W: 110.0 for W in (1, 2, 3, 4)}
    brown = {W: 80.0 for W in (1, 2, 3, 4)}
    rule = AlignRule(max_minutes=30, min_dist=None, early=None, cutoff=None)
    ev = []
    for t, (l, p, a, b) in enumerate(_quiet(30) + [(115.0, 115.0, lime, brown)] * 6):
        now = 9 * 3600 + 15 * 60 + t * 600            # 10 minutes per row
        ev += rule.step(t, l, p, a, b, now=now)
    # signal row 30, entry row 31; 30 minutes later is row 34
    assert [(e['type'], e['row'], e.get('reason')) for e in ev] == [('entry', 31, None), ('exit', 34, 'time')]
    assert ev[0]['stop'] == 115.0 + 50.0


def test_row_times_one_per_cleaned_trade_tick():
    from live.align_signals import row_times
    from tests.test_multiday import _tick
    ticks = [_tick(100, 500.0, True), _tick(100, 500.5, True), _tick(250, 501.0, False)]   # 2nd: no new volume
    for t, ts in zip(ticks, ('09:15:01', '09:15:02', '09:15:05')):
        t['timestamp'] = ts
    assert row_times(ticks) == ['09:15:01', '09:15:05']
