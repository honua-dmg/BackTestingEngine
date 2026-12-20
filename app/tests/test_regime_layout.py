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


def test_nested_events_uses_established_stays_only():
    from backtest.regime_layout import nested_events, MIN_RUN
    L, B, T = 1, -1, 0
    # L x400 | flicker G2 L3 G1 L2 G4 | G x250 | flicker L1 G3 | L x300
    z1 = np.r_[np.full(400, L), [T]*2, [L]*3, [T], [L]*2, [T]*4, np.full(250, T), [L], [T]*3, np.full(300, L)].astype(np.int8)
    n = len(z1)
    z2 = np.full(n, T, dtype=np.int8)
    d2 = np.zeros(n)
    ev = nested_events('2026-12-15', {1: (z1, np.zeros(n)), 2: (z2, d2)})
    assert len(ev) == 1
    e = ev[0]
    assert e['from'] == 'lime' and e['tick'] == 408 and e['run_gap'] == 254
    assert e['settled_next'] == 'lime' and e['next_zone'] == 'transition'


def test_gap_trend_and_empty_bins():
    from backtest.regime_layout import gap_trend, empty_bins
    w = np.r_[np.full(5, np.nan), np.linspace(60, 20, 100)]
    g = gap_trend(w)
    assert g['gap_first'] > 55 and g['gap_last'] < 25 and g['gap_time_corr'] < -0.99
    assert empty_bins(np.array([0, 3, 0, 0, 2, 1, 0])) == 2


def test_flips_ignore_visits_shorter_than_min_run():
    from backtest.regime_layout import run_lengths
    z = np.r_[np.full(200, -1), np.full(5, 1), np.full(10, -1), np.zeros(30), np.full(300, 1)].astype(np.int8)
    assert flips(z, to=1) == 2                      # raw: the 5-tick blip counts
    assert flips(z, to=1, min_run=120) == 1         # held: only the 300-tick stay
    assert flips(z, to=-1, min_run=120) == 0
    assert run_lengths(np.array([3, 3, 0, 0, 0, 3])).tolist() == [2, 2, 3, 3, 3, 1]


def _flat(n, lo=100.0, hi=120.0):
    return np.full(n, lo), np.full(n, hi)


def test_scan_visits_outcomes():
    from backtest.regime_layout import scan_visits
    bot, top = _flat(6)
    # from above: touch 124, back to 136 -> edge rejection
    v = scan_visits(np.array([140., 124., 130., 136., 136., 136.]), bot, top)
    assert [(x['side'], x['outcome']) for x in v] == [('above', 'edge_rejection')]
    # from above: into 110 (10 deep), back out to 135 -> stall then return
    v = scan_visits(np.array([140., 118., 110., 125., 135., 135.]), bot, top)
    assert v[0]['outcome'] == 'stall_return' and v[0]['max_depth'] == 10
    # from below: through to 136 -> pass-through
    v = scan_visits(np.array([80., 96., 110., 125., 136., 136.]), bot, top)
    assert [(x['side'], x['outcome']) for x in v] == [('below', 'pass_through')]
    # touched, never resolves -> unresolved
    v = scan_visits(np.array([140., 123., 126., 126., 126., 126.]), bot, top)
    assert v[0]['outcome'] == 'unresolved'


def test_scan_visits_review_focus():
    from backtest.regime_layout import scan_visits
    bot, top = _flat(7)
    bot[2] = top[2] = np.nan                        # band missing mid-visit: skipped
    v = scan_visits(np.array([140., 124., 100., 136., 136., 136., 136.]), bot, top)
    assert v[0]['outcome'] == 'edge_rejection'
    bot, top = _flat(5)                             # opens inside: no visit until >5 outside
    assert scan_visits(np.array([110., 112., 123., 110., 112.]), bot, top) == []
    bot, top = _flat(4)                             # gap straight through in one tick
    v = scan_visits(np.array([140., 80., 80., 80.]), bot, top)
    assert [(x['side'], x['outcome']) for x in v] == [('above', 'pass_through')]
    bot, top = np.array([100., 105., 110.]), np.array([120., 125., 131.])   # band drifts onto LTP
    assert scan_visits(np.array([128., 128., 128.]), bot, top)[0]['side'] == 'above'


def test_fake_offset_and_shared():
    from backtest.regime_layout import fake_offset, is_shared
    up = fake_offset('2026-12-15', 2, +1, 40.0)
    assert 70 <= up < 140 and up == fake_offset('2026-12-15', 2, +1, 40.0)
    assert fake_offset('2026-12-15', 2, -1, 40.0) < 0
    bands = {1: (np.array([100.]), np.array([120.])), 3: (np.array([200.]), np.array([220.]))}
    assert is_shared(0, 124.0, bands, exclude=3) is True
    assert is_shared(0, 124.0, bands, exclude=1) is False


def test_scan_visits_frozen_edges_ignore_band_moving_away():
    from backtest.regime_layout import scan_visits
    ltp = np.array([140., 124., 124., 124.])
    bot, top = np.array([100., 100., 88., 88.]), np.array([120., 120., 108., 108.])
    v = scan_visits(ltp, bot, top)[0]
    assert v['outcome'] == 'edge_rejection'          # edge moved 12 down under a flat price
    assert v['outcome_frozen'] == 'unresolved'       # judged against the first tick's edges


def test_outcome_frozen_belongs_to_the_same_visit():
    from backtest.regime_layout import scan_visits
    # moving edges resolve visit 1 at tick 2 and see a 2nd visit at tick 6; with
    # frozen edges visit 1 would run on to tick 7, so a separate frozen scan misaligns
    ltp = np.array([140., 124., 124., 124., 130., 130., 124., 140.])
    top = np.array([120., 120., 108., 108., 120., 120., 120., 120.])
    v = scan_visits(ltp, top - 20, top)
    assert [x['tick'] for x in v] == [1, 6]
    assert [x['outcome_frozen'] for x in v] == ['edge_rejection', 'edge_rejection']


def test_near_real_and_edge_near():
    from backtest.regime_layout import near_real, edge_near
    bands = {1: (np.array([100.]), np.array([120.])), 2: (np.array([60.]), np.array([180.]))}
    assert near_real(0, 135.0, bands) is True       # 15 above band 1's top: within TOUCH + TURN
    assert near_real(0, 205.0, bands) is False      # 25 above band 2's top
    assert edge_near(0, 124.0, bands, exclude=2) is True    # band 1 top 4 away
    assert edge_near(0, 150.0, bands, exclude=1) is False   # inside band 2, but no edge within 5


def test_outcome_sym_and_zone_relation():
    from backtest.regime_layout import scan_visits, zone_relation
    bot, top = np.full(4, 100.), np.full(4, 120.)
    assert scan_visits(np.array([140., 124., 104., 104.]), bot, top)[0]['outcome_sym'] == 'in'
    assert scan_visits(np.array([140., 124., 136., 136.]), bot, top)[0]['outcome_sym'] == 'back'
    assert scan_visits(np.array([80., 96., 85., 85.]), bot, top)[0]['outcome_sym'] == 'back'
    assert zone_relation('above', 'lime') == 'same' and zone_relation('above', 'brown') == 'opposite'
    assert zone_relation('below', 'lime') == 'opposite' and zone_relation('below', 'transition') == 'in_band'
    assert zone_relation('below', 'none') == 'other'


def test_pair_table_counts_back_rate_per_pair_state():
    import pandas as pd
    from backtest.regime_layout import pair_table
    row = dict(date='2026-12-15', weeks=1, side='above', near_real=False, z_1='lime', z_3='none', z_4='none')
    bv = pd.DataFrame([
        {**row, 'kind': 'real', 'z_2': 'lime', 'outcome_sym': 'back'},
        {**row, 'kind': 'real', 'z_2': 'lime', 'outcome_sym': 'in'},
        {**row, 'kind': 'real', 'z_2': 'lime', 'outcome_sym': 'back'},
        {**row, 'kind': 'real', 'z_2': 'brown', 'outcome_sym': 'unresolved'},
        {**row, 'kind': 'fake_up', 'z_2': 'lime', 'outcome_sym': 'in'},
        {**row, 'kind': 'fake_up', 'z_2': 'lime', 'outcome_sym': 'back', 'near_real': True},
    ])
    t = pair_table(bv).set_index(['A', 'B', 'state', 'kind'])
    same_real = t.loc[(1, 2, 'same', 'real')]
    assert same_real['n'] == 3 and abs(same_real['back_rate'] - 200 / 3) < 1e-9
    assert t.loc[(1, 2, 'same', 'fake')]['n'] == 1          # near_real fake ignored
    assert np.isnan(t.loc[(1, 2, 'opposite', 'real')]['back_rate'])


def test_pair_table_drops_lookbacks_not_computed_that_day():
    import pandas as pd
    from backtest.regime_layout import pair_table
    bv = pd.DataFrame([dict(date='2026-03-20', weeks=1, side='above', near_real=False, kind='real',
                            z_1='lime', z_2='lime', z_3='none', z_4='none', outcome_sym='back')])
    t = pair_table(bv)
    assert set(t.B) == {2}            # B=3/4 weren't computed: no 'other' cell for them


def test_edge_strip_ignores_holes_inside_a_band():
    from backtest.regime_layout import edge_strip
    codes = np.full((3, 200), 10, dtype=np.uint8)        # brown 0..99
    codes[:, 100:141] = 5                                # lime 100..140
    codes[:, 110:116] = 0                                # a hole inside lime
    codes[:, 141:] = 0                                   # top red strip
    at = codes[np.arange(3), [112, 150, 50]]
    assert edge_strip(codes, np.array([112, 150, 50])).tolist() == [False, True, False]


def test_day_indices_and_empty_pair_table():
    import pandas as pd
    from backtest.regime_layout import day_indices, pair_table
    assert list(day_indices(40, 50)) == list(range(40)) and list(day_indices(40, 5)) == list(range(35, 40))
    assert list(day_indices(40, 0)) == list(range(40))
    bv = pd.DataFrame([dict(date='d', weeks=1, side='above', near_real=False, kind='real',
                            z_1='lime', z_2='none', z_3='none', z_4='none', outcome_sym='back')])
    t = pair_table(bv)
    assert t.empty and {'A', 'B', 'state', 'kind', 'n', 'back_rate', 'ci'} <= set(t.columns)


def test_exit_attempts_from_inside_the_band():
    from backtest.regime_layout import exit_attempts
    bot, top = np.full(8, 100.), np.full(8, 120.)
    # inside 3 ticks, touches lime edge (120), runs to 135 -> rally up
    e = exit_attempts(np.array([110., 112., 115., 120., 128., 135., 135., 135.]), bot, top, min_inside=3)
    assert [(x['dir'], x['outcome'], x['inside']) for x in e] == [('up', 'rally', 3)]
    # touches brown edge (100), falls back to 115 -> fail
    e = exit_attempts(np.array([110., 110., 110., 100., 95., 108., 115., 115.]), bot, top, min_inside=3)
    assert [(x['dir'], x['outcome']) for x in e] == [('down', 'fail')]
    # too short inside -> not counted; starts outside -> not counted
    assert exit_attempts(np.array([110., 120., 136., 136., 136., 136., 136., 136.]), bot, top, min_inside=3) == []
    assert exit_attempts(np.array([130., 125., 120., 136., 136., 136., 136., 136.]), bot, top, min_inside=1) == []


def test_value_levels_poc_and_value_area():
    from backtest.regime_layout import value_levels
    hist = np.array([1, 1, 1, 10, 20, 10, 1, 1, 1, 0], dtype=float)     # prices 100..109
    # no volume today: POC 104, value area (15th..85th volume percentile) 103..105
    poc, val, vah = value_levels(hist.copy(), 100, np.array([104.0]), np.array([0.0]), every=1)
    assert (poc[0], val[0], vah[0]) == (104, 103, 105)
    # today's first tick trades 30 at 107: final aggregate includes it, POC moves there at row 0
    final = hist.copy(); final[7] += 30
    poc, val, vah = value_levels(final, 100, np.array([107.0, 104.0]), np.array([30.0, 0.0]), every=1)
    assert poc.tolist() == [107, 107] and vah[0] == 107


def test_confluence_count_other_lookbacks_only():
    from backtest.regime_layout import confluence_count
    lines = {(1, 'poc'): np.array([100.]), (1, 'vah'): np.array([103.]),     # same lookback: ignored
             (2, 'bot'): np.array([104.]), (3, 'val'): np.array([96.]), (4, 'top'): np.array([120.]),
             (4, 'poc'): np.array([np.nan])}
    assert confluence_count(0, 100.0, lines, exclude_w=1) == 2              # lookbacks 2 and 3 within 5
    assert confluence_count(0, 120.0, lines, exclude_w=4) == 0


def test_confluence_visits_one_event_per_tick():
    from backtest.regime_layout import confluence_visits
    ltp = np.array([140., 124., 136., 136.])
    lines = {(1, 'poc'): np.full(4, 120.), (2, 'top'): np.full(4, 121.)}    # both hit at tick 1
    ev = [e for e in confluence_visits('2026-12-15', ltp, lines) if e['kind'] == 'real']
    assert len(ev) == 1 and ev[0]['conf'] == 1 and ev[0]['outcome_sym'] == 'back'


def test_confluence_visits_record_which_line_types_meet():
    from backtest.regime_layout import confluence_visits
    ltp = np.array([140., 124., 136., 136.])
    lines = {(1, 'poc'): np.full(4, 120.), (2, 'top'): np.full(4, 121.), (3, 'vah'): np.full(4, 200.)}
    ev = [e for e in confluence_visits('2026-12-15', ltp, lines) if e['kind'] == 'real']
    assert ev[0]['combo'] == 'edge+poc' and ev[0]['level'] == 120.0
    lines = {(1, 'poc'): np.full(4, 120.), (2, 'poc'): np.full(4, 118.)}
    ev = [e for e in confluence_visits('2026-12-15', ltp, lines) if e['kind'] == 'real']
    assert ev[0]['combo'] == 'poc+poc'


def test_edge_entries_after_time_outside():
    from backtest.regime_layout import edge_entries
    m = np.array([0, 0, 0, 1, 1, 1, 0, 1, 1, 0, 0, 0, 1], dtype=bool)
    lvl = np.arange(13, dtype=float) + 100
    e = edge_entries(m, lvl, min_out=3)
    # tick 3 (3 rows outside before), tick 7 skipped (only 1 outside), tick 12 (3 outside)
    assert [(x['tick'], x['run'], x['level']) for x in e] == [(3, 3, 103.0), (12, 1, 112.0)]


def test_checkpoint_rows_and_day_zone_labels():
    from backtest.regime_layout import checkpoint_rows, label_zone
    times = ['09:15:01', '09:29:59', '09:30:00', '09:44:10', '10:16:00']
    assert checkpoint_rows(times, [15, 30, 60, 300]) == {15: 2, 30: 4, 60: 4}   # 300 min never reached
    assert label_zone(1, False, False) == 'lime' and label_zone(2, True, False) == 'top'
    assert label_zone(2, False, True) == 'bottom' and label_zone(0, False, False) == 'transition'


def test_features_from_codes():
    from backtest.regime_layout import features_from_codes
    codes = np.array([[10, 10, 8, 0, 5, 5, 5],
                      [10, 2, 0, 5, 5, 0, 16]], dtype=np.uint8)
    f = features_from_codes(codes, base=100)
    assert f['lime_n'].tolist() == [3, 2] and f['brown_n'].tolist() == [2, 1]
    assert f['pink_n'].tolist() == [1, 0] and f['orange_n'].tolist() == [0, 1]
    assert f['lime_lo'].tolist() == [104, 103] and f['brown_hi'].tolist() == [101, 100]
    assert f['gap'].tolist() == [2, 2] and f['runs'].tolist() == [4, 5]
    assert f['lime_hi'].tolist() == [106, 104] and f['brown_lo'].tolist() == [100, 100]
