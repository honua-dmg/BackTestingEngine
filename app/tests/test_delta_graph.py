import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))


def test_delta_graph_importable():
    import live.delta_graph  # noqa: F401


def test_delta_graph_exposes_function():
    from live import delta_graph
    assert callable(delta_graph.delta_graph)


def test_row_cache_matches_a_full_recompute_as_rows_and_prices_grow(monkeypatch):
    import numpy as np
    import StockAnalyser
    from StockAnalyser import Delta_analysis
    from live.delta_graph import (_RowCache, _active_price_bounds, _active_bounds_series,
                                  _combined_codes, _make_component_map, COMPONENT_SPECS)
    from tests.test_multiday import _tick

    monkeypatch.setattr(StockAnalyser, "INITIAL_HEIGHT", 40)  # force row growth
    rng = np.random.default_rng(7)
    # random walk that breaks out up, then far down: price range widens both ways
    ltps = 500 + np.concatenate([np.cumsum(rng.normal(0.5, 2, 120)), np.cumsum(rng.normal(-1.5, 2, 120)) + 560 - 500])
    vols = np.cumsum(rng.integers(1, 50, ltps.size))
    ticks = [_tick(int(v), float(p), bool(rng.integers(2))) for v, p in zip(vols, ltps)]

    inst, cache = Delta_analysis(), _RowCache(detail=True)
    for start in range(0, len(ticks), 17):  # render every 17 ticks, like a timer
        for t in ticks[start:start + 17]:
            inst.parse(t)
        n = inst.curr_time_idx
        lo, hi = _active_price_bounds(inst.aggdf_buy, inst.aggdf_sell)
        cache.update(inst, n, lo, hi)

        arrs = [getattr(inst, key)[side][:n, lo:hi + 1] for _, key, side, _ in COMPONENT_SPECS]
        assert (cache.lo, cache.hi) == (inst.base_ltp + lo, inst.base_ltp + hi)
        assert np.array_equal(cache.heat[:n], _combined_codes(*arrs))
        for i, (arr, (_, _, _, code)) in enumerate(zip(arrs, COMPONENT_SPECS)):
            assert np.array_equal(cache.comp[i][:n], _make_component_map(arr, code))
            lo_p, hi_p = _active_bounds_series(arr, lo, inst.base_ltp)
            assert np.array_equal(cache.series["lo_price"][i], lo_p, equal_nan=True)
            assert np.array_equal(cache.series["hi_price"][i], hi_p, equal_nan=True)
    assert inst.HEIGHT > 40 and cache.hi - cache.lo > 40  # both growth paths ran


def test_day_lines_follow_the_shown_instance():
    import pyqtgraph as pg
    from live.delta_graph import _sync_day_lines
    pg.mkQApp()
    w = {"p_combined": pg.PlotItem(), "day_lines": {}}
    _sync_day_lines(w, {"2026-11-04": 0, "2026-11-05": 7000})
    assert {d: l.value() for d, l in w["day_lines"].items()} == {"2026-11-04": 0, "2026-11-05": 7000}
    _sync_day_lines(w, {})  # switched to "Today only"
    assert w["day_lines"] == {}
    assert not [i for i in w["p_combined"].items if isinstance(i, pg.InfiniteLine)]


def test_align_markers_lines_and_status():
    from types import SimpleNamespace
    import pyqtgraph as pg
    from live.delta_graph import build_windows, _draw_align
    from live.align_signals import AlignRule
    pg.mkQApp()
    w = build_windows(combined_only=True)
    inst = SimpleNamespace(day_starts={'2026-12-15': 100})       # today's rows start at 100 here
    rule = AlignRule()
    rule.pos = {'side': 'short', 'entry': 200.0, 'target': 190.0, 'stop': 300.0, 'entry_row': 5}
    events = [{'type': 'entry', 'row': 3, 'price': 150.0, 'side': 'long', 'date': '2026-12-15'},
              {'type': 'exit', 'row': 4, 'price': 160.0, 'side': 'long', 'reason': 'target', 'pnl': 10.0,
               'entry_row': 3, 'date': '2026-12-15'},
              {'type': 'entry', 'row': 5, 'price': 200.0, 'side': 'short', 'date': '2026-12-15'}]
    _draw_align(w, inst, SimpleNamespace(events=events, rule=rule))
    assert w['align_long'].getData()[0].tolist() == [103] and w['align_short'].getData()[0].tolist() == [105]
    assert w['align_exit'].getData()[1].tolist() == [160.0]
    assert w['align_target'].isVisible() and w['align_target'].value() == 190.0
    assert w['align_stop'].value() == 300.0 and 'SHORT' in w['align_label'].text
    xs, ys = w['align_path_win'].getData()
    assert xs.tolist() == [103, 104] and ys.tolist() == [150.0, 160.0]      # winning long: entry -> exit
    assert w['align_path_loss'].getData()[0] is None or len(w['align_path_loss'].getData()[0]) == 0
    assert [t.toPlainText() for t in w['align_texts']] == ['target +10']
    _draw_align(w, SimpleNamespace(day_starts={'2026-12-15': 500}), SimpleNamespace(events=events, rule=rule))
    assert w['align_texts'][0].pos().x() == 504                          # moved with the shown instance
    rule.pos = None
    _draw_align(w, inst, SimpleNamespace(events=events, rule=rule))
    assert not w['align_target'].isVisible() and 'flat' in w['align_label'].text
