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
