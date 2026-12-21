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
    from live.delta_graph import _RowCache, _active_price_bounds, _combined_codes, COMPONENT_SPECS
    from tests.test_multiday import _tick

    monkeypatch.setattr(StockAnalyser, "INITIAL_HEIGHT", 40)  # force row growth
    rng = np.random.default_rng(7)
    # random walk that breaks out up, then far down: price range widens both ways
    ltps = 500 + np.concatenate([np.cumsum(rng.normal(0.5, 2, 120)), np.cumsum(rng.normal(-1.5, 2, 120)) + 560 - 500])
    vols = np.cumsum(rng.integers(1, 50, ltps.size))
    ticks = [_tick(int(v), float(p), bool(rng.integers(2))) for v, p in zip(vols, ltps)]

    inst, cache = Delta_analysis(), _RowCache()
    for start in range(0, len(ticks), 17):  # render every 17 ticks, like a timer
        for t in ticks[start:start + 17]:
            inst.parse(t)
        n = inst.curr_time_idx
        lo, hi = _active_price_bounds(inst.aggdf_buy, inst.aggdf_sell)
        cache.update(inst, n, lo, hi)

        arrs = [getattr(inst, key)[side][:n, lo:hi + 1] for _, key, side, _ in COMPONENT_SPECS]
        assert (cache.lo, cache.hi) == (inst.base_ltp + lo, inst.base_ltp + hi)
        assert np.array_equal(cache.heat[:n], _combined_codes(*arrs))
    assert inst.HEIGHT > 40 and cache.hi - cache.lo > 40  # both growth paths ran


def test_zone_cache_matches_a_brute_force_scan_of_todays_rows():
    import numpy as np
    from StockAnalyser import Delta_analysis
    from live.delta_graph import _ZoneCache, _combined_codes, COMPONENT_SPECS, LIME, BROWN
    from live.multiday import start_day
    from tests.test_multiday import _tick

    rng = np.random.default_rng(0)
    inst, z = Delta_analysis(), _ZoneCache()

    def day(n, drift):  # cumulative volume restarts each day
        ltps = 500 + np.cumsum(rng.normal(drift, 2, n))
        return [_tick(int(v), float(p), bool(rng.integers(2)))
                for v, p in zip(np.cumsum(rng.integers(1, 50, n)), ltps)]

    start_day(inst, "2026-11-04")
    for t in day(150, 0):
        inst.parse(t)
    start_day(inst, "2026-11-05")  # today: the zone lines start here
    today = inst.curr_time_idx
    for i, t in enumerate(day(150, 0)):
        inst.parse(t)
        if i % 13 == 0:
            z.update(inst)
    z.update(inst)

    n = inst.curr_time_idx
    codes = _combined_codes(*[getattr(inst, k)[s][today:n] for _, k, s, _ in COMPONENT_SPECS])
    prices = inst.base_ltp + np.arange(codes.shape[1])
    lime = [prices[r == LIME].min() if (r == LIME).any() else np.nan for r in codes]
    brown = [prices[r == BROWN].max() if (r == BROWN).any() else np.nan for r in codes]
    assert len(z.lime) == n - today > 0
    assert np.array_equal(z.lime, lime, equal_nan=True)
    assert np.array_equal(z.brown, brown, equal_nan=True)
    assert np.isfinite(z.lime).any() and np.isfinite(z.brown).any()  # both colours occur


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
