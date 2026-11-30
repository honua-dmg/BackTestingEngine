import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))


def test_delta_graph_importable():
    import live.delta_graph  # noqa: F401


def test_delta_graph_exposes_function():
    from live import delta_graph
    assert callable(delta_graph.delta_graph)


def test_pos_pct_matches_mark_stats_semantics():
    import numpy as np
    from live.delta_graph import _pos_pct

    arr = np.array([
        [1.0, -1.0, np.nan],
        [0.0,  2.0, -3.0],
    ])
    # tick 0: 1 of 2 valid cells >= 0 -> 50%
    # tick 1: 3 of 5 cumulative valid cells >= 0 -> 60%
    assert np.allclose(_pos_pct(arr), [50.0, 60.0])
    assert np.all(np.isnan(_pos_pct(np.full((2, 2), np.nan))))


def test_pos_pct_rolling_window_drops_the_prefix():
    import numpy as np
    from live.delta_graph import _pos_pct

    arr = np.array([
        [1.0,  2.0],    # all positive
        [1.0,  2.0],    # all positive
        [-1.0, -2.0],   # all negative
    ])
    # window=1 looks at the current tick only: 100, 100, 0
    assert np.allclose(_pos_pct(arr, window=1), [100.0, 100.0, 0.0])
    # window=2 over ticks 1..2: 2 of 4 valid cells >= 0 -> 50%
    assert np.allclose(_pos_pct(arr, window=2), [100.0, 100.0, 50.0])
    # a window at least as long as the data equals the cumulative result
    assert np.allclose(_pos_pct(arr, window=3), _pos_pct(arr))


def test_bias_ribbon_rgba_colours_by_sign():
    import numpy as np
    from live.delta_graph import _bias_ribbon_rgba

    rgba = _bias_ribbon_rgba(np.array([-80.0, 80.0, np.nan]))
    assert tuple(rgba[0, 0, :3]) == (200, 0, 0)    # negative -> red
    assert tuple(rgba[1, 0, :3]) == (0, 150, 0)    # positive -> green
    assert rgba[2, 0, 3] == 0                      # NaN -> transparent
    assert rgba[0, 0, 3] == 255                    # |bias| past the scale -> opaque
    # pyqtgraph draws nothing for a 1-row ImageItem, so the ribbon is 2 rows deep
    assert rgba.shape == (3, 2, 4)
    assert np.array_equal(rgba[:, 0, :], rgba[:, 1, :])


def test_row_cache_matches_a_full_recompute_as_rows_and_prices_grow(monkeypatch):
    import numpy as np
    import StockAnalyser
    from StockAnalyser import Delta_analysis
    from live.delta_graph import (_RowCache, _active_price_bounds, _combined_codes,
                                  _make_component_map, _row_counts, COMPONENT_SPECS)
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
            nv, npos = _row_counts(arr)
            assert np.array_equal(cache.series["n_valid"][i], nv)
            assert np.array_equal(cache.series["n_pos"][i], npos)
    assert inst.HEIGHT > 40 and cache.hi - cache.lo > 40  # both growth paths ran
