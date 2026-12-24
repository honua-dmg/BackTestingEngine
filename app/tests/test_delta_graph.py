import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))


# Qt windows made by tests stay referenced for the whole run: when Python
# collects a shown window while Qt still holds it, a later test segfaults.
_ALIVE = []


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


def test_scale_rows():
    import warnings
    import numpy as np
    from live.delta_graph import _scale_rows
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        out = _scale_rows(np.array([[0., 1., 4.], [0., 0., 0.]]))
    assert out.dtype == np.uint8
    assert out.tolist() == [[0, 63, 255], [0, 0, 0]]            # linear share of the row's max


def test_smooth_prices_is_a_centred_mean_over_price():
    import numpy as np
    from live.delta_graph import _smooth_prices
    out = _smooth_prices(np.array([[0., 0., 9., 0., 0.]]), 3)
    assert np.allclose(out, [[0, 3, 3, 3, 0]])                  # zeros beyond the edges
    assert np.allclose(_smooth_prices(np.array([[1., 2.]]), 1), [[1, 2]])


def test_second_peak_is_a_separate_cluster():
    import numpy as np
    from live.delta_graph import _second_peak
    vol = np.zeros((4, 60))
    vol[0, [20, 21, 45]] = 100, 95, 85      # 21 is the max's neighbour, not a cluster
    vol[1, [20, 45, 55]] = 92, 100, 50      # the clusters swapped rank
    vol[2, 20] = 100                        # only one cluster; row 3 has no volume
    col, frac = _second_peak(vol)
    assert list(col[:2]) == [45, 20]
    assert np.allclose(frac, [0.85, 0.92, 0, 0])


def test_second_lines_follow_their_levels():
    import numpy as np
    import pyqtgraph as pg
    from live.delta_graph import variant_window
    pg.mkQApp()
    inst = _parsed(_volume_ticks())
    vw = variant_window({"Today only": lambda: inst}, title="Volume", volume=True)
    _ALIVE.append(vw)
    for side in ("Total", "Buy", "Sell"):
        vw["side_combo"].setCurrentText(side)
        c = vw["caches"][id(inst)]
        assert [level for level, _ in vw["second_lines"]] == [0.8, 0.9]
        for level, line in vw["second_lines"]:
            shown = ~np.isnan(line.yData)
            assert np.array_equal(shown, c.second_frac >= level)
            assert np.array_equal(line.yData[shown], c.second_price[shown])


def _volume_ticks(seed=3):
    # random walk that breaks out up, then far down: price range widens both ways
    import numpy as np
    from tests.test_multiday import _tick
    rng = np.random.default_rng(seed)
    ltps = 500 + np.concatenate([np.cumsum(rng.normal(0.5, 2, 120)), np.cumsum(rng.normal(-1.5, 2, 120)) + 60])
    vols = np.cumsum(rng.integers(1, 50, ltps.size))
    return [_tick(int(v), float(p), bool(rng.integers(2))) for v, p in zip(vols, ltps)]


def _folded_instance(monkeypatch):
    import StockAnalyser
    from StockAnalyser import Delta_analysis
    monkeypatch.setattr(StockAnalyser, "INITIAL_HEIGHT", 40)  # force row growth
    inst = Delta_analysis()
    inst.add_aggdf([490, 495, 500], [10, 0, 30], [0, 20, 5])  # folded history, like a lookback
    return inst


def _expected_volume(inst, n, lo, hi, side):
    """Rows 0..n-1 of the side's volume over price columns lo..hi, built directly:
    history (aggdf minus every parsed tick) plus a cumulative sum of the ticks."""
    import numpy as np
    cols = hi - lo + 1
    keep = {'buy': (1,), 'sell': (2,), 'total': (1, 2)}[side]
    agg = sum({1: inst.aggdf_buy, 2: inst.aggdf_sell}[k] for k in keep)[lo:hi + 1].astype(float)
    m = inst.curr_time_idx
    ticks = np.zeros((m, cols))
    for i in range(m):
        ticks[i, int(inst.ltpdf[i, 0]) - inst.base_ltp - lo] = sum(inst.ltpdf[i, k] for k in keep)
    history = agg - ticks.sum(0)
    return history + np.cumsum(ticks, axis=0)[:n]


def test_volume_cache_matches_direct_profiles(monkeypatch):
    import numpy as np
    from live.align_signals import zone_edges
    from live.delta_graph import (_VolumeCache, _scale_rows, _smooth_prices, _active_price_bounds,
                                  _combined_codes, COMPONENT_SPECS)
    ticks = _volume_ticks()
    for side in ('total', 'buy', 'sell'):
        inst, cache = _folded_instance(monkeypatch), _VolumeCache(side)
        for start in range(0, len(ticks), 17):  # render every 17 ticks, like a timer
            for t in ticks[start:start + 17]:
                inst.parse(t)
            n = inst.curr_time_idx
            lo, hi = _active_price_bounds(inst.aggdf_buy, inst.aggdf_sell)
            cache.update(inst, n, lo, hi)

            vol = _expected_volume(inst, n, lo, hi, side)
            assert (cache.lo, cache.hi) == (inst.base_ltp + lo, inst.base_ltp + hi)
            assert np.array_equal(cache.img[:n], _scale_rows(_smooth_prices(vol)))
            assert np.allclose(cache.running, vol[-1])
            smooth = _smooth_prices(vol)
            exp_max = [r.argmax() + cache.lo if r.any() else np.nan for r in smooth]
            assert np.array_equal(cache.max_price, exp_max, equal_nan=True)
            arrs = [getattr(inst, key)[s][:n, lo:hi + 1] for _, key, s, _ in COMPONENT_SPECS]
            exp_lime, exp_brown = zone_edges(_combined_codes(*arrs), inst.base_ltp + lo)
            assert np.array_equal(cache.lime_lo, exp_lime, equal_nan=True)
            assert np.array_equal(cache.brown_hi, exp_brown, equal_nan=True)
        assert inst.HEIGHT > 40 and cache.hi - cache.lo > 40  # both growth paths ran
        assert vol[0].sum() > 0  # row 0 already carries the folded history


def test_volume_cache_fresh_equals_incremental(monkeypatch):
    import numpy as np
    from live.delta_graph import _VolumeCache, _active_price_bounds
    inst, inc = _folded_instance(monkeypatch), _VolumeCache('buy')
    ticks = _volume_ticks()
    for start in range(0, len(ticks), 17):
        for t in ticks[start:start + 17]:
            inst.parse(t)
        inc.update(inst, inst.curr_time_idx, *_active_price_bounds(inst.aggdf_buy, inst.aggdf_sell))
    fresh, n = _VolumeCache('buy'), inst.curr_time_idx   # e.g. side switched late in the day
    fresh.update(inst, n, *_active_price_bounds(inst.aggdf_buy, inst.aggdf_sell))
    assert (fresh.lo, fresh.hi) == (inc.lo, inc.hi)
    assert np.array_equal(fresh.img[:n], inc.img[:n]) and np.allclose(fresh.running, inc.running)
    assert np.array_equal(fresh.lime_lo, inc.lime_lo, equal_nan=True)
    assert np.allclose(fresh.second_frac, inc.second_frac)
    shown = fresh.second_frac > 0             # prices survive the range widening
    assert np.array_equal(fresh.second_price[shown], inc.second_price[shown])


def _parsed(ticks):
    from StockAnalyser import Delta_analysis
    inst = Delta_analysis()
    for t in ticks:
        inst.parse(t)
    return inst


def test_volume_window_loading_and_switch():
    import numpy as np
    import pyqtgraph as pg
    from live.delta_graph import variant_window
    pg.mkQApp()
    inst = _parsed(_volume_ticks())
    vw = variant_window({"Today only": lambda: inst, "Lookback A": lambda: None}, title="Volume", volume=True)
    _ALIVE.append(vw)
    assert vw["combo"].currentText() == "Lookback A"          # still loading
    assert "loading" in vw["p_combined"].titleLabel.text
    vw["combo"].setCurrentText("Today only")
    assert vw["img"].image is not None and "Volume (total)" in vw["p_combined"].titleLabel.text
    before = vw["img"].image.copy()
    vw["side_combo"].setCurrentText("Buy")
    assert vw["side"] == "buy" and not np.array_equal(vw["img"].image, before)
    cache = vw["caches"][id(inst)]
    assert np.array_equal(vw["max_line"].yData, cache.max_price, equal_nan=True)   # line follows the side
    assert len(vw["caches"]) == 1                              # only the side on screen is kept


def test_volume_edge_lines_break_where_colour_missing():
    import numpy as np
    import pyqtgraph as pg
    from live.delta_graph import variant_window
    pg.mkQApp()
    inst = _parsed(_volume_ticks()[:40])                      # first row: one price, no lime/brown
    vw = variant_window({"Today only": lambda: inst}, title="Volume", volume=True)
    _ALIVE.append(vw)
    for key in ("lime_line", "brown_line"):
        assert vw[key].opts["connect"] == "finite"
        _, ys = vw[key].getData()
        assert np.isnan(ys).any() and not (ys == 0).any()


def test_lookback_dropdowns_are_linked():
    import pyqtgraph as pg
    from live.delta_graph import _lookback_windows
    pg.mkQApp()
    ticks = _volume_ticks()
    insts = {k: _parsed(ticks[:n]) for k, n in (("Today only", 60), ("Lookback A", 120), ("Lookback B", 240))}
    state_w, vol_w = _lookback_windows({k: (lambda i=i: i) for k, i in insts.items()})
    _ALIVE.extend([state_w, vol_w])
    state_w["combo"].setCurrentText("Lookback B")
    assert vol_w["combo"].currentText() == "Lookback B"
    assert "Lookback B Volume" in vol_w["p_combined"].titleLabel.text
    vol_w["combo"].setCurrentText("Today only")
    assert state_w["combo"].currentText() == "Today only"
    assert "Today only State" in state_w["p_combined"].titleLabel.text


def test_volume_edges_chunked_and_kept_across_a_side_switch(monkeypatch):
    import numpy as np
    import live.align_signals as al
    import live.delta_graph as dg
    calls = []
    real = al.zone_edges
    monkeypatch.setattr(al, "zone_edges", lambda codes, base: (calls.append(len(codes)), real(codes, base))[1])
    monkeypatch.setattr(dg, "_VOLUME_CHUNK", 50)
    inst = _parsed(_volume_ticks())
    n = inst.curr_time_idx
    old = dg._VolumeCache('total')
    old.update(inst, n, *dg._active_price_bounds(inst.aggdf_buy, inst.aggdf_sell))
    assert max(calls) <= 50 and sum(calls) == n               # edges built chunk by chunk
    calls.clear()
    new = dg._VolumeCache('buy', edges_from=old)              # side switch: edges don't depend on side
    new.update(inst, n, *dg._active_price_bounds(inst.aggdf_buy, inst.aggdf_sell))
    assert calls == []
    assert np.array_equal(new.lime_lo, old.lime_lo, equal_nan=True)


def test_failed_volume_update_is_rebuilt_next_frame(monkeypatch):
    import numpy as np
    import pyqtgraph as pg
    import pytest
    import live.delta_graph as dg
    pg.mkQApp()
    inst = _parsed(_volume_ticks())
    w = dg.build_volume_window()
    _ALIVE.append(w)
    monkeypatch.setattr(dg, "_VOLUME_CHUNK", 50)
    real, calls = dg._smooth_prices, {"n": 0}
    def flaky(vol, *a):                       # fail on the 2nd chunk, after running has moved
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("mid-update")
        return real(vol, *a)
    monkeypatch.setattr(dg, "_smooth_prices", flaky)
    with pytest.raises(RuntimeError):
        dg.render_volume(inst, w)
    dg.render_volume(inst, w)
    fresh = dg._VolumeCache('total')
    fresh.update(inst, inst.curr_time_idx, *dg._active_price_bounds(inst.aggdf_buy, inst.aggdf_sell))
    assert np.array_equal(w["img"].image, fresh.img[:inst.curr_time_idx])


def test_lookback_state_window_has_no_volume_bars():
    import pyqtgraph as pg
    from live.delta_graph import build_windows, variant_window
    pg.mkQApp()
    inst = _parsed(_volume_ticks())
    lw = variant_window({"Today only": lambda: inst, "Lookback A": lambda: inst})
    assert lw["vol_buy"] is None and lw["vol_sell"] is None    # drew without them
    assert "Lookback A State" in lw["p_combined"].titleLabel.text
    daily = build_windows()
    _ALIVE.extend([lw, daily])
    assert daily["vol_buy"] is not None                        # daily window keeps its bars
