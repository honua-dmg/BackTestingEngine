"""
Delta analysis visualisation, shared by the live pipeline and the notebook.

build_windows() constructs the Qt scene; render() computes one frame's worth of
data and pushes it into that scene. delta_graph() drives render() on a timer for
the live feed; show_static() calls it once over an already-parsed history.
"""
import time
import numpy as np
import pyqtgraph as pg
from pyqtgraph.Qt import QtCore, QtWidgets
QRectF = QtCore.QRectF

# Trailing window (in ticks) for the rolling mode of the bias ribbon.
BIAS_WINDOW = 200
# |bias| in pos% points at which the ribbon reaches full opacity. Deliberately
# small: cumulative bias on real data sits within a few points of zero.
BIAS_ALPHA_SCALE = 5.0
# Height in pixels of the bias ribbon strip under the combined plot.
RIBBON_HEIGHT_PX = 34
# Height in pixels of the per-tick volume bars under the ribbon.
VOLUME_HEIGHT_PX = 110
# Refresh interval of the lookback window. Slower than the daily one: a wide
# lookback redraws ~4k price levels per tick on the Qt thread, which would
# otherwise stall the daily graph.
MULTIDAY_REFRESH_MS = 2000

# (label, arr_key, side, heatmap_bit_code)
COMPONENT_SPECS = [
    ("hl_buy",  'highLow', 'buy',  8),
    ("lh_buy",  'lowHigh', 'buy',  4),
    ("hl_sell", 'highLow', 'sell', 2),
    ("lh_sell", 'lowHigh', 'sell', 1),
]


def _active_price_bounds(aggdf_buy, aggdf_sell):
    active = np.where((aggdf_buy > 0) | (aggdf_sell > 0))[0]
    if active.size == 0:
        return 0, max(0, len(aggdf_buy) - 1)
    pad = 10
    lo = max(0, int(active[0]) - pad)
    hi = min(len(aggdf_buy) - 1, int(active[-1]) + pad)
    return lo, hi


def _fit_rows(img):
    """
    Keep every k-th row so the image stays under Qt's 32767px limit. Past it,
    pyqtgraph forces autoDownsample, which averages our uint8 category codes
    into floats (meaningless colours, and a "levels argument is required" crash).
    Rows are ticks and every image gets a setRect, so the axes are unaffected.
    """
    k = -(-img.shape[0] // 32767)
    return img[::k] if k > 1 else img


def _make_component_map(arr, true_code):
    out = np.zeros_like(arr, dtype=np.uint8)
    valid = ~np.isnan(arr)
    out[valid] = np.where(arr[valid] >= 0, true_code, 0).astype(np.uint8)
    out[~valid] = 16
    return out


def _pos_pct(arr, window=None):
    """
    Per-row % of valid cells that are >=0. window=None accumulates from tick 0
    (matching the *_pos% fields in mark stats); an int window counts only the
    last `window` ticks, so the result tracks regime changes instead of
    flattening out as the session grows.
    """
    return _pct_from_counts(*_row_counts(arr), window=window)


def _row_counts(arr):
    """Per-row (valid cells, cells >= 0)."""
    valid = ~np.isnan(arr)
    return valid.sum(axis=1).astype(float), (valid & (arr >= 0)).sum(axis=1).astype(float)


def _pct_from_counts(n_valid, n_pos, window=None):
    # ponytail: same math as backtest.export_mark_stats.cumulative_pos_neg_pct,
    # duplicated because importing that module pulls in config/S3 credentials.
    cum_valid = np.cumsum(n_valid)
    cum_pos = np.cumsum(n_pos)
    if window:
        # Subtract the prefix that has fallen out of the trailing window.
        pad = np.zeros(window)
        cum_valid = cum_valid - np.concatenate([pad, cum_valid])[:cum_valid.size]
        cum_pos = cum_pos - np.concatenate([pad, cum_pos])[:cum_pos.size]
    pct = np.full(cum_valid.shape, np.nan)
    has_data = cum_valid > 0
    pct[has_data] = 100.0 * cum_pos[has_data] / cum_valid[has_data]
    return pct


def _bias_ribbon_rgba(bias):
    """
    (N,2,4) image for the bias ribbon: red where buy-vs-sell pos% bias is
    negative, green where positive, alpha scaled by magnitude. NaN -> clear.

    The image is two identical rows deep because pyqtgraph (0.13.7) silently
    draws nothing for an ImageItem one row tall, whatever rect it is given.
    """
    rgba = np.zeros((bias.size, 1, 4), dtype=np.ubyte)
    fin = np.isfinite(bias)
    rgba[fin & (bias < 0), 0, :3] = (200, 0, 0)
    rgba[fin & (bias >= 0), 0, :3] = (0, 150, 0)
    strength = np.clip(np.abs(np.nan_to_num(bias)) / BIAS_ALPHA_SCALE, 0.0, 1.0)
    rgba[fin, 0, 3] = (160 + 95 * strength[fin]).astype(np.ubyte)
    return np.repeat(rgba, 2, axis=1)


def _active_bounds_series(arr, min_idx, base_ltp):
    """Per-row min/max active LTP lines for a component array."""
    price_axis = base_ltp + np.arange(min_idx, min_idx + arr.shape[1], dtype=float)
    active = (~np.isnan(arr)) & (arr >= 0)

    min_series = np.full(arr.shape[0], np.nan, dtype=float)
    max_series = np.full(arr.shape[0], np.nan, dtype=float)

    valid_rows = np.any(active, axis=1)
    if np.any(valid_rows):
        per_row_prices = np.where(active, price_axis[np.newaxis, :], np.nan)
        min_series[valid_rows] = np.nanmin(per_row_prices[valid_rows], axis=1)
        max_series[valid_rows] = np.nanmax(per_row_prices[valid_rows], axis=1)

    return min_series, max_series


BASE_LUT = np.array([
    [255,   0,   0, 170],   # 0  Red
    [  0, 114, 178, 170],   # 1  Blue
    [230, 159,   0, 170],   # 2  Orange
    [ 86, 180, 233, 170],   # 3  Sky Blue
    [  0, 158, 115, 170],   # 4  Bluish Green
    [204, 121, 167, 170],   # 5  Purple
    [240, 228,  66, 170],   # 6  Yellow
    [  0,   0, 128, 170],   # 7  Navy
    [255, 105, 180, 170],   # 8  Pink
    [ 27,  94,  32, 170],   # 9  Dark Green
    [139,  69,  19, 170],   # 10 Brown
    [128,   0,   0, 170],   # 11 Maroon
    [  0, 128, 128, 170],   # 12 Teal
    [245, 245, 245, 170],   # 13 Off-White
    [119, 119, 119, 170],   # 14 Gray
    [ 57, 255,  20, 170],   # 15 Neon Green
    [  0,   0,   0,   0],   # 16 Transparent
], dtype=np.ubyte)

FULL_LUT = np.zeros((256, 4), dtype=np.ubyte)
FULL_LUT[:17] = BASE_LUT


def _build_detail_windows(win_components, win_stats, win_pct, p_combined):
    """Component, stats and pos% windows: everything but the combined plot."""
    comp_plots, comp_imgs, comp_ltps = [], [], []
    stat_plots, signal_plots = [], []
    min_lines, max_lines = [], []

    for i, (label, arr_key, side, code) in enumerate(COMPONENT_SPECS):
        row, col = divmod(i, 2)

        p = win_components.addPlot(row=row, col=col, title=f"{label} (0/{code}/T)")
        p.showGrid(x=True, y=True, alpha=0.15)
        p.setLabel("left", "LTP")
        p.setLabel("bottom", "Tick Index")
        img = pg.ImageItem()
        img.setLookupTable(FULL_LUT)
        p.addItem(img)
        ltp_c = p.plot([], [], pen=pg.mkPen(color=(0, 0, 255), width=2))
        comp_plots.append(p)
        comp_imgs.append(img)
        comp_ltps.append(ltp_c)

        # Min/max active LH/HL boundary lines (previously notebook-only).
        min_lines.append(p.plot([], [], pen=pg.mkPen(color=(128, 0, 128), width=4.0), name="Min LH/HL"))
        max_lines.append(p.plot([], [], pen=pg.mkPen(color=(0, 0, 0), width=4.0), name="Max LH/HL"))

        sp = win_stats.addPlot(row=row * 2, col=col, title=f"{label} Max/Mean/Min")
        sp.showGrid(x=True, y=True, alpha=0.15)
        sp.setLabel("left", "Value")
        sp.setLabel("bottom", "Tick Index")
        sp_max   = sp.plot([], [], pen=pg.mkPen(color=(0, 0, 255),  width=2), name="Max")
        sp_mean  = sp.plot([], [], pen=pg.mkPen(color=(0, 200, 0),   width=2), name="Mean")
        sp_min   = sp.plot([], [], pen=pg.mkPen(color=(255, 200, 0), width=2), name="Min")
        stat_plots.append((sp, sp_max, sp_mean, sp_min))

        sp_cnt = win_stats.addPlot(row=row * 2 + 1, col=col, title=f"{label} Cnt>0")
        sp_cnt.showGrid(x=True, y=True, alpha=0.15)
        sp_cnt.setLabel("left", "Count")
        sp_cnt.setLabel("bottom", "Tick Index")
        sp_cnt.setXLink(sp)
        cnt_line = sp_cnt.plot([], [], pen=pg.mkPen(color=(200, 0, 200), width=2), name="Cnt>0")
        signal_plots.append((sp_cnt, cnt_line))

    # Cumulative pos% differentials: buy-vs-sell bias, and HL-vs-LH skew per side.
    p_bias = win_pct.addPlot(row=0, col=0, title="(hl_buy+lh_buy) - (hl_sell+lh_sell) pos%")
    p_bias.showGrid(x=True, y=True, alpha=0.15)
    p_bias.setLabel("left", "pos% diff")
    p_bias.setLabel("bottom", "Tick Index")
    p_bias.setXLink(p_combined)
    p_bias.addLine(y=0, pen=pg.mkPen(color=(150, 150, 150), width=1, style=QtCore.Qt.PenStyle.DashLine))
    bias_line = p_bias.plot([], [], pen=pg.mkPen(color=(0, 0, 255), width=2), name="buy - sell")

    p_skew = win_pct.addPlot(row=1, col=0, title="hl - lh pos% (per side)")
    p_skew.showGrid(x=True, y=True, alpha=0.15)
    p_skew.setLabel("left", "pos% diff")
    p_skew.setLabel("bottom", "Tick Index")
    p_skew.setXLink(p_bias)
    p_skew.addLine(y=0, pen=pg.mkPen(color=(150, 150, 150), width=1, style=QtCore.Qt.PenStyle.DashLine))
    skew_legend = p_skew.addLegend(offset=(10, 10))
    skew_buy_line  = p_skew.plot([], [], pen=pg.mkPen(color=(0, 150, 0), width=2), name="hl_buy - lh_buy")
    skew_sell_line = p_skew.plot([], [], pen=pg.mkPen(color=(150, 0, 0), width=2), name="hl_sell - lh_sell")

    master = comp_plots[0]
    for p in comp_plots[1:]:
        p.setXLink(master)
        p.setYLink(master)

    return (comp_plots, comp_imgs, comp_ltps, stat_plots, signal_plots, min_lines, max_lines,
            bias_line, skew_buy_line, skew_sell_line, skew_legend)


def build_windows(sync_ranges=False, combined_only=False, title="Combined", bias_rolling=None):
    """
    Build the four-window Qt scene and return handles to everything render()
    writes into. sync_ranges links pan/zoom across all windows (the notebook's
    behaviour); the live graph leaves it off and only links the component plots.

    combined_only builds just the combined window (the multi-day graph).
    bias_rolling lets a scene share another scene's rolling/cumulative toggle.
    """
    app = pg.mkQApp("Delta Analysis")

    win_combined = pg.GraphicsLayoutWidget(title=title)
    windows = [win_combined]
    if not combined_only:
        win_components = pg.GraphicsLayoutWidget(title="Components")
        win_stats      = pg.GraphicsLayoutWidget(title="Stats")
        win_pct        = pg.GraphicsLayoutWidget(title="Pos%")
        windows += [win_components, win_stats, win_pct]
    for w in windows:
        w.setBackground("white")

    p_combined = win_combined.addPlot(row=0, col=0, title=f"{title} State (0..15)")
    p_combined.showGrid(x=True, y=True, alpha=0.15)
    p_combined.setLabel("left", "LTP")
    p_combined.setLabel("bottom", "Tick Index")

    img_combined = pg.ImageItem()
    img_combined.setLookupTable(FULL_LUT)
    p_combined.addItem(img_combined)
    ltp_line_combined = p_combined.plot([], [], pen=pg.mkPen(color=(0, 0, 255), width=2))

    # Buy-vs-sell pos% bias, as its own strip under the price plot. It lives in
    # a separate plot rather than overlaid on p_combined because the heatmap is
    # itself red/green, leaving an overlaid ribbon nothing to contrast against.
    p_ribbon = win_combined.addPlot(row=1, col=0)
    p_ribbon.setMaximumHeight(RIBBON_HEIGHT_PX)
    p_ribbon.setXLink(p_combined)
    p_ribbon.setMouseEnabled(x=True, y=False)
    p_ribbon.hideAxis("left")
    # Both axes off: the strip is 100% ribbon, and p_combined already carries
    # the tick scale it is x-linked to.
    p_ribbon.hideAxis("bottom")
    p_ribbon.setYRange(0, 1, padding=0)
    p_ribbon.getViewBox().setBackgroundColor("w")
    img_bias = pg.ImageItem()
    p_ribbon.addItem(img_bias)

    # Per-tick traded volume from ltpdf: buy green, sell red. A tick is one or
    # the other, so the two step curves never overlap.
    p_volume = win_combined.addPlot(row=2, col=0)
    p_volume.setMaximumHeight(VOLUME_HEIGHT_PX)
    p_volume.setXLink(p_combined)
    p_volume.setLabel("left", "Vol")
    p_volume.showGrid(x=True, y=True, alpha=0.15)
    vol_buy = p_volume.plot([], [], stepMode="center", fillLevel=0, pen=None,
                            brush=pg.mkBrush(0, 150, 0, 200))
    vol_sell = p_volume.plot([], [], stepMode="center", fillLevel=0, pen=None,
                             brush=pg.mkBrush(200, 0, 0, 200))

    comp_plots, comp_imgs, comp_ltps = [], [], []
    stat_plots, signal_plots = [], []
    min_lines, max_lines = [], []
    bias_line = skew_buy_line = skew_sell_line = skew_legend = None

    if not combined_only:
        comp_plots, comp_imgs, comp_ltps, stat_plots, signal_plots, min_lines, max_lines, \
            bias_line, skew_buy_line, skew_sell_line, skew_legend = _build_detail_windows(
                win_components, win_stats, win_pct, p_combined)

    for w in windows:
        w.show()

    signal_visible = [True]
    bias_rolling = bias_rolling if bias_rolling is not None else [False]

    w = {
        "app": app,
        "windows": tuple(windows),
        "combined_only": combined_only,
        "p_combined": p_combined,
        "img_combined": img_combined,
        "ltp_line_combined": ltp_line_combined,
        "comp_plots": comp_plots,
        "comp_imgs": comp_imgs,
        "comp_ltps": comp_ltps,
        "stat_plots": stat_plots,
        "signal_plots": signal_plots,
        "min_lines": min_lines,
        "max_lines": max_lines,
        "signal_visible": signal_visible,
        "img_bias": img_bias,
        "p_ribbon": p_ribbon,
        "bias_rolling": bias_rolling,
        "bias_line": bias_line,
        "skew_buy_line": skew_buy_line,
        "skew_sell_line": skew_sell_line,
        "skew_legend": skew_legend,
        "vol_buy": vol_buy,
        "vol_sell": vol_sell,
        "caches": {},  # id(instance) -> _RowCache
    }

    if not combined_only:
        _add_buttons(w)

    if sync_ranges:
        _link_all_ranges(w)

    return w


def _add_buttons(w):
    signal_plots, signal_visible, bias_rolling = w["signal_plots"], w["signal_visible"], w["bias_rolling"]

    toggle_btn = QtWidgets.QPushButton("Hide Cnt")
    toggle_btn.setCheckable(True)

    def _toggle_signals(checked):
        visible = not checked
        signal_visible[0] = visible
        toggle_btn.setText("Show Cnt" if checked else "Hide Cnt")
        for sp_cnt, _ in signal_plots:
            sp_cnt.setVisible(visible)

    toggle_btn.toggled.connect(_toggle_signals)
    toggle_btn.setFixedWidth(120)
    toggle_btn.show()

    bias_btn = QtWidgets.QPushButton("Bias: cumulative")
    bias_btn.setCheckable(True)

    def _toggle_bias(checked):
        bias_rolling[0] = checked
        bias_btn.setText(f"Bias: rolling {BIAS_WINDOW}" if checked else "Bias: cumulative")

    bias_btn.toggled.connect(_toggle_bias)
    bias_btn.setFixedWidth(160)
    bias_btn.show()

    # held so Qt doesn't garbage-collect the buttons and their connections
    w["toggle_btn"] = toggle_btn
    w["bias_btn"] = bias_btn


def _link_all_ranges(w):
    """Pan/zoom one plot, move them all. Guarded against the feedback loop."""
    all_plots = [w["p_combined"]] + w["comp_plots"]
    guard = {"busy": False}

    def _sync(src_vb, ranges):
        if guard["busy"]:
            return
        guard["busy"] = True
        try:
            (x0, x1), (y0, y1) = ranges
            for p in all_plots:
                vb = p.getViewBox()
                if vb is src_vb:
                    continue
                vb.setXRange(x0, x1, padding=0)
                vb.setYRange(y0, y1, padding=0)
        finally:
            guard["busy"] = False

    for p in all_plots:
        p.getViewBox().sigRangeChanged.connect(_sync)
    w["_range_sync"] = _sync  # keep the callback alive


def components(instance):
    rows_used = int(instance.curr_time_idx)
    if rows_used < 1:
        return

    min_idx, max_idx = _active_price_bounds(instance.aggdf_buy, instance.aggdf_sell)
    col_slice = slice(min_idx, max_idx + 1)

    lh_buy  = instance.lowHigh['buy'][:rows_used,  col_slice]
    hl_buy  = instance.highLow['buy'][:rows_used,  col_slice]
    lh_sell = instance.lowHigh['sell'][:rows_used, col_slice]
    hl_sell = instance.highLow['sell'][:rows_used, col_slice]

    return (lh_buy,hl_buy,lh_sell,hl_sell)

def _combined_codes(hl_buy, lh_buy, hl_sell, lh_sell):
    """0..15 state per cell (4*buy + sell, each lh + 2*hl), 16 where both sides are NaN."""
    valid_buy  = ~np.isnan(lh_buy)
    valid_sell = ~np.isnan(lh_sell)

    buy_code  = np.zeros_like(lh_buy,  dtype=np.uint8)
    sell_code = np.zeros_like(lh_sell, dtype=np.uint8)
    buy_code[valid_buy]   = (lh_buy[valid_buy]   >= 0).astype(np.uint8) + 2 * (hl_buy[valid_buy]   >= 0).astype(np.uint8)
    sell_code[valid_sell] = (lh_sell[valid_sell] >= 0).astype(np.uint8) + 2 * (hl_sell[valid_sell] >= 0).astype(np.uint8)

    heatmap = sell_code + 4 * buy_code
    heatmap[~(valid_buy | valid_sell)] = 16
    return heatmap


SERIES = ("n_valid", "n_pos", "max", "mean", "min", "cnt", "lo_price", "hi_price")


class _RowCache:
    """
    Everything render() derives per row, for one instance in one scene.

    A heatmap row never changes after its tick, so each frame computes only the
    rows added since the last one, instead of the whole session (~280 ms on a
    20-day lookback). The active price range only widens (aggdf only grows),
    and a newly active price is NaN in every older row, so widening just pads
    the old rows with 16 (transparent) and leaves their stats untouched.
    """

    def __init__(self, detail):
        self.detail = detail      # also keep the 4 component maps + row stats
        self.rows = 0
        self.lo = self.hi = None  # prices of the first/last cached column
        self.heat = None          # (capacity, width) uint8 combined codes
        self.comp = []            # 4 x (capacity, width) uint8 component codes
        # per-row series, per component in COMPONENT_SPECS order
        self.series = {k: [np.zeros(0) for _ in COMPONENT_SPECS] for k in SERIES}

    def _realloc(self, lo, hi, capacity):
        new = [np.full((capacity, hi - lo + 1), 16, dtype=np.uint8)
               for _ in range(5 if self.detail else 1)]
        if self.heat is not None:
            off = self.lo - lo
            for dst, src in zip(new, [self.heat] + self.comp):
                dst[:self.rows, off:off + src.shape[1]] = src[:self.rows]
        self.heat, self.comp = new[0], new[1:]
        self.lo, self.hi = lo, hi

    def update(self, inst, rows_used, min_idx, max_idx):
        lo, hi = inst.base_ltp + min_idx, inst.base_ltp + max_idx
        if self.heat is None:
            self._realloc(lo, hi, max(rows_used, inst.HEIGHT))
        elif lo < self.lo or hi > self.hi or rows_used > self.heat.shape[0]:
            self._realloc(min(lo, self.lo), max(hi, self.hi),
                          max(rows_used, inst.HEIGHT, self.heat.shape[0]))
        s = self.rows
        if s >= rows_used:
            return
        first_col = self.lo - inst.base_ltp
        cols = slice(first_col, self.hi - inst.base_ltp + 1)
        arrs = [getattr(inst, key)[side][s:rows_used, cols] for _, key, side, _ in COMPONENT_SPECS]
        self.heat[s:rows_used] = _combined_codes(*arrs)

        for i, (arr, (_, _, _, code)) in enumerate(zip(arrs, COMPONENT_SPECS)):
            new = dict(zip(("n_valid", "n_pos"), _row_counts(arr)))
            if self.detail:
                self.comp[i][s:rows_used] = _make_component_map(arr, code)
                has = new["n_valid"] > 0
                for k, f in (("max", np.nanmax), ("mean", np.nanmean), ("min", np.nanmin)):
                    v = np.full(arr.shape[0], np.nan)
                    if has.any():
                        v[has] = f(arr[has], axis=1)
                    new[k] = v
                new["cnt"] = (arr > 0).sum(axis=1).astype(float)
                new["lo_price"], new["hi_price"] = _active_bounds_series(arr, first_col, inst.base_ltp)
            for k, v in new.items():
                self.series[k][i] = np.concatenate([self.series[k][i], v])
        self.rows = rows_used


def _render_component(w, i, c, rect, x_ltp, y_ltp, row_x, rows_used):
    """Component heatmap, boundary lines and stats plots for one signal."""
    w["comp_imgs"][i].setImage(_fit_rows(c.comp[i][:rows_used]), autoLevels=False)
    w["comp_imgs"][i].setRect(rect)
    w["comp_ltps"][i].setData(x_ltp, y_ltp)

    # Min/max active LH/HL boundary lines on the component plot.
    min_series, max_series = c.series["lo_price"][i], c.series["hi_price"][i]
    fin_min, fin_max = np.isfinite(min_series), np.isfinite(max_series)
    w["min_lines"][i].setData(row_x[fin_min], min_series[fin_min])
    w["max_lines"][i].setData(row_x[fin_max], max_series[fin_max])

    has_data = c.series["n_valid"][i] > 0
    if has_data.any():
        xv = row_x[has_data]
        _, sp_max, sp_mean, sp_min = w["stat_plots"][i]
        sp_max.setData(xv,  c.series["max"][i][has_data])
        sp_mean.setData(xv, c.series["mean"][i][has_data])
        sp_min.setData(xv,  c.series["min"][i][has_data])

        if w["signal_visible"][0]:
            _, cnt_line = w["signal_plots"][i]
            cnt_line.setData(xv, c.series["cnt"][i][has_data])


def render(instance, w):
    """Compute one frame from instance's current state and push it into the scene."""
    rows_used = int(instance.curr_time_idx)
    if rows_used < 1:
        return

    min_idx, max_idx = _active_price_bounds(instance.aggdf_buy, instance.aggdf_sell)
    # One cache per instance: the lookback window switches instances.
    c = w["caches"].setdefault(id(instance), _RowCache(detail=not w["combined_only"]))
    c.update(instance, rows_used, min_idx, max_idx)

    min_ltp, max_ltp = float(c.lo), float(c.hi)
    rect = QRectF(0, min_ltp, rows_used, max(1.0, max_ltp - min_ltp + 1.0))

    w["img_combined"].setImage(_fit_rows(c.heat[:rows_used]), autoLevels=False)
    w["img_combined"].setRect(rect)

    ltp_vals  = instance.ltpdf[:rows_used, 0].astype(float)
    valid_ltp = np.isfinite(ltp_vals) & (ltp_vals != 0)
    row_x = np.arange(rows_used, dtype=float)
    x_ltp = row_x[valid_ltp]
    y_ltp = ltp_vals[valid_ltp]
    w["ltp_line_combined"].setData(x_ltp, y_ltp)
    w["p_combined"].setYRange(min_ltp, max_ltp, padding=0)

    # Tick i spans [i, i+1], matching the heatmap's rect.
    edges = np.arange(rows_used + 1, dtype=float)
    w["vol_buy"].setData(edges, instance.ltpdf[:rows_used, 1].astype(float))
    w["vol_sell"].setData(edges, instance.ltpdf[:rows_used, 2].astype(float))

    if not w["combined_only"]:
        for i in range(len(COMPONENT_SPECS)):
            _render_component(w, i, c, rect, x_ltp, y_ltp, row_x, rows_used)

    # Cumulative pos% differentials, in COMPONENT_SPECS order: hl_buy, lh_buy, hl_sell, lh_sell.
    counts = list(zip(c.series["n_valid"], c.series["n_pos"]))
    pct_hl_buy, pct_lh_buy, pct_hl_sell, pct_lh_sell = (_pct_from_counts(nv, npos) for nv, npos in counts)
    bias = (pct_hl_buy + pct_lh_buy) - (pct_hl_sell + pct_lh_sell)
    skew_buy  = pct_hl_buy  - pct_lh_buy
    skew_sell = pct_hl_sell - pct_lh_sell
    for key, series in (("bias_line", bias),
                        ("skew_buy_line", skew_buy),
                        ("skew_sell_line", skew_sell)):
        if w[key] is None:
            continue
        fin = np.isfinite(series)
        w[key].setData(row_x[fin], series[fin])

    # Ribbon along the bottom of the price plot: sign and strength of the bias.
    if w["bias_rolling"][0]:
        roll = [_pct_from_counts(nv, npos, window=BIAS_WINDOW) for nv, npos in counts]
        ribbon_bias = (roll[0] + roll[1]) - (roll[2] + roll[3])
    else:
        ribbon_bias = bias
    w["img_bias"].setImage(_fit_rows(_bias_ribbon_rgba(ribbon_bias)), autoLevels=False)
    w["img_bias"].setRect(QRectF(0, 0, rows_used, 1))


def delta_graph(instance, multiday=None):
    """
    Launch the live 4-window PyQtGraph visualization.
    Blocks on app.exec() — must be called from the main thread.

    multiday: {label: live.multiday.MultiDayFeed}. Opens one more combined
    window with a dropdown picking which lookback (or today) it draws.
    """
    while instance.curr_time_idx == 0:
        time.sleep(0.05)

    w = build_windows()
    timer = pg.QtCore.QTimer()
    timer.timeout.connect(lambda: render(instance, w))
    timer.start(50)

    if multiday:
        variants = {"Today only": lambda: instance}
        # A feed's instance is None until its history is folded in.
        variants.update({label: (lambda f=feed: f.instance) for label, feed in multiday.items()})
        vw = variant_window(variants, w["bias_rolling"])
        vtimer = pg.QtCore.QTimer()
        vtimer.timeout.connect(vw["draw"])
        vtimer.start(MULTIDAY_REFRESH_MS)
        vw["timer"] = vtimer
        w["multiday"] = vw  # keep the scene and its timer referenced, or Qt drops them

    w["app"].exec()


def variant_window(variants, bias_rolling, title="Lookback"):
    """
    One combined window plus a dropdown choosing which instance it draws, so
    only one variant pays the render cost at a time. variants: {label: callable
    returning the instance, or None while it is still loading}. Defaults to the
    second entry (the first lookback), since the daily scene already shows today.
    """
    w = build_windows(combined_only=True, title=title, bias_rolling=bias_rolling)
    combo = QtWidgets.QComboBox()
    combo.addItems(list(variants))
    combo.setCurrentIndex(min(1, len(variants) - 1))

    def draw():
        label = combo.currentText()
        inst = variants[label]()
        if inst is None or inst.curr_time_idx == 0:
            w["p_combined"].setTitle(f"{label} (loading history...)")
            return
        w["p_combined"].setTitle(f"{label} State (0..15)")
        render(inst, w)

    combo.currentTextChanged.connect(lambda _: draw())

    # Dropdown sits above the graph in one top-level window.
    box = QtWidgets.QWidget()
    box.setWindowTitle(title)
    layout = QtWidgets.QVBoxLayout(box)
    layout.addWidget(combo)
    layout.addWidget(w["windows"][0])
    box.resize(1400, 800)
    box.show()

    w.update(combo=combo, box=box, draw=draw)
    draw()
    return w


def show_static(instance, others=None):
    """
    Render an already-parsed instance once and block on the Qt loop.
    Same scene as the live graph; no polling. others: {label: instance} shown
    in one more combined window with a dropdown (the notebook's lookbacks).
    """
    w = build_windows(sync_ranges=True)
    render(instance, w)
    if others:
        variants = {"Today only": lambda: instance}
        variants.update({label: (lambda i=inst: i) for label, inst in others.items()})
        w["others"] = variant_window(variants, w["bias_rolling"])
    w["app"].exec()
