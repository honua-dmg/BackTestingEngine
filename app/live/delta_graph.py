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

# Height in pixels of the per-tick volume bars under the combined plot.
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


def _fast(curve):
    """
    Draw a day-long line at screen resolution: auto downsampling keeps each
    pixel column's min and max ('peak', so spikes survive) instead of all ~8k
    points, and clip-to-view skips points outside the visible x range.
    """
    curve.setDownsampling(auto=True, method='peak')
    curve.setClipToView(True)
    return curve


def _make_component_map(arr, true_code):
    out = np.zeros_like(arr, dtype=np.uint8)
    valid = ~np.isnan(arr)
    out[valid] = np.where(arr[valid] >= 0, true_code, 0).astype(np.uint8)
    out[~valid] = 16
    return out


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
    [200, 255, 100, 170],   # 5  lime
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


def _build_detail_windows(win_components):
    """The four component heatmaps: everything but the combined plot."""
    comp_plots, comp_imgs, comp_ltps = [], [], []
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
        ltp_c = _fast(p.plot([], [], pen=pg.mkPen(color=(0, 0, 255), width=2)))
        comp_plots.append(p)
        comp_imgs.append(img)
        comp_ltps.append(ltp_c)

        # Min/max active LH/HL boundary lines (previously notebook-only).
        min_lines.append(_fast(p.plot([], [], pen=pg.mkPen(color=(128, 0, 128), width=4.0), name="Min LH/HL")))
        max_lines.append(_fast(p.plot([], [], pen=pg.mkPen(color=(0, 0, 0), width=4.0), name="Max LH/HL")))


    master = comp_plots[0]
    for p in comp_plots[1:]:
        p.setXLink(master)
        p.setYLink(master)

    return comp_plots, comp_imgs, comp_ltps, min_lines, max_lines


def build_windows(sync_ranges=False, combined_only=False, title="Combined"):
    """
    Build the two-window Qt scene and return handles to everything render()
    writes into. sync_ranges links pan/zoom across all windows (the notebook's
    behaviour); the live graph leaves it off and only links the component plots.

    combined_only builds just the combined window (the lookback graph).
    """
    app = pg.mkQApp("Delta Analysis")

    win_combined = pg.GraphicsLayoutWidget(title=title)
    windows = [win_combined]
    if not combined_only:
        win_components = pg.GraphicsLayoutWidget(title="Components")
        windows.append(win_components)
    for w in windows:
        w.setBackground("white")

    p_combined = win_combined.addPlot(row=0, col=0, title=f"{title} State (0..15)")
    p_combined.showGrid(x=True, y=True, alpha=0.15)
    p_combined.setLabel("left", "LTP")
    p_combined.setLabel("bottom", "Tick Index")

    img_combined = pg.ImageItem()
    img_combined.setLookupTable(FULL_LUT)
    p_combined.addItem(img_combined)
    ltp_line_combined = _fast(p_combined.plot([], [], pen=pg.mkPen(color=(0, 0, 255), width=2)))

    # Per-tick traded volume from ltpdf: buy green, sell red. A tick is one or
    # the other, so the two step curves never overlap. Daily window only: the
    # lookback (combined_only) window has the volume heatmap window instead.
    vol_buy = vol_sell = None
    if not combined_only:
        p_volume = win_combined.addPlot(row=1, col=0)
        p_volume.setMaximumHeight(VOLUME_HEIGHT_PX)
        p_volume.setXLink(p_combined)
        p_volume.setLabel("left", "Vol")
        p_volume.showGrid(x=True, y=True, alpha=0.15)
        vol_buy = p_volume.plot([], [], stepMode="center", fillLevel=0, pen=None,
                                brush=pg.mkBrush(0, 150, 0, 200))
        vol_sell = p_volume.plot([], [], stepMode="center", fillLevel=0, pen=None,
                                 brush=pg.mkBrush(200, 0, 0, 200))

    # Alignment signals (live/align_signals.py): entries, exits, open-trade lines, status.
    mk = lambda sym, color, size=18, width=1.5: pg.ScatterPlotItem(
        symbol=sym, size=size, brush=pg.mkBrush(color), pen=pg.mkPen('k', width=width))
    # Exits: big gold cross with a thick outline, plus a dashed entry->exit path
    # (green win / red loss) and a "reason pnl" label, so they read on any heatmap colour.
    path = lambda color: pg.PlotDataItem([], [], connect='pairs',
                                         pen=pg.mkPen(color=color, width=3, style=QtCore.Qt.PenStyle.DashLine))
    align_items = {'align_path_win': path((0, 150, 0)), 'align_path_loss': path((220, 0, 0)),
                   'align_long': mk('t1', (0, 170, 0)), 'align_short': mk('t', (220, 0, 0)),
                   'align_exit': mk('x', (255, 215, 0), size=26, width=2.5)}
    for z, item in enumerate(align_items.values()):
        item.setZValue(10 + z)
        p_combined.addItem(item)
    for key, color in (('align_target', (255, 127, 14)), ('align_stop', (220, 0, 0))):
        align_items[key] = pg.InfiniteLine(angle=0, movable=False,
                                           pen=pg.mkPen(color=color, width=2, style=QtCore.Qt.PenStyle.DotLine))
        align_items[key].setVisible(False)
        p_combined.addItem(align_items[key])
    align_items['align_label'] = win_combined.addLabel('', row=2, col=0, justify='left')
    align_items['align_texts'] = []

    comp_plots, comp_imgs, comp_ltps, min_lines, max_lines = [], [], [], [], []
    if not combined_only:
        comp_plots, comp_imgs, comp_ltps, min_lines, max_lines = _build_detail_windows(win_components)

    for w in windows:
        w.show()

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
        "min_lines": min_lines,
        "max_lines": max_lines,
        "vol_buy": vol_buy,
        "vol_sell": vol_sell,
        "caches": {},  # id(instance) -> _RowCache
        "align": None,  # set by the caller: object with .events and .rule (live.align_signals)
        **align_items,
    }

    if sync_ranges:
        _link_all_ranges(w)

    return w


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


SERIES = ("lo_price", "hi_price")  # per-row active price bounds (component plots)


class _RowCache:
    """
    Everything render() derives per row, for one instance in one scene.

    A heatmap row never changes after its tick, so each frame computes only the
    rows added since the last one, instead of the whole session (~280 ms on a
    20-day lookback). The active price range only widens (aggdf only grows),
    and a newly active price is NaN in every older row, so widening just pads
    the old rows with 16 (transparent) and leaves their per-row series untouched.
    """

    def __init__(self, detail):
        self.detail = detail      # also keep the 4 component maps + boundary lines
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

        if self.detail:
            for i, (arr, (_, _, _, code)) in enumerate(zip(arrs, COMPONENT_SPECS)):
                self.comp[i][s:rows_used] = _make_component_map(arr, code)
                lo_p, hi_p = _active_bounds_series(arr, first_col, inst.base_ltp)
                self.series["lo_price"][i] = np.concatenate([self.series["lo_price"][i], lo_p])
                self.series["hi_price"][i] = np.concatenate([self.series["hi_price"][i], hi_p])
        self.rows = rows_used


# ltpdf columns holding each side's per-tick volume (1 buy, 2 sell).
_SIDE_COLS = {'buy': (1,), 'sell': (2,), 'total': (1, 2)}
_VOLUME_CHUNK = 512   # rows rebuilt per numpy pass: bounds the (rows x prices) scratch
# Points of price averaged per cell, for display only: raw 1-point volume alternates
# bin to bin and hides the clusters. A knob: lower it to see finer structure.
VOLUME_SMOOTH = 9
# (fraction of the max volume, line width) at which the second cluster is drawn.
SECOND_LEVELS = ((0.8, 1.5), (0.9, 4))


def _smooth_prices(vol, k=VOLUME_SMOOTH):
    """Centred k-point mean along price (axis 1), zeros beyond the edges."""
    if k <= 1:
        return vol
    c = np.cumsum(np.pad(vol, ((0, 0), (k // 2 + 1, k - 1 - k // 2))), axis=1)
    return (c[:, k:] - c[:, :-k]) / k


def _scale_rows(vol):
    """Per row: volume / that row's max as 0..255 uint8; an all-zero row stays 0."""
    peak = vol.max(axis=1, keepdims=True)
    frac = np.divide(vol, peak, out=np.zeros(vol.shape), where=peak > 0)
    return (frac * 255).astype(np.uint8)


def _second_peak(smooth):
    """Per row: (column, fraction of the row's max) of the second-highest volume
    cluster; fraction 0 where there is none. A cluster is a local maximum at least
    VOLUME_SMOOTH bins from the max, so the two averages share no raw bin."""
    # ponytail: a small bump on the max's own slope counts too; require a dip
    # between the two if that ever shows up as a false second line.
    rows = np.arange(len(smooth))
    first = smooth.argmax(axis=1)
    padded = np.pad(smooth, ((0, 0), (1, 1)))
    peak = (smooth > padded[:, :-2]) & (smooth >= padded[:, 2:])
    peak &= np.abs(np.arange(smooth.shape[1]) - first[:, None]) >= VOLUME_SMOOTH
    others = np.where(peak, smooth, 0.0)
    second, top = others.argmax(axis=1), smooth[rows, first]
    return second, np.divide(others[rows, second], top, out=np.zeros(len(smooth)), where=top > 0)


class _VolumeCache:
    """
    Per-row volume profile of one side ('total', 'buy' or 'sell') for one
    instance, as a scaled uint8 image, plus each row's max-volume price (of the
    smoothed profile, so it sits on the darkest cell) and lime bottom / brown top.

    The instance keeps only its current aggdf, so the first update rebuilds the
    history: aggdf minus every parsed tick is the volume before row 0 (a
    lookback's folded days), and row r adds ticks 0..r. Later updates add only
    the new rows. Prices are absolute (lo/hi), so widening pads with zeros.

    edges_from: a cache of the same instance (another side) whose edges are
    reused, since they don't depend on the side; only later rows get new ones.
    """

    def __init__(self, side, edges_from=None):
        self.side, self.keep = side, _SIDE_COLS[side]
        self.rows = 0
        self.lo = self.hi = None
        self.img = None                    # (capacity, width) uint8
        self.running = None                # (width,) volume after the last cached row
        self.max_price = np.zeros(0)       # NaN while the side has no volume
        self.second_price, self.second_frac = np.zeros(0), np.zeros(0)   # see _second_peak
        self.lime_lo, self.brown_hi = np.zeros(0), np.zeros(0)
        if edges_from is not None:
            self.lime_lo, self.brown_hi = edges_from.lime_lo.copy(), edges_from.brown_hi.copy()

    def _realloc(self, lo, hi, capacity):
        img, run = np.zeros((capacity, hi - lo + 1), dtype=np.uint8), np.zeros(hi - lo + 1)
        if self.img is not None:
            off = self.lo - lo
            img[:self.rows, off:off + self.img.shape[1]] = self.img[:self.rows]
            run[off:off + self.running.size] = self.running
        self.img, self.running, self.lo, self.hi = img, run, lo, hi

    def _ticks(self, inst, a, b):
        """Columns and this side's volume of ticks a..b-1, zero-volume ticks dropped
        (their price may lie outside the active range)."""
        vol = sum(inst.ltpdf[a:b, k] for k in self.keep)
        rows = np.flatnonzero(vol)
        return rows, inst.ltpdf[a:b, 0][rows].astype(int) - self.lo, vol[rows]

    def update(self, inst, rows_used, min_idx, max_idx):
        lo, hi = inst.base_ltp + min_idx, inst.base_ltp + max_idx
        if self.img is None:
            self._realloc(lo, hi, max(rows_used, inst.HEIGHT))
            # ponytail: live, the parse thread may be mid-tick while this reads aggdf, so the
            # base can be off by one tick's volume; take it under a parse lock if that ever shows.
            agg = sum((inst.aggdf_buy, inst.aggdf_sell)[k - 1] for k in self.keep)
            self.running[:] = agg[min_idx:max_idx + 1]
            _, cols, vol = self._ticks(inst, 0, rows_used)
            np.subtract.at(self.running, cols, vol)
        elif lo < self.lo or hi > self.hi or rows_used > self.img.shape[0]:
            self._realloc(min(lo, self.lo), max(hi, self.hi),
                          max(rows_used, inst.HEIGHT, self.img.shape[0]))
        s = self.rows
        if s >= rows_used:
            return
        from live import align_signals              # imports this module lazily too
        price_cols = slice(self.lo - inst.base_ltp, self.hi - inst.base_ltp + 1)
        for a in range(s, rows_used, _VOLUME_CHUNK):
            b = min(a + _VOLUME_CHUNK, rows_used)
            d = np.zeros((b - a, self.running.size))
            rows, cols, vol = self._ticks(inst, a, b)
            d[rows, cols] = vol                       # one tick per row
            snap = self.running + np.cumsum(d, axis=0)
            smooth = _smooth_prices(snap)
            self.img[a:b] = _scale_rows(smooth)
            self.max_price = np.concatenate([self.max_price, np.where(
                smooth.any(axis=1), smooth.argmax(axis=1) + self.lo, np.nan)])
            second, frac = _second_peak(smooth)
            self.second_price = np.concatenate([self.second_price, second + float(self.lo)])
            self.second_frac = np.concatenate([self.second_frac, frac])
            self.running = snap[-1].copy()

            e = max(a, self.lime_lo.size)             # rows whose edges aren't known yet
            if e < b:                                 # chunked: zone_edges builds (rows x width) int64s
                arrs = [getattr(inst, key)[side][e:b, price_cols] for _, key, side, _ in COMPONENT_SPECS]
                lime_lo, brown_hi = align_signals.zone_edges(_combined_codes(*arrs), self.lo)
                self.lime_lo = np.concatenate([self.lime_lo, lime_lo])
                self.brown_hi = np.concatenate([self.brown_hi, brown_hi])
        self.rows = rows_used


def _render_component(w, i, c, rect, x_ltp, y_ltp, row_x, rows_used):
    """Component heatmap and its boundary lines for one signal."""
    w["comp_imgs"][i].setImage(_fit_rows(c.comp[i][:rows_used]), autoLevels=False)
    w["comp_imgs"][i].setRect(rect)
    w["comp_ltps"][i].setData(x_ltp, y_ltp)

    # Min/max active LH/HL boundary lines on the component plot.
    min_series, max_series = c.series["lo_price"][i], c.series["hi_price"][i]
    fin_min, fin_max = np.isfinite(min_series), np.isfinite(max_series)
    w["min_lines"][i].setData(row_x[fin_min], min_series[fin_min])
    w["max_lines"][i].setData(row_x[fin_max], max_series[fin_max])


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
    if w["vol_buy"] is not None:
        edges = np.arange(rows_used + 1, dtype=float)
        w["vol_buy"].setData(edges, instance.ltpdf[:rows_used, 1].astype(float))
        w["vol_sell"].setData(edges, instance.ltpdf[:rows_used, 2].astype(float))

    if not w["combined_only"]:
        for i in range(len(COMPONENT_SPECS)):
            _render_component(w, i, c, rect, x_ltp, y_ltp, row_x, rows_used)

    if w.get("align") is not None:
        _draw_align(w, instance, w["align"])


# Volume heatmap: one colour, opacity = the cell's scaled volume (_scale_rows).
VOLUME_RGB = (20, 40, 140)
VOLUME_LUT = np.zeros((256, 4), dtype=np.ubyte)
VOLUME_LUT[:, :3] = VOLUME_RGB
VOLUME_LUT[:, 3] = np.arange(256)


def build_volume_window(title="Volume"):
    """One plot: per-row volume image, the price line, the max-volume price line
    (blue), the second-highest cluster (magenta: thin from 80% of the max, thick
    from 90%) and the lime-bottom / brown-top lines. Keys match what render_volume and _sync_day_lines use."""
    app = pg.mkQApp("Delta Analysis")
    win = pg.GraphicsLayoutWidget(title=title)
    win.setBackground("white")
    p = win.addPlot(row=0, col=0, title=title)
    p.showGrid(x=True, y=True, alpha=0.15)
    p.setLabel("left", "LTP")
    p.setLabel("bottom", "Tick Index")
    img = pg.ImageItem()
    img.setLookupTable(VOLUME_LUT)
    p.addItem(img)
    # White halo under each edge line so it reads on dark volume as well as on white.
    edge = lambda color: _fast(p.plot([], [], pen=pg.mkPen(color=color, width=2.5), connect='finite',
                                      shadowPen=pg.mkPen(color=(255, 255, 255), width=5)))
    lime_line, brown_line = edge((110, 170, 0)), edge((139, 69, 19))
    max_line = edge((0, 90, 255))
    second_lines = [(level, _fast(p.plot([], [], pen=pg.mkPen(color=(230, 0, 200), width=width), connect='finite',
                                         shadowPen=pg.mkPen(color=(255, 255, 255), width=width + 2))))
                    for level, width in SECOND_LEVELS]
    ltp_line = _fast(p.plot([], [], pen=pg.mkPen(color=(220, 0, 0), width=2)))
    win.show()
    return {"app": app, "windows": (win,), "p_combined": p, "img": img, "ltp_line": ltp_line,
            "lime_line": lime_line, "brown_line": brown_line, "max_line": max_line,
            "second_lines": second_lines, "caches": {}, "side": "total"}


def render_volume(instance, w):
    """One frame of the volume scene for w['side']. A side switch replaces the
    instance's cache, so only the side on screen is kept."""
    rows = int(instance.curr_time_idx)
    if rows < 1:
        return
    min_idx, max_idx = _active_price_bounds(instance.aggdf_buy, instance.aggdf_sell)
    c = w["caches"].get(id(instance))
    if c is None or c.side != w["side"]:
        c = w["caches"][id(instance)] = _VolumeCache(w["side"], edges_from=c)
    try:
        c.update(instance, rows, min_idx, max_idx)
    except Exception:
        # A half-done update leaves running and rows out of step; rebuild next frame.
        w["caches"].pop(id(instance), None)
        raise

    lo, hi = float(c.lo), float(c.hi)
    w["img"].setImage(_fit_rows(c.img[:rows]), autoLevels=False, levels=(0, 255))
    w["img"].setRect(QRectF(0, lo, rows, max(1.0, hi - lo + 1.0)))
    ltp = instance.ltpdf[:rows, 0].astype(float)
    x = np.arange(rows, dtype=float)
    ok = np.isfinite(ltp) & (ltp != 0)
    w["ltp_line"].setData(x[ok], ltp[ok])
    w["lime_line"].setData(x, c.lime_lo[:rows])
    w["brown_line"].setData(x, c.brown_hi[:rows])
    w["max_line"].setData(x, c.max_price[:rows])
    for level, line in w["second_lines"]:
        line.setData(x, np.where(c.second_frac[:rows] >= level, c.second_price[:rows], np.nan))
    w["p_combined"].setYRange(lo, hi, padding=0)


def _draw_align(w, instance, align):
    """Entry/exit markers at their rows in this instance (a day's rows start at
    instance.day_starts[date]; 0 for a today-only instance), target/stop lines
    while a trade is open, and the rule's status line."""
    starts = getattr(instance, 'day_starts', {}) or {}
    pts = {'align_long': ([], []), 'align_short': ([], []), 'align_exit': ([], [])}
    for e in list(align.events):
        if starts and e.get('date') not in starts:
            continue                      # a day this instance doesn't show
        key = 'align_exit' if e['type'] == 'exit' else f"align_{e['side']}"
        pts[key][0].append(starts.get(e.get('date'), 0) + e['row'])
        pts[key][1].append(e['price'])
    for key, (xs, ys) in pts.items():
        w[key].setData(x=xs, y=ys)
    _draw_exit_paths(w, starts, [e for e in list(align.events) if not starts or e.get('date') in starts])
    pos = align.rule.pos
    for key in ('align_target', 'align_stop'):
        w[key].setVisible(pos is not None)
        if pos is not None:
            w[key].setValue(pos['target' if key == 'align_target' else 'stop'])
    w['align_label'].setText(align.rule.status())


def _draw_exit_paths(w, starts, events):
    """Dashed entry->exit segment per closed trade (green win, red loss) and a
    'reason pnl' label at each exit. Labels are rebuilt only when they change."""
    entries = {(e.get('date'), e['row']): e['price'] for e in events if e['type'] == 'entry'}
    win, loss, labels = ([], []), ([], []), []
    for e in events:
        if e['type'] != 'exit' or (e.get('date'), e.get('entry_row')) not in entries:
            continue
        off = starts.get(e.get('date'), 0)
        seg = win if e.get('pnl', 0) > 0 else loss
        seg[0].extend([off + e['entry_row'], off + e['row']])
        seg[1].extend([entries[(e.get('date'), e['entry_row'])], e['price']])
        labels.append((off + e['row'], e['price'], f"{e['reason']} {e.get('pnl', 0):+.0f}", e.get('pnl', 0) > 0))
    w['align_path_win'].setData(*win)
    w['align_path_loss'].setData(*loss)
    if w.get('align_texts_key') == labels:      # same labels at the same spots (incl. after a dropdown switch)
        return
    w['align_texts_key'] = labels
    for t in w['align_texts']:
        w['p_combined'].removeItem(t)
    w['align_texts'] = []
    for x, y, text, good in labels:
        t = pg.TextItem(text, color=(0, 110, 0) if good else (180, 0, 0), anchor=(0, 1.2),
                        fill=pg.mkBrush(255, 255, 255, 210), border=pg.mkPen('k'))
        t.setPos(x, y)
        t.setZValue(30)
        w['p_combined'].addItem(t)
        w['align_texts'].append(t)


def delta_graph(instance, multiday=None, align=None):
    """
    Launch the live 4-window PyQtGraph visualization.
    Blocks on app.exec() — must be called from the main thread.

    multiday: {label: live.multiday.MultiDayFeed}. Opens one more combined
    window with a dropdown picking which lookback (or today) it draws.
    """
    while instance.curr_time_idx == 0:
        time.sleep(0.05)

    w = build_windows()
    w["align"] = align
    timer = pg.QtCore.QTimer()
    timer.timeout.connect(lambda: render(instance, w))
    timer.start(50)

    if multiday:
        variants = {"Today only": lambda: instance}
        # A feed's instance is None until its history is folded in.
        variants.update({label: (lambda f=feed: f.instance) for label, feed in multiday.items()})
        vw, volw = _lookback_windows(variants, align=align)
        vtimer = pg.QtCore.QTimer()
        vtimer.timeout.connect(vw["draw"])
        vtimer.timeout.connect(volw["draw"])
        vtimer.start(MULTIDAY_REFRESH_MS)
        vw["timer"] = vtimer
        w["multiday"], w["volume"] = vw, volw  # keep the scenes and timer referenced, or Qt drops them

    w["app"].exec()


def _sync_day_lines(w, day_starts):
    """Dashed vertical line, labelled with the date, where each day starts.
    Lines always mirror day_starts, so switching instance swaps them."""
    lines = w["day_lines"]
    for date_str in [d for d in lines if d not in day_starts]:
        w["p_combined"].removeItem(lines.pop(date_str))
    for date_str, idx in day_starts.items():
        if date_str in lines:
            lines[date_str].setValue(float(idx))
            continue
        lines[date_str] = pg.InfiniteLine(
            pos=float(idx), angle=90, movable=False,
            pen=pg.mkPen(color=(80, 80, 80), width=1, style=QtCore.Qt.PenStyle.DashLine),
            label=date_str, labelOpts={"position": 0.04, "color": (60, 60, 60)},
        )
        w["p_combined"].addItem(lines[date_str])


def variant_window(variants, title="Lookback", align=None, volume=False):
    """
    One combined window plus a dropdown choosing which instance it draws, so
    only one variant pays the render cost at a time. variants: {label: callable
    returning the instance, or None while it is still loading}. Defaults to the
    second entry (the first lookback), since the daily scene already shows today.

    volume=True draws the volume heatmap (render_volume) instead of the state
    map, with a second dropdown for the side (Total / Buy / Sell); align is unused.
    """
    w = build_volume_window(title) if volume else build_windows(combined_only=True, title=title)
    w["align"] = None if volume else align
    combo = QtWidgets.QComboBox()
    combo.addItems(list(variants))
    combo.setCurrentIndex(min(1, len(variants) - 1))
    w["day_lines"] = {}

    def draw():
        label = combo.currentText()
        inst = variants[label]()
        if inst is None or inst.curr_time_idx == 0:
            w["p_combined"].setTitle(f"{label} (loading history...)")
            _sync_day_lines(w, {})
            return
        if volume:
            w["p_combined"].setTitle(f"{label} Volume ({w['side']})")
            render_volume(inst, w)
        else:
            w["p_combined"].setTitle(f"{label} State (0..15)")
            render(inst, w)
        _sync_day_lines(w, inst.day_starts)

    combo.currentTextChanged.connect(lambda _: draw())

    # Dropdown sits above the graph in one top-level window.
    box = QtWidgets.QWidget()
    box.setWindowTitle(title)
    layout = QtWidgets.QVBoxLayout(box)
    controls = QtWidgets.QHBoxLayout()
    controls.addWidget(combo, stretch=1)
    if volume:
        side_combo = QtWidgets.QComboBox()
        side_combo.addItems(["Total", "Buy", "Sell"])
        side_combo.currentTextChanged.connect(lambda t: (w.update(side=t.lower()), draw()))
        controls.addWidget(side_combo)
        w["side_combo"] = side_combo
    layout.addLayout(controls)
    layout.addWidget(w["windows"][0])
    box.resize(1400, 800)
    box.show()

    w.update(combo=combo, box=box, draw=draw)
    draw()
    return w


def _lookback_windows(variants, align=None):
    """The state lookback window and the volume window over the same variants,
    their dropdowns linked: picking one in either switches both. Qt emits no
    signal when the text is already current, so the link doesn't loop."""
    state_w = variant_window(variants, align=align)
    vol_w = variant_window(variants, title="Volume", volume=True)
    state_w["combo"].currentTextChanged.connect(vol_w["combo"].setCurrentText)
    vol_w["combo"].currentTextChanged.connect(state_w["combo"].setCurrentText)
    return state_w, vol_w


def show_static(instance, others=None, align=None):
    """
    Render an already-parsed instance once and block on the Qt loop.
    Same scene as the live graph; no polling. others: {label: instance} shown
    in one more combined window with a dropdown (the notebook's lookbacks).
    """
    w = build_windows(sync_ranges=True)
    w["align"] = align
    render(instance, w)
    if others:
        variants = {"Today only": lambda: instance}
        variants.update({label: (lambda i=inst: i) for label, inst in others.items()})
        w["others"], w["volume"] = _lookback_windows(variants, align=align)
    w["app"].exec()
