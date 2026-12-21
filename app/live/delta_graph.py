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


BASE_LUT = np.array([
    [255,   0,   0, 170],   # 0  Red
    [  0, 114, 178, 170],   # 1  Blue
    [230, 159,   0, 170],   # 2  Orange
    [ 86, 180, 233, 170],   # 3  Sky Blue
    [  0, 158, 115, 170],   # 4  Bluish Green
    [200, 255, 100, 170],   # 5  Purple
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


LIME, BROWN = 5, 10  # combined codes; lime's bottom and brown's top bound the transition zone
# One colour per lookback in the zones window, cycled.
ZONE_COLORS = [(230, 25, 75), (60, 180, 75), (0, 130, 200), (245, 130, 48),
               (145, 30, 180), (0, 128, 128), (128, 128, 0), (240, 50, 230)]


def _zone_edges(inst, start, stop):
    """Lime's bottom and brown's top, in price, for rows [start, stop): the
    transition zone's edges. NaN where that colour is absent from the row."""
    lo, hi = _active_price_bounds(inst.aggdf_buy, inst.aggdf_sell)
    codes = _combined_codes(*[getattr(inst, key)[side][start:stop, lo:hi + 1]
                              for _, key, side, _ in COMPONENT_SPECS])
    prices = inst.base_ltp + np.arange(lo, hi + 1, dtype=float)
    lime_lo = np.where(codes == LIME, prices, np.inf).min(1)
    brown_hi = np.where(codes == BROWN, prices, -np.inf).max(1)
    return (np.where(np.isfinite(lime_lo), lime_lo, np.nan),
            np.where(np.isfinite(brown_hi), brown_hi, np.nan))


class _ZoneCache:
    """One lookback's zone edges over today's rows (from its last day start).
    Rows never change after their tick, so each frame computes only new rows."""

    def __init__(self):
        self.lime = self.brown = np.zeros(0)

    def update(self, inst):
        done = max(inst.day_starts.values(), default=0) + len(self.lime)
        if inst.curr_time_idx > done:
            lime, brown = _zone_edges(inst, done, inst.curr_time_idx)
            self.lime = np.concatenate([self.lime, lime])
            self.brown = np.concatenate([self.brown, brown])


def _build_zones_window(win_zones):
    """Today's LTP with each lookback's transition-zone edges."""
    p = win_zones.addPlot(title="Transition zones: solid = lime bottom, dashed = brown top")
    p.showGrid(x=True, y=True, alpha=0.15)
    p.setLabel("left", "LTP")
    p.setLabel("bottom", "Tick Index")
    p.addLegend()
    ltp = _fast(p.plot([], [], pen=pg.mkPen(color=(0, 0, 0), width=2), name="LTP"))
    return p, ltp


def _render_zones(w, x_ltp, y_ltp):
    w["zone_ltp"].setData(x_ltp, y_ltp)
    for label, get in w["zone_sources"].items():
        inst = get()  # a live feed's instance is None until its history loads
        if inst is None or inst.curr_time_idx == 0:
            continue
        z = w["zone_caches"].setdefault(id(inst), _ZoneCache())
        z.update(inst)
        if label not in w["zone_lines"]:
            color = ZONE_COLORS[len(w["zone_lines"]) % len(ZONE_COLORS)]
            dash = QtCore.Qt.PenStyle.DashLine
            w["zone_lines"][label] = (
                _fast(w["p_zones"].plot([], [], pen=pg.mkPen(color=color, width=2), name=label)),
                _fast(w["p_zones"].plot([], [], pen=pg.mkPen(color=color, width=2, style=dash))),
            )
        x = np.arange(len(z.lime), dtype=float)  # lookback's today row i == today's row i
        lime_c, brown_c = w["zone_lines"][label]
        lime_c.setData(x, z.lime)  # NaN rows (colour absent) draw as gaps
        brown_c.setData(x, z.brown)


def build_windows(combined_only=False, title="Combined", zone_sources=None):
    """
    Build the two-window Qt scene and return handles to everything render()
    writes into: the combined heatmap, and a zones window (x-linked to it)
    with today's LTP and each lookback's transition-zone edges.

    combined_only builds just the combined window (the lookback graph).
    zone_sources: {label: callable returning a lookback instance or None}.
    """
    app = pg.mkQApp("Delta Analysis")

    win_combined = pg.GraphicsLayoutWidget(title=title)
    windows = [win_combined]
    if not combined_only:
        win_zones = pg.GraphicsLayoutWidget(title="Zones")
        windows.append(win_zones)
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
    # the other, so the two step curves never overlap.
    p_volume = win_combined.addPlot(row=1, col=0)
    p_volume.setMaximumHeight(VOLUME_HEIGHT_PX)
    p_volume.setXLink(p_combined)
    p_volume.setLabel("left", "Vol")
    p_volume.showGrid(x=True, y=True, alpha=0.15)
    vol_buy = p_volume.plot([], [], stepMode="center", fillLevel=0, pen=None,
                            brush=pg.mkBrush(0, 150, 0, 200))
    vol_sell = p_volume.plot([], [], stepMode="center", fillLevel=0, pen=None,
                             brush=pg.mkBrush(200, 0, 0, 200))

    w = {
        "app": app,
        "windows": tuple(windows),
        "combined_only": combined_only,
        "p_combined": p_combined,
        "img_combined": img_combined,
        "ltp_line_combined": ltp_line_combined,
        "vol_buy": vol_buy,
        "vol_sell": vol_sell,
        "caches": {},  # id(instance) -> _RowCache
    }
    if not combined_only:
        p_zones, zone_ltp = _build_zones_window(win_zones)
        # x only: zone edges of wide lookbacks sit far outside today's price range
        p_zones.setXLink(p_combined)
        w.update(p_zones=p_zones, zone_ltp=zone_ltp, zone_sources=zone_sources or {},
                 zone_lines={}, zone_caches={})  # label -> (lime, brown) curves; id(inst) -> _ZoneCache

    for win in windows:
        win.show()
    return w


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


class _RowCache:
    """
    Everything render() derives per row, for one instance in one scene.

    A heatmap row never changes after its tick, so each frame computes only the
    rows added since the last one, instead of the whole session (~280 ms on a
    20-day lookback). The active price range only widens (aggdf only grows),
    and a newly active price is NaN in every older row, so widening just pads
    the old rows with 16 (transparent).
    """

    def __init__(self):
        self.rows = 0
        self.lo = self.hi = None  # prices of the first/last cached column
        self.heat = None          # (capacity, width) uint8 combined codes

    def _realloc(self, lo, hi, capacity):
        new = np.full((capacity, hi - lo + 1), 16, dtype=np.uint8)
        if self.heat is not None:
            off = self.lo - lo
            new[:self.rows, off:off + self.heat.shape[1]] = self.heat[:self.rows]
        self.heat = new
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
        self.rows = rows_used


def render(instance, w):
    """Compute one frame from instance's current state and push it into the scene."""
    rows_used = int(instance.curr_time_idx)
    if rows_used < 1:
        return

    min_idx, max_idx = _active_price_bounds(instance.aggdf_buy, instance.aggdf_sell)
    # One cache per instance: the lookback window switches instances.
    c = w["caches"].setdefault(id(instance), _RowCache())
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
        _render_zones(w, x_ltp, y_ltp)


def delta_graph(instance, multiday=None):
    """
    Launch the live PyQtGraph visualization (combined + zones windows).
    Blocks on app.exec() — must be called from the main thread.

    multiday: {label: live.multiday.MultiDayFeed}. Opens one more combined
    window with a dropdown picking which lookback (or today) it draws.
    """
    while instance.curr_time_idx == 0:
        time.sleep(0.05)

    # A feed's instance is None until its history is folded in.
    w = build_windows(zone_sources={label: (lambda f=feed: f.instance)
                                    for label, feed in (multiday or {}).items()})
    timer = pg.QtCore.QTimer()
    timer.timeout.connect(lambda: render(instance, w))
    timer.start(50)

    if multiday:
        variants = {"Today only": lambda: instance}
        # A feed's instance is None until its history is folded in.
        variants.update({label: (lambda f=feed: f.instance) for label, feed in multiday.items()})
        vw = variant_window(variants)
        vtimer = pg.QtCore.QTimer()
        vtimer.timeout.connect(vw["draw"])
        vtimer.start(MULTIDAY_REFRESH_MS)
        vw["timer"] = vtimer
        w["multiday"] = vw  # keep the scene and its timer referenced, or Qt drops them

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


def variant_window(variants, title="Lookback"):
    """
    One combined window plus a dropdown choosing which instance it draws, so
    only one variant pays the render cost at a time. variants: {label: callable
    returning the instance, or None while it is still loading}. Defaults to the
    second entry (the first lookback), since the daily scene already shows today.
    """
    w = build_windows(combined_only=True, title=title)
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
        w["p_combined"].setTitle(f"{label} State (0..15)")
        render(inst, w)
        _sync_day_lines(w, inst.day_starts)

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
    w = build_windows(zone_sources={label: (lambda i=inst: i) for label, inst in (others or {}).items()})
    render(instance, w)
    if others:
        variants = {"Today only": lambda: instance}
        variants.update({label: (lambda i=inst: i) for label, inst in others.items()})
        w["others"] = variant_window(variants)
    w["app"].exec()
