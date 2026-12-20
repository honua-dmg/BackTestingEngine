"""
Is "lime (5) above, brown (10) below" a lasting property of the lookback
heatmaps, and does the LTP really stay in one or the other?

For every local trading day E and every lookback (1-4 Wednesdays back): fold the trading days
from that Wednesday up to E (stored profiles), replay E tick by tick exactly as the lookback
graph does, and summarise E's rows. One CSV row per (E, N), plus charts.

    cd app && python -m backtest.regime_layout [--workers 8]
"""
import argparse
import datetime as dt
import glob
import hashlib
import os
from multiprocessing import Pool

import numpy as np
import pandas as pd

from config import EXCHANGE, FILEPATH, STOCKS
from StockAnalyser import Delta_analysis
from cleanData import Algo1
from backtest.simulator import read_tick_csv
from live.delta_graph import _combined_codes
from live.multiday import _profile_path, start_day, volume_profile

# Lookbacks start on Wednesdays: 1 = since the last Wednesday before E,
# 2 = the Wednesday before that, ... 0 = today only (the daily graph).
WEEKS = [0, 1, 2, 3, 4]
LIME, BROWN = 5, 10
MIN_TICKS = 1000                        # days with fewer are bad recordings
MIN_RANGE = 20                          # points; less is a frozen feed (e.g. 2026-11-24)
OUT_DIR = f"{FILEPATH}/experiments/regime_layout"


def tick_path(d):
    return f"{FILEPATH}/{EXCHANGE}/{STOCKS[0]}/{d}.csv"


def day_records(d):
    # Same order as get_all_tick_data, without its instrument-mapper refresh.
    df = read_tick_csv(tick_path(d)).sort_values(['timestamp', 'volume_traded'])
    return df.to_dict('records')


def profile(d):
    """Stored profile, rebuilt from local ticks when missing (cache was cleared)."""
    path = _profile_path(d)
    if os.path.exists(path):
        return pd.read_csv(path)
    prof = volume_profile(day_records(d))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    prof.to_csv(path, index=False)
    return prof


def runs(mask):
    """Number of contiguous True runs along the price axis, per row."""
    m = mask.astype(np.int8)
    return (np.diff(m, axis=1, prepend=0) == 1).sum(axis=1)


MIN_RUN = 120   # default ticks (~2-4 min) a stay must last to count; --min-run overrides


def run_lengths(z):
    """Per element: length of the run of equal values it belongs to."""
    starts = np.r_[0, np.flatnonzero(np.diff(z)) + 1]
    lens = np.diff(np.r_[starts, len(z)])
    return np.repeat(lens, lens)


def flips(zone, to=None, min_run=1):
    """Side changes in a +1/-1/0 sequence, ignoring 0 (in between) and any
    +1/-1 visit shorter than min_run ticks in a row.
    to=+1 counts only arrivals on +1 (brown -> lime), to=-1 only lime -> brown."""
    starts = np.r_[0, np.flatnonzero(np.diff(zone)) + 1]
    lens = np.diff(np.r_[starts, len(zone)])
    vals = zone[starts]
    z = vals[(vals != 0) & (lens >= min_run)]
    changed = z[1:] != z[:-1]
    if to is not None:
        changed &= z[1:] == to
    return int(changed.sum())


def gap_trend(width):
    """Gap width in the first and last tenth of the day (ordered rows only), and the
    rank correlation of width with time: < 0 means the gap narrows through the day."""
    ok = np.flatnonzero(~np.isnan(width))
    if ok.size < 20:
        return {'gap_first': np.nan, 'gap_last': np.nan, 'gap_time_corr': np.nan}
    k = max(1, ok.size // 10)
    w = width[ok]
    rank = lambda v: np.argsort(np.argsort(v, kind='stable'), kind='stable')
    corr = np.corrcoef(rank(ok), rank(w))[0, 1] if w.std() > 0 else 0.0
    return {'gap_first': float(np.median(w[:k])), 'gap_last': float(np.median(w[-k:])), 'gap_time_corr': float(corr)}


def empty_bins(arr):
    """Price levels with no volume between this side's lowest and highest traded price."""
    nz = np.flatnonzero(arr > 0)
    return int((arr[nz[0]:nz[-1] + 1] == 0).sum()) if nz.size else 0


def edge_strip(codes, ltp_col):
    """Per row: is the LTP on a code-0 cell above every lime bin or below every brown
    bin (the top/bottom red strip), not a hole inside a band?"""
    cols = np.arange(codes.shape[1])
    lime, brown = codes == LIME, codes == BROWN
    lime_hi = np.where(lime, cols, -1).max(1)
    brown_lo = np.where(brown, cols, np.iinfo(np.int32).max).min(1)
    at = codes[np.arange(len(ltp_col)), ltp_col]
    return (at == 0) & ((lime.any(1) & (ltp_col > lime_hi)) | (brown.any(1) & (ltp_col < brown_lo)))


def day_indices(n, limit):
    """Indices of the last `limit` of n days (all if limit is 0 or larger than n)."""
    return range(max(0, n - limit) if limit else 0, n)


def summarise(inst, E, N, min_run=MIN_RUN):
    rows = int(inst.curr_time_idx)
    codes = _combined_codes(inst.highLow['buy'][:rows], inst.lowHigh['buy'][:rows],
                            inst.highLow['sell'][:rows], inst.lowHigh['sell'][:rows])
    lime, brown = codes == LIME, codes == BROWN
    has_both = lime.any(1) & brown.any(1)
    cols = np.arange(codes.shape[1])
    lime_lo = np.where(lime, cols, np.iinfo(np.int32).max).min(1)      # lowest lime bin
    brown_hi = np.where(brown, cols, -1).max(1)                        # highest brown bin
    ordered = has_both & (brown_hi < lime_lo)

    ltp = inst.ltpdf[:rows, 0]
    ltp_col = np.clip(ltp.astype(int) - inst.base_ltp, 0, codes.shape[1] - 1)
    at_ltp = codes[np.arange(rows), ltp_col]
    zone = np.where(at_ltp == LIME, 1, np.where(at_ltp == BROWN, -1, 0))

    # Baseline: a band of the same width centred on the window's volume-weighted
    # price. If the LTP crosses that as rarely, "rarely crosses" is nothing special.
    prices = inst.base_ltp + cols
    vol = inst.aggdf_buy + inst.aggdf_sell          # final aggregates: close-of-day VWAP
    vwap = float((prices * vol).sum() / vol.sum())
    width = np.where(ordered, lime_lo - brown_hi - 1, np.nan)
    half = np.nan_to_num(width, nan=np.nanmedian(width) if ordered.any() else 0) / 2
    vwap_zone = np.where(ltp > vwap + half, 1, np.where(ltp < vwap - half, -1, 0))

    last = rows - 1
    band_mid = inst.base_ltp + (lime_lo[last] + brown_hi[last]) / 2 if ordered[last] else np.nan
    close_codes = codes[last][codes[last] != 16]
    share = lambda c: float((close_codes == c).mean()) if close_codes.size else np.nan
    return {
        'date': E, 'N': N, 'rows': rows,
        'pct_rows_both': has_both.mean() * 100,
        'pct_ordered': ordered[has_both].mean() * 100 if has_both.any() else np.nan,
        'lime_runs': runs(lime).mean(), 'brown_runs': runs(brown).mean(),
        'pct_ltp_lime': (zone == 1).mean() * 100, 'pct_ltp_brown': (zone == -1).mean() * 100,
        'pct_ltp_mid': (zone == 0).mean() * 100,
        'flips': flips(zone), 'vwap_band_flips': flips(vwap_zone),
        'brown_to_lime': flips(zone, to=1), 'lime_to_brown': flips(zone, to=-1),
        'brown_to_lime_held': flips(zone, to=1, min_run=min_run),
        'lime_to_brown_held': flips(zone, to=-1, min_run=min_run),
        'band_width_close': width[last],
        'band_width_med': float(np.nanmedian(width)) if ordered.any() else np.nan,
        **gap_trend(width),
        **{f'empty_{k}': empty_bins(arr) for k, arr in (('buy', inst.aggdf_buy), ('sell', inst.aggdf_sell))}, 'ltp_minus_band_close': ltp[last] - band_mid,
        'day_range': float(ltp[ltp > 0].max() - ltp[ltp > 0].min()),
        **{f'share_{c}': share(c) for c in (LIME, BROWN, 8, 2, 0)},
        **{f'ltp_code_{c}': (at_ltp == c).mean() * 100 for c in range(17)},
        # LTP in the top/bottom 0 strip: above every lime bin or below every brown bin.
        'pct_ltp_edge': edge_strip(codes, ltp_col).mean() * 100,
    }


def week_start(E, weeks):
    """The weeks-th Wednesday strictly before E (E a Wednesday -> the one a week back)."""
    e = dt.date.fromisoformat(E)
    last_wed = e - dt.timedelta(days=(e.weekday() - 2) % 7 or 7)
    return (last_wed - dt.timedelta(weeks=weeks - 1)).isoformat()


LIME_Z, BROWN_Z, TRANS_Z, OTHER_Z = 1, -1, 0, 2


def row_zones(inst):
    """Per row: where the LTP sits (lime / brown / transition = strictly between
    brown's top and lime's bottom / other: edges, unordered, missing colour), and
    its signed distance in points to the transition band (0 inside, NaN if none)."""
    rows = int(inst.curr_time_idx)
    codes = _combined_codes(inst.highLow['buy'][:rows], inst.lowHigh['buy'][:rows],
                            inst.highLow['sell'][:rows], inst.lowHigh['sell'][:rows])
    cols = np.arange(codes.shape[1])
    lime, brown = codes == LIME, codes == BROWN
    ordered = lime.any(1) & brown.any(1)
    lime_lo = np.where(lime, cols, np.iinfo(np.int32).max).min(1)
    brown_hi = np.where(brown, cols, -1).max(1)
    ordered &= brown_hi < lime_lo
    ltp = inst.ltpdf[:rows, 0]
    c = np.clip(ltp.astype(int) - inst.base_ltp, 0, codes.shape[1] - 1)
    at = codes[np.arange(rows), c]
    zone = np.full(rows, OTHER_Z, dtype=np.int8)
    zone[ordered & (c > brown_hi) & (c < lime_lo)] = TRANS_Z
    zone[at == LIME] = LIME_Z
    zone[at == BROWN] = BROWN_Z
    dist = np.where(c >= lime_lo, c - lime_lo + 1, np.where(c <= brown_hi, c - brown_hi - 1, 0)).astype(float)
    dist[~ordered] = np.nan
    return zone, dist


TURN, TOUCH = 15, 5     # band barrier test: points back = a turn; within this = a touch


def band_edges(inst):
    """(bottom, top) of the transition band per row, in price: brown's top edge and
    lime's bottom edge. NaN where either colour is missing or brown isn't below lime."""
    rows = int(inst.curr_time_idx)
    codes = _combined_codes(inst.highLow['buy'][:rows], inst.lowHigh['buy'][:rows],
                            inst.highLow['sell'][:rows], inst.lowHigh['sell'][:rows])
    cols = np.arange(codes.shape[1])
    lime, brown = codes == LIME, codes == BROWN
    lime_lo = np.where(lime, cols, np.iinfo(np.int32).max).min(1)
    brown_hi = np.where(brown, cols, -1).max(1)
    ok = lime.any(1) & brown.any(1) & (brown_hi < lime_lo)
    bot = np.where(ok, inst.base_ltp + brown_hi, np.nan).astype(float)
    top = np.where(ok, inst.base_ltp + lime_lo, np.nan).astype(float)
    return bot, top


def _outcome(ltp, start, side, lo, hi, touch, turn):
    """How a visit from `side` starting at `start` ends against fixed edges lo/hi."""
    depth = 0.0
    for p in ltp[start:]:
        above = side == 'above'
        depth = max(depth, (hi - p) if above else (p - lo))
        if (p >= hi + turn) if above else (p <= lo - turn):
            return 'edge_rejection' if depth <= touch else 'stall_return'
        if (p <= lo - turn) if above else (p >= hi + turn):
            return 'pass_through'
    return 'unresolved'


def _outcome_sym(ltp, start, side, lo, hi, turn):
    """Symmetric: `turn` back out past the near edge ('back') or `turn` into the band
    past it ('in'), whichever first, against fixed edges; a random line is ~50/50."""
    edge = hi if side == 'above' else lo
    sign = 1 if side == 'above' else -1        # +: away from the band on the visit's side
    for p in ltp[start:]:
        if sign * (p - edge) >= turn:
            return 'back'
        if sign * (edge - p) >= turn:
            return 'in'
    return 'unresolved'


def zone_relation(side, zone):
    """Lookback B's zone relative to the side a visit to A's band comes from."""
    if zone == 'transition':
        return 'in_band'
    if zone in ('lime', 'brown'):
        return 'same' if (zone == 'lime') == (side == 'above') else 'opposite'
    return 'other'


def scan_visits(ltp, bot, top, touch=TOUCH, turn=TURN):
    """Visits to a moving band and how each ended. A visit starts when price, having
    been more than `touch` outside, comes within `touch` of the near edge (or past it).
    It ends when price is `turn` beyond the near edge (edge_rejection if it never got
    more than `touch` inside, else stall_return) or `turn` beyond the far edge
    (pass_through); still open at the end -> unresolved. NaN-band ticks are skipped.
    outcome_frozen judges the same visit against the edges at its first tick, so an
    edge moving under a still price can't count as a turn."""
    out, armed, v = [], None, None
    for t in range(len(ltp)):
        lo, hi, p = bot[t], top[t], ltp[t]
        if np.isnan(lo) or np.isnan(hi):
            continue
        if v is None:
            if armed == 'above' and p <= hi + touch or armed == 'below' and p >= lo - touch:
                v = {'tick': t, 'side': armed, 'max_depth': 0.0,
                     'outcome_frozen': _outcome(ltp, t, armed, lo, hi, touch, turn),
                     'outcome_sym': _outcome_sym(ltp, t, armed, lo, hi, turn)}
            else:
                armed = 'above' if p > hi + touch else 'below' if p < lo - touch else armed
                continue
        above = v['side'] == 'above'
        v['max_depth'] = max(v['max_depth'], (hi - p) if above else (p - lo))
        back = p >= hi + turn if above else p <= lo - turn
        through = p <= lo - turn if above else p >= hi + turn
        if back or through:
            v['outcome'] = ('edge_rejection' if v['max_depth'] <= touch else 'stall_return') if back else 'pass_through'
            v['ticks'] = t - v['tick']
            out.append(v)
            v, armed = None, 'above' if p > hi else 'below'
    if v is not None:
        v['outcome'], v['ticks'] = 'unresolved', len(ltp) - 1 - v['tick']
        out.append(v)
    return out


def fake_offset(date, weeks, direction, width_med):
    """Signed shift for a fake band: (day's median band width + U(30, 100)) points,
    up for direction +1, down for -1. U is a hash of the inputs, so reruns match."""
    u = int(hashlib.md5(f"{date}|{weeks}|{direction}".encode()).hexdigest(), 16) / 16 ** 32
    return direction * (width_med + 30 + 70 * u)


def is_shared(t, ltp, bands, exclude):
    """Is price inside (+/- TOUCH) any lookback's real band other than `exclude` at tick t?"""
    for W, (bot, top) in bands.items():
        if W != exclude and t < len(bot) and bot[t] - TOUCH <= ltp <= top[t] + TOUCH:
            return True
    return False


def near_real(t, ltp, bands):
    """Is price within TOUCH + TURN of any lookback's real band at tick t? A fake-band
    visit there could be steered by the real band, so it's no baseline."""
    pad = TOUCH + TURN
    return any(t < len(b) and b[t] - pad <= ltp <= tp[t] + pad for b, tp in bands.values())


def edge_near(t, ltp, bands, exclude):
    """Is another lookback's band edge (either side) within TOUCH of price at tick t?"""
    return any(W != exclude and t < len(b) and min(abs(ltp - b[t]), abs(ltp - tp[t])) <= TOUCH
               for W, (b, tp) in bands.items())


def band_visits(E, ltp, bands, zones=None):
    """Visits to each lookback's real band and to two fake copies (shifted up/down),
    tagged with every lookback's zone at the visit's first tick (z_1..z_4)."""
    zones = zones or {}
    out = []
    for W, (bot, top) in bands.items():
        n = min(len(ltp), len(bot))
        width = top[:n] - bot[:n]
        if np.all(np.isnan(width)):
            continue
        med = float(np.nanmedian(width))
        kinds = {'real': 0.0, 'fake_up': fake_offset(E, W, 1, med), 'fake_down': fake_offset(E, W, -1, med)}
        for kind, off in kinds.items():
            for v in scan_visits(ltp[:n], bot[:n] + off, top[:n] + off):
                t, p = v['tick'], ltp[v['tick']]
                out.append({'date': E, 'weeks': W, 'kind': kind,
                            'shared': is_shared(t, p, bands, exclude=W),
                            'edge_near': edge_near(t, p, bands, exclude=W),
                            'near_real': kind != 'real' and near_real(t, p, bands),
                            'n_bands': len(bands), **v,
                            **{f'z_{B}': ZONE_NAME[int(zones[B][t])] if B in zones and t < len(zones[B]) else 'none'
                               for B in WEEKS if B}})
    return out


def value_levels(final_total, base, ltp, today_vol, every=20, va=0.7):
    """Textbook volume-profile levels per row: POC (busiest level) and the value area
    as the central `va` of volume (15th..85th volume percentile, a fast stand-in for
    growing outward from the POC). History = final aggregate minus today's ticks; each
    `every` rows today's ticks so far are added back and levels recomputed.
    ponytail: every=20 lags levels by up to 19 ticks; per-tick if that matters."""
    rows = len(ltp)
    idx = ltp.astype(int) - base
    v = np.asarray(final_total, dtype=float).copy()
    np.subtract.at(v, idx, today_vol)                       # history only
    poc, val, vah = (np.full(rows, np.nan) for _ in range(3))
    done = 0
    for r in range(0, rows, every):
        np.add.at(v, idx[done:r + 1], today_vol[done:r + 1])
        done = r + 1
        c = np.cumsum(v)
        sl = slice(r, min(r + every, rows))
        poc[sl] = base + int(np.argmax(v))
        val[sl] = base + int(np.searchsorted(c, (1 - va) / 2 * c[-1]))
        vah[sl] = base + int(np.searchsorted(c, (1 + va) / 2 * c[-1]))
    return poc, val, vah


def confluence_count(t, price, lines, exclude_w, tol=TOUCH):
    """How many lookbacks other than `exclude_w` have any line within `tol` of price at t."""
    near = {W for (W, _), arr in lines.items()
            if W != exclude_w and t < len(arr) and not np.isnan(arr[t]) and abs(arr[t] - price) <= tol}
    return len(near)


LINE_KIND = {'bot': 'edge', 'top': 'edge', 'poc': 'poc', 'val': 'va', 'vah': 'va'}


def nearby_lines(t, price, lines, exclude_w, tol=TOUCH):
    """{lookback: name of its nearest line} for other lookbacks with a line within tol."""
    out = {}
    for (W, name), arr in lines.items():
        if W == exclude_w or t >= len(arr) or np.isnan(arr[t]) or abs(arr[t] - price) > tol:
            continue
        if W not in out or abs(arr[t] - price) < abs(lines[(W, out[W])][t] - price):
            out[W] = name
    return out


def confluence_visits(E, ltp, lines):
    """Visits to every line (band edges, POC, VAL, VAH of each lookback), one event per
    tick tagged with its strongest confluence: how many other lookbacks have a line
    within TOUCH. Fakes shift the whole day's line set together, so confluence
    structure is kept at meaningless prices."""
    real = {k: (a, a) for k, a in lines.items()}
    out = []
    for kind, d in (('real', 0), ('fake_up', 1), ('fake_down', -1)):
        off = fake_offset(E, 0, d, 0.0) if d else 0.0
        shifted = {k: a + off for k, a in lines.items()}
        best = {}
        for (W, name), arr in shifted.items():
            n = min(len(ltp), len(arr))
            for v in scan_visits(ltp[:n], arr[:n], arr[:n]):
                t = v['tick']
                near = nearby_lines(t, arr[t], shifted, W)
                c = len(near)
                if t not in best or c > best[t]['conf']:
                    best[t] = {'date': E, 'kind': kind, 'tick': t, 'side': v['side'], 'line': f'{W}:{name}',
                               'conf': c, 'outcome_sym': v['outcome_sym'], 'level': float(arr[t]),
                               'combo': '+'.join(sorted([LINE_KIND[name]] + [LINE_KIND[x] for x in near.values()])),
                               'near_real': bool(d) and near_real(t, ltp[t], real)}
        out += best.values()
    return out


def features_from_codes(codes, base):
    """Per row: cells per colour, lime's bottom / brown's top (price, NaN if absent),
    gap between them, and the number of colour runs (ignoring transparent 16)."""
    cols = np.arange(codes.shape[1])
    lime, brown = codes == LIME, codes == BROWN
    has_l, has_b = lime.any(1), brown.any(1)
    lime_lo = np.where(has_l, np.where(lime, cols, 10 ** 9).min(1) + base, np.nan).astype(float)
    brown_hi = np.where(has_b, np.where(brown, cols, -1).max(1) + base, np.nan).astype(float)
    shown = codes != 16
    change = (np.diff(codes.astype(np.int16), axis=1) != 0) & shown[:, 1:]
    runs = shown[:, 0].astype(int) + (change & shown[:, 1:]).sum(1)
    return {'lime_n': lime.sum(1), 'brown_n': brown.sum(1), 'pink_n': (codes == 8).sum(1),
            'orange_n': (codes == 2).sum(1), 'lime_lo': lime_lo, 'brown_hi': brown_hi,
            'gap': lime_lo - brown_hi - 1, 'runs': runs}


TAPE_DIR = f"{FILEPATH}/experiments/feature_tape"


def tape_features(inst, W):
    """Zone features of one lookback's rows, keys prefixed w{W}_, plus the LTP."""
    rows = int(inst.curr_time_idx)
    codes = _combined_codes(inst.highLow['buy'][:rows], inst.lowHigh['buy'][:rows],
                            inst.highLow['sell'][:rows], inst.lowHigh['sell'][:rows])
    out = {f'w{W}_{k}': v.astype(np.float32) for k, v in features_from_codes(codes, inst.base_ltp).items()}
    out['ltp'] = inst.ltpdf[:rows, 0].astype(np.float64)
    return out


def save_tape(E, tape):
    os.makedirs(TAPE_DIR, exist_ok=True)
    np.savez_compressed(f'{TAPE_DIR}/{E}.npz', **tape)


CHECKPOINTS = [15, 30, 60, 120]        # minutes after the 09:15 open


def checkpoint_rows(times, minutes):
    """{minute: first row at or after 09:15 + minute} for the minutes the day reaches."""
    out = {}
    for m in minutes:
        h, mm = divmod(9 * 60 + 15 + m, 60)
        t = f'{h:02d}:{mm:02d}:00'
        r = next((i for i, x in enumerate(times) if x >= t), None)
        if r is not None:
            out[m] = r
    return out


def label_zone(zone, top, bot):
    """One label per row: the strips first, else lime/brown/transition/other."""
    return 'top' if top else 'bottom' if bot else ZONE_NAME[int(zone)]


def row_times(ticks):
    """Timestamp of each row: one row per tick the cleaner turns into a trade."""
    c, out = Algo1(), []
    for m in ticks:
        try:
            f = c.transform(m)
        except (TypeError, AttributeError, KeyError):
            continue
        if f is not None:
            out.append(str(m['timestamp']))
    return out


def edge_entries(mask, level, min_out=30):
    """Ticks where `mask` turns on after at least `min_out` ticks off: the start of each
    stay, its length (`run`) and `level` at that tick."""
    starts = np.r_[0, np.flatnonzero(np.diff(mask.astype(np.int8))) + 1]
    lens = np.diff(np.r_[starts, len(mask)])
    out = []
    for i, (s_, n) in enumerate(zip(starts, lens)):
        if mask[s_] and i > 0 and lens[i - 1] >= min_out:
            out.append({'tick': int(s_), 'run': int(n), 'level': float(level[s_])})
    return out


def edge_masks(inst):
    """Per row: LTP above every lime bin (top strip) / below every brown bin (bottom
    strip), and the prices of lime's top and brown's bottom (the strip's inner edge)."""
    rows = int(inst.curr_time_idx)
    codes = _combined_codes(inst.highLow['buy'][:rows], inst.lowHigh['buy'][:rows],
                            inst.highLow['sell'][:rows], inst.lowHigh['sell'][:rows])
    cols = np.arange(codes.shape[1])
    lime, brown = codes == LIME, codes == BROWN
    lime_hi = np.where(lime, cols, -1).max(1)
    brown_lo = np.where(brown, cols, np.iinfo(np.int32).max).min(1)
    c = np.clip(inst.ltpdf[:rows, 0].astype(int) - inst.base_ltp, 0, codes.shape[1] - 1)
    top = lime.any(1) & (c > lime_hi)
    bot = brown.any(1) & (c < brown_lo)
    return top, inst.base_ltp + lime_hi.astype(float), bot, inst.base_ltp + brown_lo.astype(float)


def edge_events(E, edges, min_out=30):
    """Entries into each lookback's top/bottom strip, with how many other lookbacks are
    in the same-side strip at that tick ('agree'). Top = 'above' (long), bottom = short."""
    out = []
    for W, (top, top_lvl, bot, bot_lvl) in edges.items():
        for side, mask, lvl, k in (('above', top, top_lvl, 0), ('below', bot, bot_lvl, 2)):
            for e in edge_entries(mask, lvl, min_out):
                t = e['tick']
                agree = sum(1 for V, m in edges.items() if V != W and t < len(m[k]) and m[k][t])
                out.append({'date': E, 'weeks': W, 'side': side, 'agree': agree, **e})
    return out


def exit_attempts(ltp, bot, top, min_inside=1, turn=TURN):
    """Price that sat strictly inside the band for >= min_inside ticks in a row and then
    touches an edge: up into lime (top) or down into brown (bot). Outcome against the
    edge at the touch: 'rally' = `turn` further into that zone first, 'fail' = `turn`
    back toward the band first, else 'unresolved'. NaN-band ticks are skipped."""
    out, inside = [], 0
    for t in range(len(ltp)):
        lo, hi, p = bot[t], top[t], ltp[t]
        if np.isnan(lo) or np.isnan(hi):
            continue
        if lo < p < hi:
            inside += 1
            continue
        if inside >= min_inside:
            up = p >= hi
            edge, sign = (hi, 1) if up else (lo, -1)
            outcome = 'unresolved'
            for q in ltp[t:]:
                if sign * (q - edge) >= turn:
                    outcome = 'rally'
                    break
                if sign * (edge - q) >= turn:
                    outcome = 'fail'
                    break
            out.append({'tick': t, 'dir': 'up' if up else 'down', 'inside': inside, 'outcome': outcome})
        inside = 0
    return out


def band_exits(E, ltp, bands):
    """exit_attempts on each lookback's real band and its two fake copies."""
    out = []
    for W, (bot, top) in bands.items():
        n = min(len(ltp), len(bot))
        width = top[:n] - bot[:n]
        if np.all(np.isnan(width)):
            continue
        med = float(np.nanmedian(width))
        for kind, off in {'real': 0.0, 'fake_up': fake_offset(E, W, 1, med),
                          'fake_down': fake_offset(E, W, -1, med)}.items():
            for e in exit_attempts(ltp[:n], bot[:n] + off, top[:n] + off):
                out.append({'date': E, 'weeks': W, 'kind': kind,
                            'near_real': kind != 'real' and near_real(e['tick'], ltp[e['tick']], bands), **e})
    return out


ZONE_NAME = {LIME_Z: 'lime', BROWN_Z: 'brown', TRANS_Z: 'transition', OTHER_Z: 'other'}


def established_stays(z, min_run=MIN_RUN):
    """(label, first tick, length) of every stay of at least min_run ticks, in order;
    shorter stays (boundary flicker) are dropped."""
    starts = np.r_[0, np.flatnonzero(np.diff(z)) + 1]
    lens = np.diff(np.r_[starts, len(z)])
    return [(int(z[s]), int(s), int(n)) for s, n in zip(starts, lens) if n >= min_run]


def nested_events(E, zones, near=10, min_run=MIN_RUN):
    """Each established entry into lookback W's transition zone: a 120+ tick stay in
    lime or brown followed (flicker ignored) by a 120+ tick stay in the transition
    zone. At the first tick of that transition stay, where the LTP sat in lookback
    W+1, plus that day's base rates and where price settled after the gap."""
    out = []
    for W in sorted(zones):
        if W == 0 or W + 1 not in zones:
            continue
        (z, _), (z2, d2) = zones[W], zones[W + 1]
        n = min(len(z), len(z2))
        z, z2, d2 = z[:n], z2[:n], d2[:n]
        stays = established_stays(z, min_run)
        base_trans, base_near = (z2 == TRANS_Z).mean(), (np.abs(d2) <= near).mean()
        for i in range(1, len(stays)):
            (prev, _, prev_n), (cur, k, cur_n) = stays[i - 1], stays[i]
            if cur != TRANS_Z or prev not in (LIME_Z, BROWN_Z):
                continue
            after = ZONE_NAME[stays[i + 1][0]] if i + 1 < len(stays) else 'none'
            out.append({'date': E, 'weeks': W, 'tick': k,
                        'from': ZONE_NAME[prev], 'run_before': prev_n, 'run_gap': cur_n,
                        'settled_next': after,
                        'next_zone': ZONE_NAME[int(z2[k])],
                        'next_dist': d2[k], 'base_next_trans': base_trans, 'base_next_near': base_near})
    return out


def run_day(args):
    i, dates, min_run = args
    E, ticks, out, zones, bands, ltp, std, edges, tape = dates[i], day_records(dates[i]), [], {}, {}, None, {}, {}, {}
    for W in WEEKS:
        start = week_start(E, W) if W else E
        if start < dates[0]:
            continue        # not enough recorded history for this lookback
        days = [d for d in dates[:i] if d >= start]
        N = len(days)
        inst = Delta_analysis()
        hist = [p for p in (profile(d) for d in days) if not p.empty]
        if hist:
            p = pd.concat(hist, ignore_index=True)
            inst.add_aggdf(p['ltp'], p['buy'], p['sell'])
        start_day(inst, E)
        for t in ticks:
            inst.parse(t)
        if inst.curr_time_idx:
            out.append({'weeks': W, 'start': start, **summarise(inst, E, N, min_run)})
            zones[W] = row_zones(inst)
            if W:
                bands[W] = band_edges(inst)
                edges[W] = edge_masks(inst)
                tape.update(tape_features(inst, W))
                rows_ = inst.curr_time_idx
                std[W] = value_levels(inst.aggdf_buy + inst.aggdf_sell, inst.base_ltp, inst.ltpdf[:rows_, 0],
                                      inst.ltpdf[:rows_, 1] + inst.ltpdf[:rows_, 2])
                ltp = inst.ltpdf[:inst.curr_time_idx, 0].copy()
    print(f"[regime_layout] {E} done", flush=True)
    visits = band_visits(E, ltp, bands, {W: zones[W][0] for W in bands}) if ltp is not None else []
    exits = band_exits(E, ltp, bands) if ltp is not None else []
    zw = {W: zones[W][0] for W in bands}
    stdv = [] if ltp is None else (
        [{'level': 'va', **v} for v in band_visits(E, ltp, {W: (l[1], l[2]) for W, l in std.items()}, zw)] +
        [{'level': 'poc', **v} for v in band_visits(E, ltp, {W: (l[0], l[0]) for W, l in std.items()}, zw)])
    lines = {}
    for W in bands:
        lines.update({(W, 'bot'): bands[W][0], (W, 'top'): bands[W][1], (W, 'poc'): std[W][0],
                      (W, 'val'): std[W][1], (W, 'vah'): std[W][2]})
    conf = confluence_visits(E, ltp, lines) if ltp is not None else []
    if tape:
        save_tape(E, tape)
    dz = []
    if ltp is not None:
        cp = checkpoint_rows(row_times(ticks), CHECKPOINTS)
        for W in bands:
            for m, r in cp.items():
                if r < len(zones[W][0]):
                    dz.append({'date': E, 'weeks': W, 'minute': m, 'row': r, 'ltp': float(ltp[r]),
                               'zone': label_zone(zones[W][0][r], edges[W][0][r], edges[W][2][r])})
    return out, nested_events(E, zones, min_run=min_run), visits, exits, stdv, conf, edge_events(E, edges), dz


def good_dates():
    out = []
    for f in sorted(glob.glob(tick_path('*'))):
        ltp = pd.read_csv(f, usecols=['last_price'])['last_price']
        if len(ltp) > MIN_TICKS and ltp.max() - ltp.min() >= MIN_RANGE:
            out.append(os.path.basename(f)[:10])
    return out


def plot(df, out):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    df = df.assign(date=pd.to_datetime(df['date']))
    panels = [
        ('pct_ordered', '% of rows (with both) where brown is entirely below lime'),
        ('pct_ltp_mid', '% of the day the LTP is NOT in lime or brown'),
        ('flips', 'lime↔brown crossings per day'),
        ('vwap_band_flips', 'baseline: crossings of a same-width band at the window VWAP'),
    ]
    fig, axes = plt.subplots(len(panels), 1, figsize=(13, 13), sharex=True)
    for ax, (col, title) in zip(axes, panels):
        for W, g in df.groupby('weeks'):
            ax.plot(g['date'], g[col].rolling(5, min_periods=1).mean(), lw=2,
                    label='today only' if W == 0 else f'{W} wk')
        ax.set_title(title + ' (5-day rolling mean)', fontsize=10)
        ax.grid(alpha=.2)
    axes[0].legend(ncol=len(WEEKS), fontsize=8)
    fig.tight_layout()
    fig.savefig(f'{out}/regime_layout.png', dpi=110)


def plot_gap(df, out):
    """Transition-gap width vs brown->lime crossings, one column per Wednesday lookback.
    Only days the LTP spent time in brown: elsewhere a crossing was never possible."""
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    weeks = [w for w in WEEKS if w]
    fig, axes = plt.subplots(2, len(weeks), figsize=(16, 8), sharex=True, sharey='row')
    edges = np.array([0, 15, 30, 45, 60, 90, 120, 200])
    for col, W in enumerate(weeks):
        d = df[(df.weeks == W) & (df.pct_ltp_brown > 0)].dropna(subset=['band_width_med'])
        x, y = d.band_width_med.clip(upper=edges[-1] - 1), d.brown_to_lime
        top, bot = axes[0, col], axes[1, col]
        top.scatter(x, y, s=14, alpha=.6, color='#1f4e9c', lw=0)
        top.set_yscale('symlog', linthresh=1)
        top.set_title(f'{W}-week lookback  (n={len(d)} days)', fontsize=10)
        b = pd.cut(x, edges, include_lowest=True)
        g = d.assign(bin=b).groupby('bin', observed=True)
        mid = [iv.mid for iv in g.size().index]
        pct = g.brown_to_lime.apply(lambda s: (s > 0).mean() * 100)
        bot.bar(mid, pct, width=np.diff(edges)[:len(mid)] * .9, color='#1f4e9c', alpha=.8)
        for m, v, n in zip(mid, pct, g.size()):
            bot.text(m, v + 2, f'{v:.0f}%\nn={n}', ha='center', fontsize=7)
        for a in (top, bot):
            a.grid(alpha=.2)
        bot.set_xlabel("day's median gap, brown top → lime bottom (pts)")
    axes[0, 0].set_ylabel('brown→lime crossings that day')
    axes[1, 0].set_ylabel('% of days with ≥1 brown→lime')
    axes[1, 0].set_ylim(0, 110)
    fig.suptitle('Transition gap width vs brown→lime crossings (days the LTP was in brown and the bands were ordered)')
    fig.tight_layout()
    fig.savefig(f'{out}/gap_vs_crossings.png', dpi=110)


def pair_table(bv):
    """Symmetric back rate at lookback A's band, split by lookback B's zone relative to
    the side the visit came from, real vs fake (fakes near a real band dropped)."""
    d = bv[(bv.kind == 'real') | ~bv.near_real.astype(bool)]
    d = d.assign(kind=d.kind.str.replace(r'_(up|down)', '', regex=True))
    parts = []
    for B in (w for w in WEEKS if w):
        x = d[(d.weeks != B) & (d[f'z_{B}'] != 'none')]     # B not computed that day: no information
        parts.append(pd.DataFrame({'A': x.weeks, 'B': B, 'kind': x.kind, 'date': x.date,
                                   'state': [zone_relation(sd, z) for sd, z in zip(x.side, x[f'z_{B}'])],
                                   'o': x.outcome_sym}))
    long = pd.concat(parts, ignore_index=True)
    rows = []
    for (A, B, state, kind), g in long.groupby(['A', 'B', 'state', 'kind']):
        back, n = int((g.o == 'back').sum()), int(g.o.isin(['back', 'in']).sum())
        p = back / n if n else np.nan
        rows.append({'A': A, 'B': B, 'state': state, 'kind': kind, 'n': n, 'days': g.date.nunique(),
                     'back_rate': p * 100, 'ci': 1.96 * np.sqrt(p * (1 - p) / n) * 100 if n else np.nan})
    return pd.DataFrame(rows, columns=['A', 'B', 'state', 'kind', 'n', 'days', 'back_rate', 'ci'])


def visit_summary(bv, by='shared'):
    """Per lookback x real/fake x solo/shared: visits, days, outcome shares, return
    rate (moving edges) and return rate against edges frozen at the visit's start.
    Fake visits near a real band are dropped: they'd measure the real band."""
    d = bv[(bv.kind == 'real') | ~bv.near_real]
    d = d.assign(kind=d.kind.str.replace(r'_(up|down)', '', regex=True),
                 where=np.where(d[by], 'shared', 'solo'))
    rate = lambda oc, n: round((oc.get('edge_rejection', 0) + oc.get('stall_return', 0))
                               / (n - oc.get('unresolved', 0)) * 100) if n > oc.get('unresolved', 0) else np.nan
    rows = []
    for (W, kind, where), g in d.groupby(['weeks', 'kind', 'where']):
        oc, ocf = g.outcome.value_counts(), g.outcome_frozen.value_counts()
        rows.append({'weeks': W, 'kind': kind, 'where': where, 'visits': len(g), 'days': g.date.nunique(),
                     **{k: round(oc.get(k, 0) / len(g) * 100) for k in
                        ('edge_rejection', 'stall_return', 'pass_through', 'unresolved')},
                     'return_rate': rate(oc, len(g)), 'return_rate_frozen': rate(ocf, len(g))})
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--workers', type=int, default=8)
    ap.add_argument('--limit', type=int, default=0, help='only the last LIMIT days (smoke test)')
    ap.add_argument('--min-run', type=int, default=MIN_RUN, help='ticks a stay must last to count')
    a = ap.parse_args()
    dates = good_dates()
    for d in dates:          # build missing profiles once, serially, before workers read them
        profile(d)
    idx = day_indices(len(dates), a.limit)
    with Pool(a.workers) as pool:
        results = list(pool.imap(run_day, [(i, dates, a.min_run) for i in idx]))
    out = f'{OUT_DIR}/hold{a.min_run}'
    os.makedirs(out, exist_ok=True)
    df = pd.DataFrame([r for rows, *_ in results for r in rows])
    bv = pd.DataFrame([v for _, _, vs, *_ in results for v in vs])
    bv.to_csv(f'{out}/band_visits.csv', index=False)
    pd.DataFrame([e for _, _, _, ex, *_ in results for e in ex]).to_csv(f'{out}/band_exits.csv', index=False)
    pd.DataFrame([v for r in results for v in r[4]]).to_csv(f'{out}/std_visits.csv', index=False)
    pd.DataFrame([v for r in results for v in r[5]]).to_csv(f'{out}/confluence.csv', index=False)
    pd.DataFrame([v for r in results for v in r[6]]).to_csv(f'{out}/edge_events.csv', index=False)
    pd.DataFrame([v for r in results for v in r[7]]).to_csv(f'{out}/day_zones.csv', index=False)
    pd.DataFrame([e for _, ev, *_ in results for e in ev]).to_csv(f'{out}/nested_events.csv', index=False)
    df.to_csv(f'{out}/regime_layout.csv', index=False)
    plot(df, out)
    plot_gap(df, out)
    print(df.groupby('weeks')[['pct_ordered', 'pct_ltp_lime', 'pct_ltp_brown', 'pct_ltp_mid',
                           'flips', 'vwap_band_flips', 'lime_runs', 'brown_runs']].median().round(2))
    if len(bv):
        pt = pair_table(bv)
        pt.to_csv(f'{out}/pair_zones.csv', index=False)
        if not pt.empty:
            cell = pt.assign(txt=[f"{r:.0f}±{c:.0f} (n={n})" if n else '-' for r, c, n in zip(pt.back_rate, pt.ci, pt.n)])
            print('\n-- symmetric back rate at A\'s band by B\'s zone (real | fake) --')
            print(cell.pivot_table(index=['A', 'B'], columns=['state', 'kind'], values='txt', aggfunc='first').to_string())
        for by in ('shared', 'edge_near'):
            print(f'\n-- solo/shared by {by} --')
            print(visit_summary(bv, by).to_string(index=False))
    print(f"{len(dates)} good days; wrote {out}/")


if __name__ == '__main__':
    main()
