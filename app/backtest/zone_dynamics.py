"""
Event studies on the per-tick zone feature tape (feature_tape/{date}.npz): when a
zone feature changes fast, what does price do next? Uses only rows <= t for the
event and price strictly after t for the outcome.

    cd app && python -m backtest.zone_dynamics
"""
import glob
import os

import numpy as np
import pandas as pd

from backtest.regime_layout import TAPE_DIR

SPLIT = '2026-10-01'
HORIZONS = [60, 300, 1000]


def change_events(x, k, thr):
    """First tick of each episode where x moved by `thr` (relative; < 0 = drop, > 0 =
    jump) over the last k ticks. Ticks with a NaN or zero base are ignored."""
    x = np.asarray(x, dtype=float)
    base = np.r_[np.full(k, np.nan), x[:-k]] if k < len(x) else np.full(len(x), np.nan)
    with np.errstate(divide='ignore', invalid='ignore'):
        d = np.where(base > 0, (x - base) / base, np.nan)
    hit = (d <= thr) if thr < 0 else (d >= thr)
    hit &= ~np.isnan(d)
    first = hit & ~np.r_[False, hit[:-1]]
    return np.flatnonzero(first)


def load_tapes():
    return {os.path.basename(f)[:10]: dict(np.load(f)) for f in sorted(glob.glob(f'{TAPE_DIR}/*.npz'))}


def where_is(ltp, lime_lo, brown_hi):
    return np.where(ltp >= lime_lo, 'lime', np.where(ltp <= brown_hi, 'brown', 'gap'))


def study(tapes, W, feat, k, thr, every=50):
    """Events (and baseline ticks) with the move over the k ticks before and each horizon after."""
    rows = []
    for d, tp in tapes.items():
        key = f'w{W}_{feat}'
        if key not in tp:
            continue
        ltp, n = tp['ltp'], len(tp['ltp'])
        loc = where_is(ltp, tp[f'w{W}_lime_lo'], tp[f'w{W}_brown_hi'])
        ev = change_events(tp[key], k, thr)
        base = np.arange(k, n, every)
        for kind, ticks in (('event', ev), ('base', base)):
            for t in ticks:
                if t < k or t + max(HORIZONS) >= n:
                    continue
                rows.append({'date': d, 'kind': kind, 'loc': loc[t], 'pre': ltp[t] - ltp[t - k],
                             **{f'f{h}': ltp[t + h] - ltp[t] for h in HORIZONS}})
    return pd.DataFrame(rows)


def summarise(df):
    """Rush = mean |move| after events / after baseline ticks; drift = mean signed move."""
    ev, b = df[df.kind == 'event'], df[df.kind == 'base']
    if len(ev) < 30:
        return None
    out = {'events': len(ev), 'days': ev.date.nunique(),
           'pre_rush': ev.pre.abs().mean() / b.pre.abs().mean()}
    for h in HORIZONS:
        out[f'rush{h}'] = ev[f'f{h}'].abs().mean() / b[f'f{h}'].abs().mean()
        out[f'cont{h}'] = (np.sign(ev[f'f{h}']) == np.sign(ev.pre)).mean() * 100
    for loc in ('lime', 'gap', 'brown'):
        e = ev[ev['loc'] == loc]
        out[f'drift300_{loc}'] = e.f300.mean() if len(e) >= 15 else np.nan
        out[f'n_{loc}'] = len(e)
    return out


def scan(tapes):
    rows = []
    for W in (1, 2, 3, 4):
        for feat in ('lime_n', 'brown_n', 'gap', 'pink_n', 'orange_n', 'runs'):
            for k in (20, 100):
                for thr in (-0.5, -0.25, 0.25, 0.5):
                    s = summarise(study(tapes, W, feat, k, thr))
                    if s:
                        rows.append({'W': W, 'feat': feat, 'k': k, 'thr': thr, **s})
    return pd.DataFrame(rows)


if __name__ == '__main__':
    tapes = load_tapes()
    train = {d: t for d, t in tapes.items() if d < SPLIT}
    res = scan(train)
    res.to_csv(f'{TAPE_DIR}/../zone_dynamics_train_scan.csv', index=False)
    pd.set_option('display.width', 250)
    cols = ['W', 'feat', 'k', 'thr', 'events', 'days', 'pre_rush', 'rush60', 'rush300', 'rush1000',
            'cont300', 'drift300_lime', 'drift300_gap', 'drift300_brown']
    print('Biggest forward rush (300 ticks), train only:')
    print(res.sort_values('rush300', ascending=False)[cols].head(15).round(2).to_string(index=False))
    print('\nLargest directional drift after events, by where price sat:')
    res['maxdrift'] = res[['drift300_lime', 'drift300_gap', 'drift300_brown']].abs().max(axis=1)
    print(res.sort_values('maxdrift', ascending=False)[cols].head(15).round(1).to_string(index=False))
