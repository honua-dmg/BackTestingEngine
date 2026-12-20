"""
Trade back toward the volume when the lookbacks line up: alignment score = number of
lookbacks putting the LTP in lime minus in brown. Reaching +k -> short toward the
transition zones below; -k -> long toward those above.

Target A: the nearest transition-zone edge in the trade's direction (any lookback).
Target B: a fixed lookback's edge (tgt_1..tgt_4). Targets are frozen at the signal.

Design on 2026-03..09, judge once on 2026-10..12.

    cd app && python -m backtest.align_rule
"""
import itertools
from multiprocessing import Pool

import numpy as np
import pandas as pd

from backtest.confluence_rule import day_book
from backtest.regime_layout import OUT_DIR
from backtest.zone_dynamics import load_tapes

SPLIT = '2026-10-01'
WEEKS = (1, 2, 3, 4)


def align_events(tape, k, quiet=30):
    """Ticks where |score| first reaches k after `quiet` ticks without, with side and
    targets: short -> lime bottoms below price, long -> brown tops above price."""
    ltp = tape['ltp']
    n = len(ltp)
    present = [W for W in WEEKS if f'w{W}_lime_lo' in tape]
    score = np.zeros(n)
    for W in present:
        score += (ltp >= tape[f'w{W}_lime_lo']).astype(int) - (ltp <= tape[f'w{W}_brown_hi']).astype(int)
    out = []
    for sign, side in ((1, 'short'), (-1, 'long')):
        hit = sign * score >= k
        for t in np.flatnonzero(hit):
            if t < quiet or hit[t - quiet:t].any():
                continue
            p = ltp[t]
            tg = {}
            for W in present:
                x = tape[f'w{W}_lime_lo'][t] if side == 'short' else tape[f'w{W}_brown_hi'][t]
                ok = (x < p) if side == 'short' else (x > p)
                tg[f'tgt_{W}'] = float(x) if ok and not np.isnan(x) else np.nan
            vals = [v for v in tg.values() if not np.isnan(v)]
            tg['tgt_A'] = (max(vals) if side == 'short' else min(vals)) if vals else np.nan
            out.append({'tick': int(t), 'side': side, **tg})
    return sorted(out, key=lambda e: e['tick'])


def trade_to(bid, ask, t, long, tgt_px, stop, max_hold):
    """Enter at row t+1 (ask long / bid short); exit when the exit-side price reaches
    tgt_px ('target'), entry -/+ stop ('stop'), after max_hold rows ('time') or at the
    last row ('eod'). 'skip' if no next row, no target, or entry already past it."""
    n = len(bid)
    if t + 1 >= n or np.isnan(tgt_px):
        return {'reason': 'skip'}
    e = t + 1
    entry = ask[e] if long else bid[e]
    if (entry >= tgt_px) if long else (entry <= tgt_px):
        return {'reason': 'skip'}
    stp = entry - stop if long else entry + stop
    for k in range(e + 1, n):
        px = bid[k] if long else ask[k]
        reason = ('target' if (px >= tgt_px if long else px <= tgt_px) else
                  'stop' if (px <= stp if long else px >= stp) else
                  'time' if k - e >= max_hold else
                  'eod' if k == n - 1 else None)
        if reason:
            return {'reason': reason, 'exit_row': k, 'pnl': (px - entry) if long else (entry - px)}
    return {'reason': 'skip'}


def run(events, books, params, cost):
    """Per parameter set, one position at a time: trades, net/gross per trade and a
    day-resampled 95% interval on the net."""
    rng = np.random.default_rng(0)
    rows = []
    for p in params:
        per_day = {}
        for d, evs in events[p['k']].items():
            if d not in books:
                continue
            bid, ask = books[d]
            busy, pnl = -1, []
            for e in evs:
                if e['tick'] <= busy:
                    continue
                r = trade_to(bid, ask, e['tick'], e['side'] == 'long', e.get(f"tgt_{p['target']}", np.nan),
                             p['stop'], p['max_hold'])
                if r['reason'] != 'skip':
                    busy = r['exit_row']
                    pnl.append(r['pnl'] - cost)
            if pnl:
                per_day[d] = np.array(pnl)
        if not per_day:
            continue
        sums = np.array([v.sum() for v in per_day.values()])
        cnts = np.array([len(v) for v in per_day.values()])
        allp = np.concatenate(list(per_day.values()))
        boot = [sums[i].sum() / cnts[i].sum() for i in (rng.integers(0, len(sums), len(sums)) for _ in range(1000))]
        lo, hi = np.percentile(boot, [2.5, 97.5])
        rows.append(dict(**p, trades=len(allp), days=len(per_day), net=allp.mean(), gross=allp.mean() + cost,
                         win=(allp + cost > 0).mean() * 100, lo=lo, hi=hi))
    return pd.DataFrame(rows)


GRID = dict(k=[3, 4], target=['A', 1, 2, 3, 4], stop=[25, 50, 100], max_hold=[1000, 3000, 10 ** 6])
MODELS = {'options': (3.0, True), 'futures': (15.0, False)}     # cost points, fill at mid


def main():
    tapes = load_tapes()
    with Pool(9) as pool:
        raw = {d: (b, k) for d, b, k in pool.map(day_book, sorted(tapes))}
    events = {k: {d: align_events(tp, k) for d, tp in tapes.items()} for k in GRID['k']}
    params = [dict(zip(GRID, v)) for v in itertools.product(*GRID.values())]
    pd.set_option('display.width', 250)
    for model, (cost, mid) in MODELS.items():
        books = {d: (((b + k) / 2,) * 2 if mid else (b, k)) for d, (b, k) in raw.items()}
        split = lambda test: {k: {d: v for d, v in ev.items() if (d >= SPLIT) == test} for k, ev in events.items()}
        train = run(split(False), books, params, cost)
        train = train[train.trades >= 60].sort_values('lo', ascending=False)
        train.to_csv(f'{OUT_DIR}/align_{model}_train.csv', index=False)
        print(f'\n===== {model}: cost {cost:g} pts, fills at {"mid" if mid else "bid/ask"} =====')
        print(f'TRAIN: {len(params)} rules; net > 0 on {(train.net > 0).sum()} of {len(train)} with >= 60 trades')
        for name, sub in (('A (nearest zone)', train[train.target == 'A']),
                          ('B (fixed lookback)', train[train.target != 'A'])):
            print(f'-- best 3 {name} by lower bound:')
            print(sub.head(3).round(1).to_string(index=False))
            pick = [dict(zip(GRID, r)) for r in sub.head(1)[list(GRID)].itertuples(index=False)]
            t = run(split(True), books, pick, cost)
            print(f'   TEST (judged once): ' + t.round(1).to_string(index=False).replace('\n', '\n   '))


if __name__ == '__main__':
    main()
