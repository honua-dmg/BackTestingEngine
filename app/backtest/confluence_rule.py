"""
Trade the confluence bounce: when price comes onto a level that another lookback
also has a line near, fade into it (long from above, short from below), with a
target, a stop beyond the level and a time limit. Fills use the book: buy at the
ask, sell at the bid, on the tick after the signal. Costs per round trip are
subtracted in the report.

Design on 2026-03..09 (train), judge once on 2026-10..12 (test).

    cd app && python -m backtest.confluence_rule
"""
import argparse
import itertools
from multiprocessing import Pool

import numpy as np
import pandas as pd

from cleanData import Algo1
from backtest.regime_layout import OUT_DIR, day_records

SPLIT = '2026-10-01'          # train < SPLIT <= test


def trade(bid, ask, t, long, level, target, stop, max_hold):
    """One trade from a signal at row t. Enter at row t+1 (ask if long, bid if short);
    exit at the first row where the exit-side price reaches entry +/- target ('target')
    or level -/+ stop ('stop'), after max_hold rows ('time'), or at the last row ('eod').
    'skip' if there's no next row or the entry is already past the stop."""
    n = len(bid)
    if t + 1 >= n:
        return {'reason': 'skip'}
    e = t + 1
    entry = ask[e] if long else bid[e]
    tgt = entry + target if long else entry - target
    stp = level - stop if long else level + stop
    if (entry <= stp) if long else (entry >= stp):
        return {'reason': 'skip'}
    for k in range(e + 1, n):
        px = bid[k] if long else ask[k]
        reason = ('target' if (px >= tgt if long else px <= tgt) else
                  'stop' if (px <= stp if long else px >= stp) else
                  'time' if k - e >= max_hold else
                  'eod' if k == n - 1 else None)
        if reason:
            return {'reason': reason, 'entry_row': e, 'exit_row': k,
                    'pnl': (px - entry) if long else (entry - px)}
    return {'reason': 'skip'}


def simulate(events, bid, ask, target, stop, max_hold):
    """Events in tick order, one position at a time; signals during a trade are ignored."""
    out, busy_until = [], -1
    for ev in sorted(events, key=lambda e: e['tick']):
        if ev['tick'] <= busy_until:
            continue
        r = trade(bid, ask, ev['tick'], ev['side'] == 'above', ev['level'], target, stop, max_hold)
        if r['reason'] == 'skip':
            continue
        busy_until = r['exit_row']
        out.append({**ev, **r})
    return out


def day_book(d):
    """(bid, ask) per row: one row per tick the cleaner turns into a trade, the same
    rows Delta_analysis makes, so confluence event ticks index straight into it."""
    c, bid, ask = Algo1(), [], []
    for m in day_records(d):
        try:
            f = c.transform(m)
        except (TypeError, AttributeError, KeyError):
            continue
        if f is None:
            continue
        b, a, ltp = float(f['bid']), float(f['ask']), float(f['ltp'])
        if not 0 < b < a:                 # no usable book on this tick: trade at the LTP
            b = a = ltp
        bid.append(b)
        ask.append(a)
    return d, np.array(bid), np.array(ask)


COST = 15.0      # points per round trip: STT 0.05% of ~26k sell (~13) + exchange/stamp/brokerage (~2)
GRID = dict(target=[20, 30, 45, 60, 90], stop=[10, 20, 35, 50], max_hold=[300, 1000, 3000], conf=[0, 1, 2])


def run_grid(events, books, combos, cost=COST):
    """Per parameter set: trades, mean net points/trade, win rate, and a day-resampled
    95% interval on the mean net (whole days resampled, since trades cluster by day)."""
    rng = np.random.default_rng(0)
    rows = []
    by_day = {d: g.to_dict('records') for d, g in events.groupby('date')}
    for target, stop, max_hold, conf in combos:
        per_day = {}
        for d, ev in by_day.items():
            if d not in books:
                continue
            bid, ask = books[d]
            tr = simulate([e for e in ev if e['conf'] >= conf], bid, ask, target, stop, max_hold)
            if tr:
                per_day[d] = np.array([t['pnl'] for t in tr]) - cost
        if not per_day:
            continue
        sums = np.array([v.sum() for v in per_day.values()]); cnts = np.array([len(v) for v in per_day.values()])
        allp = np.concatenate(list(per_day.values()))
        boot = [sums[i].sum() / cnts[i].sum() for i in (rng.integers(0, len(sums), len(sums)) for _ in range(1000))]
        lo, hi = np.percentile(boot, [2.5, 97.5])
        rows.append(dict(target=target, stop=stop, max_hold=max_hold, conf=conf, trades=len(allp),
                         days=len(per_day), net=allp.mean(), gross=allp.mean() + cost,
                         win=(allp + cost > 0).mean() * 100, lo=lo, hi=hi, total=allp.sum()))
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--workers', type=int, default=9)
    ap.add_argument('--hold', type=int, default=120, help='which hold{N} experiment folder to read')
    a = ap.parse_args()
    src = f'{OUT_DIR}/hold{a.hold}'
    ev = pd.read_csv(f'{src}/confluence.csv')
    real = ev[ev.kind == 'real']
    fake = ev[(ev.kind != 'real') & ~ev.near_real]
    with Pool(a.workers) as pool:
        books = {d: (b, k) for d, b, k in pool.map(day_book, sorted(ev.date.unique()))}
    combos = list(itertools.product(*GRID.values()))
    train = run_grid(real[real.date < SPLIT], books, combos)
    train = train[train.trades >= 100].sort_values('lo', ascending=False)
    train.to_csv(f'{src}/rule_train_grid.csv', index=False)
    print('TRAIN (2026-03..09), top 10 by lower bound of net points/trade:')
    print(train.head(10).round(1).to_string(index=False))
    pick = [tuple(r) for r in train.head(3)[list(GRID)].itertuples(index=False)]
    print('\nTEST (2026-10..12), top 3 train rules, judged once:')
    test_real = run_grid(real[real.date >= SPLIT], books, pick).assign(levels='real')
    test_fake = run_grid(fake[fake.date >= SPLIT], books, pick).assign(levels='fake')
    out = pd.concat([test_real, test_fake]).sort_values(list(GRID) + ['levels'])
    out.to_csv(f'{src}/rule_test.csv', index=False)
    print(out.round(1).to_string(index=False))


if __name__ == '__main__':
    main()
