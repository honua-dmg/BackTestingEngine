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

FAMILIES = {
    # fade the confluence touch: long from above, short from below
    'fade': dict(file='confluence.csv',
                 grid=dict(target=[20, 30, 45, 60, 90], stop=[10, 20, 35, 50], max_hold=[300, 1000, 3000],
                           conf=[0, 1, 2])),
    # follow price into a lookback's top/bottom strip (new window extreme)
    # one trade a day: read a lookback's zone at a checkpoint, hold to the close or a wide stop
    'daily': dict(file='day_zones.csv',
                  grid=dict(minute=[15, 30, 60, 120], weeks=[1, 2, 3, 4], mode=['trend', 'edge', 'revert'],
                            stop=[10 ** 6, 50, 100], target=[10 ** 6], max_hold=[10 ** 6])),
    'edge': dict(file='edge_events.csv',
                 grid=dict(target=[40, 80, 150, 300], stop=[0, 15, 40], max_hold=[1000, 3000, 10 ** 6],
                           agree=[0, 1, 2, 3], confirm=[0, 60], weeks=[0, 1, 4])),
}


def select(ev, p):
    """Signals for parameter set p: fade filters on confluence; edge filters on
    agreement and lookback, and with confirm=k enters k ticks after the strip entry
    only if price is still in the strip then."""
    if 'conf' in p:
        return ev[ev.conf >= p['conf']]
    if 'mode' in p:
        up, down = {'trend': ({'top', 'lime'}, {'bottom', 'brown'}), 'edge': ({'top'}, {'bottom'}),
                    'revert': ({'bottom', 'brown'}, {'top', 'lime'})}[p['mode']]
        ev = ev[(ev.minute == p['minute']) & (ev.weeks == p['weeks']) & ev.zone.isin(up | down)]
        return ev.assign(tick=ev.row, level=ev.ltp, side=np.where(ev.zone.isin(up), 'above', 'below'))
    ev = ev[ev.agree >= p['agree']]
    if p['weeks']:
        ev = ev[ev.weeks == p['weeks']]
    if p['confirm']:
        ev = ev[ev.run > p['confirm']].assign(tick=lambda d: d.tick + p['confirm'])
    return ev


def run_grid(events, books, params, cost=COST):
    """Per parameter set: trades, mean net points/trade, win rate, and a day-resampled
    95% interval on the mean net (whole days resampled, since trades cluster by day)."""
    rng = np.random.default_rng(0)
    rows = []
    for p in params:
        per_day = {}
        for d, g in select(events, p).groupby('date'):
            if d not in books:
                continue
            bid, ask = books[d]
            tr = simulate(g.to_dict('records'), bid, ask, p['target'], p['stop'], p['max_hold'])
            if tr:
                per_day[d] = np.array([t['pnl'] for t in tr]) - cost
        if not per_day:
            continue
        sums = np.array([v.sum() for v in per_day.values()])
        cnts = np.array([len(v) for v in per_day.values()])
        allp = np.concatenate(list(per_day.values()))
        boot = [sums[i].sum() / cnts[i].sum() for i in (rng.integers(0, len(sums), len(sums)) for _ in range(1000))]
        lo, hi = np.percentile(boot, [2.5, 97.5])
        rows.append(dict(**p, trades=len(allp), days=len(per_day), net=allp.mean(), gross=allp.mean() + cost,
                         win=(allp + cost > 0).mean() * 100, lo=lo, hi=hi, total=allp.sum()))
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--workers', type=int, default=9)
    ap.add_argument('--hold', type=int, default=120, help='which hold{N} experiment folder to read')
    ap.add_argument('--family', choices=list(FAMILIES), default='fade')
    ap.add_argument('--cost', type=float, default=COST, help='points per round trip (index-point equivalent)')
    ap.add_argument('--mid', action='store_true', help='fill at the futures mid: for options, whose own spread is in --cost')
    a = ap.parse_args()
    src, fam = f'{OUT_DIR}/hold{a.hold}', FAMILIES[a.family]
    ev = pd.read_csv(f'{src}/{fam["file"]}')
    real = ev[ev.kind == 'real'] if 'kind' in ev else ev
    fake = ev[(ev.kind != 'real') & ~ev.near_real] if 'kind' in ev else None
    with Pool(a.workers) as pool:
        books = {d: (b, k) for d, b, k in pool.map(day_book, sorted(ev.date.unique()))}
    if a.mid:
        books = {d: ((b + k) / 2, (b + k) / 2) for d, (b, k) in books.items()}
    tag = f'{a.family}_c{a.cost:g}' + ('_mid' if a.mid else '')
    keys = list(fam['grid'])
    params = [dict(zip(keys, v)) for v in itertools.product(*fam['grid'].values())]
    train = run_grid(real[real.date < SPLIT], books, params, a.cost)
    train = train[train.trades >= 100].sort_values('lo', ascending=False)
    train.to_csv(f'{src}/rule_{tag}_train.csv', index=False)
    print(f'[{tag}] TRAIN (2026-03..09): {len(params)} rules; gross > 0 on {(train.gross > 0).sum()} of {len(train)} '
          f'with >= 100 trades; net > 0 on {(train.net > 0).sum()}. Top 10 by lower bound of net points/trade:')
    print(train.head(10).round(1).to_string(index=False))
    pick = [dict(zip(keys, r)) for r in train.head(3)[keys].itertuples(index=False)]
    print(f'\n[{tag}] TEST (2026-10..12), top 3 train rules, judged once:')
    out = run_grid(real[real.date >= SPLIT], books, pick, a.cost).assign(levels='real')
    if fake is not None:
        out = pd.concat([out, run_grid(fake[fake.date >= SPLIT], books, pick, a.cost).assign(levels='fake')])
    out.to_csv(f'{src}/rule_{tag}_test.csv', index=False)
    print(out.round(1).to_string(index=False))


if __name__ == '__main__':
    main()
