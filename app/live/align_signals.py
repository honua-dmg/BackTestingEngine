"""
Alignment signals: when all four Wednesday lookbacks agree the LTP is away from
their volume (all lime -> short, all brown -> long), trade back toward the 3-week
lookback's transition zone. Same rule as backtest/align_rule.py (watch-list
candidate, not a proven edge).

AlignRule is a pure per-day state machine: live (AlignLive), the notebook replay
and the regression test against the backtest trades all drive it the same way.
"""
import datetime as dt
import logging

import numpy as np

WEEKS = (1, 2, 3, 4)
LIME, BROWN = 5, 10


def wednesday_starts(today, weeks=WEEKS):
    """Start dates of the 1st..4th Wednesday strictly before `today` (a date)."""
    last = today - dt.timedelta(days=(today.weekday() - 2) % 7 or 7)
    return [last - dt.timedelta(weeks=w - 1) for w in weeks]


def with_wednesdays(starts, today):
    """Lookback start dates plus the four Wednesday windows the rule needs, newest first."""
    return sorted(set(starts) | set(wednesday_starts(today)), reverse=True)


def feeds_by_week(feeds, today):
    """{W: feed} for the Wednesday windows among {label: feed} (labels from range_label)."""
    from live.multiday import range_label
    out = {}
    for W, s in zip(WEEKS, wednesday_starts(today)):
        label = range_label(s, today)
        if label in feeds:
            out[W] = feeds[label]
    return out


def zone_edges(codes, base):
    """Per row: lime's bottom and brown's top in price (NaN where that colour is absent)."""
    cols = np.arange(codes.shape[1])
    lime, brown = codes == LIME, codes == BROWN
    lime_lo = np.where(lime.any(1), np.where(lime, cols, 10 ** 9).min(1) + base, np.nan).astype(float)
    brown_hi = np.where(brown.any(1), np.where(brown, cols, -1).max(1) + base, np.nan).astype(float)
    return lime_lo, brown_hi


class AlignRule:
    """Feed rows of one day in order with step(); call finish() after the last row.
    Events are dicts: type 'entry' (row, price, side, target, stop, score, inverted)
    or 'exit' (row, price, side, reason, pnl, entry_row)."""

    def __init__(self, k=4, quiet=30, target_w=3, stop=100.0, max_hold=3000, cap=3):
        self.k, self.quiet, self.target_w, self.stop, self.max_hold, self.cap = k, quiet, target_w, stop, max_hold, cap
        self.last_hit = {'short': None, 'long': None}
        self.pending = None          # signal waiting for the next row's fill
        self.pos = None              # open trade
        self.trades = 0
        self.score = 0
        self.inverted = []

    def _score(self, ltp, lime, brown):
        s = 0
        for W in lime:
            lo, hi = lime[W], brown.get(W, np.nan)
            s += int(not np.isnan(lo) and ltp >= lo) - int(not np.isnan(hi) and ltp <= hi)
        return s

    def step(self, row, ltp, px, lime, brown):
        """row: row index within the day; ltp: price the zones are read at; px: fill price."""
        out = []
        self.score = self._score(ltp, lime, brown)
        self.inverted = [W for W in lime if not np.isnan(lime[W]) and not np.isnan(brown.get(W, np.nan))
                         and lime[W] <= brown[W]]
        exited = False
        if self.pending is not None:                          # fill the signal from the last row
            p, self.pending = self.pending, None
            long = p['side'] == 'long'
            if (px < p['target']) if long else (px > p['target']):
                self.pos = {**p, 'entry_row': row, 'entry': px, 'stop': px - self.stop if long else px + self.stop}
                self.trades += 1
                out.append({'type': 'entry', 'row': row, 'price': px, 'side': p['side'], 'target': p['target'],
                            'stop': self.pos['stop'], 'score': p['score'], 'inverted': p['inverted']})
        elif self.pos is not None:
            long = self.pos['side'] == 'long'
            reason = ('target' if (px >= self.pos['target'] if long else px <= self.pos['target']) else
                      'stop' if (px <= self.pos['stop'] if long else px >= self.pos['stop']) else
                      'time' if row - self.pos['entry_row'] >= self.max_hold else None)
            if reason:
                out.append(self._exit(row, px, reason))
                exited = True
        for side, hit in (('short', self.score >= self.k), ('long', self.score <= -self.k)):
            if not hit:
                continue
            fresh = row >= self.quiet and (self.last_hit[side] is None or self.last_hit[side] < row - self.quiet)
            self.last_hit[side] = row
            if fresh and not exited and self.pos is None and self.pending is None and self.trades < self.cap:
                tgt = (lime if side == 'short' else brown).get(self.target_w, np.nan)
                ok = not np.isnan(tgt) and ((tgt < ltp) if side == 'short' else (tgt > ltp))
                if ok:
                    self.pending = {'side': side, 'target': float(tgt), 'score': self.score,
                                    'inverted': list(self.inverted), 'signal_row': row}
        return out

    def _exit(self, row, px, reason):
        long = self.pos['side'] == 'long'
        e = {'type': 'exit', 'row': row, 'price': px, 'side': self.pos['side'], 'reason': reason,
             'pnl': (px - self.pos['entry']) if long else (self.pos['entry'] - px), 'entry_row': self.pos['entry_row']}
        self.pos = None
        return e

    def finish(self, row, px):
        """End of data: close an open trade ('eod')."""
        self.pending = None
        return [self._exit(row, px, 'eod')] if self.pos is not None else []

    def status(self):
        pos = (f"{self.pos['side'].upper()} from {self.pos['entry']:.0f} -> target {self.pos['target']:.0f}, "
               f"stop {self.pos['stop']:.0f}") if self.pos else 'flat'
        inv = ', '.join(f'{W}wk' for W in self.inverted) or 'none'
        return f"align score {self.score:+d} | {pos} | trades today {self.trades}/{self.cap} | inverted: {inv}"


def _row_codes(inst, rows):
    from live.delta_graph import _combined_codes
    return _combined_codes(inst.highLow['buy'][rows], inst.lowHigh['buy'][rows],
                           inst.highLow['sell'][rows], inst.lowHigh['sell'][rows])


def replay(insts, date):
    """Run the rule over `date`'s rows of the Wednesday lookback instances {W: inst}.
    Returns .events and .rule (what delta_graph draws); event rows are rows of the day."""
    first = {W: i.day_starts.get(date, 0) for W, i in insts.items()}
    n = min(i.curr_time_idx - first[W] for W, i in insts.items())
    edges = {W: zone_edges(_row_codes(i, slice(first[W], first[W] + n)), i.base_ltp) for W, i in insts.items()}
    some = next(iter(insts))
    ltp = insts[some].ltpdf[first[some]:first[some] + n, 0]
    rule, events = AlignRule(), []
    for t in range(n):
        events += rule.step(t, ltp[t], ltp[t], {W: e[0][t] for W, e in edges.items()},
                            {W: e[1][t] for W, e in edges.items()})
    events += rule.finish(n - 1, ltp[n - 1]) if n else []
    from types import SimpleNamespace
    return SimpleNamespace(events=[{**e, 'date': date} for e in events], rule=rule)


class AlignLive:
    """Consumer extra: after the lookback feeds have parsed a tick, read the newest
    row of each Wednesday lookback, step the rule, publish events."""

    def __init__(self, feeds, today, publish=None):
        self.feeds, self.today, self.publish = feeds, today, publish   # feeds: {W: MultiDayFeed}
        self.rule, self.events = AlignRule(), []

    def parse(self, _tick):
        insts = {W: f.instance for W, f in self.feeds.items()}
        if any(i is None or self.today not in i.day_starts for i in insts.values()):
            return                                     # history still loading
        rows = {W: i.curr_time_idx - 1 for W, i in insts.items()}
        if len(set(rows.values())) != 1:
            return                                     # a feed hasn't parsed this tick yet
        lime, brown = {}, {}
        for W, i in insts.items():
            lo, hi = zone_edges(_row_codes(i, slice(rows[W], rows[W] + 1)), i.base_ltp)
            lime[W], brown[W] = lo[0], hi[0]
        some = next(iter(insts))
        day_row = rows[some] - insts[some].day_starts[self.today]
        ltp = float(insts[some].ltpdf[rows[some], 0])
        for e in self.rule.step(day_row, ltp, ltp, lime, brown):
            e['date'] = self.today
            self.events.append(e)
            logging.info(f"[ALIGN] {e}")
            if self.publish:
                self.publish(e)
