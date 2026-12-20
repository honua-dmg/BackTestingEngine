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

    def __init__(self, k=4, quiet=30, target_w=3, stop=50.0, max_hold=None, max_minutes=180, cap=3,
                 min_dist=20.0, early=(5, 20.0), cutoff=12 * 3600 + 15 * 60):
        """Defaults (2026-12-21): 50-pt stop, 3 h limit by the row clock (step's `now`,
        seconds), skip targets < min_dist pts away, exit if early[1] pts against within
        early[0] minutes, no entries after `cutoff` (seconds since midnight; 12:15).
        Time-based pieces need `now`. Original backtest: stop=100, max_hold=3000,
        max_minutes=None, min_dist=None, early=None, cutoff=None."""
        self.k, self.quiet, self.target_w, self.stop, self.cap = k, quiet, target_w, stop, cap
        self.max_hold, self.max_minutes = max_hold, max_minutes
        self.min_dist, self.early, self.cutoff = min_dist, early, cutoff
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

    def step(self, row, ltp, px, lime, brown, now=None):
        """row: row index within the day; ltp: price the zones are read at; px: fill
        price; now: the row's time in seconds since midnight (for max_minutes)."""
        out = []
        self.score = self._score(ltp, lime, brown)
        self.inverted = [W for W in lime if not np.isnan(lime[W]) and not np.isnan(brown.get(W, np.nan))
                         and lime[W] <= brown[W]]
        exited = False
        if self.pending is not None:                          # fill the signal from the last row
            p, self.pending = self.pending, None
            long = p['side'] == 'long'
            if (px < p['target']) if long else (px > p['target']):
                self.pos = {**p, 'entry_row': row, 'entry': px, 'entry_time': now,
                            'stop': px - self.stop if long else px + self.stop}
                self.trades += 1
                out.append({'type': 'entry', 'row': row, 'price': px, 'side': p['side'], 'target': p['target'],
                            'stop': self.pos['stop'], 'score': p['score'], 'inverted': p['inverted']})
        elif self.pos is not None:
            long = self.pos['side'] == 'long'
            t0 = self.pos.get('entry_time')
            held = (now - t0) if now is not None and t0 is not None else None
            fav = (px - self.pos['entry']) if long else (self.pos['entry'] - px)
            timed_out = ((self.max_hold is not None and row - self.pos['entry_row'] >= self.max_hold) or
                         (self.max_minutes is not None and held is not None and held >= self.max_minutes * 60))
            early = (self.early is not None and held is not None and held <= self.early[0] * 60
                     and fav <= -self.early[1])
            reason = ('target' if (px >= self.pos['target'] if long else px <= self.pos['target']) else
                      'stop' if (px <= self.pos['stop'] if long else px >= self.pos['stop']) else
                      'time' if timed_out else 'early' if early else None)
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
                ok = (not np.isnan(tgt) and ((tgt < ltp) if side == 'short' else (tgt > ltp))
                      and (self.min_dist is None or abs(tgt - ltp) >= self.min_dist)
                      and (self.cutoff is None or now is None or now <= self.cutoff))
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
        """End of data: close an open trade ('eod'). A trade entered on the last row
        never had a row to exit on; the backtest skips it, so it's dropped here too."""
        self.pending = None
        if self.pos is not None and self.pos['entry_row'] == row:
            self.pos, self.trades = None, self.trades - 1
            return []
        return [self._exit(row, px, 'eod')] if self.pos is not None else []

    def status(self):
        p = self.pos          # read once: the consumer thread may close it meanwhile
        pos = (f"{p['side'].upper()} from {p['entry']:.0f} -> target {p['target']:.0f}, "
               f"stop {p['stop']:.0f}") if p else 'flat'
        inv = ', '.join(f'{W}wk' for W in self.inverted) or 'none'
        return f"align score {self.score:+d} | {pos} | trades today {self.trades}/{self.cap} | inverted: {inv}"


def seconds(hhmmss):
    """'HH:MM:SS' -> seconds since midnight (None if missing)."""
    if not hhmmss:
        return None
    h, m, s = (int(float(x)) for x in str(hhmmss).split(':')[:3])
    return h * 3600 + m * 60 + s


def row_times(ticks):
    """Timestamp of each row: one row per tick the cleaner turns into a trade
    (the same rows Delta_analysis makes)."""
    from cleanData import Algo1
    c, out = Algo1(), []
    for m in ticks:
        try:
            f = c.transform(m)
        except (TypeError, AttributeError, KeyError):
            continue
        if f is not None:
            out.append(str(m['timestamp']))
    return out


def _edges_for(inst, rows):
    """(lime bottom, brown top) per row for a slice of an instance's rows."""
    return zone_edges(_row_codes(inst, rows), inst.base_ltp)


def _row_codes(inst, rows):
    from live.delta_graph import _combined_codes
    return _combined_codes(inst.highLow['buy'][rows], inst.lowHigh['buy'][rows],
                           inst.highLow['sell'][rows], inst.lowHigh['sell'][rows])


def replay(insts, date, times=None):
    """Run the rule over `date`'s rows of the Wednesday lookback instances {W: inst}.
    times: 'HH:MM:SS' per row of the day (row_times of its ticks) for the minute limit.
    Returns .events and .rule (what delta_graph draws); event rows are rows of the day."""
    first = {W: i.day_starts[date] for W, i in insts.items()}
    n = min(i.curr_time_idx - first[W] for W, i in insts.items())
    edges = {W: _edges_for(i, slice(first[W], first[W] + n)) for W, i in insts.items()}
    some = next(iter(insts))
    ltp = insts[some].ltpdf[first[some]:first[some] + n, 0]
    rule, events = AlignRule(), []
    for t in range(n):
        events += rule.step(t, ltp[t], ltp[t], {W: e[0][t] for W, e in edges.items()},
                            {W: e[1][t] for W, e in edges.items()},
                            now=seconds(times[t]) if times is not None and t < len(times) else None)
    if n:
        dangling = rule.pos is not None and rule.pos['entry_row'] == n - 1
        events += rule.finish(n - 1, ltp[n - 1])
        if dangling:
            events = [e for e in events if not (e['type'] == 'entry' and e['row'] == n - 1)]
    from types import SimpleNamespace
    return SimpleNamespace(events=[{**e, 'date': date} for e in events], rule=rule)


class AlignLive:
    """Consumer extra, fed after the lookback feeds. Steps the rule once per new row
    of today, counted from today's start in each lookback, up to the fewest rows all
    four have (feeds replay different numbers of yesterday rows; quote-only ticks add
    no row). Rows parsed before the history finished loading are stepped on the
    first call (catch-up), so the quiet window and the cap match the backtest;
    their events carry live=False."""

    def __init__(self, feeds, today, publish=None, **rule_kw):
        self.feeds, self.today, self.publish = feeds, today, publish   # feeds: {W: MultiDayFeed}
        self.rule, self.events, self.next_row = AlignRule(**rule_kw), [], 0

    def parse(self, tick):
        # The arriving tick's time stamps the newest row; rows caught up at startup
        # get it too (a trade opened back then is simply timed out sooner).
        now = seconds(tick.get('timestamp')) if isinstance(tick, dict) else None
        insts = {W: f.instance for W, f in self.feeds.items()}
        if len(insts) < len(WEEKS) or any(i is None or self.today not in i.day_starts for i in insts.values()):
            return                                     # a window missing or history still loading
        n = min(i.curr_time_idx - i.day_starts[self.today] for i in insts.values())
        if n <= self.next_row:
            return                                     # no new row in every lookback yet
        a = self.next_row
        edges = {W: _edges_for(i, slice(i.day_starts[self.today] + a, i.day_starts[self.today] + n))
                 for W, i in insts.items()}
        some = insts[WEEKS[0]]
        ltp = some.ltpdf[some.day_starts[self.today] + a:some.day_starts[self.today] + n, 0]
        for k in range(n - a):
            t = a + k
            for e in self.rule.step(t, float(ltp[k]), float(ltp[k]), {W: e[0][k] for W, e in edges.items()},
                                    {W: e[1][k] for W, e in edges.items()}, now=now):
                self._emit({**e, 'date': self.today, 'live': t == n - 1})
        self.next_row = n

    def close(self):
        """End of session: close an open trade at the last row ('eod')."""
        some = self.feeds.get(WEEKS[0])
        if self.next_row and some is not None and some.instance is not None:
            i = some.instance
            px = float(i.ltpdf[i.day_starts[self.today] + self.next_row - 1, 0])
            for e in self.rule.finish(self.next_row - 1, px):
                self._emit({**e, 'date': self.today, 'live': True})

    def _emit(self, e):
        self.events.append(e)
        logging.info(f"[ALIGN] {e}")
        if self.publish:
            try:
                self.publish(e)
            except Exception as err:
                logging.error(f"[ALIGN] publish failed: {err}")
