"""
Lookback Delta_analysis instances for the live pipeline and the notebook.

Each lookback is an instance that parses today's ticks on top of folded
history: by default the last 5/10/15/20 trading days (1..4 weeks), or, given
start dates (lookback_starts.txt live, LOOKBACK_STARTS in the notebook), every
trading day from each start date up to today. (Today-only is the daily
instance itself.)

Every heatmap row depends only on the running aggregates (volume per price),
so a past day's whole influence is its final aggdf. History is folded in as
stored per-day aggdfs, except the window's last day (yesterday), which is
replayed tick by tick so each plot shows yesterday's session then today's.

Folding can still take a while the first time (S3 download per uncached day),
so live it runs in a background thread. Live ticks that arrive in the meantime
are buffered and replayed once the history is in, so the daily graph starts
immediately and every lookback instance still sees every tick in order.
"""
import datetime as dt
import logging
import os
import threading
from pathlib import Path

import pandas as pd

from cleanData import Algo1
from config import EXCHANGE, FILEPATH, STOCKS
from StockAnalyser import Delta_analysis

# Trading days of history behind each lookback window (5 = one week).
LOOKBACKS = [5, 10, 15, 20]

# Give up looking for trading days further back than this many calendar days.
MAX_CALENDAR_LOOKBACK = 45


def lookback_label(n):
    return f"Today + {n} trading days"


def lookback_dates(today, n, has_data):
    """
    The last n trading dates before today, oldest first (today comes from the
    live feed). A trading day is a weekday has_data(date_str) accepts, so
    exchange holidays drop out without a calendar.
    """
    picked = []
    for i in range(1, MAX_CALENDAR_LOOKBACK + 1):
        if len(picked) >= n:
            break
        d = today - dt.timedelta(days=i)
        if d.weekday() < 5 and has_data(d.isoformat()):
            picked.append(d.isoformat())
    return picked[::-1]


# Live lookback start dates, one per line; missing/empty -> LOOKBACKS.
STARTS_FILE = Path(__file__).resolve().parents[2] / "lookback_starts.txt"


def range_dates(start, end, has_data):
    """Trading dates in [start, end), oldest first. No calendar cap: the range bounds it."""
    if start >= end:
        raise ValueError(f"lookback start {start} is not before end {end}")
    days = (start + dt.timedelta(days=i) for i in range((end - start).days))
    return [d.isoformat() for d in days if d.weekday() < 5 and has_data(d.isoformat())]


def range_label(start, end):
    return f"{start} → {end}"


def parse_starts(lines):
    """Start dates from lines (blank and # lines skipped), deduped, newest first:
    the shortest window comes first, like LOOKBACKS."""
    starts = set()
    for i, raw in enumerate(lines, 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        try:
            starts.add(dt.date.fromisoformat(line))
        except ValueError:
            raise ValueError(f"lookback_starts.txt line {i}: {raw!r} is not YYYY-MM-DD") from None
    return sorted(starts, reverse=True)


def read_starts(path=STARTS_FILE):
    if not os.path.exists(path):
        return []
    # Not open(): Windows defaults to cp1252, PowerShell 5.1 `>` writes UTF-16,
    # and Notepad may add a UTF-8 BOM.
    raw = Path(path).read_bytes()
    bom16 = raw[:2] in (b"\xff\xfe", b"\xfe\xff")
    return parse_starts(raw.decode("utf-16" if bom16 else "utf-8-sig").splitlines())


def volume_profile(ticks):
    """
    One day's final aggdf as a DataFrame (ltp, buy, sell), nonzero prices only.
    Same cleaner and int-price binning as Delta_analysis.parse, minus the
    per-tick signal work.
    """
    cleaner = Algo1()
    bins = {}
    for tick in ticks:
        f = cleaner.transform(tick)
        if f is None:
            continue
        b = bins.setdefault(int(float(f['ltp'])), [0.0, 0.0])
        b[f['ltp_type'] == 's'] += float(f['delta'])
    return pd.DataFrame([(p, b, s) for p, (b, s) in sorted(bins.items())],
                        columns=['ltp', 'buy', 'sell'])


def _profile_path(date_str):
    return f"{FILEPATH}/aggdf/{EXCHANGE}/{STOCKS[0]}/{date_str}.csv"


def _tick_path(date_str):
    # Same path download_file writes to.
    return f"{FILEPATH}/{EXCHANGE}/{STOCKS[0]}/{date_str}.csv"


def has_day(date_str):
    """
    Does date_str have tick data? Local cache first (stored aggdf or downloaded
    ticks; both exist only for days S3 had), S3 HEAD only for days never fetched.
    """
    if os.path.exists(_profile_path(date_str)) or os.path.exists(_tick_path(date_str)):
        return True
    from backtest.export_mark_stats import s3_key_exists
    return s3_key_exists(date_str)


def day_ticks(date_str):
    """One day's raw ticks (dicts, in order), downloaded from S3 if not local."""
    # Imported here: these pull in kiteconnect/S3 and call logging.basicConfig
    # at import, which would otherwise override delta_main's logging setup.
    from backtest.export_mark_stats import download_file
    from backtest.simulator import get_all_tick_data

    download_file(date_str)
    df = get_all_tick_data(date_str)
    if df is None or df.empty:
        return []
    return [row.to_dict() for _, row in df.iterrows()]


def day_profile(date_str):
    """Stored volume profile for a date; built from the S3 ticks on first use."""
    path = _profile_path(date_str)
    if os.path.exists(path):
        return pd.read_csv(path)
    ticks = day_ticks(date_str)
    if not ticks:
        return volume_profile([])
    prof = volume_profile(ticks)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    prof.to_csv(path, index=False)
    return prof


def start_day(instance, date_str):
    """
    Mark where date_str's rows begin. volume_traded is cumulative per day, so
    the cleaner's baseline resets at every day boundary.
    """
    instance.cleaner.last_traded_vol = 0
    instance.cleaner.last_ltp = None
    instance.day_starts[date_str] = instance.curr_time_idx


def fold_days(dates):
    """Fresh instance holding every date's volume, with no heatmap rows yet."""
    instance = Delta_analysis()
    profs = [p for p in map(day_profile, dates) if not p.empty]
    if not profs:
        return instance
    # One add_aggdf over all days, not one per day: each call that widens the
    # price range re-pads (copies) all four heatmap arrays. Per-day calls on a
    # trending 4-week window did ~9 pads per instance and doubled peak memory.
    prof = pd.concat(profs, ignore_index=True)
    instance.add_aggdf(prof['ltp'], prof['buy'], prof['sell'])
    return instance


def default_windows(today, has_data, lookbacks=LOOKBACKS):
    """{label: dates} for the last n trading days before today, per lookback."""
    history = lookback_dates(today, max(lookbacks), has_data)
    return {lookback_label(n): history[max(len(history) - n, 0):] for n in lookbacks}


def range_windows(starts, end, has_data):
    """
    {label: dates} with one [start, end) window per start date, in starts order.
    Dates are checked once from the earliest start; each window is a tail of that.
    """
    for s in starts:
        if s >= end:
            raise ValueError(f"lookback start {s} is not before end {end}")
    days = range_dates(min(starts), end, has_data) if starts else []
    return {range_label(s, end): [d for d in days if d >= s.isoformat()] for s in starts}


def fold_lookbacks(windows):
    """
    {label: instance} per window: every day but the last folded as stored
    aggdfs (no rows), the last (yesterday) replayed tick by tick so the plot
    shows yesterday's session before today's.
    """
    out, ticks_by_day = {}, {}  # every window shares the same yesterday: load it once
    for label, days in windows.items():
        inst = fold_days(days[:-1])
        if days:
            last = days[-1]
            if last not in ticks_by_day:
                ticks_by_day[last] = day_ticks(last)
            if ticks_by_day[last]:
                start_day(inst, last)
                for t in ticks_by_day[last]:
                    inst.parse(t)
        out[label] = inst
        logging.info(f"[MULTIDAY] {label}: folded {len(days[:-1])} days {days[:1]}..{days[-2:-1]}, "
                     f"replayed {days[-1:]} ({inst.curr_time_idx} rows)")
    return out


class MultiDayFeed:
    """
    Wraps one lookback instance for the consumer. parse() buffers until
    attach() hands over the folded instance, then forwards straight through.
    """

    def __init__(self):
        self.instance = None
        self.failed = False
        self._pending = []
        self._lock = threading.Lock()

    def parse(self, tick):
        if self.instance is not None:
            self.instance.parse(tick)
            return
        with self._lock:
            if self.instance is not None:
                self.instance.parse(tick)
            elif not self.failed:
                self._pending.append(tick)

    def attach(self, instance, today_str):
        """Mark today's start, replay the buffered live ticks, go live."""
        with self._lock:
            start_day(instance, today_str)
            for tick in self._pending:
                instance.parse(tick)
            self._pending.clear()
            self.instance = instance

    def fail(self):
        with self._lock:
            self.failed = True
            self._pending.clear()


def _seed_worker(feeds, starts, today):
    try:
        if starts:
            windows = range_windows(starts, today, has_day)
        else:
            windows = default_windows(today, has_day)
        for label, instance in fold_lookbacks(windows).items():
            feeds[label].attach(instance, today.isoformat())
        logging.info(f"[MULTIDAY] live: {list(feeds)}")
    except Exception:
        logging.exception("[MULTIDAY] seeding failed; lookback graphs disabled")
        for feed in feeds.values():
            feed.fail()


def start_multiday(starts=None, today=None):
    """
    Return {label: MultiDayFeed} and the thread folding their history.
    starts: one [start, today) window per date; empty/None -> LOOKBACKS.
    """
    today = today or dt.date.today()
    for s in starts or []:
        if s >= today:  # fail at startup, not quietly inside the seed thread
            raise ValueError(f"lookback start {s} is not before end {today}")
    labels = ([range_label(s, today) for s in starts] if starts
              else [lookback_label(n) for n in LOOKBACKS])
    feeds = {label: MultiDayFeed() for label in labels}
    t = threading.Thread(target=_seed_worker, args=(feeds, starts, today),
                         name="MultiDaySeed", daemon=True)
    t.start()
    return feeds, t
