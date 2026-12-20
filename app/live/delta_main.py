import logging
import os
import sys

import psutil
from config import r_live as r, STOCKS, EXCHANGE
from StockAnalyser import Delta_analysis
from live.ws_producer import start_producer
from live.delta_consumer import start_consumer
from live.delta_graph import delta_graph
from live.multiday import read_starts, start_multiday
from live.signal_dashboard import start_dashboard
from live.align_signals import AlignLive, feeds_by_week, with_wednesdays
import datetime as dt

LOCK = 'live:lock'


def _acquire_live_lock(r) -> None:
    """One delta_main per REDIS_LIVE_DB: a second one's flushdb wipes the first.

    The lock holds a pid, so a crashed (SIGKILLed) holder doesn't block the
    next start. Must run before flushdb, which would delete it.
    """
    holder = r.get(LOCK)
    # psutil, not os.kill(pid, 0): on Windows that call terminates the process.
    if holder and int(holder) != os.getpid() and psutil.pid_exists(int(holder)):
        sys.exit(f"[MAIN] delta_main pid {holder} already runs on this REDIS_LIVE_DB; "
                 f"stop it or start this one with a different REDIS_LIVE_DB")


def _release_live_lock(r) -> None:
    if r.get(LOCK) == str(os.getpid()):
        r.delete(LOCK)


def run():
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s [%(threadName)s] %(message)s',
    )

    stock = f"{EXCHANGE}:{STOCKS[0]}"
    logging.info(f"[MAIN] starting live delta analysis for {stock}")

    _acquire_live_lock(r)
    r.flushdb()  # only the live db; flushall also wiped db0 and r_alg
    r.set(LOCK, os.getpid())
    r.set('end', 'false')

    instance = Delta_analysis()
    # Lookback instances: today on top of folded history, one per start date in
    # lookback_starts.txt (repo root) plus the four Wednesday windows the alignment
    # signals need (with an empty file, only those four).
    # The alignment signals need the four Wednesday windows; they're added to the
    # file's windows (same start dates collapse into one window).
    today = dt.date.today()
    starts = with_wednesdays(read_starts(), today)
    logging.info(f"[MAIN] lookback starts: {[str(s) for s in starts]}")
    multiday, seed_thread = start_multiday(starts, today)
    align = AlignLive(feeds_by_week(multiday, today), today.isoformat(),
                      publish=lambda e: r.xadd(f"{stock}:align", {k: str(v) for k, v in e.items()},
                                               maxlen=10000, approximate=True))
    producer_thread = start_producer(stock)
    # align last: it reads the rows the lookback feeds just parsed
    consumer_thread = start_consumer(stock, instance, extras=list(multiday.values()) + [align])
    dashboard_thread = start_dashboard(stock)

    try:
        delta_graph(instance, multiday=multiday, align=align)  # blocks on Qt event loop
    except KeyboardInterrupt:
        logging.info("[MAIN] interrupted")
    finally:
        align.close()   # an open alignment trade ends at the session's last row ('eod')
        r.set('end', 'true')
        producer_thread.join(timeout=5)
        consumer_thread.join(timeout=5)
        dashboard_thread.join(timeout=5)
        _release_live_lock(r)
        logging.info("[MAIN] exited cleanly")


if __name__ == "__main__":
    run()
