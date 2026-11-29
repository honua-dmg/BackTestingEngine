import logging
import os
import sys
from config import r_live as r, STOCKS, EXCHANGE
from StockAnalyser import Delta_analysis
from live.ws_producer import start_producer
from live.delta_consumer import start_consumer
from live.delta_graph import delta_graph
from live.multiday import start_multiday
from live.signal_dashboard import start_dashboard

LOCK = 'live:lock'


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # exists, owned by someone else
    return True


def _acquire_live_lock(r) -> None:
    """One delta_main per REDIS_LIVE_DB: a second one's flushdb wipes the first.

    The lock holds a pid, so a crashed (SIGKILLed) holder doesn't block the
    next start. Must run before flushdb, which would delete it.
    """
    holder = r.get(LOCK)
    if holder and int(holder) != os.getpid() and _pid_alive(int(holder)):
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
    # Second instance: last few trading days + today, for the multi-day graph.
    multiday, seed_thread = start_multiday(lookback='wednesday')
    producer_thread = start_producer(stock)
    consumer_thread = start_consumer(stock, instance, extras=[multiday])
    dashboard_thread = start_dashboard(stock)

    try:
        delta_graph(instance, multiday=multiday)  # blocks on Qt event loop
    except KeyboardInterrupt:
        logging.info("[MAIN] interrupted")
    finally:
        r.set('end', 'true')
        producer_thread.join(timeout=5)
        consumer_thread.join(timeout=5)
        dashboard_thread.join(timeout=5)
        _release_live_lock(r)
        logging.info("[MAIN] exited cleanly")


if __name__ == "__main__":
    run()
