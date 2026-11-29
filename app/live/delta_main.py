import logging
from config import r_live as r, STOCKS, EXCHANGE
from StockAnalyser import Delta_analysis
from live.ws_producer import start_producer
from live.delta_consumer import start_consumer
from live.delta_graph import delta_graph
from live.multiday import start_multiday
from live.signal_dashboard import start_dashboard


def run():
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s [%(threadName)s] %(message)s',
    )

    stock = f"{EXCHANGE}:{STOCKS[0]}"
    logging.info(f"[MAIN] starting live delta analysis for {stock}")

    r.flushdb()  # only the live db; flushall also wiped db0 and r_alg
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
        logging.info("[MAIN] exited cleanly")


if __name__ == "__main__":
    run()
