"""
Live terminal dashboard: tails the mark-detector signal stream and prints
each event as it arrives. Read-only, no consumer group (single reader, no
ack/resume needed for a print-only view) -- simplest thing that works.
"""
import logging
import threading
import time

from config import r_live as r, EXCHANGE, STOCKS


def _format_event(fields: dict) -> str:
    return (
        f"{fields.get('mark_type', '?').upper():5} {fields.get('triggering_signal', '?'):8} "
        f"tick={fields.get('tick')} ltp={fields.get('ltp')} | "
        f"hl_buy {fields.get('hl_buy_pos%')}/{fields.get('hl_buy_neg%')}  "
        f"lh_buy {fields.get('lh_buy_pos%')}/{fields.get('lh_buy_neg%')}  "
        f"hl_sell {fields.get('hl_sell_pos%')}/{fields.get('hl_sell_neg%')}  "
        f"lh_sell {fields.get('lh_sell_pos%')}/{fields.get('lh_sell_neg%')}"
    )


def _format_align(fields: dict) -> str:
    if fields.get('type') == 'entry':
        return (f"ALIGN ENTRY {fields.get('side', '?').upper()} row={fields.get('row')} @ {fields.get('price')} "
                f"target {fields.get('target')} stop {fields.get('stop')} score {fields.get('score')} "
                f"inverted {fields.get('inverted')}")
    return (f"ALIGN EXIT  {fields.get('side', '?').upper()} row={fields.get('row')} @ {fields.get('price')} "
            f"{fields.get('reason')} pnl {fields.get('pnl')}")


def _dashboard_loop(stock: str) -> None:
    # From now on, per stream. Not '$': that re-reads "newest" on every call, so a
    # message landing between two calls on a quiet stream would be skipped.
    now = f"{int(time.time() * 1000)}-0"
    streams = {f"{stock}:signals": now, f"{stock}:align": now}
    logging.info(f"[DASHBOARD] watching {list(streams)}")
    while r.get('end') != 'true':
        resp = r.xread(streams, block=2000, count=10)
        if not resp:
            continue
        for stream, messages in resp:
            stream = stream.decode() if isinstance(stream, bytes) else stream
            for msg_id, fields in messages:
                streams[stream] = msg_id
                print(_format_align(fields) if stream.endswith(':align') else _format_event(fields))
    logging.info("[DASHBOARD] stopped")


def start_dashboard(stock: str) -> threading.Thread:
    t = threading.Thread(target=_dashboard_loop, args=(stock,),
                         name="SignalDashboard", daemon=True)
    t.start()
    return t


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    stock = f"{EXCHANGE}:{STOCKS[0]}"
    try:
        _dashboard_loop(stock)
    except KeyboardInterrupt:
        logging.info("[DASHBOARD] stopped")
