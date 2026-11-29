import asyncio
import json
import logging
import os
import threading
import websockets
from config import r_live as r, STOCKS, EXCHANGE

HOST = os.getenv("WS_HOST", "ws://139.59.32.232:8765/ws")

# History arrives as one burst of the whole day; one Redis round-trip per row is
# slow enough to miss the server's keepalive and get dropped mid-replay.
HISTORY_BATCH = 200


def _offset_key(offset):
    """Stream IDs compare as (ms, seq) ints; None if absent/malformed."""
    try:
        ms, seq = str(offset).split('-')
        return int(ms), int(seq)
    except (ValueError, TypeError):
        return None


async def _run_async_producer(stock: str):
    backoff = 1
    # Newest stream_offset already in our stream. Survives reconnects (not
    # restarts: delta_main flushes the db), so a reconnect resumes after it.
    last_offset = None
    while r.get('end') != 'true':
        try:
            async with websockets.connect(
                HOST,
                ping_interval=20,
                ping_timeout=60,
                close_timeout=10,
            ) as ws:
                sub = {"stock": stock}
                if last_offset:
                    sub["after"] = last_offset
                await ws.send(json.dumps(sub))
                backoff = 1

                pipe = r.pipeline(transaction=False)
                queued = 0
                queued_offset = None  # becomes last_offset only once flushed

                def flush():
                    nonlocal queued, queued_offset, last_offset
                    if queued:
                        pipe.execute()
                    if queued_offset:
                        last_offset = queued_offset
                    queued, queued_offset = 0, None

                try:
                    async for message in ws:
                        tick = json.loads(message)
                        if 'data' not in tick:
                            continue
                        offset = tick['data'].get('stream_offset')
                        key = _offset_key(offset)
                        newest = _offset_key(queued_offset or last_offset)
                        # Reject anything we already hold, whatever the server
                        # sends. Ticks without an offset can't be placed: pass.
                        if key is not None and newest is not None and key <= newest:
                            continue

                        payload = {k: (json.dumps(v) if isinstance(v, (dict, list, type(None))) else v)
                                   for k, v in tick['data'].items()}
                        pipe.xadd(stock, payload, maxlen=10000)
                        queued += 1
                        if key is not None:
                            queued_offset = offset

                        live = tick.get('source') != 'history'
                        if live or queued >= HISTORY_BATCH:
                            flush()
                            if live:
                                print(f"[PRODUCER] {stock}: {payload.get('last_price')} @ {payload.get('timestamp')}")
                            if r.get('end') == 'true':
                                return
                finally:
                    flush()  # don't lose a partial batch on disconnect
        except websockets.exceptions.ConnectionClosedError as e:
            logging.warning(f"[PRODUCER] connection closed ({e}), reconnecting in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)
        except Exception as e:
            logging.error(f"[PRODUCER] unexpected error: {e}, reconnecting in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


def start_producer(stock: str) -> threading.Thread:
    def _run():
        asyncio.run(_run_async_producer(stock))

    t = threading.Thread(target=_run, name="WsProducer", daemon=True)
    t.start()
    return t


if __name__ == "__main__":
    stock = f"{EXCHANGE}:{STOCKS[0]}"
    start_producer(stock).join()
