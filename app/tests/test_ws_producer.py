import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import asyncio
import json
import threading
from unittest.mock import MagicMock, patch

# The ws server wraps every tick as {"source": ..., "data": {...}}; ws_producer
# skips anything without a "data" key, so the envelope is required here.
TICK = json.dumps({
    'source': 'live',
    'data': {
        'timestamp': '09:15:17', 'stonk': 'NSE:RELIANCE',
        'last_price': '2345.0', 'volume_traded': '100',
    },
})


def _fake_ws_connect(messages):
    # Plain def, not async: production does `async with websockets.connect(...)`,
    # so this must return the async context manager itself, not a coroutine.
    # **kwargs absorbs the keepalive args (ping_interval/ping_timeout/close_timeout).
    def fake_connect(url, **kwargs):
        class FakeWS:
            def __aiter__(self): return self
            _idx = 0
            async def __anext__(self):
                if self._idx >= len(messages):
                    raise StopAsyncIteration
                msg = messages[self._idx]
                self._idx += 1
                return msg
            async def send(self, data): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): pass
        return FakeWS()
    return fake_connect


def _mock_redis(end_after_reads):
    """r whose pipeline is itself (so xadd asserts see piped calls) and whose
    'end' flag flips to 'true' after `end_after_reads` reads."""
    mock_r = MagicMock()
    mock_r.pipeline.return_value = mock_r
    reads = [0]

    def fake_get(key):
        reads[0] += 1
        return 'true' if reads[0] > end_after_reads else 'false'

    mock_r.get.side_effect = fake_get
    return mock_r


def _msg(source, offset, vol='100'):
    data = {'timestamp': '09:15:17', 'last_price': '2345.0', 'volume_traded': vol}
    if offset is not None:
        data['stream_offset'] = offset
    return json.dumps({'source': source, 'data': data})


def _fake_ws_sessions(sessions, subs):
    """One message list per connection; records each subscribe payload."""
    it = iter(sessions)

    def fake_connect(url, **kwargs):
        messages = next(it, [])

        class FakeWS:
            _idx = 0
            def __aiter__(self): return self
            async def __anext__(self):
                if self._idx >= len(messages):
                    raise StopAsyncIteration
                self._idx += 1
                return messages[self._idx - 1]
            async def send(self, data): subs.append(json.loads(data))
            async def __aenter__(self): return self
            async def __aexit__(self, *a): pass
        return FakeWS()
    return fake_connect


def _pushed_offsets(mock_r):
    return [c[0][1].get('stream_offset') for c in mock_r.xadd.call_args_list]


def test_reconnect_resumes_after_last_offset():
    subs = []
    sessions = [[_msg('history', '1-0'), _msg('live', '2-0')], [_msg('live', '3-0')]]
    mock_r = _mock_redis(end_after_reads=6)
    with patch('live.ws_producer.websockets.connect', new=_fake_ws_sessions(sessions, subs)), \
         patch('live.ws_producer.r', mock_r):
        from live.ws_producer import _run_async_producer
        asyncio.run(_run_async_producer('NSE:RELIANCE'))

    assert subs[0] == {'stock': 'NSE:RELIANCE'}  # fresh start: full history
    assert subs[1] == {'stock': 'NSE:RELIANCE', 'after': '2-0'}
    assert _pushed_offsets(mock_r) == ['1-0', '2-0', '3-0']


def test_ticks_at_or_before_last_offset_are_rejected():
    # Server resends extra on reconnect (older server, or a bad bookmark):
    # anything we already pushed must not reach the stream twice.
    subs = []
    sessions = [
        [_msg('history', '1-0'), _msg('history', '10-0')],
        [_msg('history', '2-0'), _msg('history', '10-0'), _msg('live', '11-0')],
    ]
    mock_r = _mock_redis(end_after_reads=6)
    with patch('live.ws_producer.websockets.connect', new=_fake_ws_sessions(sessions, subs)), \
         patch('live.ws_producer.r', mock_r):
        from live.ws_producer import _run_async_producer
        asyncio.run(_run_async_producer('NSE:RELIANCE'))

    assert _pushed_offsets(mock_r) == ['1-0', '10-0', '11-0']


def test_ticks_without_offset_still_pass_through():
    # An older server sends live ticks with no stream_offset; can't dedupe them,
    # so they must not be dropped (the cleaner's volume guard is the backstop).
    subs = []
    sessions = [[_msg('history', '5-0'), _msg('live', None), _msg('live', None)]]
    mock_r = _mock_redis(end_after_reads=4)
    with patch('live.ws_producer.websockets.connect', new=_fake_ws_sessions(sessions, subs)), \
         patch('live.ws_producer.r', mock_r):
        from live.ws_producer import _run_async_producer
        asyncio.run(_run_async_producer('NSE:RELIANCE'))

    assert _pushed_offsets(mock_r) == ['5-0', None, None]


def test_history_is_batched_live_flushes_immediately():
    subs = []
    history = [_msg('history', f'{i}-0') for i in range(1, 6)]
    sessions = [history + [_msg('live', '6-0')]]
    mock_r = _mock_redis(end_after_reads=99)
    executes = []
    mock_r.execute.side_effect = lambda: executes.append(mock_r.xadd.call_count)
    with patch('live.ws_producer.websockets.connect', new=_fake_ws_sessions(sessions, subs)), \
         patch('live.ws_producer.r', mock_r), \
         patch('live.ws_producer.HISTORY_BATCH', 2), \
         patch('live.ws_producer.asyncio.sleep', side_effect=SystemExit):
        from live.ws_producer import _run_async_producer
        try:
            asyncio.run(_run_async_producer('NSE:RELIANCE'))
        except SystemExit:
            pass

    # flushes after rows 2 and 4, then the live tick flushes rows 5+6 together
    assert executes[:3] == [2, 4, 6]


def test_producer_pushes_each_message_to_redis():
    mock_r = MagicMock()
    mock_r.pipeline.return_value = mock_r
    # 'end' is read once by the outer loop, then once per message; it must stay
    # 'false' for those 3 reads and flip after, or the producer reconnects forever.
    reads = [0]

    def fake_get(key):
        reads[0] += 1
        return 'true' if reads[0] > 3 else 'false'

    mock_r.get.side_effect = fake_get

    with patch('live.ws_producer.websockets.connect', new=_fake_ws_connect([TICK, TICK])), \
         patch('live.ws_producer.r', mock_r):
        from live.ws_producer import _run_async_producer
        asyncio.run(_run_async_producer('NSE:RELIANCE'))

    assert mock_r.xadd.call_count == 2
    stream_key = mock_r.xadd.call_args_list[0][0][0]
    assert stream_key == 'NSE:RELIANCE'


def test_producer_stops_on_end_flag():
    mock_r = MagicMock()
    mock_r.pipeline.return_value = mock_r
    call_count = [0]

    def fake_get(key):
        call_count[0] += 1
        return 'true' if call_count[0] > 1 else 'false'

    mock_r.get.side_effect = fake_get

    with patch('live.ws_producer.websockets.connect', new=_fake_ws_connect([TICK, TICK, TICK])), \
         patch('live.ws_producer.r', mock_r):
        from live.ws_producer import _run_async_producer
        asyncio.run(_run_async_producer('NSE:RELIANCE'))

    assert mock_r.xadd.call_count <= 1


def test_start_producer_returns_thread():
    mock_r = MagicMock()
    # Flip 'end' immediately so the producer thread exits instead of busy-looping
    # reconnects for the rest of the test process.
    reads = [0]

    def fake_get(key):
        reads[0] += 1
        return 'true' if reads[0] > 1 else 'false'

    mock_r.get.side_effect = fake_get

    with patch('live.ws_producer.websockets.connect', new=_fake_ws_connect([])), \
         patch('live.ws_producer.r', mock_r):
        from live.ws_producer import start_producer
        t = start_producer('NSE:RELIANCE')
        t.join(timeout=3)
        assert isinstance(t, threading.Thread)
