import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import csv

from backtest.simulator import read_tick_csv

BASE = ['timestamp', 'stonk', 'stream_offset', 'last_price', 'last_traded_quantity',
        'average_traded_price', 'volume_traded', 'total_buy_quantity', 'total_sell_quantity',
        'open', 'high', 'low', 'close', 'change', 'oi', 'oi_day_high', 'oi_day_low']


def test_read_tick_csv_names_depth_by_position(tmp_path):
    # Exactly what retreival_kite's Save.py writes: header interleaved per level,
    # row = 5 bid levels then 5 ask levels.
    header = BASE + [f'{s}_{f}_{i}' for i in range(1, 6) for s in ('buy', 'sell')
                     for f in ('price', 'qty', 'orders')]
    bids = [(100.0 - i, 10 + i, 1) for i in range(5)]   # 100, 99, ... descending
    asks = [(101.0 + i, 20 + i, 2) for i in range(5)]   # 101, 102, ... ascending
    row = ['12:00:00', 1, '0-0', 100.5] + [0] * 13 + [v for lvl in bids + asks for v in lvl]
    path = tmp_path / 'ticks.csv'
    with open(path, 'w', newline='') as fh:
        csv.writer(fh).writerows([header, row])

    df = read_tick_csv(path).iloc[0]

    assert [df[f'buy_price_{i}'] for i in range(1, 6)] == [100, 99, 98, 97, 96]
    assert [df[f'sell_price_{i}'] for i in range(1, 6)] == [101, 102, 103, 104, 105]
    assert df['buy_qty_2'] == 11 and df['sell_orders_5'] == 2
    assert df['last_price'] == 100.5
