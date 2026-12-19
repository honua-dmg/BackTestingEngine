import pandas as pd
import os
import time
import datetime as dt
import json
from config import r,STOCKS,CONFIG_DIR,TEST
import multiprocessing
import logging
from retrieval import Auth
from kiteconnect import KiteConnect
import requests
import io
from retrieval.utils import get_instrument_mapper
FILEPATH = os.getenv("FILEPATH")

# retreival_kite's Save.py writes the header interleaved per level (buy_*_1,
# sell_*_1, buy_*_2, ...) but each row as 5 bid levels then 5 ask levels, so
# the header's depth names are wrong. Name the trailing 30 columns by position.
DEPTH_COLS = [f'{side}_{field}_{i}' for side in ('buy', 'sell') for i in range(1, 6)
              for field in ('price', 'qty', 'orders')]


def read_tick_csv(path):
    df = pd.read_csv(path)
    start = list(df.columns).index('buy_price_1')
    if len(df.columns) - start != len(DEPTH_COLS):
        raise ValueError(f"{path}: expected {len(DEPTH_COLS)} depth columns after buy_price_1, "
                         f"got {len(df.columns) - start}")
    df.columns = list(df.columns[:start]) + DEPTH_COLS
    return df


def get_all_tick_data(date_str):
    """
    Reads all CSV files for a given date, combines them, and sorts by timestamp.
    """
    stocks  = json.load(open(os.path.join(CONFIG_DIR, "stocks.json")))[TEST]
    mapper = get_instrument_mapper()
    if mapper.needs_refresh():
        mapper.refresh()
    tickdata = pd.DataFrame()
    base_path = FILEPATH
    
    for stock in STOCKS:
        nse_data = pd.DataFrame()
        bse_data = pd.DataFrame()
        if "NSE" in stocks[stock]:     
            nse_path = os.path.join(base_path, "NSE",stock, f"{date_str}.csv")
            nse_data = read_tick_csv(nse_path)
            nse_data['stonk'] = nse_data['stonk'].apply(lambda x: mapper.convert_token(x)) 
        if "BSE" in stocks[stock]:
            bse_path = os.path.join(base_path, "BSE",stock, f"{date_str}.csv")
            bse_data = read_tick_csv(bse_path)
            bse_data['stonk'] = bse_data['stonk'].apply(lambda x: mapper.convert_token(x))
        try:
            df = pd.concat([nse_data,bse_data],ignore_index=True) # we're essentially taking either NSE or BSE, not both ofc
            tickdata = pd.concat([tickdata,df],ignore_index=True)
        except Exception as e:
            print(f"[SIMULATOR] Error reading {stock} data: {e}")
            continue
        logging.info(f"[SIMULATOR] Read {stock} data")

    if tickdata.empty:
        return None

    #tickdata['timestamp'] = pd.to_datetime(tickdata['timestamp'],format='%H:%M:%S')
    tickdata = tickdata.sort_values(by=['timestamp','volume_traded']).reset_index(drop=True)
    print("[INFO] loaded data into memory for simulation")
    return tickdata

def run_simulation(date_str):
    """
    Runs the market simulation for a given date.
    """
    print(f"[SIMULATOR] Starting market simulation for date: {date_str}", flush=True)

    ticks_df = get_all_tick_data(date_str)
    
    if ticks_df is None or ticks_df.empty:
        print(f"[SIMULATOR] No data found for {date_str}. Exiting simulation.", flush=True)
        return

    print(f"[SIMULATOR] Loaded {len(ticks_df)} ticks for simulation.", flush=True)
    r.set('end','false')
    for index, row in ticks_df.iterrows():
        if r.get('end') == 'true':
            print("[SIMULATOR] Simulation stopped by 'end' flag.", flush=True)
            break

        stock = row['stonk']
        tick_data = row.to_dict()
        time.sleep(.001)
        r.xadd(stock.split(':')[1], tick_data,maxlen=10000)
        
        if index > 0 and index % 10000 == 0:
            print(f"[SIMULATOR] Simulated {index}/{len(ticks_df)} ticks...", flush=True)

    print("[SIMULATOR] Market simulation finished.", flush=True)
    


def Simulator_worker(date_str):
    """
    The main function to start the simulator.
    """
    
    try:
        print('[SIMULATOR] starting simulation')
        run_simulation(date_str)
    except Exception as e:
        print(e)


def InitialiseSimulator(date_str):
    """
    Initializes the simulator process.
    """
    p = multiprocessing.Process(target=Simulator_worker, args=(date_str,))
    p.start()
    return p


if __name__ == "__main__":
    get_all_tick_data('2026-03-17')