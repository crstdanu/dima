import asyncio
import websockets
import json
from binance.spot import Spot as Client
from datetime import datetime
import psycopg2
import nest_asyncio
import logging
import time
import psycopg2.extras
import os
from dotenv import load_dotenv
import json
from datetime import datetime, timedelta
nest_asyncio.apply()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURĂRI ---
# Încarcă variabilele din fișierele .env
load_dotenv("binance_ws_url.env")
load_dotenv("config_db.env")

# Citește simbolurile din json
with open("symbols.json", "r") as f:
    symbols_data = json.load(f)
symbols = symbols_data["symbols"]

# Citește url-ul websocket din env și creează streams din symbols
trade_streams = '/'.join([f"{symbol.lower()}@trade" for symbol in symbols])
depth_streams = '/'.join([f"{symbol.lower()}@depth" for symbol in symbols])
kline_streams = '/'.join([f"{symbol.lower()}@kline_1m" for symbol in symbols])

ws_url_trade = f"{os.getenv('BINANCE_WS_URL')}?streams={trade_streams}"
ws_url_depth = f"{os.getenv('BINANCE_WS_URL')}?streams={depth_streams}"
ws_url_kline = f"{os.getenv('BINANCE_WS_URL')}?streams={kline_streams}"

client = Client()

# Setări conexiune PostgreSQL
db_conn = None
cursor = None

# Structură locală order book per simbol
order_books = {}
lock = asyncio.Lock()  # Lock pentru acces thread-safe la order_books
updates_batch = []
updates_batch_lock = asyncio.Lock()

# Limită pentru profunzimea order book-ului local per parte (bids/asks)
# Poți ajusta prin env ORDER_BOOK_LOCAL_LIMIT (default 2000)
ORDER_BOOK_LOCAL_LIMIT = int(os.getenv('ORDER_BOOK_LOCAL_LIMIT', '5000'))

# --- FUNCȚII DE ORDER BOOK -------------------------------------------------------------------------------------------------
def get_snapshot(symbol):
    """Preia snapshot-ul complet al order book-ului pentru un simbol."""
    try:
        snap = client.depth(symbol.upper(), limit=5000)
        # Stocăm local ca dict pentru O(1) updates: {price_str: qty_float}
        bids_dict = {p: float(q) for p, q in snap['bids']}
        asks_dict = {p: float(q) for p, q in snap['asks']}
        order_books[symbol] = {
            "lastUpdateId": snap['lastUpdateId'],
            "bids": bids_dict,
            "asks": asks_dict,
            # Marchează OB ca inițializat și pregătește bufferul pentru depth updates
            "initialized": True,
            "syncing": False,
            "buffer": order_books.get(symbol, {}).get("buffer", [])
        }
        # Aplică limitarea locală imediat după snapshot
        trim_order_book(order_books[symbol])
        logging.info(f"[{symbol.upper()}] Snapshot loaded, lastUpdateId={snap['lastUpdateId']}")
    except Exception as e:
        logging.error(f"Error getting snapshot for {symbol}: {e}")
        raise
#-----------------------------------------------------------------------------------------------------------------------------
def update_side(side_list, update):
    """Adaugă/modifică/șterge un nivel de preț în order book-ul local."""
    price, qty = float(update[0]), float(update[1])
    for i, (p, q) in enumerate(side_list):
        if p == price:
            if qty == 0:
                side_list.pop(i)
            else:
                side_list[i] = [price, qty]
            return
    if qty != 0:
        side_list.append([price, qty])

# Helpers pentru varianta dict-based a order book-ului
def update_side_dict(side_dict, price, qty):
    """Aplica update pe un dict {price_str: qty_float}. Șterge nivelul dacă qty=0."""
    p = price if isinstance(price, str) else str(price)
    try:
        q = float(qty)
    except Exception:
        # fallback defensiv
        q = 0.0
    if q == 0.0:
        side_dict.pop(p, None)
    else:
        side_dict[p] = q

def to_sorted_list(side_dict, side='bids', limit=None):
    """Convertește dict {price_str: qty_float} în listă sortată [[price_float, qty_float], ...].
    - bids: ordonare desc (preț mare -> mic)
    - asks: ordonare asc (preț mic -> mare)
    """
    items = [
        (float(p), q) for p, q in side_dict.items()
        if isinstance(q, (int, float))
    ]
    reverse = True if side == 'bids' else False
    items.sort(key=lambda x: x[0], reverse=reverse)
    if limit is not None:
        items = items[:limit]
    return [[p, q] for p, q in items]

def trim_order_book(ob):
    """Limitează dimensiunea dict-urilor bids/asks la ORDER_BOOK_LOCAL_LIMIT păstrând top-of-book.
    - bids: cele mai mari prețuri
    - asks: cele mai mici prețuri
    """
    for side_name in ('bids', 'asks'):
        side_dict = ob.get(side_name, {})
        if not isinstance(side_dict, dict):
            continue
        if len(side_dict) <= ORDER_BOOK_LOCAL_LIMIT:
            continue
        if side_name == 'bids':
            top_keys = sorted(side_dict.keys(), key=lambda k: float(k), reverse=True)[:ORDER_BOOK_LOCAL_LIMIT]
        else:
            top_keys = sorted(side_dict.keys(), key=lambda k: float(k))[:ORDER_BOOK_LOCAL_LIMIT]
    ob[side_name] = {k: side_dict[k] for k in top_keys}
#---------------------------------------------------------------------------------------------------------------------------
async def process_update(symbol, data):
    async with lock:
        # Helper intern pentru a aplica update-ul pe OB-ul local
        def apply_depth_update(ob_local, upd):
            # Actualizează dict-urile bids/asks în O(1)
            for price, qty in upd['b']:
                update_side_dict(ob_local['bids'], price, qty)
            for price, qty in upd['a']:
                update_side_dict(ob_local['asks'], price, qty)
            ob_local['lastUpdateId'] = upd['u']
            # Limitează dimensiunea locală după aplicare
            trim_order_book(ob_local)

        # Procesează bufferul conform regulilor Binance după ce avem snapshot
        async def process_buffered_updates(symbol_key):
            ob_local = order_books[symbol_key]
            if not ob_local.get('buffer'):
                return
            started = False
            new_buffer = []
            for upd in ob_local['buffer']:
                U_b = upd['U']
                u_b = upd['u']
                if u_b <= ob_local['lastUpdateId']:
                    # vechi - ignoră
                    continue
                if not started:
                    if U_b <= ob_local['lastUpdateId'] + 1 <= u_b:
                        # bridging event - aplică și pornește lanțul
                        apply_depth_update(ob_local, upd)
                        # salvează doar update-urile aplicate efectiv în batch
                        async with updates_batch_lock:
                            updates_batch.append((
                                symbol_key.upper(),
                                upd['u'],
                                datetime.utcnow(),
                                json.dumps(upd['b']),
                                json.dumps(upd['a'])
                            ))
                        started = True
                    else:
                        # nu s-a ajuns la bridging încă - continuă
                        continue
                else:
                    # după bridging, aplică în ordine toate update-urile
                    apply_depth_update(ob_local, upd)
                    async with updates_batch_lock:
                        updates_batch.append((
                            symbol_key.upper(),
                            upd['u'],
                            datetime.utcnow(),
                            json.dumps(upd['b']),
                            json.dumps(upd['a'])
                        ))
            # Golește bufferul după procesare
            ob_local['buffer'].clear()

        ob = order_books.get(symbol)
        if ob is None:
            # Inițializează structura de lucru și bufferizează update-ul curent
            order_books[symbol] = {
                "lastUpdateId": 0,
                "bids": {},
                "asks": {},
                "initialized": False,
                "syncing": True,
                "buffer": [data]
            }
            # Sincronizează, apoi procesează bufferul (inclusiv acest update)
            await sync_order_book(symbol)
            await process_buffered_updates(symbol)
            order_books[symbol]['syncing'] = False
            return

        # Dacă suntem în curs de sync sau nu e inițializat încă, bufferizează și revino mai târziu
        if ob.get('syncing') or not ob.get('initialized'):
            ob.setdefault('buffer', []).append(data)
            return

        lastUpdateId = ob['lastUpdateId']
        U = data['U']
        u = data['u']

        # Ignoră update-urile vechi; nu le salva în DB
        if u <= lastUpdateId:
            logging.info(f"[{symbol}] Ignorat update vechi u={u}, lastUpdateId={lastUpdateId}")
            return

    # Aplică doar dacă respectă secvența; altfel pornește resync cu buffer
    if U <= lastUpdateId + 1 <= u:
            apply_depth_update(ob, data)
            # salvează DOAR update-urile aplicate efectiv
            async with updates_batch_lock:
                updates_batch.append((
                    symbol.upper(),
                    u,
                    datetime.utcnow(),
                    json.dumps(data['b']),
                    json.dumps(data['a'])
                ))
    else:
            logging.warning(f"[{symbol.upper()}] Out of sync detected (U={U}, u={u}, lastUpdateId={lastUpdateId}). Buffering & resync...")
            ob['syncing'] = True
            ob.setdefault('buffer', []).append(data)
            await sync_order_book(symbol)
            await process_buffered_updates(symbol)
            ob['syncing'] = False

#----------------------------------------------------------------------------------------------------------------------------------

async def sync_order_book(symbol):
    """Resincronizează order book-ul pentru un simbol."""
    try:
        snap = await asyncio.to_thread(client.depth, symbol.upper(), limit=5000)
        existing = order_books.get(symbol, {})
        existing_buffer = existing.get('buffer', [])
        bids_dict = {p: float(q) for p, q in snap['bids']}
        asks_dict = {p: float(q) for p, q in snap['asks']}
        order_books[symbol] = {
            "lastUpdateId": snap['lastUpdateId'],
            "bids": bids_dict,
            "asks": asks_dict,
            "initialized": True,
            "syncing": existing.get('syncing', False),
            "buffer": existing_buffer
        }
        trim_order_book(order_books[symbol])
        logging.info(f"[{symbol.upper()}] Order book resynced with lastUpdateId={snap['lastUpdateId']}")
    except Exception as e:
        logging.error(f"Failed to sync order book for {symbol}: {e}")

# --- FUNCȚII BAZĂ DE DATE ------------------------------------------------------------------------------------------------------
def init_db():
    """Initializează conexiunea la baza de date."""
    global db_conn, cursor
    try:
        db_conn = psycopg2.connect(
            dbname=os.getenv('DB_NAME'),
            user=os.getenv('DB_USER'),
            password=os.getenv('DB_PASSWORD'),
            host=os.getenv('DB_HOST'),
            port=os.getenv('DB_PORT')
        )
        db_conn.autocommit = True
        cursor = db_conn.cursor()
        logging.info("✅ Connected to PostgreSQL!")
    except Exception as e:
        logging.error(f"Failed to connect to PostgreSQL: {e}")
        raise
#-------------------------------------------------------------------------------------------------------------------------------
def save_to_db(symbol, last_update_id, bids, asks):
    """Salvează starea order book-ului în PostgreSQL."""
    try:
        event_time = datetime.utcnow()
        bids_structured = bids[:5000]
        asks_structured = asks[:5000]
        cursor.execute("""
            INSERT INTO public.order_book (symbol, last_update_id, event_time, bids, asks)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            symbol.upper(),
            last_update_id,
            event_time,
            bids_structured,
            asks_structured
        ))
    except Exception as e:
        logging.error(f"Failed to save {symbol} to DB: {e}")
        # Încearcă să reconectezi
        try:
            init_db()
        except:
            logging.error("Failed to reconnect to DB")

# --- FUNCȚII ASYNC PRINCIPALE --------------------------------------------------------------------------------------------------
async def listen_ws_trades():
    while True:
        try:
            async with websockets.connect(ws_url_trade) as ws:
                logging.info("✅ Connected to Binance WebSocket (TRADES)!")
                while True:
                    try:
                        message = await ws.recv()
                        msg = json.loads(message)
                        stream = msg['stream']
                        symbol = stream.split('@')[0]
                        data = msg['data']

                        # Procesăm doar trade
                        if data.get('e') == 'trade':
                            await process_trade(symbol, data)
                    except websockets.exceptions.ConnectionClosed:
                        logging.warning("WebSocket connection (TRADES) closed, reconnecting...")
                        break
                    except Exception as e:
                        logging.error(f"Error processing TRADE message: {e}")
                        continue
        except Exception as e:
            logging.error(f"WebSocket error (TRADES): {e}, retrying in 5 seconds...")
            await asyncio.sleep(5)

async def listen_ws_depth():
    while True:
        try:
            async with websockets.connect(ws_url_depth) as ws:
                logging.info("✅ Connected to Binance WebSocket (DEPTH)!")
                while True:
                    try:
                        message = await ws.recv()
                        msg = json.loads(message)
                        stream = msg['stream']
                        symbol = stream.split('@')[0]
                        data = msg['data']

                        # Procesăm doar depth
                        if data.get('e') == 'depthUpdate':
                            await process_update(symbol, data)
                    except websockets.exceptions.ConnectionClosed:
                        logging.warning("WebSocket connection (DEPTH) closed, reconnecting...")
                        break
                    except Exception as e:
                        logging.error(f"Error processing DEPTH message: {e}")
                        continue
        except Exception as e:
            logging.error(f"WebSocket error (DEPTH): {e}, retrying in 5 seconds...")
            await asyncio.sleep(5)
#------------------------------------------------------------------------------------------------------------------------------
async def periodic_save_display():
    """Salvează și afișează order book-ul la fiecare minut fix."""
    while True:
        now = datetime.utcnow()
        seconds_until_next_minute = 60 - now.second
        await asyncio.sleep(seconds_until_next_minute)
        
        async with lock:
            for symbol in symbols:
                ob = order_books.get(symbol)
                if ob and ob['lastUpdateId'] > 0:
                    try:
                        logging.info(f"\n[{symbol.upper()}] LastUpdateId: {ob['lastUpdateId']}")
                        bids = to_sorted_list(ob['bids'], side='bids', limit=3)
                        asks = to_sorted_list(ob['asks'], side='asks', limit=3)
                        logging.info("Top 3 Bids: " + " | ".join(f"{b[0]} : {b[1]}" for b in bids))
                        logging.info("Top 3 Asks: " + " | ".join(f"{a[0]} : {a[1]}" for a in asks))
                        
                        # Pregătește structuri listă pentru salvare în DB
                        bids_serializable = to_sorted_list(ob['bids'], side='bids', limit=5000)
                        asks_serializable = to_sorted_list(ob['asks'], side='asks', limit=5000)
                        save_to_db(symbol, ob['lastUpdateId'], bids_serializable, asks_serializable)
                    except Exception as e:
                        logging.error(f"Error saving/displaying {symbol}: {e}")
#--------------------------------------------------------------------------------------------------------------------------------                        
async def save_updates_batch_periodically():
    global updates_batch
    while True:
        now = datetime.utcnow()
        seconds_until_next_minute = 60 - now.second
        await asyncio.sleep(seconds_until_next_minute)

        async with updates_batch_lock:
            if updates_batch:
                try:
                    psycopg2.extras.execute_values(
                        cursor,
                        """
                        INSERT INTO public.order_book_updates (
                            symbol, update_id, event_time, bids, asks
                        ) VALUES %s
                        """,
                        updates_batch,
                        template="(%s,%s,%s,%s,%s)"
                    )
                    logging.info(f"✅ Saved batch of {len(updates_batch)} updates.")
                    updates_batch.clear()
                except Exception as e:
                    logging.error(f"Failed to save batch updates: {e}")
                    try:
                        init_db()
                    except Exception as db_e:
                        logging.error(f"Failed to reconnect DB: {db_e}")

#function save prices------------------------------------------------------------------------------------------------------------
def save_price_to_db(
    symbol, event_time, open_time, close_time, open_, high, low, close, volume,
    quote_volume, number_of_trades, taker_buy_base_asset_volume, taker_buy_quote_asset_volume
):
    try:
        # Verifică dacă există deja date pentru (symbol, open_time)
        cursor.execute("""
            SELECT 1 FROM public.prices WHERE symbol = %s AND open_time = %s LIMIT 1
        """, (symbol.upper(), open_time))
        if cursor.fetchone():
            logging.info(f"[{symbol.upper()}] Skip: există deja candelă pentru open_time {open_time}.")
            return

        # Dacă nu există, inserează candelă nouă
        cursor.execute("""
            INSERT INTO public.prices (
                symbol, event_time, open_time, close_time, open, high, low, close, volume,
                quote_volume, number_of_trades, taker_buy_base_asset_volume, taker_buy_quote_asset_volume
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            symbol.upper(), event_time, open_time, close_time, open_, high, low, close, volume,
            quote_volume, number_of_trades, taker_buy_base_asset_volume, taker_buy_quote_asset_volume
        ))
        logging.info(f"[{symbol.upper()}] Candelă 1m salvată pentru {open_time}.")
    except Exception as e:
        logging.error(f"Failed to save price {symbol} to DB: {e}")
        try:
            init_db()
        except:
            logging.error("Failed to reconnect to DB (prices)")

#-------------------------------------------------------------------------------------------------------------------------------
def save_trade_to_db(symbol, trade_id, price, quantity, trade_time, buyer_maker):
    global cursor
    try:
        cursor.execute("""
            INSERT INTO public.trades (symbol, trade_id, price, quantity, trade_time, buyer_maker)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (trade_id) DO NOTHING;
        """, (symbol.upper(), trade_id, price, quantity, trade_time, buyer_maker))
        #logging.info(f"[{symbol.upper()}] Trade saved: ID={trade_id}, Price={price}, Qty={quantity}")
    except Exception as e:
        logging.error(f"Failed to save trade for {symbol}: {e}")
        try:
            init_db()
        except:
            logging.error("Failed to reconnect to DB (trades)")

#-------------------------------------------------------------------------------------------------------------------------------
async def process_trade(symbol, data):
    trade_id = data['t']
    price = float(data['p'])
    quantity = float(data['q'])
    trade_time = datetime.utcfromtimestamp(data['T'] / 1000.0)
    buyer_maker = data['m']

    save_trade_to_db(symbol, trade_id, price, quantity, trade_time, buyer_maker)

#--------------------------------------------------------------------------------------------------------------------------------
async def listen_ws_ohlc_1m():
    # Creează stream dinamic pentru toate simbolurile din symbols.json
    while True:
        try:
            async with websockets.connect(ws_url_kline) as ws:
                logging.info("✅ Connected to Binance WebSocket (KLINE 1m)!")
                while True:
                    try:
                        message = await ws.recv()
                        msg = json.loads(message)
                        stream = msg['stream']
                        symbol = stream.split('@')[0]
                        data = msg['data']

                        # Procesăm doar evenimente kline închise!
                        if data.get('e') == 'kline':
                            k = data['k']
                            if k.get('x', False):  # doar când candelă e FINALIZATĂ!
                                save_price_to_db(
                                    symbol,
                                    datetime.utcfromtimestamp(data['E']/1000.0),
                                    datetime.utcfromtimestamp(k['t']/1000.0),
                                    datetime.utcfromtimestamp(k['T']/1000.0),
                                    float(k['o']),
                                    float(k['h']),
                                    float(k['l']),
                                    float(k['c']),
                                    float(k['v']),
                                    float(k['q']),
                                    int(k['n']),
                                    float(k['V']),
                                    float(k['Q'])
                                )
                                logging.info(f"[{symbol.upper()}] KLINE 1m FINALIZED - {k['t']//1000}: O:{k['o']}, H:{k['h']}, L:{k['l']}, C:{k['c']}, V:{k['v']}")
                    except websockets.exceptions.ConnectionClosed:
                        logging.warning("WebSocket connection (KLINE) closed, reconnecting...")
                        break
                    except Exception as e:
                        logging.error(f"Error processing KLINE message: {e}")
                        continue
        except Exception as e:
            logging.error(f"WebSocket error (KLINE): {e}, retrying in 5 seconds...")
            await asyncio.sleep(5)

#------------------------------------------------------------------------------------------------------------------------------------
async def main():
    init_db()
    for symbol in symbols:
        try:
            await asyncio.to_thread(get_snapshot, symbol)
        except Exception as e:
            logging.error(f"Failed to initialize {symbol}, retrying in 5 seconds...")
            await asyncio.sleep(5)
            await asyncio.to_thread(get_snapshot, symbol)
    await asyncio.gather(
        listen_ws_trades(),
        listen_ws_depth(),
        periodic_save_display(),
        save_updates_batch_periodically(),
        listen_ws_ohlc_1m()
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Shutting down gracefully...")
    finally:
        if db_conn:
            cursor.close()
            db_conn.close()