import asyncio
import gzip
import json
import logging
import datetime
import os
import time
import pytz
import aiohttp
from aiohttp import web

# --- Upstox Official SDK ---
import upstox_client
from upstox_client.rest import ApiException

# --- 🕒 TIMEZONE & LOGGING SETUP ---
IST = pytz.timezone('Asia/Kolkata')

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("MUNH_TITAN_WEBSOCKET")

# --- 🔑 UPSTOX CREDENTIALS ---
API_KEY = os.getenv("UPSTOX_API_KEY", "eba0a80f-c907-42fa-a926-6672a120254d").strip()
API_SECRET = os.getenv("UPSTOX_API_SECRET", "cg0pdqyg8t").strip()

# 1-YEAR ANALYTICS ACCESS TOKEN
DEFAULT_TOKEN = "eyJ0eXAiOiJKV1QiLCJrZXlfaWQiOiJza1_2MS4wIiwiYWxnIjoiSFMyNTYifQ.eyJzdWIiOiI2MkFIN0siLCJqdGkiOiI2YTdhMTJlZjk1YjgyYzEzZjc5OWEyMmIiLCJpc011bHRpQ2xpZW50IjpmYWxzZSwiaXNQbHVzUGxhbiI6ZmFsc2UsImlzRXh0ZW5kZWQiOnRydWUsImlhdCI6MTc4NjM4NTEzNSwiaXNzIjoidWRhcGktZ2F0ZXdheS1zZXJ2aWNlIiwiZXhwIjoxODE3OTM1MjAwfQ.0z7HMMUZUwJ6mRkzY3EUE1bB36_i1c7M-6yiNc8clgs"

ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", DEFAULT_TOKEN).strip()

configuration = upstox_client.Configuration()
configuration.access_token = ACCESS_TOKEN

# --- 🚀 REAL WEBSOCKET DATA & LIVE CANDLE STORAGE ---
LTP_CACHE = {}
LIVE_CANDLES_CACHE = {}        # Real-time 1-min candle cache from websocket ticks
LAST_BROADCAST_TIME = {}       # Throttling dictionary (1-second limit)
SUBSCRIBED_TOKENS = set(["NSE_INDEX|Nifty 50", "BSE_INDEX|SENSEX", "MCX_FO|495213", "MCX_FO|563946"])
CONNECTED_CLIENTS = set()
MAIN_EVENT_LOOP = None
streamer = None

# --- 🔎 UPSTOX INSTRUMENTS SEARCH CACHE ---
INSTRUMENTS_URLS = [
    os.getenv("UPSTOX_INSTRUMENTS_URL", "").strip(),
    "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz",
    "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz",
    "https://assets.upstox.com/market-quote/instruments/exchange/BSE.json.gz",
    "https://assets.upstox.com/market-quote/instruments/exchange/MCX.json.gz",
]
INSTRUMENTS_URLS = [u for u in INSTRUMENTS_URLS if u]

SYMBOLS_CACHE = []
SYMBOLS_LAST_REFRESH = 0.0
SYMBOLS_REFRESH_TTL = int(os.getenv("SYMBOLS_REFRESH_TTL_SECONDS", "43200"))  # 12 hours
SYMBOLS_REFRESH_LOCK = asyncio.Lock()

# Aiohttp App Setup
app = web.Application()

# --- 🕒 MARKET STATUS CHECKER (ON / OFF) ---
def is_market_open() -> bool:
    now = datetime.datetime.now(IST)
    if now.weekday() >= 5:
        return False

    market_start = now.replace(hour=9, minute=15, second=0, microsecond=0)
    market_end = now.replace(hour=23, minute=30, second=0, microsecond=0)

    return market_start <= now <= market_end

def _parse_candle_epoch(t_raw) -> int:
    if isinstance(t_raw, (int, float)):
        val = int(t_raw)
        return val // 1000 if val > 1e11 else val
    if isinstance(t_raw, str):
        dt = datetime.datetime.fromisoformat(t_raw.replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = IST.localize(dt)
        return int(dt.timestamp())
    return int(datetime.datetime.now(IST).timestamp())

def _normalize_instrument_row(row: dict) -> dict:
    instrument_key = str(row.get("instrument_key") or row.get("token") or "").strip()
    exchange = str(row.get("exchange") or row.get("segment") or row.get("exch_seg") or "").strip()
    trading_symbol = str(row.get("trading_symbol") or row.get("symbol") or "").strip()
    name = str(row.get("name") or "").strip()
    instrument_type = str(row.get("instrument_type") or row.get("instrumenttype") or "").strip()
    segment = str(row.get("segment") or exchange).strip()

    expiry_raw = row.get("expiry")
    if isinstance(expiry_raw, (int, float)) and expiry_raw > 0:
        expiry_str = datetime.datetime.fromtimestamp(
            expiry_raw / 1000.0 if expiry_raw > 1e11 else expiry_raw, IST
        ).strftime("%Y-%m-%d")
    else:
        expiry_str = str(expiry_raw or "").strip()

    strike_raw = row.get("strike_price") if row.get("strike_price") is not None else row.get("strike")
    strike_str = "" if strike_raw is None else str(strike_raw).strip()

    lot_size = row.get("lot_size") if row.get("lot_size") is not None else row.get("lotsize", 1)
    tick_size = row.get("tick_size", 0.05)

    search_blob = " ".join([
        instrument_key, exchange, segment, trading_symbol, name, instrument_type, expiry_str, strike_str
    ]).lower()

    return {
        "instrument_key": instrument_key,
        "token": str(row.get("exchange_token") or instrument_key).strip(),
        "symbol": trading_symbol,
        "name": name,
        "exchange": exchange,
        "exch_seg": segment,
        "instrumenttype": instrument_type,
        "expiry": expiry_str,
        "strike": strike_str,
        "lotsize": lot_size,
        "tick_size": tick_size,
        "_search": search_blob,
    }

async def refresh_symbols_cache(force: bool = False) -> bool:
    global SYMBOLS_CACHE, SYMBOLS_LAST_REFRESH

    now_ts = time.time()
    if not force and SYMBOLS_CACHE and (now_ts - SYMBOLS_LAST_REFRESH < SYMBOLS_REFRESH_TTL):
        return True

    async with SYMBOLS_REFRESH_LOCK:
        now_ts = time.time()
        if not force and SYMBOLS_CACHE and (now_ts - SYMBOLS_LAST_REFRESH < SYMBOLS_REFRESH_TTL):
            return True

        loaded_rows = []
        seen_keys = set()

        timeout = aiohttp.ClientTimeout(total=90)
        headers = {"Accept-Encoding": "gzip, deflate", "User-Agent": "MUNH-Titan-Streamer/1.4.1"}

        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            urls_to_try = [INSTRUMENTS_URLS[0]] if INSTRUMENTS_URLS else []
            fallback_urls = INSTRUMENTS_URLS[1:] if len(INSTRUMENTS_URLS) > 1 else []

            got_complete = False
            for url in urls_to_try:
                try:
                    logger.info(f"⬇️ Downloading Upstox instruments from: {url}")
                    async with session.get(url) as resp:
                        if resp.status != 200:
                            logger.warning(f"⚠️ Instruments fetch failed ({resp.status}) for {url}")
                            continue
                        raw_bytes = await resp.read()
                        if url.endswith(".gz") or raw_bytes[:2] == b"\x1f\x8b":
                            raw_bytes = gzip.decompress(raw_bytes)
                        parsed = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                        if isinstance(parsed, list):
                            for item in parsed:
                                if isinstance(item, dict):
                                    norm = _normalize_instrument_row(item)
                                    k = norm["instrument_key"]
                                    if k and k not in seen_keys:
                                        seen_keys.add(k)
                                        loaded_rows.append(norm)
                            got_complete = True
                            break
                except Exception as e:
                    logger.error(f"❌ Error loading instruments from {url}: {e}")

            if not got_complete:
                for url in fallback_urls:
                    try:
                        logger.info(f"⬇️ Downloading Upstox fallback instruments: {url}")
                        async with session.get(url) as resp:
                            if resp.status != 200:
                                continue
                            raw_bytes = await resp.read()
                            if url.endswith(".gz") or raw_bytes[:2] == b"\x1f\x8b":
                                raw_bytes = gzip.decompress(raw_bytes)
                            parsed = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                            if isinstance(parsed, list):
                                for item in parsed:
                                    if isinstance(item, dict):
                                        norm = _normalize_instrument_row(item)
                                        k = norm["instrument_key"]
                                        if k and k not in seen_keys:
                                            seen_keys.add(k)
                                            loaded_rows.append(norm)
                    except Exception as e:
                        logger.error(f"❌ Error loading fallback instruments from {url}: {e}")

        if loaded_rows:
            SYMBOLS_CACHE = loaded_rows
            SYMBOLS_LAST_REFRESH = time.time()
            logger.info(f"✅ Upstox Symbols Cache Updated: {len(SYMBOLS_CACHE)} instruments")
            return True

        logger.warning("⚠️ Upstox Symbols Cache refresh returned 0 records; keeping existing cache if any.")
        return bool(SYMBOLS_CACHE)

def _matches_instrument_type(itype_filter: str, item_itype: str, item_symbol: str) -> bool:
    if not itype_filter:
        return True
    f = itype_filter.upper()
    t = item_itype.upper()
    s = item_symbol.upper()
    if f == "FUT":
        return "FUT" in t or s.endswith("FUT")
    if f == "OPT":
        return "OPT" in t or t in ("CE", "PE") or s.endswith("CE") or s.endswith("PE")
    if f == "EQ":
        return t in ("EQ", "EQUITY", "") and not s.endswith("FUT") and not s.endswith("CE") and not s.endswith("PE")
    return f == t

def _search_symbols_in_cache(
    query: str = "",
    exchange: str = "",
    instrument_type: str = "",
    expiry: str = "",
    strike: str = "",
    limit: int = 50,
) -> list:
    q = (query or "").strip().lower()
    exch = (exchange or "").strip().upper()
    exp = (expiry or "").strip().lower()
    stk = (strike or "").strip()

    terms = [t for t in q.split() if t]
    matches = []

    for item in SYMBOLS_CACHE:
        if exch and exch not in item["exchange"].upper() and exch not in item["exch_seg"].upper():
            continue
        if not _matches_instrument_type(instrument_type, item["instrumenttype"], item["symbol"]):
            continue
        if exp and exp not in item["expiry"].lower():
            continue
        if stk and item["strike"] != stk:
            continue

        if terms:
            blob = item["_search"]
            if not all(term in blob for term in terms):
                continue

        score = 0
        sym_l = item["symbol"].lower()
        name_l = item["name"].lower()
        if q:
            if sym_l == q:
                score += 100
            elif sym_l.startswith(q):
                score += 60
            elif q in sym_l:
                score += 30
            if name_l.startswith(q):
                score += 20

        public_item = {k: v for k, v in item.items() if k != "_search"}
        matches.append((score, public_item))

    matches.sort(key=lambda x: (-x[0], x[1]["symbol"]))
    return [m[1] for m in matches[:max(1, min(limit, 200))]]

# --- 📡 BROADCAST LIVE TICK & REAL-TIME CANDLE TO NATIVE WEBSOCKET CLIENTS ---
async def broadcast_tick(token: str, price: float):
    price_str = f"{price:.2f}"
    LTP_CACHE[token] = price_str

    now_dt = datetime.datetime.now(IST)
    now_ts = now_dt.timestamp()
    current_minute_key = now_dt.strftime("%Y-%m-%d %H:%M")

    if token not in LIVE_CANDLES_CACHE:
        LIVE_CANDLES_CACHE[token] = {}

    if current_minute_key not in LIVE_CANDLES_CACHE[token]:
        LIVE_CANDLES_CACHE[token][current_minute_key] = {
            "time": int(now_dt.timestamp()),
            "open": price,
            "high": price,
            "low": price,
            "close": price
        }
        # Keep only the latest 300 1-minute buckets per token to bound memory
        if len(LIVE_CANDLES_CACHE[token]) > 300:
            oldest_keys = sorted(LIVE_CANDLES_CACHE[token].keys())[:-300]
            for old_k in oldest_keys:
                LIVE_CANDLES_CACHE[token].pop(old_k, None)
    else:
        candle = LIVE_CANDLES_CACHE[token][current_minute_key]
        candle["high"] = max(candle["high"], price)
        candle["low"] = min(candle["low"], price)
        candle["close"] = price

    if "Nifty 50" in token:
        LTP_CACHE["NIFTY"] = price_str
    elif "SENSEX" in token:
        LTP_CACHE["SENSEX"] = price_str

    if now_ts - LAST_BROADCAST_TIME.get(token, 0) < 1.0:
        return

    LAST_BROADCAST_TIME[token] = now_ts

    current_candle = LIVE_CANDLES_CACHE[token][current_minute_key]

    payload = {
        "instrument_key": token,
        "ltp": price_str,
        "live_candle": {
            "time": current_candle["time"],
            "open": f"{current_candle['open']:.2f}",
            "high": f"{current_candle['high']:.2f}",
            "low": f"{current_candle['low']:.2f}",
            "close": f"{current_candle['close']:.2f}"
        }
    }

    if CONNECTED_CLIENTS:
        message_str = json.dumps(payload)
        disconnected = set()
        for ws in list(CONNECTED_CLIENTS):
            try:
                await ws.send_str(message_str)
            except Exception as e:
                logger.error(f"❌ Error sending tick to client: {e}")
                disconnected.add(ws)

        for ws in disconnected:
            CONNECTED_CLIENTS.discard(ws)

# --- 🔄 UPSTOX OFFICIAL WEBSOCKET STREAMER (100% REAL-TIME) ---
async def start_upstox_websocket_streamer():
    global streamer
    logger.info("⚡ Upstox MarketDataStreamerV3 WebSocket Connecting...")

    def on_open():
        logger.info("🟢 Upstox WebSocket Connected Successfully via SDK!")
        if SUBSCRIBED_TOKENS:
            try:
                streamer.subscribe(list(SUBSCRIBED_TOKENS), "ltpc")
                logger.info(f"📡 Subscribed Tokens on WS Open: {list(SUBSCRIBED_TOKENS)}")
            except Exception as e:
                logger.error(f"❌ Error in streamer subscription: {e}")

    def on_message(message):
        try:
            if isinstance(message, str):
                message = json.loads(message)

            if isinstance(message, dict):
                feeds = message.get("feeds", {})
                for inst_key, details in feeds.items():
                    ltp_val = None
                    if "ltpc" in details:
                        ltp_val = details["ltpc"].get("ltp")
                    elif "market_ff" in details:
                        ltp_val = details.get("market_ff", {}).get("ltp")
                    elif "ff" in details:
                        ltp_val = details.get("ff", {}).get("market_ff", {}).get("ltp")

                    if ltp_val is not None and MAIN_EVENT_LOOP and MAIN_EVENT_LOOP.is_running():
                        asyncio.run_coroutine_threadsafe(broadcast_tick(inst_key, float(ltp_val)), MAIN_EVENT_LOOP)
        except Exception as e:
            logger.error(f"❌ Error parsing websocket message: {e}")

    def on_error(error):
        logger.error(f"❌ Upstox Streamer Error: {error}")

    def on_close(close_status_code, close_msg):
        logger.warning(f"⚠️ Upstox Streamer Closed: {close_msg}")

    try:
        api_client = upstox_client.ApiClient(configuration)
        streamer = upstox_client.MarketDataStreamerV3(api_client)

        streamer.on("open", on_open)
        streamer.on("message", on_message)
        streamer.on("error", on_error)
        streamer.on("close", on_close)

        await asyncio.to_thread(streamer.connect)

    except Exception as e:
        logger.error(f"❌ Exception in MarketDataStreamerV3: {e}")
        await asyncio.sleep(5.0)
        asyncio.create_task(start_upstox_websocket_streamer())

# --- 🌐 NATIVE WEBSOCKET HANDLER FOR ANDROID CLIENT ---
async def websocket_handler(request: web.Request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)

    CONNECTED_CLIENTS.add(ws)
    logger.info("📱 Native WebSocket Android Client Connected")

    if LTP_CACHE:
        try:
            await ws.send_str(json.dumps({"type": "initial_ltps", "data": LTP_CACHE}))
        except Exception as e:
            logger.error(f"❌ Error sending initial LTPs: {e}")

    try:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                    tokens_input = data.get("instrumentKeys") or data.get("tokens", [])
                    new_tokens = []

                    for item in tokens_input:
                        if isinstance(item, dict):
                            token = str(item.get("token") or item.get("instrument_key", "")).strip()
                        else:
                            token = str(item).strip()

                        if token:
                            norm_token = token.replace(":", "|")
                            SUBSCRIBED_TOKENS.add(norm_token)
                            new_tokens.append(norm_token)
                            try:
                                if streamer:
                                    streamer.subscribe([norm_token], "ltpc")
                                    logger.info(f"📡 Dynamically Subscribed via Upstox WS: {norm_token}")
                            except Exception as sub_err:
                                logger.info(f"ℹ️ Subscription deferred for {norm_token} until WS open.")

                    if streamer and new_tokens:
                        try:
                            streamer.subscribe(list(SUBSCRIBED_TOKENS), "ltpc")
                        except Exception:
                            pass

                    logger.info(f"Total Subscribed Upstox Keys Count: {len(SUBSCRIBED_TOKENS)}")
                except Exception as parse_err:
                    logger.error(f"❌ Error parsing client websocket message: {parse_err}")
            elif msg.type == aiohttp.WSMsgType.ERROR:
                logger.error(f"❌ WebSocket connection closed with exception {ws.exception()}")
    except Exception as e:
        logger.error(f"❌ WebSocket session error: {e}")
    finally:
        CONNECTED_CLIENTS.discard(ws)
        logger.info("📱 Native WebSocket Android Client Disconnected")

    return ws

# --- 🌐 REST HTTP API ENDPOINTS (STATUS, SYMBOL SEARCH & CHART HISTORICAL DATA) ---
async def home_route(request: web.Request):
    market_status = is_market_open()
    active_mode = "100% Pure WebSocket Mode (Market is OPEN)" if market_status else "REST API v2 / Historical Mode (Market is CLOSED)"

    return web.json_response({
        "status": True,
        "message": "MUNH Titan Upstox Streamer Service is Live!",
        "market_is_open": market_status,
        "active_stream_mode": active_mode,
        "subscribed_tokens_count": len(SUBSCRIBED_TOKENS),
        "connected_android_clients": len(CONNECTED_CLIENTS),
        "cached_symbols_count": len(SYMBOLS_CACHE),
        "symbols_last_refresh_ist": (
            datetime.datetime.fromtimestamp(SYMBOLS_LAST_REFRESH, IST).strftime("%Y-%m-%d %H:%M:%S")
            if SYMBOLS_LAST_REFRESH else None
        ),
        "version": "1.4.1"
    })

async def search_symbols_get(request: web.Request):
    q = request.query.get("q") or request.query.get("query") or ""
    exchange = request.query.get("exchange") or request.query.get("exch_seg") or ""
    instrument_type = request.query.get("instrument_type") or request.query.get("type") or ""
    expiry = request.query.get("expiry") or ""
    strike = request.query.get("strike") or ""
    force = str(request.query.get("refresh", "")).lower() in ("1", "true", "yes")
    try:
        limit = int(request.query.get("limit", "50"))
    except ValueError:
        limit = 50

    if force or not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=force)

    results = _search_symbols_in_cache(
        query=q,
        exchange=exchange,
        instrument_type=instrument_type,
        expiry=expiry,
        strike=strike,
        limit=limit,
    )
    return web.json_response({
        "status": True,
        "count": len(results),
        "total_cached": len(SYMBOLS_CACHE),
        "data": results,
    })

async def search_symbols_post(request: web.Request):
    try:
        body = await request.json()
    except Exception:
        body = {}

    q = str(body.get("q") or body.get("query") or "").strip()
    exchange = str(body.get("exchange") or body.get("exch_seg") or "").strip()
    instrument_type = str(body.get("instrument_type") or body.get("type") or "").strip()
    expiry = str(body.get("expiry") or "").strip()
    strike = str(body.get("strike") or "").strip()
    force = bool(body.get("refresh", False))
    try:
        limit = int(body.get("limit", 50))
    except Exception:
        limit = 50

    if force or not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=force)

    results = _search_symbols_in_cache(
        query=q,
        exchange=exchange,
        instrument_type=instrument_type,
        expiry=expiry,
        strike=strike,
        limit=limit,
    )
    return web.json_response({
        "status": True,
        "count": len(results),
        "total_cached": len(SYMBOLS_CACHE),
        "data": results,
    })

async def fetch_chart_data(request: web.Request):
    try:
        d = await request.json()
        instrument_key = str(d.get('token', '') or d.get('instrument_key', '')).strip()
        raw_interval = str(d.get('interval', "FIVE_MINUTE")).strip().upper()

        if not instrument_key:
            return web.json_response({"status": False, "message": "Missing instrument_key", "data": []}, status=400)

        instrument_key = instrument_key.replace(":", "|")

        if raw_interval in ["DAY", "ONE_DAY", "1D"]:
            unit = "day"
            target_minutes = 1440
        elif raw_interval in ["THIRTY_MINUTE", "30M", "30MIN", "30minute"]:
            unit = "30minute"
            target_minutes = 30
        else:
            unit = "1minute"
            MINUTES_MAP = {
                "ONE_MINUTE": 1, "1M": 1, "1MIN": 1, "1minute": 1,
                "THREE_MINUTE": 3, "3M": 3, "3MIN": 3, "3minute": 3,
                "FIVE_MINUTE": 5, "5M": 5, "5MIN": 5, "5minute": 5,
                "TEN_MINUTE": 10, "10M": 10, "10MIN": 10, "10minute": 10,
                "FIFTEEN_MINUTE": 15, "15M": 15, "15MIN": 15, "15minute": 15,
                "ONE_HOUR": 60, "1H": 60, "60M": 60, "60minute": 60
            }
            target_minutes = MINUTES_MAP.get(raw_interval, 5)

        to_date = datetime.datetime.now(IST).strftime("%Y-%m-%d")
        from_date = (datetime.datetime.now(IST) - datetime.timedelta(days=30)).strftime("%Y-%m-%d")

        headers = {
            'Accept': 'application/json',
            'Authorization': f'Bearer {ACCESS_TOKEN}'
        }

        all_raw_candles = []

        async with aiohttp.ClientSession() as session:
            intra_url = f"https://api.upstox.com/v2/historical-candle/intraday/{instrument_key}/{unit}"
            try:
                async with session.get(intra_url, headers=headers) as resp_intra:
                    if resp_intra.status == 200:
                        res_intra = await resp_intra.json()
                        if res_intra.get("status") == "success":
                            candles_intra = res_intra.get("data", {}).get("candles", [])
                            all_raw_candles.extend(candles_intra)
            except Exception as intra_err:
                logger.error(f"❌ Error fetching intraday candles: {intra_err}")

            hist_url = f"https://api.upstox.com/v2/historical-candle/{instrument_key}/{unit}/{to_date}/{from_date}"
            try:
                async with session.get(hist_url, headers=headers) as resp_hist:
                    if resp_hist.status == 200:
                        res_hist = await resp_hist.json()
                        if res_hist.get("status") == "success":
                            candles_hist = res_hist.get("data", {}).get("candles", [])
                            all_raw_candles.extend(candles_hist)
            except Exception as hist_err:
                logger.error(f"❌ Error fetching historical candles: {hist_err}")

        if instrument_key in LIVE_CANDLES_CACHE:
            for _, c_val in LIVE_CANDLES_CACHE[instrument_key].items():
                dt_str = datetime.datetime.fromtimestamp(c_val["time"], IST).isoformat()
                all_raw_candles.append([
                    dt_str,
                    c_val["open"],
                    c_val["high"],
                    c_val["low"],
                    c_val["close"]
                ])

        if all_raw_candles:
            normalized_candles = []
            for c in all_raw_candles:
                try:
                    ts = _parse_candle_epoch(c[0])
                    normalized_candles.append([ts, float(c[1]), float(c[2]), float(c[3]), float(c[4])])
                except Exception:
                    continue

            dedup_map = {}
            for c in normalized_candles:
                dedup_map[c[0]] = c
            unique_candles = [dedup_map[k] for k in sorted(dedup_map.keys())]

            if unit == "1minute" and target_minutes > 1:
                resampled = []
                current_agg = None

                for c in unique_candles:
                    dt = datetime.datetime.fromtimestamp(c[0], IST)
                    mins_from_open = (dt.hour * 60 + dt.minute) - (9 * 60 + 15)
                    if mins_from_open < 0:
                        mins_from_open = 0

                    block_idx = mins_from_open // target_minutes
                    block_key = (dt.date(), block_idx)
                    bucket_start_ts = int(
                        datetime.datetime.combine(dt.date(), datetime.time(9, 15), IST).timestamp()
                        + block_idx * target_minutes * 60
                    )

                    if current_agg is None or current_agg['key'] != block_key:
                        if current_agg is not None:
                            resampled.append([
                                current_agg['time'],
                                current_agg['open'],
                                current_agg['high'],
                                current_agg['low'],
                                current_agg['close']
                            ])
                        current_agg = {
                            'key': block_key,
                            'time': bucket_start_ts,
                            'open': c[1],
                            'high': c[2],
                            'low': c[3],
                            'close': c[4]
                        }
                    else:
                        current_agg['high'] = max(current_agg['high'], c[2])
                        current_agg['low'] = min(current_agg['low'], c[3])
                        current_agg['close'] = c[4]

                if current_agg is not None:
                    resampled.append([
                        current_agg['time'],
                        current_agg['open'],
                        current_agg['high'],
                        current_agg['low'],
                        current_agg['close']
                    ])

                unique_candles = resampled

            formatted_candles = [
                {
                    "time": int(c[0]),
                    "open": float(c[1]),
                    "high": float(c[2]),
                    "low": float(c[3]),
                    "close": float(c[4])
                }
                for c in unique_candles
            ]

            return web.json_response({"status": True, "message": "SUCCESS", "data": formatted_candles})

        return web.json_response({"status": False, "message": "Historical data unavailable from Upstox", "data": []})

    except Exception as e:
        logger.error(f"Exception in fetch_chart_data: {e}")
        return web.json_response({"status": False, "message": str(e), "data": []}, status=500)

app.router.add_get('/', home_route)
app.router.add_get('/ws', websocket_handler)
app.router.add_get('/api/search_symbols', search_symbols_get)
app.router.add_post('/api/search_symbols', search_symbols_post)
app.router.add_post('/api/get_chart_data', fetch_chart_data)

# --- 🔄 BACKGROUND TASKS ---
async def symbols_refresh_loop():
    await refresh_symbols_cache(force=False)
    while True:
        await asyncio.sleep(SYMBOLS_REFRESH_TTL)
        await refresh_symbols_cache(force=True)

async def start_background_tasks(app):
    global MAIN_EVENT_LOOP
    MAIN_EVENT_LOOP = asyncio.get_running_loop()

    asyncio.create_task(start_upstox_websocket_streamer())
    asyncio.create_task(symbols_refresh_loop())
    logger.info("✅ Upstox Background Tasks (WebSocket + Symbols Cache) Initialized.")

app.on_startup.append(start_background_tasks)

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    web.run_app(app, host="0.0.0.0", port=port)
