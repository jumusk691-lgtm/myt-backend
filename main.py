import asyncio
import gzip
import json
import logging
import datetime
import os
import time
import urllib.parse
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

# --- 🔑 UPSTOX CREDENTIALS (FROM ENV) ---
API_KEY = os.getenv("UPSTOX_API_KEY", "").strip()
API_SECRET = os.getenv("UPSTOX_API_SECRET", "").strip()
ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()

configuration = upstox_client.Configuration()
configuration.access_token = ACCESS_TOKEN

# --- 🚀 REAL WEBSOCKET DATA & LIVE CANDLE STORAGE ---
LTP_CACHE = {}
LIVE_CANDLES_CACHE = {}        # Real-time 1-min candle cache from websocket ticks
LAST_BROADCAST_TIME = {}       # Throttling dictionary (1-second limit)
SUBSCRIBED_TOKENS = set()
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

# --- 📊 OPTION CHAIN & MARKET MOVERS CACHES ---
EXPIRIES_CACHE = {}            # {instrument_key: (ts, [yyyy-mm-dd, ...])}
EXPIRIES_CACHE_TTL = 1800      # 30 minutes
MARKET_MOVERS_CACHE = {"ts": 0.0, "data": None}
MARKET_MOVERS_TTL = 15         # 15 seconds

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

def _resolve_underlying_key(symbol: str = "", token: str = "") -> str:
    """Dynamically resolve instrument_key from SYMBOLS_CACHE without hardcoding."""
    tk = (token or "").strip().replace(":", "|")
    if tk and "|" in tk:
        return tk

    sym_u = (symbol or "").strip().upper()
    if not sym_u:
        return ""

    # Exact match in INDEX instruments first
    for item in SYMBOLS_CACHE:
        seg = item["exch_seg"].upper()
        itype = item["instrumenttype"].upper()
        if "INDEX" in seg or "INDEX" in itype:
            s_u = item["symbol"].upper()
            n_u = item["name"].upper()
            if sym_u == s_u or sym_u == n_u:
                return item["instrument_key"]

    # Partial match in INDEX instruments
    for item in SYMBOLS_CACHE:
        seg = item["exch_seg"].upper()
        itype = item["instrumenttype"].upper()
        if "INDEX" in seg or "INDEX" in itype:
            if sym_u in item["symbol"].upper() or sym_u in item["name"].upper():
                return item["instrument_key"]

    # Fallback: any exact symbol match in cache
    for item in SYMBOLS_CACHE:
        if item["symbol"].upper() == sym_u:
            return item["instrument_key"]

    return tk

def _lookup_lot_size(symbol: str, expiry_iso: str) -> int:
    sym_u = (symbol or "").strip().upper()
    for item in SYMBOLS_CACHE:
        itype = item["instrumenttype"].upper()
        if ("OPT" in itype or itype in ("CE", "PE")) and item["symbol"].upper().startswith(sym_u):
            if not expiry_iso or item["expiry"] == expiry_iso:
                try:
                    ls = int(item["lotsize"])
                    if ls > 0:
                        return ls
                except (ValueError, TypeError):
                    continue
    return 1

def _normalize_expiry_to_iso(expiry_raw: str) -> str:
    s = (expiry_raw or "").strip()
    if not s:
        return ""
    for fmt in ("%Y-%m-%d", "%d %b %Y", "%d-%b-%Y", "%d%b%Y", "%d/%m/%Y", "%d-%m-%Y"):
        try:
            dt = datetime.datetime.strptime(s, fmt)
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue
    return s

def _subscribe_tokens_safe(tokens: list):
    new_keys = []
    for t in tokens:
        if not t:
            continue
        norm = str(t).strip().replace(":", "|")
        if norm and norm not in SUBSCRIBED_TOKENS:
            SUBSCRIBED_TOKENS.add(norm)
            new_keys.append(norm)
    if new_keys and streamer:
        try:
            streamer.subscribe(new_keys, "ltpc")
            logger.info(f"📡 Auto-subscribed {len(new_keys)} tokens to Upstox WS")
        except Exception as e:
            logger.info(f"ℹ️ Subscription deferred: {e}")

def _compute_max_pain(strikes_rows: list, fallback_spot: float) -> float:
    if not strikes_rows:
        return fallback_spot
    best_strike = strikes_rows[0]["strike"]
    best_loss = None
    for cand in strikes_rows:
        c_stk = cand["strike"]
        total_loss = 0.0
        for r in strikes_rows:
            ce_oi = max(1.0, float(r.get("CE", {}).get("oiLakh", 0.0)))
            pe_oi = max(1.0, float(r.get("PE", {}).get("oiLakh", 0.0)))
            total_loss += max(0.0, c_stk - r["strike"]) * ce_oi
            total_loss += max(0.0, r["strike"] - c_stk) * pe_oi
        if best_loss is None or total_loss < best_loss:
            best_loss = total_loss
            best_strike = c_stk
    return best_strike

async def _fetch_upstox_expiries(instrument_key: str) -> list:
    if not instrument_key:
        return []
    now_ts = time.time()
    cached = EXPIRIES_CACHE.get(instrument_key)
    if cached and (now_ts - cached[0] < EXPIRIES_CACHE_TTL):
        return cached[1]

    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}",
    }
    today_iso = datetime.datetime.now(IST).strftime("%Y-%m-%d")
    expiries = []

    try:
        url = f"https://api.upstox.com/v2/option/contract?instrument_key={urllib.parse.quote(instrument_key)}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=12)) as resp:
                if resp.status == 200:
                    payload = await resp.json()
                    for row in payload.get("data", []) or []:
                        exp = str(row.get("expiry") or "").strip()
                        if exp and exp >= today_iso and exp not in expiries:
                            expiries.append(exp)
        expiries.sort()
    except Exception as e:
        logger.error(f"❌ Error fetching expiries for {instrument_key}: {e}")

    if expiries:
        EXPIRIES_CACHE[instrument_key] = (now_ts, expiries)
    return expiries

async def _fetch_upstox_quotes_batch(instrument_keys: list, chunk_size: int = 100) -> dict:
    if not instrument_keys:
        return {}
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}",
    }
    merged = {}
    async with aiohttp.ClientSession() as session:
        for i in range(0, len(instrument_keys), chunk_size):
            batch = instrument_keys[i:i + chunk_size]
            joined = urllib.parse.quote(",".join(batch))
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={joined}"
            try:
                async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        payload = await resp.json()
                        if payload.get("status") == "success":
                            merged.update(payload.get("data", {}) or {})
                    else:
                        logger.warning(f"⚠️ Upstox quotes batch returned HTTP {resp.status}")
            except Exception as e:
                logger.error(f"❌ Error fetching quotes batch: {e}")
    return merged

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
        headers = {"Accept-Encoding": "gzip, deflate", "User-Agent": "MUNH-Titan-Streamer/1.6.0"}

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
        if len(LIVE_CANDLES_CACHE[token]) > 300:
            oldest_keys = sorted(LIVE_CANDLES_CACHE[token].keys())[:-300]
            for old_k in oldest_keys:
                LIVE_CANDLES_CACHE[token].pop(old_k, None)
    else:
        candle = LIVE_CANDLES_CACHE[token][current_minute_key]
        candle["high"] = max(candle["high"], price)
        candle["low"] = min(candle["low"], price)
        candle["close"] = price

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
                logger.info(f"📡 Subscribed Tokens on WS Open: {len(SUBSCRIBED_TOKENS)}")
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
                            except Exception:
                                pass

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

# --- 🌐 REST HTTP API ENDPOINTS ---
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
        "version": "1.6.0"
    })

async def get_spot_price(request: web.Request):
    if not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=False)

    symbol = request.query.get("symbol", "")
    token = request.query.get("token", "")
    instrument_key = _resolve_underlying_key(symbol, token)

    if not instrument_key:
        return web.json_response({"status": False, "message": "Symbol not found in master cache"}, status=404)

    cached_ltp = 0.0
    try:
        cached_ltp = float(LTP_CACHE.get(instrument_key) or 0.0)
    except ValueError:
        cached_ltp = 0.0

    quotes = await _fetch_upstox_quotes_batch([instrument_key])
    q_data = quotes.get(instrument_key) or quotes.get(instrument_key.replace("|", ":")) or (
        next(iter(quotes.values()), {}) if quotes else {}
    )

    last_price = float(q_data.get("last_price") or cached_ltp or 0.0)
    net_change = float(q_data.get("net_change") or 0.0)
    prev_close = float(q_data.get("ohlc", {}).get("close") or 0.0)
    if prev_close <= 0.0 and last_price > 0.0:
        prev_close = last_price - net_change
    pct_change = (net_change / prev_close * 100.0) if prev_close > 0.0 else 0.0

    if last_price > 0.0:
        LTP_CACHE[instrument_key] = f"{last_price:.2f}"
        _subscribe_tokens_safe([instrument_key])

    return web.json_response({
        "status": last_price > 0.0,
        "symbol": symbol,
        "instrument_key": instrument_key,
        "spot": round(last_price, 2),
        "ltp": round(last_price, 2),
        "change": round(net_change, 2),
        "pChange": round(pct_change, 2),
    })

async def get_option_chain(request: web.Request):
    if not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=False)

    symbol = request.query.get("symbol", "")
    token = request.query.get("token", "")
    requested_expiry = request.query.get("expiry", "")
    instrument_key = _resolve_underlying_key(symbol, token)

    if not instrument_key:
        return web.json_response({"status": False, "message": "Underlying instrument not found in cache", "strikes": []}, status=404)

    expiries = await _fetch_upstox_expiries(instrument_key)
    expiry_iso = _normalize_expiry_to_iso(requested_expiry)
    if not expiry_iso or (expiries and expiry_iso not in expiries):
        expiry_iso = expiries[0] if expiries else expiry_iso

    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}",
    }

    spot = 0.0
    spot_chg = 0.0
    spot_pct = 0.0
    strikes_out = []
    tokens_to_subscribe = [instrument_key]
    lot_size = _lookup_lot_size(symbol, expiry_iso)

    try:
        if expiry_iso:
            url = (
                f"https://api.upstox.com/v2/option/chain"
                f"?instrument_key={urllib.parse.quote(instrument_key)}"
                f"&expiry_date={urllib.parse.quote(expiry_iso)}"
            )
            async with aiohttp.ClientSession() as session:
                async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        payload = await resp.json()
                        chain_items = payload.get("data", []) or []
                        for item in chain_items:
                            stk = float(item.get("strike_price") or 0.0)
                            if stk <= 0.0:
                                continue
                            u_spot = float(item.get("underlying_spot_price") or 0.0)
                            if u_spot > 0.0:
                                spot = u_spot

                            ce = item.get("call_options") or {}
                            pe = item.get("put_options") or {}
                            ce_md = ce.get("market_data") or {}
                            pe_md = pe.get("market_data") or {}

                            ce_key = str(ce.get("instrument_key") or "")
                            pe_key = str(pe.get("instrument_key") or "")

                            ce_ltp = float(ce_md.get("ltp") or 0.0)
                            pe_ltp = float(pe_md.get("ltp") or 0.0)
                            ce_close = float(ce_md.get("close_price") or 0.0)
                            pe_close = float(pe_md.get("close_price") or 0.0)

                            ce_chg_pct = ((ce_ltp - ce_close) / ce_close * 100.0) if ce_close > 0.0 and ce_ltp > 0.0 else 0.0
                            pe_chg_pct = ((pe_ltp - pe_close) / pe_close * 100.0) if pe_close > 0.0 and pe_ltp > 0.0 else 0.0

                            ce_oi_lakh = float(ce_md.get("oi") or 0.0) / 100000.0
                            pe_oi_lakh = float(pe_md.get("oi") or 0.0) / 100000.0

                            if ce_key and ce_ltp > 0.0:
                                LTP_CACHE[ce_key] = f"{ce_ltp:.2f}"
                            if pe_key and pe_ltp > 0.0:
                                LTP_CACHE[pe_key] = f"{pe_ltp:.2f}"

                            strikes_out.append({
                                "strike": stk,
                                "lotsize": lot_size,
                                "CE": {
                                    "token": ce_key,
                                    "ltp": round(ce_ltp, 2),
                                    "pChange": round(ce_chg_pct, 2),
                                    "oiLakh": round(ce_oi_lakh, 2),
                                },
                                "PE": {
                                    "token": pe_key,
                                    "ltp": round(pe_ltp, 2),
                                    "pChange": round(pe_chg_pct, 2),
                                    "oiLakh": round(pe_oi_lakh, 2),
                                },
                            })
                    else:
                        logger.warning(f"⚠️ Upstox option chain returned HTTP {resp.status}")
    except Exception as e:
        logger.error(f"❌ Error fetching option chain for {instrument_key}: {e}")

    strikes_out.sort(key=lambda r: r["strike"])

    # Auto-subscribe ATM +/- 7 strikes (15 strikes) to live WebSocket
    if strikes_out and spot > 0.0:
        atm_idx = min(range(len(strikes_out)), key=lambda i: abs(strikes_out[i]["strike"] - spot))
        start = max(0, atm_idx - 7)
        end = min(len(strikes_out), start + 15)
        start = max(0, end - 15)
        for r in strikes_out[start:end]:
            if r["CE"]["token"]:
                tokens_to_subscribe.append(r["CE"]["token"])
            if r["PE"]["token"]:
                tokens_to_subscribe.append(r["PE"]["token"])

    _subscribe_tokens_safe(tokens_to_subscribe)

    if spot <= 0.0:
        try:
            spot = float(LTP_CACHE.get(instrument_key) or 0.0)
        except ValueError:
            spot = 0.0

    total_ce_oi = sum(r["CE"]["oiLakh"] for r in strikes_out)
    total_pe_oi = sum(r["PE"]["oiLakh"] for r in strikes_out)
    pcr = (total_pe_oi / total_ce_oi) if total_ce_oi > 0.0 else 0.0
    max_pain = _compute_max_pain(strikes_out, spot)

    return web.json_response({
        "status": True,
        "symbol": symbol,
        "instrument_key": instrument_key,
        "expiry": expiry_iso,
        "expiries": expiries,
        "spot": round(spot, 2),
        "change": round(spot_chg, 2),
        "pChange": round(spot_pct, 2),
        "maxPain": round(max_pain, 2),
        "pcr": round(pcr, 2),
        "count": len(strikes_out),
        "strikes": strikes_out,
    })

async def get_market_movers(request: web.Request):
    """Dynamically builds Top 10 Gainers, Top 10 Losers, and Top 10 Popular from SYMBOLS_CACHE."""
    if not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=False)

    now_ts = time.time()
    if MARKET_MOVERS_CACHE["data"] and (now_ts - MARKET_MOVERS_CACHE["ts"] < MARKET_MOVERS_TTL):
        return web.json_response(MARKET_MOVERS_CACHE["data"])

    try:
        sample_size = int(request.query.get("pool", "200"))
    except ValueError:
        sample_size = 200
    sample_size = max(30, min(sample_size, 500))

    # Pull NSE_EQ symbols dynamically from SYMBOLS_CACHE (no hardcoded stock list)
    nse_equities = [
        item for item in SYMBOLS_CACHE
        if item["exch_seg"].upper() == "NSE_EQ" and item["instrumenttype"].upper() == "EQ"
    ]
    pool = nse_equities[:sample_size]
    keys = [item["instrument_key"] for item in pool]

    quotes = await _fetch_upstox_quotes_batch(keys, chunk_size=100)

    rows = []
    for item in pool:
        inst_key = item["instrument_key"]
        q_data = quotes.get(inst_key) or quotes.get(inst_key.replace("|", ":")) or {}
        ltp = float(q_data.get("last_price") or 0.0)
        if ltp <= 0.0:
            continue

        net_chg = float(q_data.get("net_change") or 0.0)
        prev_close = float(q_data.get("ohlc", {}).get("close") or 0.0)
        if prev_close <= 0.0:
            prev_close = ltp - net_chg
        pct = (net_chg / prev_close * 100.0) if prev_close > 0.0 else 0.0
        vol = int(q_data.get("volume") or 0)

        LTP_CACHE[inst_key] = f"{ltp:.2f}"

        rows.append({
            "symbol": item["symbol"],
            "name": item["name"],
            "instrument_key": inst_key,
            "token": inst_key,
            "exch_seg": "NSE",
            "instrumenttype": "STK",
            "ltp": round(ltp, 2),
            "price": round(ltp, 2),
            "change": round(net_chg, 2),
            "pChange": round(pct, 2),
            "volume": vol,
        })

    top_gainers = sorted(rows, key=lambda x: x["pChange"], reverse=True)[:10]
    top_losers = sorted(rows, key=lambda x: x["pChange"])[:10]
    popular_10 = sorted(rows, key=lambda x: x["volume"], reverse=True)[:10]

    response_payload = {
        "status": True,
        "updated_at_ist": datetime.datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
        "scanned_count": len(rows),
        "top_gainers": top_gainers,
        "top_losers": top_losers,
        "popular": popular_10,
    }
    MARKET_MOVERS_CACHE["ts"] = now_ts
    MARKET_MOVERS_CACHE["data"] = response_payload
    return web.json_response(response_payload)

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
app.router.add_get('/api/spot_price', get_spot_price)
app.router.add_get('/api/option_chain', get_option_chain)
app.router.add_get('/api/market_movers', get_market_movers)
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
