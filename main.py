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

import upstox_client
from upstox_client.rest import ApiException


# =========================================================
# CONFIGURATION
# =========================================================

IST = pytz.timezone("Asia/Kolkata")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("TRADEND_BACKEND")

API_KEY = os.getenv("UPSTOX_API_KEY", "").strip()
API_SECRET = os.getenv("UPSTOX_API_SECRET", "").strip()
ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()

configuration = upstox_client.Configuration()
configuration.access_token = ACCESS_TOKEN

app = web.Application()

MAIN_EVENT_LOOP = None
streamer = None

# =========================================================
# LIVE DATA CACHE
# =========================================================

LTP_CACHE = {}
LIVE_CANDLES_CACHE = {}
LAST_BROADCAST_TIME = {}

# Connected Android WebSocket clients
CONNECTED_CLIENTS = set()

# Each WebSocket gets its own token set.
# Example:
# CLIENT_SUBSCRIPTIONS[ws] = {"NSE_EQ|INE...", "NSE_INDEX|Nifty 50"}
CLIENT_SUBSCRIPTIONS = {}

# Tokens currently required by all connected clients.
DESIRED_UPSTOX_TOKENS = set()

# Tokens successfully requested from Upstox.
SUBSCRIBED_TOKENS = set()

# Prevent overlapping subscribe/unsubscribe operations.
SUBSCRIPTION_LOCK = None

# =========================================================
# SYMBOL CACHE
# =========================================================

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

SYMBOLS_REFRESH_TTL = int(
    os.getenv("SYMBOLS_REFRESH_TTL_SECONDS", "43200")
)

SYMBOLS_REFRESH_LOCK = None

# =========================================================
# OTHER CACHES
# =========================================================

EXPIRIES_CACHE = {}
EXPIRIES_CACHE_TTL = 1800

MARKET_MOVERS_CACHE = {
    "ts": 0.0,
    "data": None
}
MARKET_MOVERS_TTL = 15


# =========================================================
# BASIC HELPERS
# =========================================================

def normalize_token(token):
    if not token:
        return ""

    return str(token).strip().replace(":", "|")


def is_market_open():
    """
    NSE normal equity market timing.
    Monday to Friday: 09:15 AM to 03:30 PM IST.
    MCX timings are different.
    """

    now = datetime.datetime.now(IST)

    if now.weekday() >= 5:
        return False

    market_start = now.replace(
        hour=9,
        minute=15,
        second=0,
        microsecond=0
    )

    market_end = now.replace(
        hour=15,
        minute=30,
        second=0,
        microsecond=0
    )

    return market_start <= now <= market_end


def _parse_candle_epoch(t_raw):

    if isinstance(t_raw, (int, float)):
        val = int(t_raw)
        return val // 1000 if val > 1e11 else val

    if isinstance(t_raw, str):
        dt = datetime.datetime.fromisoformat(
            t_raw.replace("Z", "+00:00")
        )

        if dt.tzinfo is None:
            dt = IST.localize(dt)

        return int(dt.timestamp())

    return int(datetime.datetime.now(IST).timestamp())


# =========================================================
# CENTRAL SUBSCRIPTION MANAGER
# =========================================================

def get_all_required_tokens():

    required = set()

    for token_set in CLIENT_SUBSCRIPTIONS.values():
        required.update(token_set)

    return required


async def reconcile_subscriptions():

    """
    All Upstox subscriptions are controlled from here.

    New tokens:
        desired - currently subscribed

    Removed tokens:
        currently subscribed - desired
    """

    global DESIRED_UPSTOX_TOKENS
    global SUBSCRIBED_TOKENS

    if SUBSCRIPTION_LOCK is None:
        return

    async with SUBSCRIPTION_LOCK:

        desired = get_all_required_tokens()

        DESIRED_UPSTOX_TOKENS = set(desired)

        to_subscribe = desired - SUBSCRIBED_TOKENS
        to_unsubscribe = SUBSCRIBED_TOKENS - desired

        if not streamer:
            logger.info(
                "Upstox streamer not ready. "
                f"Waiting for {len(desired)} required tokens."
            )
            return

        # Subscribe only new tokens.
        if to_subscribe:

            new_keys = list(to_subscribe)

            try:
                streamer.subscribe(new_keys, "ltpc")

                SUBSCRIBED_TOKENS.update(to_subscribe)

                logger.info(
                    f"SUBSCRIBE: {len(to_subscribe)} new tokens"
                )

            except Exception as e:

                logger.error(
                    f"Upstox subscribe error: {e}"
                )

        # Unsubscribe tokens nobody needs anymore.
        if to_unsubscribe:

            old_keys = list(to_unsubscribe)

            try:
                streamer.unsubscribe(old_keys)

                SUBSCRIBED_TOKENS.difference_update(
                    to_unsubscribe
                )

                logger.info(
                    f"UNSUBSCRIBE: {len(to_unsubscribe)} old tokens"
                )

            except Exception as e:

                logger.error(
                    f"Upstox unsubscribe error: {e}"
                )


async def update_client_subscriptions(ws, tokens):

    """
    Replaces the complete subscription list for one client.

    This is NOT an incremental add operation.
    """

    if ws not in CLIENT_SUBSCRIPTIONS:
        return

    normalized = set()

    for token in tokens:

        if isinstance(token, dict):

            token = (
                token.get("instrument_key")
                or token.get("token")
                or ""
            )

        token = normalize_token(token)

        if token:
            normalized.add(token)

    # Replace old list completely.
    CLIENT_SUBSCRIPTIONS[ws] = normalized

    logger.info(
        f"Client subscription updated: {len(normalized)} tokens"
    )

    await reconcile_subscriptions()


async def remove_client_subscriptions(ws):

    CLIENT_SUBSCRIPTIONS.pop(ws, None)
    CONNECTED_CLIENTS.discard(ws)

    logger.info("Android client disconnected")

    await reconcile_subscriptions()


# =========================================================
# INSTRUMENT NORMALIZATION
# =========================================================

def _normalize_instrument_row(row):

    instrument_key = str(
        row.get("instrument_key")
        or row.get("token")
        or ""
    ).strip()

    exchange = str(
        row.get("exchange")
        or row.get("segment")
        or row.get("exch_seg")
        or ""
    ).strip()

    trading_symbol = str(
        row.get("trading_symbol")
        or row.get("symbol")
        or ""
    ).strip()

    name = str(row.get("name") or "").strip()

    instrument_type = str(
        row.get("instrument_type")
        or row.get("instrumenttype")
        or ""
    ).strip()

    segment = str(
        row.get("segment") or exchange
    ).strip()

    expiry_raw = row.get("expiry")

    if isinstance(expiry_raw, (int, float)) and expiry_raw > 0:

        expiry_str = datetime.datetime.fromtimestamp(
            expiry_raw / 1000.0 if expiry_raw > 1e11 else expiry_raw,
            IST
        ).strftime("%Y-%m-%d")

    else:
        expiry_str = str(expiry_raw or "").strip()

    strike_raw = (
        row.get("strike_price")
        if row.get("strike_price") is not None
        else row.get("strike")
    )

    strike_str = (
        "" if strike_raw is None
        else str(strike_raw).strip()
    )

    lot_size = (
        row.get("lot_size")
        if row.get("lot_size") is not None
        else row.get("lotsize", 1)
    )

    tick_size = row.get("tick_size", 0.05)

    search_blob = " ".join([
        instrument_key,
        exchange,
        segment,
        trading_symbol,
        name,
        instrument_type,
        expiry_str,
        strike_str
    ]).lower()

    return {
        "instrument_key": instrument_key,
        "token": str(
            row.get("exchange_token") or instrument_key
        ).strip(),
        "symbol": trading_symbol,
        "name": name,
        "exchange": exchange,
        "exch_seg": segment,
        "instrumenttype": instrument_type,
        "expiry": expiry_str,
        "strike": strike_str,
        "lotsize": lot_size,
        "tick_size": tick_size,
        "_search": search_blob
    }


def _resolve_underlying_key(symbol="", token=""):

    tk = normalize_token(token)

    if tk and "|" in tk:
        return tk

    sym_u = (symbol or "").strip().upper()

    if not sym_u:
        return ""

    # Exact index match.
    for item in SYMBOLS_CACHE:

        seg = item["exch_seg"].upper()
        itype = item["instrumenttype"].upper()

        if "INDEX" in seg or "INDEX" in itype:

            if (
                sym_u == item["symbol"].upper()
                or sym_u == item["name"].upper()
            ):
                return item["instrument_key"]

    # Partial index match.
    for item in SYMBOLS_CACHE:

        seg = item["exch_seg"].upper()
        itype = item["instrumenttype"].upper()

        if "INDEX" in seg or "INDEX" in itype:

            if (
                sym_u in item["symbol"].upper()
                or sym_u in item["name"].upper()
            ):
                return item["instrument_key"]

    # Exact symbol fallback.
    for item in SYMBOLS_CACHE:

        if item["symbol"].upper() == sym_u:
            return item["instrument_key"]

    return tk


def _lookup_lot_size(symbol, expiry_iso):

    sym_u = (symbol or "").strip().upper()

    for item in SYMBOLS_CACHE:

        itype = item["instrumenttype"].upper()

        if (
            "OPT" in itype
            or itype in ("CE", "PE")
        ) and item["symbol"].upper().startswith(sym_u):

            if not expiry_iso or item["expiry"] == expiry_iso:

                try:
                    ls = int(item["lotsize"])

                    if ls > 0:
                        return ls

                except (ValueError, TypeError):
                    continue

    return 1


def _normalize_expiry_to_iso(expiry_raw):

    s = (expiry_raw or "").strip()

    if not s:
        return ""

    formats = (
        "%Y-%m-%d",
        "%d %b %Y",
        "%d-%b-%Y",
        "%d%b%Y",
        "%d/%m/%Y",
        "%d-%m-%Y"
    )

    for fmt in formats:

        try:
            dt = datetime.datetime.strptime(s, fmt)
            return dt.strftime("%Y-%m-%d")

        except ValueError:
            continue

    return s


# =========================================================
# SYMBOL SEARCH HELPERS
# =========================================================

def _matches_instrument_type(
    itype_filter,
    item_itype,
    item_symbol
):

    if not itype_filter:
        return True

    f = itype_filter.upper()
    t = item_itype.upper()
    s = item_symbol.upper()

    if f == "FUT":
        return "FUT" in t or s.endswith("FUT")

    if f == "OPT":
        return (
            "OPT" in t
            or t in ("CE", "PE")
            or s.endswith("CE")
            or s.endswith("PE")
        )

    if f == "EQ":

        return (
            t in ("EQ", "EQUITY", "")
            and not s.endswith("FUT")
            and not s.endswith("CE")
            and not s.endswith("PE")
        )

    return f == t


def _search_symbols_in_cache(
    query="",
    exchange="",
    instrument_type="",
    expiry="",
    strike="",
    limit=50
):

    q = (query or "").strip().lower()
    exch = (exchange or "").strip().upper()
    exp = (expiry or "").strip().lower()
    stk = (strike or "").strip()

    terms = [t for t in q.split() if t]

    matches = []

    for item in SYMBOLS_CACHE:

        if (
            exch
            and exch not in item["exchange"].upper()
            and exch not in item["exch_seg"].upper()
        ):
            continue

        if not _matches_instrument_type(
            instrument_type,
            item["instrumenttype"],
            item["symbol"]
        ):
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

        public_item = {
            k: v for k, v in item.items()
            if k != "_search"
        }

        matches.append((score, public_item))

    matches.sort(
        key=lambda x: (-x[0], x[1]["symbol"])
    )

    return [
        m[1]
        for m in matches[:max(1, min(limit, 200))]
    ]


# =========================================================
# SYMBOL MASTER REFRESH
# =========================================================

async def refresh_symbols_cache(force=False):

    global SYMBOLS_CACHE
    global SYMBOLS_LAST_REFRESH

    now_ts = time.time()

    if (
        not force
        and SYMBOLS_CACHE
        and now_ts - SYMBOLS_LAST_REFRESH < SYMBOLS_REFRESH_TTL
    ):
        return True

    async with SYMBOLS_REFRESH_LOCK:

        now_ts = time.time()

        if (
            not force
            and SYMBOLS_CACHE
            and now_ts - SYMBOLS_LAST_REFRESH < SYMBOLS_REFRESH_TTL
        ):
            return True

        loaded_rows = []
        seen_keys = set()

        timeout = aiohttp.ClientTimeout(total=90)

        headers = {
            "Accept-Encoding": "gzip, deflate",
            "User-Agent": "TradeND-Upstox-Backend/2.0"
        }

        async with aiohttp.ClientSession(
            timeout=timeout,
            headers=headers
        ) as session:

            urls_to_try = (
                [INSTRUMENTS_URLS[0]]
                if INSTRUMENTS_URLS else []
            )

            fallback_urls = (
                INSTRUMENTS_URLS[1:]
                if len(INSTRUMENTS_URLS) > 1 else []
            )

            got_complete = False

            for url in urls_to_try:

                try:

                    logger.info(
                        f"Downloading instruments: {url}"
                    )

                    async with session.get(url) as resp:

                        if resp.status != 200:
                            continue

                        raw_bytes = await resp.read()

                        if (
                            url.endswith(".gz")
                            or raw_bytes[:2] == b"\x1f\x8b"
                        ):
                            raw_bytes = gzip.decompress(raw_bytes)

                        parsed = json.loads(
                            raw_bytes.decode(
                                "utf-8",
                                errors="ignore"
                            )
                        )

                        if isinstance(parsed, list):

                            for item in parsed:

                                if not isinstance(item, dict):
                                    continue

                                norm = _normalize_instrument_row(item)
                                key = norm["instrument_key"]

                                if key and key not in seen_keys:

                                    seen_keys.add(key)
                                    loaded_rows.append(norm)

                            got_complete = True
                            break

                except Exception as e:

                    logger.error(
                        f"Instrument download error: {e}"
                    )

            if not got_complete:

                for url in fallback_urls:

                    try:

                        async with session.get(url) as resp:

                            if resp.status != 200:
                                continue

                            raw_bytes = await resp.read()

                            if (
                                url.endswith(".gz")
                                or raw_bytes[:2] == b"\x1f\x8b"
                            ):
                                raw_bytes = gzip.decompress(raw_bytes)

                            parsed = json.loads(
                                raw_bytes.decode(
                                    "utf-8",
                                    errors="ignore"
                                )
                            )

                            if isinstance(parsed, list):

                                for item in parsed:

                                    if not isinstance(item, dict):
                                        continue

                                    norm = _normalize_instrument_row(item)
                                    key = norm["instrument_key"]

                                    if key and key not in seen_keys:

                                        seen_keys.add(key)
                                        loaded_rows.append(norm)

                    except Exception as e:

                        logger.error(
                            f"Fallback instrument error: {e}"
                        )

        if loaded_rows:

            SYMBOLS_CACHE = loaded_rows
            SYMBOLS_LAST_REFRESH = time.time()

            logger.info(
                f"Symbols cache updated: {len(SYMBOLS_CACHE)}"
            )

            return True

        logger.warning(
            "Symbols refresh returned zero records."
        )

        return bool(SYMBOLS_CACHE)


# =========================================================
# UPSTOX REST HELPERS
# =========================================================

async def _fetch_upstox_expiries(instrument_key):

    if not instrument_key:
        return []

    now_ts = time.time()

    cached = EXPIRIES_CACHE.get(instrument_key)

    if cached and now_ts - cached[0] < EXPIRIES_CACHE_TTL:
        return cached[1]

    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}"
    }

    today_iso = datetime.datetime.now(IST).strftime("%Y-%m-%d")

    expiries = []

    try:

        url = (
            "https://api.upstox.com/v2/option/contract"
            f"?instrument_key={urllib.parse.quote(instrument_key)}"
        )

        async with aiohttp.ClientSession() as session:

            async with session.get(
                url,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=12)
            ) as resp:

                if resp.status == 200:

                    payload = await resp.json()

                    for row in payload.get("data", []) or []:

                        exp = str(
                            row.get("expiry") or ""
                        ).strip()

                        if (
                            exp
                            and exp >= today_iso
                            and exp not in expiries
                        ):
                            expiries.append(exp)

        expiries.sort()

    except Exception as e:

        logger.error(
            f"Error fetching expiries: {e}"
        )

    if expiries:
        EXPIRIES_CACHE[instrument_key] = (
            now_ts,
            expiries
        )

    return expiries


async def _fetch_upstox_quotes_batch(
    instrument_keys,
    chunk_size=100
):

    if not instrument_keys:
        return {}

    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}"
    }

    merged = {}

    async with aiohttp.ClientSession() as session:

        for i in range(0, len(instrument_keys), chunk_size):

            batch = instrument_keys[i:i + chunk_size]

            joined = urllib.parse.quote(",".join(batch))

            url = (
                "https://api.upstox.com/v2/market-quote/quotes"
                f"?instrument_key={joined}"
            )

            try:

                async with session.get(
                    url,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=15)
                ) as resp:

                    if resp.status == 200:

                        payload = await resp.json()

                        if payload.get("status") == "success":

                            merged.update(
                                payload.get("data", {}) or {}
                            )

                    else:

                        logger.warning(
                            f"Quotes HTTP error: {resp.status}"
                        )

            except Exception as e:

                logger.error(
                    f"Quotes fetch error: {e}"
                )

    return merged


# =========================================================
# LIVE CANDLE + CLIENT TICK BROADCAST
# =========================================================

async def broadcast_tick(token, price):

    token = normalize_token(token)

    if not token:
        return

    price_str = f"{price:.2f}"

    LTP_CACHE[token] = price_str

    now_dt = datetime.datetime.now(IST)
    now_ts = now_dt.timestamp()

    current_minute_key = now_dt.strftime(
        "%Y-%m-%d %H:%M"
    )

    if token not in LIVE_CANDLES_CACHE:
        LIVE_CANDLES_CACHE[token] = {}

    if current_minute_key not in LIVE_CANDLES_CACHE[token]:

        LIVE_CANDLES_CACHE[token][current_minute_key] = {
            "time": int(now_ts),
            "open": price,
            "high": price,
            "low": price,
            "close": price
        }

        if len(LIVE_CANDLES_CACHE[token]) > 300:

            oldest_keys = sorted(
                LIVE_CANDLES_CACHE[token].keys()
            )[:-300]

            for old_key in oldest_keys:
                LIVE_CANDLES_CACHE[token].pop(old_key, None)

    else:

        candle = LIVE_CANDLES_CACHE[token][current_minute_key]

        candle["high"] = max(candle["high"], price)
        candle["low"] = min(candle["low"], price)
        candle["close"] = price

    # Update candle on every tick, but broadcast at most once per second.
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

    message_str = json.dumps(payload)

    # Send only to clients subscribed to this token.
    for ws, token_set in list(CLIENT_SUBSCRIPTIONS.items()):

        if token not in token_set:
            continue

        try:

            if not ws.closed:
                await ws.send_str(message_str)

        except Exception as e:

            logger.error(
                f"Tick send error: {e}"
            )

            await remove_client_subscriptions(ws)


# =========================================================
# UPSTOX OFFICIAL WEBSOCKET
# =========================================================

async def start_upstox_websocket_streamer():

    global streamer
    global SUBSCRIBED_TOKENS

    logger.info(
        "Connecting Upstox MarketDataStreamerV3..."
    )

    def on_open():

        logger.info(
            "Upstox WebSocket connected."
        )

        # SDK callback may execute on a different thread.
        # Schedule subscription restoration on main event loop.
        if MAIN_EVENT_LOOP and MAIN_EVENT_LOOP.is_running():

            asyncio.run_coroutine_threadsafe(
                restore_upstox_subscriptions(),
                MAIN_EVENT_LOOP
            )

    def on_message(message):

        try:

            if isinstance(message, str):
                message = json.loads(message)

            if not isinstance(message, dict):
                return

            feeds = message.get("feeds", {})

            for inst_key, details in feeds.items():

                ltp_val = None

                if not isinstance(details, dict):
                    continue

                if "ltpc" in details:

                    ltp_val = details["ltpc"].get("ltp")

                elif "market_ff" in details:

                    ltp_val = details.get(
                        "market_ff", {}
                    ).get("ltp")

                elif "ff" in details:

                    ltp_val = (
                        details.get("ff", {})
                        .get("market_ff", {})
                        .get("ltp")
                    )

                if (
                    ltp_val is not None
                    and MAIN_EVENT_LOOP
                    and MAIN_EVENT_LOOP.is_running()
                ):

                    asyncio.run_coroutine_threadsafe(
                        broadcast_tick(
                            normalize_token(inst_key),
                            float(ltp_val)
                        ),
                        MAIN_EVENT_LOOP
                    )

        except Exception as e:

            logger.error(
                f"Upstox message parsing error: {e}"
            )

    def on_error(error):

        logger.error(
            f"Upstox streamer error: {error}"
        )

    def on_close(close_status_code, close_msg):

        logger.warning(
            f"Upstox streamer closed: {close_msg}"
        )

        # Clear local active state because connection is closed.
        if MAIN_EVENT_LOOP and MAIN_EVENT_LOOP.is_running():

            def clear_state():
                SUBSCRIBED_TOKENS.clear()

            MAIN_EVENT_LOOP.call_soon_threadsafe(clear_state)

    try:

        api_client = upstox_client.ApiClient(configuration)

        streamer = upstox_client.MarketDataStreamerV3(
            api_client
        )

        streamer.on("open", on_open)
        streamer.on("message", on_message)
        streamer.on("error", on_error)
        streamer.on("close", on_close)

        await asyncio.to_thread(streamer.connect)

    except Exception as e:

        logger.error(
            f"MarketDataStreamer exception: {e}"
        )

        SUBSCRIBED_TOKENS.clear()

        await asyncio.sleep(5)

        asyncio.create_task(
            start_upstox_websocket_streamer()
        )


async def restore_upstox_subscriptions():

    """
    Called after Upstox reconnects.
    Rebuilds subscriptions from currently connected Android clients.
    """

    SUBSCRIBED_TOKENS.clear()

    await reconcile_subscriptions()


# =========================================================
# ANDROID WEBSOCKET
# =========================================================

async def websocket_handler(request):

    ws = web.WebSocketResponse(
        heartbeat=30,
        autoping=True
    )

    await ws.prepare(request)

    CONNECTED_CLIENTS.add(ws)
    CLIENT_SUBSCRIPTIONS[ws] = set()

    logger.info(
        "Android WebSocket client connected."
    )

    # Send initial cached prices only for this client's current
    # subscription list (initially empty).
    try:

        await ws.send_str(
            json.dumps({
                "type": "connected",
                "message": "TradeND live connection established"
            })
        )

    except Exception as e:

        logger.error(
            f"Initial WebSocket message error: {e}"
        )

    try:

        async for msg in ws:

            if msg.type == aiohttp.WSMsgType.TEXT:

                try:

                    data = json.loads(msg.data)

                    if not isinstance(data, dict):
                        continue

                    # Accept old and new message formats.
                    tokens_input = (
                        data.get("instrumentKeys")
                        or data.get("tokens")
                        or data.get("instrument_keys")
                        or []
                    )

                    # Also support:
                    # {"type":"set_subscriptions","tokens":[...]}
                    if not isinstance(tokens_input, list):
                        tokens_input = []

                    await update_client_subscriptions(
                        ws,
                        tokens_input
                    )

                    # Send cached LTPs for this client's tokens.
                    initial_data = {}

                    for token in CLIENT_SUBSCRIPTIONS.get(ws, set()):

                        if token in LTP_CACHE:
                            initial_data[token] = LTP_CACHE[token]

                    if initial_data:

                        await ws.send_str(
                            json.dumps({
                                "type": "initial_ltps",
                                "data": initial_data
                            })
                        )

                    logger.info(
                        "Connected clients: "
                        f"{len(CONNECTED_CLIENTS)} | "
                        "Global required tokens: "
                        f"{len(DESIRED_UPSTOX_TOKENS)}"
                    )

                except Exception as parse_err:

                    logger.error(
                        f"Client WebSocket message error: {parse_err}"
                    )

            elif msg.type == aiohttp.WSMsgType.ERROR:

                logger.error(
                    f"WebSocket error: {ws.exception()}"
                )

    except Exception as e:

        logger.error(
            f"WebSocket session error: {e}"
        )

    finally:

        await remove_client_subscriptions(ws)

        logger.info(
            "Android WebSocket client disconnected."
        )

    return ws


# =========================================================
# HOME / STATUS API
# =========================================================

async def home_route(request):

    market_status = is_market_open()

    active_mode = (
        "WebSocket Live Mode"
        if market_status
        else "REST / Historical Mode"
    )

    return web.json_response({

        "status": True,

        "message": "TradeND Upstox Backend is Live",

        "market_is_open": market_status,

        "active_stream_mode": active_mode,

        "subscribed_tokens_count": len(SUBSCRIBED_TOKENS),

        "required_tokens_count": len(DESIRED_UPSTOX_TOKENS),

        "connected_android_clients": len(CONNECTED_CLIENTS),

        "cached_symbols_count": len(SYMBOLS_CACHE),

        "symbols_last_refresh_ist": (
            datetime.datetime.fromtimestamp(
                SYMBOLS_LAST_REFRESH,
                IST
            ).strftime("%Y-%m-%d %H:%M:%S")
            if SYMBOLS_LAST_REFRESH else None
        ),

        "version": "2.0.0"

    })


# =========================================================
# SPOT PRICE API
# =========================================================

async def get_spot_price(request):

    if not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=False)

    symbol = request.query.get("symbol", "")
    token = request.query.get("token", "")

    instrument_key = _resolve_underlying_key(
        symbol,
        token
    )

    if not instrument_key:

        return web.json_response(
            {
                "status": False,
                "message": "Symbol not found in master cache"
            },
            status=404
        )

    cached_ltp = 0.0

    try:
        cached_ltp = float(
            LTP_CACHE.get(instrument_key) or 0.0
        )
    except (ValueError, TypeError):
        cached_ltp = 0.0

    quotes = await _fetch_upstox_quotes_batch(
        [instrument_key]
    )

    q_data = (
        quotes.get(instrument_key)
        or quotes.get(instrument_key.replace("|", ":"))
        or next(iter(quotes.values()), {})
    )

    last_price = float(
        q_data.get("last_price") or cached_ltp or 0.0
    )

    net_change = float(
        q_data.get("net_change") or 0.0
    )

    prev_close = float(
        q_data.get("ohlc", {}).get("close") or 0.0
    )

    if prev_close <= 0.0 and last_price > 0.0:
        prev_close = last_price - net_change

    pct_change = (
        net_change / prev_close * 100.0
        if prev_close > 0.0 else 0.0
    )

    if last_price > 0.0:

        LTP_CACHE[instrument_key] = (
            f"{last_price:.2f}"
        )

    # IMPORTANT:
    # No permanent WebSocket subscription here.
    # Android must subscribe through /ws.

    return web.json_response({

        "status": last_price > 0.0,

        "symbol": symbol,

        "instrument_key": instrument_key,

        "spot": round(last_price, 2),

        "ltp": round(last_price, 2),

        "change": round(net_change, 2),

        "pChange": round(pct_change, 2)

    })


# =========================================================
# OPTION CHAIN API
# =========================================================

def _compute_max_pain(strikes_rows, fallback_spot):

    if not strikes_rows:
        return fallback_spot

    best_strike = strikes_rows[0]["strike"]
    best_loss = None

    for cand in strikes_rows:

        c_stk = cand["strike"]
        total_loss = 0.0

        for row in strikes_rows:

            ce_oi = max(
                1.0,
                float(row.get("CE", {}).get("oiLakh", 0.0))
            )

            pe_oi = max(
                1.0,
                float(row.get("PE", {}).get("oiLakh", 0.0))
            )

            total_loss += (
                max(0.0, c_stk - row["strike"]) * ce_oi
            )

            total_loss += (
                max(0.0, row["strike"] - c_stk) * pe_oi
            )

        if best_loss is None or total_loss < best_loss:

            best_loss = total_loss
            best_strike = c_stk

    return best_strike


async def get_option_chain(request):

    if not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=False)

    symbol = request.query.get("symbol", "")
    token = request.query.get("token", "")
    requested_expiry = request.query.get("expiry", "")

    instrument_key = _resolve_underlying_key(
        symbol,
        token
    )

    if not instrument_key:

        return web.json_response(
            {
                "status": False,
                "message": "Underlying instrument not found",
                "strikes": []
            },
            status=404
        )

    expiries = await _fetch_upstox_expiries(
        instrument_key
    )

    expiry_iso = _normalize_expiry_to_iso(
        requested_expiry
    )

    if (
        not expiry_iso
        or (expiries and expiry_iso not in expiries)
    ):

        expiry_iso = (
            expiries[0] if expiries else expiry_iso
        )

    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}"
    }

    spot = 0.0
    spot_chg = 0.0
    spot_pct = 0.0

    strikes_out = []

    lot_size = _lookup_lot_size(
        symbol,
        expiry_iso
    )

    try:

        if expiry_iso:

            url = (
                "https://api.upstox.com/v2/option/chain"
                f"?instrument_key={urllib.parse.quote(instrument_key)}"
                f"&expiry_date={urllib.parse.quote(expiry_iso)}"
            )

            async with aiohttp.ClientSession() as session:

                async with session.get(
                    url,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=15)
                ) as resp:

                    if resp.status == 200:

                        payload = await resp.json()

                        chain_items = (
                            payload.get("data", []) or []
                        )

                        for item in chain_items:

                            stk = float(
                                item.get("strike_price") or 0.0
                            )

                            if stk <= 0.0:
                                continue

                            u_spot = float(
                                item.get("underlying_spot_price") or 0.0
                            )

                            if u_spot > 0.0:
                                spot = u_spot

                            ce = item.get("call_options") or {}
                            pe = item.get("put_options") or {}

                            ce_md = ce.get("market_data") or {}
                            pe_md = pe.get("market_data") or {}

                            ce_key = normalize_token(
                                ce.get("instrument_key")
                            )

                            pe_key = normalize_token(
                                pe.get("instrument_key")
                            )

                            ce_ltp = float(
                                ce_md.get("ltp") or 0.0
                            )

                            pe_ltp = float(
                                pe_md.get("ltp") or 0.0
                            )

                            ce_close = float(
                                ce_md.get("close_price") or 0.0
                            )

                            pe_close = float(
                                pe_md.get("close_price") or 0.0
                            )

                            ce_chg_pct = (
                                (ce_ltp - ce_close) / ce_close * 100.0
                                if ce_close > 0.0 and ce_ltp > 0.0
                                else 0.0
                            )

                            pe_chg_pct = (
                                (pe_ltp - pe_close) / pe_close * 100.0
                                if pe_close > 0.0 and pe_ltp > 0.0
                                else 0.0
                            )

                            ce_oi_lakh = (
                                float(ce_md.get("oi") or 0.0)
                                / 100000.0
                            )

                            pe_oi_lakh = (
                                float(pe_md.get("oi") or 0.0)
                                / 100000.0
                            )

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
                                    "oiLakh": round(ce_oi_lakh, 2)
                                },

                                "PE": {
                                    "token": pe_key,
                                    "ltp": round(pe_ltp, 2),
                                    "pChange": round(pe_chg_pct, 2),
                                    "oiLakh": round(pe_oi_lakh, 2)
                                }

                            })

                    else:

                        logger.warning(
                            f"Option chain HTTP error: {resp.status}"
                        )

    except Exception as e:

        logger.error(
            f"Option chain error: {e}"
        )

    strikes_out.sort(
        key=lambda r: r["strike"]
    )

    # Prepare ATM +/- 7 strike tokens.
    # These are returned to Android.
    # They are NOT automatically subscribed here.

    live_tokens = [instrument_key]

    if strikes_out and spot > 0.0:

        atm_idx = min(
            range(len(strikes_out)),
            key=lambda i: abs(
                strikes_out[i]["strike"] - spot
            )
        )

        start = max(0, atm_idx - 7)
        end = min(len(strikes_out), start + 15)
        start = max(0, end - 15)

        for row in strikes_out[start:end]:

            ce_token = row["CE"]["token"]
            pe_token = row["PE"]["token"]

            if ce_token:
                live_tokens.append(ce_token)

            if pe_token:
                live_tokens.append(pe_token)

    # Remove duplicates without changing order.
    live_tokens = list(dict.fromkeys(live_tokens))

    if spot <= 0.0:

        try:
            spot = float(
                LTP_CACHE.get(instrument_key) or 0.0
            )

        except (ValueError, TypeError):
            spot = 0.0

    total_ce_oi = sum(
        row["CE"]["oiLakh"]
        for row in strikes_out
    )

    total_pe_oi = sum(
        row["PE"]["oiLakh"]
        for row in strikes_out
    )

    pcr = (
        total_pe_oi / total_ce_oi
        if total_ce_oi > 0.0 else 0.0
    )

    max_pain = _compute_max_pain(
        strikes_out,
        spot
    )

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

        # Android can send this list through /ws.
        "live_tokens": live_tokens

    })


# =========================================================
# MARKET MOVERS API
# =========================================================

async def get_market_movers(request):

    if not SYMBOLS_CACHE:
        await refresh_symbols_cache(force=False)

    now_ts = time.time()

    if (
        MARKET_MOVERS_CACHE["data"]
        and now_ts - MARKET_MOVERS_CACHE["ts"] < MARKET_MOVERS_TTL
    ):

        return web.json_response(
            MARKET_MOVERS_CACHE["data"]
        )

    try:

        sample_size = int(
            request.query.get("pool", "200")
        )

    except ValueError:

        sample_size = 200

    sample_size = max(
        30,
        min(sample_size, 500)
    )

    nse_equities = [

        item for item in SYMBOLS_CACHE

        if (
            item["exch_seg"].upper() == "NSE_EQ"
            and item["instrumenttype"].upper() == "EQ"
        )

    ]

    pool = nse_equities[:sample_size]

    keys = [
        item["instrument_key"]
        for item in pool
    ]

    quotes = await _fetch_upstox_quotes_batch(
        keys,
        chunk_size=100
    )

    rows = []

    for item in pool:

        inst_key = item["instrument_key"]

        q_data = (
            quotes.get(inst_key)
            or quotes.get(inst_key.replace("|", ":"))
            or {}
        )

        ltp = float(
            q_data.get("last_price") or 0.0
        )

        if ltp <= 0.0:
            continue

        net_chg = float(
            q_data.get("net_change") or 0.0
        )

        prev_close = float(
            q_data.get("ohlc", {}).get("close") or 0.0
        )

        if prev_close <= 0.0:
            prev_close = ltp - net_chg

        pct = (
            net_chg / prev_close * 100.0
            if prev_close > 0.0 else 0.0
        )

        vol = int(
            q_data.get("volume") or 0
        )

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

            "volume": vol

        })

    top_gainers = sorted(
        rows,
        key=lambda x: x["pChange"],
        reverse=True
    )[:10]

    top_losers = sorted(
        rows,
        key=lambda x: x["pChange"]
    )[:10]

    popular_10 = sorted(
        rows,
        key=lambda x: x["volume"],
        reverse=True
    )[:10]

    response_payload = {

        "status": True,

        "updated_at_ist": datetime.datetime.now(
            IST
        ).strftime("%Y-%m-%d %H:%M:%S"),

        "scanned_count": len(rows),

        "top_gainers": top_gainers,

        "top_losers": top_losers,

        "popular": popular_10

    }

    MARKET_MOVERS_CACHE["ts"] = now_ts
    MARKET_MOVERS_CACHE["data"] = response_payload

    return web.json_response(
        response_payload
    )


# =========================================================
# SEARCH SYMBOLS GET
# =========================================================

async def search_symbols_get(request):

    q = (
        request.query.get("q")
        or request.query.get("query")
        or ""
    )

    exchange = (
        request.query.get("exchange")
        or request.query.get("exch_seg")
        or ""
    )

    instrument_type = (
        request.query.get("instrument_type")
        or request.query.get("type")
        or ""
    )

    expiry = request.query.get("expiry") or ""
    strike = request.query.get("strike") or ""

    force = str(
        request.query.get("refresh", "")
    ).lower() in ("1", "true", "yes")

    try:
        limit = int(
            request.query.get("limit", "50")
        )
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

        limit=limit

    )

    return web.json_response({

        "status": True,

        "count": len(results),

        "total_cached": len(SYMBOLS_CACHE),

        "data": results

    })


# =========================================================
# SEARCH SYMBOLS POST
# =========================================================

async def search_symbols_post(request):

    try:
        body = await request.json()
    except Exception:
        body = {}

    q = str(
        body.get("q")
        or body.get("query")
        or ""
    ).strip()

    exchange = str(
        body.get("exchange")
        or body.get("exch_seg")
        or ""
    ).strip()

    instrument_type = str(
        body.get("instrument_type")
        or body.get("type")
        or ""
    ).strip()

    expiry = str(
        body.get("expiry") or ""
    ).strip()

    strike = str(
        body.get("strike") or ""
    ).strip()

    force = bool(
        body.get("refresh", False)
    )

    try:
        limit = int(
            body.get("limit", 50)
        )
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

        limit=limit

    )

    return web.json_response({

        "status": True,

        "count": len(results),

        "total_cached": len(SYMBOLS_CACHE),

        "data": results

    })


# =========================================================
# CHART DATA API
# =========================================================

async def fetch_chart_data(request):

    try:

        d = await request.json()

        instrument_key = str(
            d.get("token", "")
            or d.get("instrument_key", "")
        ).strip()

        raw_interval = str(
            d.get("interval", "FIVE_MINUTE")
        ).strip().upper()

        if not instrument_key:

            return web.json_response(
                {
                    "status": False,
                    "message": "Missing instrument_key",
                    "data": []
                },
                status=400
            )

        instrument_key = normalize_token(
            instrument_key
        )

        if raw_interval in ("DAY", "ONE_DAY", "1D"):

            unit = "day"
            target_minutes = 1440

        elif raw_interval in (
            "THIRTY_MINUTE",
            "30M",
            "30MIN",
            "30MINUTE"
        ):

            unit = "30minute"
            target_minutes = 30

        else:

            unit = "1minute"

            minutes_map = {

                "ONE_MINUTE": 1,
                "1M": 1,
                "1MIN": 1,
                "1MINUTE": 1,

                "THREE_MINUTE": 3,
                "3M": 3,
                "3MIN": 3,
                "3MINUTE": 3,

                "FIVE_MINUTE": 5,
                "5M": 5,
                "5MIN": 5,
                "5MINUTE": 5,

                "TEN_MINUTE": 10,
                "10M": 10,
                "10MIN": 10,
                "10MINUTE": 10,

                "FIFTEEN_MINUTE": 15,
                "15M": 15,
                "15MIN": 15,
                "15MINUTE": 15,

                "ONE_HOUR": 60,
                "1H": 60,
                "60M": 60,
                "60MINUTE": 60

            }

            target_minutes = minutes_map.get(
                raw_interval,
                5
            )

        now = datetime.datetime.now(IST)

        to_date = now.strftime("%Y-%m-%d")

        from_date = (
            now - datetime.timedelta(days=30)
        ).strftime("%Y-%m-%d")

        headers = {

            "Accept": "application/json",

            "Authorization": f"Bearer {ACCESS_TOKEN}"

        }

        all_raw_candles = []

        async with aiohttp.ClientSession() as session:

            # Intraday data.
            intra_url = (
                "https://api.upstox.com/v2/historical-candle/intraday/"
                f"{instrument_key}/{unit}"
            )

            try:

                async with session.get(
                    intra_url,
                    headers=headers
                ) as resp_intra:

                    if resp_intra.status == 200:

                        res_intra = await resp_intra.json()

                        if res_intra.get("status") == "success":

                            candles_intra = (
                                res_intra.get("data", {})
                                .get("candles", [])
                            )

                            all_raw_candles.extend(
                                candles_intra
                            )

            except Exception as e:

                logger.error(
                    f"Intraday chart error: {e}"
                )

            # Historical data.
            hist_url = (
                "https://api.upstox.com/v2/historical-candle/"
                f"{instrument_key}/{unit}/{to_date}/{from_date}"
            )

            try:

                async with session.get(
                    hist_url,
                    headers=headers
                ) as resp_hist:

                    if resp_hist.status == 200:

                        res_hist = await resp_hist.json()

                        if res_hist.get("status") == "success":

                            candles_hist = (
                                res_hist.get("data", {})
                                .get("candles", [])
                            )

                            all_raw_candles.extend(
                                candles_hist
                            )

            except Exception as e:

                logger.error(
                    f"Historical chart error: {e}"
                )

        # Add live candles from WebSocket.
        if instrument_key in LIVE_CANDLES_CACHE:

            for candle in LIVE_CANDLES_CACHE[
                instrument_key
            ].values():

                dt_str = datetime.datetime.fromtimestamp(
                    candle["time"],
                    IST
                ).isoformat()

                all_raw_candles.append([

                    dt_str,

                    candle["open"],

                    candle["high"],

                    candle["low"],

                    candle["close"]

                ])

        if not all_raw_candles:

            return web.json_response({

                "status": False,

                "message": "Historical data unavailable from Upstox",

                "data": []

            })

        normalized_candles = []

        for candle in all_raw_candles:

            try:

                ts = _parse_candle_epoch(
                    candle[0]
                )

                normalized_candles.append([

                    ts,

                    float(candle[1]),

                    float(candle[2]),

                    float(candle[3]),

                    float(candle[4])

                ])

            except Exception:
                continue

        # Remove duplicate timestamps.
        dedup_map = {}

        for candle in normalized_candles:
            dedup_map[candle[0]] = candle

        unique_candles = [
            dedup_map[k]
            for k in sorted(dedup_map.keys())
        ]

        # Resample one-minute candles.
        if unit == "1minute" and target_minutes > 1:

            resampled = []
            current_agg = None

            for candle in unique_candles:

                dt = datetime.datetime.fromtimestamp(
                    candle[0],
                    IST
                )

                mins_from_open = (
                    dt.hour * 60 + dt.minute
                ) - (9 * 60 + 15)

                if mins_from_open < 0:
                    mins_from_open = 0

                block_idx = (
                    mins_from_open // target_minutes
                )

                block_key = (
                    dt.date(),
                    block_idx
                )

                bucket_start_ts = int(

                    datetime.datetime.combine(
                        dt.date(),
                        datetime.time(9, 15),
                        IST
                    ).timestamp()

                    + block_idx * target_minutes * 60

                )

                if (
                    current_agg is None
                    or current_agg["key"] != block_key
                ):

                    if current_agg is not None:

                        resampled.append([

                            current_agg["time"],

                            current_agg["open"],

                            current_agg["high"],

                            current_agg["low"],

                            current_agg["close"]

                        ])

                    current_agg = {

                        "key": block_key,

                        "time": bucket_start_ts,

                        "open": candle[1],

                        "high": candle[2],

                        "low": candle[3],

                        "close": candle[4]

                    }

                else:

                    current_agg["high"] = max(
                        current_agg["high"],
                        candle[2]
                    )

                    current_agg["low"] = min(
                        current_agg["low"],
                        candle[3]
                    )

                    current_agg["close"] = candle[4]

            if current_agg is not None:

                resampled.append([

                    current_agg["time"],

                    current_agg["open"],

                    current_agg["high"],

                    current_agg["low"],

                    current_agg["close"]

                ])

            unique_candles = resampled

        formatted_candles = [

            {

                "time": int(candle[0]),

                "open": float(candle[1]),

                "high": float(candle[2]),

                "low": float(candle[3]),

                "close": float(candle[4])

            }

            for candle in unique_candles

        ]

        return web.json_response({

            "status": True,

            "message": "SUCCESS",

            "data": formatted_candles

        })

    except Exception as e:

        logger.error(
            f"Chart data exception: {e}"
        )

        return web.json_response({

            "status": False,

            "message": str(e),

            "data": []

        }, status=500)


# =========================================================
# ROUTES
# =========================================================

app.router.add_get("/", home_route)

app.router.add_get("/ws", websocket_handler)

app.router.add_get(
    "/api/spot_price",
    get_spot_price
)

app.router.add_get(
    "/api/option_chain",
    get_option_chain
)

app.router.add_get(
    "/api/market_movers",
    get_market_movers
)

app.router.add_get(
    "/api/search_symbols",
    search_symbols_get
)

app.router.add_post(
    "/api/search_symbols",
    search_symbols_post
)

app.router.add_post(
    "/api/get_chart_data",
    fetch_chart_data
)


# =========================================================
# BACKGROUND TASKS
# =========================================================

async def symbols_refresh_loop():

    await refresh_symbols_cache(
        force=False
    )

    while True:

        await asyncio.sleep(
            SYMBOLS_REFRESH_TTL
        )

        await refresh_symbols_cache(
            force=True
        )


async def start_background_tasks(app):

    global MAIN_EVENT_LOOP
    global SUBSCRIPTION_LOCK
    global SYMBOLS_REFRESH_LOCK

    MAIN_EVENT_LOOP = asyncio.get_running_loop()

    SUBSCRIPTION_LOCK = asyncio.Lock()
    SYMBOLS_REFRESH_LOCK = asyncio.Lock()

    asyncio.create_task(
        start_upstox_websocket_streamer()
    )

    asyncio.create_task(
        symbols_refresh_loop()
    )

    logger.info(
        "TradeND backend background tasks initialized."
    )


app.on_startup.append(
    start_background_tasks
)


# =========================================================
# APPLICATION START
# =========================================================

if __name__ == "__main__":

    port = int(
        os.getenv("PORT", "10000")
    )

    web.run_app(
        app,
        host="0.0.0.0",
        port=port
    )
