import asyncio
import csv
import json
import logging
import os
import random
import time
import base64
from typing import Any, Dict, List, Optional
import aiohttp
from collections import deque as _deque
import nest_asyncio
from dotenv import load_dotenv
from prometheus_client import start_http_server, Counter, Gauge, Histogram
import websockets
import contextlib
from solana.keypair import Keypair
from solana.publickey import PublicKey
from solana.rpc.async_api import AsyncClient
from solana.rpc.websocket_api import connect
from solana.rpc.types import TxOpts
from solana.transaction import Transaction, TransactionInstruction, AccountMeta

# solders interoperability
try:
    from solders.pubkey import Pubkey as SolderPubkey
except Exception:
    SolderPubkey = None

# External DEX clients (optional; wrap calls in try/except)
try:
    from phoenix.client import PhoenixClient
except Exception:
    PhoenixClient = None

try:
    from pyserum.market import AsyncMarket
except Exception:
    AsyncMarket = None

nest_asyncio.apply()
load_dotenv()
logging.basicConfig(level=logging.INFO, format='[%(asctime)s] %(levelname)s: %(message)s')

# ======= Basic config =======
JUPITER_PROGRAM_ID = os.getenv('JUPITER_PROGRAM_ID', "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4")
OPENBOOK_PROGRAM_ID = os.getenv('OPENBOOK_PROGRAM_ID', "srmqPvymJeFKQ4zGQed1GFppgkRHL9kaELCbyksJtPX")
PHOENIX_PROGRAM_ID = os.getenv('PHOENIX_PROGRAM_ID', "PhoeNiXZ8ByJGLkxNfZRnkUfjvmuYqLR89jjFHGqdXY")
PHOENIX_MARKETS = json.loads(os.getenv('PHOENIX_MARKETS', '[]')) or [
    "4DoNfFBfF7UokCC2FQzriy7yHK6DY6NVdYpuekQ5pRgg",
    "Ew3vFDdtdGrknJAVVfraxCA37uNJtimXYPY4QjnfhFHH",
    "GBMoNx84HsFdVK63t8BZuDgyZhSBaeKWB4pHHpoeRM9z",
]
OPENBOOK_MARKETS = json.loads(os.getenv('OPENBOOK_MARKETS', '[]')) or [
    "7xMDbYTCqQEcK2aM9LbetGtNFJpzKdfXzLL5juaLh4GJ",
    "H5uzEytiByuXt964KampmuNCurNDwkVVypkym75J2DQW",
]
BASE_MINT = 'So11111111111111111111111111111111111111112'  # SOL
QUOTE_MINT = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v'  # USDC
TRADE_SIZE = float(os.getenv('TRADE_SIZE', '1.0'))  # SOL amount to arb

# Default configuration block (conservative)
DEFAULTS = {
    'SIMULATE_RETRIES': 2,
    'SIMULATE_BASE_DELAY': 0.05,
    'SIMULATE_BACKOFF_FACTOR': 2.0,
    'SIMULATE_MAX_DELAY': 0.5,
    'SIMULATE_JITTER': 0.02,
    'SEND_MAX_RETRIES': 1,
    'SEND_BASE_DELAY': 0.1,
    'SEND_BACKOFF_FACTOR': 2.0,
    'SEND_MAX_DELAY': 2.0,
    'SEND_JITTER': 0.1,
    'CONFIRM_TIMEOUT': 10.0,
    'POLL_SCHEDULE': [0.25, 0.5, 1.0, 2.0],
    'POLL_JITTER': 0.05,
    'RPC_POOL_MAX_ERRORS': 3,
    'RPC_POOL_TIMEOUT': 10,
    'ORDERBOOK_MAX_AGE_MS': 500,
    'ORDERBOOK_TOP_LEVELS': 10,
    'MIN_LIQUIDITY_MULTIPLIER': 1.0,
    'MIN_TOP_DEPTH_USD': 200.0,
    'MAX_PRICE_IMPACT_PCT': 0.3,
    'MIN_NET_PROFIT_QUOTE': 0.5,
    'MAX_TIP_SOL': 0.0002,
    'MAX_INFLIGHT': 1,
    'COOLDOWN_MS': 1000,
    'SEND_AND_RECORD_MODE': 'disabled',
    'METRICS_PORT': 8000,
    'LEDGER_FILE': 'ledger.csv',
}

# Safety knobs (from env or defaults)
ORDERBOOK_MAX_AGE_MS = int(os.getenv('ORDERBOOK_MAX_AGE_MS', str(DEFAULTS['ORDERBOOK_MAX_AGE_MS'])))
ORDERBOOK_TOP_LEVELS = int(os.getenv('ORDERBOOK_TOP_LEVELS', str(DEFAULTS['ORDERBOOK_TOP_LEVELS'])))
MIN_LIQUIDITY_MULTIPLIER = float(os.getenv('MIN_LIQUIDITY_MULTIPLIER', str(DEFAULTS['MIN_LIQUIDITY_MULTIPLIER'])))
MIN_TOP_DEPTH_USD = float(os.getenv('MIN_TOP_DEPTH_USD', str(DEFAULTS['MIN_TOP_DEPTH_USD'])))
MAX_PRICE_IMPACT_PCT = float(os.getenv('MAX_PRICE_IMPACT_PCT', str(DEFAULTS['MAX_PRICE_IMPACT_PCT'])))
MIN_NET_PROFIT_QUOTE = float(os.getenv('MIN_NET_PROFIT_QUOTE', str(DEFAULTS['MIN_NET_PROFIT_QUOTE'])))
MAX_TIP_SOL = float(os.getenv('MAX_TIP_SOL', str(DEFAULTS['MAX_TIP_SOL'])))
MAX_INFLIGHT = int(os.getenv('MAX_INFLIGHT', str(DEFAULTS['MAX_INFLIGHT'])))
COOLDOWN_MS = int(os.getenv('COOLDOWN_MS', str(DEFAULTS['COOLDOWN_MS'])))
INFLIGHT_SEM = asyncio.Semaphore(MAX_INFLIGHT)

# Modes
PROFIT_FILTER_ENABLED = os.getenv('PROFIT_FILTER_ENABLED', 'True').lower() in ('1','true','yes')
PROFIT_FILTER_SHADOW = os.getenv('PROFIT_FILTER_SHADOW', 'True').lower() in ('1','true','yes')
SEND_AND_RECORD_MODE = os.getenv('SEND_AND_RECORD_MODE', str(DEFAULTS['SEND_AND_RECORD_MODE']))

# Wallet (with check): allow missing wallet in disabled mode
WALLET_SECRET = os.getenv('WALLET_SECRET')
WALLET = None
if not WALLET_SECRET:
    if SEND_AND_RECORD_MODE != 'disabled':
        raise ValueError("WALLET_SECRET environment variable is required for signing transactions when send is enabled.")
    else:
        logging.info("WALLET_SECRET not provided — running in simulated/disabled send mode")
else:
    try:
        if WALLET_SECRET.startswith('['):
            secret_list = json.loads(WALLET_SECRET)
            if isinstance(secret_list, list) and len(secret_list) == 64:
                secret_bytes = bytes(secret_list)
                WALLET = Keypair.from_secret_key(secret_bytes)
            else:
                raise ValueError("Invalid JSON format for WALLET_SECRET")
        else:
            secret_bytes = bytes.fromhex(WALLET_SECRET)
            if len(secret_bytes) == 32:
                WALLET = Keypair.from_seed(secret_bytes)
            elif len(secret_bytes) == 64:
                WALLET = Keypair.from_secret_key(secret_bytes)
            else:
                raise ValueError("Invalid length for WALLET_SECRET hex")
    except Exception as e:
        raise ValueError(f"Invalid WALLET_SECRET: {e}")

# RPC nodes (parse from env JSON). If empty and sending enabled, raise.
RPC_NODES_STR = os.getenv('RPC_NODES', '[]')
try:
    RPC_NODES = json.loads(RPC_NODES_STR)
except Exception as e:
    raise ValueError(f"Invalid RPC_NODES JSON: {e}")
if not RPC_NODES:
    if SEND_AND_RECORD_MODE != 'disabled':
        raise ValueError("At least one RPC node is required in RPC_NODES env var when send is enabled.")
    else:
        logging.info("No RPC_NODES provided — running in simulated mode (no RPC clients created)")

# WS endpoints (with defaults)
WS_ENDPOINT = os.getenv('WS_ENDPOINT', "wss://YOUR_QUICKNODE_WS_ENDPOINT_HERE")
PYTH_WS_ENDPOINT = os.getenv('PYTH_WS_ENDPOINT', "wss://per-mainnet.dourolabs.app/v1/ws")

# CSV ledger
LEDGER_FILE = os.getenv('LEDGER_FILE', str(DEFAULTS['LEDGER_FILE']))
LEDGER_QUEUE: asyncio.Queue = asyncio.Queue()

# Prometheus
METRICS_PORT = int(os.getenv('METRICS_PORT', str(DEFAULTS['METRICS_PORT'])))

# decision/gate metrics
M_DECISIONS = Counter('arb_profitfilter_decisions_total', 'ProfitFilter decisions', ['result'])
M_REJECTS = Counter('arb_profitfilter_reject_total', 'ProfitFilter rejections by reason', ['reason'])
M_DECISION_LATENCY = Histogram('arb_decision_latency_ms', 'Decision latency ms', buckets=(1,5,10,25,50,100,200,500,1000,5000))

# simulate
M_SIMULATE_CALLS = Counter('arb_simulate_rpc_calls_total', 'simulateTransaction RPC calls')
M_SIMULATE_ERRORS = Counter('arb_simulate_rpc_errors_total', 'simulateTransaction RPC errors')
M_SIMULATE_LATENCY = Histogram('arb_simulate_rpc_latency_ms', 'simulateTransaction latency ms', buckets=(1,5,10,25,50,100,200,500,1000))

# send/confirm
M_SEND_ATTEMPTS = Counter('arb_send_attempt_total', 'Send tx attempts')
M_SEND_SUCCESS = Counter('arb_send_success_total', 'Successful sends')
M_SEND_FAILED = Counter('arb_send_failed_total', 'Failed sends', ['reason'])
M_SUBMIT_LATENCY = Histogram('arb_submit_latency_ms', 'Submit (send_transaction) latency ms', buckets=(1,5,10,25,50,100,200,500,1000))
M_END2END_LATENCY = Histogram('arb_end_to_end_latency_ms', 'End-to-end confirmed latency ms', buckets=(10,50,100,200,500,1000,5000))
M_FEE_SOL = Histogram('arb_fee_sol', 'On-chain tx fee in SOL', buckets=(0.000001,0.00001,0.00005,0.0001,0.0005,0.001,0.005,0.01,0.05))
M_FEE_USDC = Histogram('arb_fee_usdc', 'On-chain tx fee in USDC', buckets=(0.001,0.01,0.05,0.1,0.5,1,2,5,10,50,100))
M_NET_PROFIT_USDC = Histogram('arb_net_profit_usdc', 'Net profit per trade in USDC', buckets=(0.01,0.1,0.5,1,5,10,50,100,500))

# orderbook
M_ORDERBOOK_AGE = Gauge('arb_orderbook_age_ms', 'Orderbook age in ms', ['market'])
M_ORDERBOOK_TOP_DEPTH = Gauge('arb_orderbook_top_depth', 'Top-N depth (sum of sizes) for market side', ['market','side'])

# infra & retry/backoff
M_SHADOW_DISAGREE = Counter('arb_shadow_disagreement_total', 'Shadow-mode disagreements between old logic and ProfitFilter')
M_CONCURRENT_CONFIRM_TASKS = Gauge('arb_concurrent_confirm_tasks', 'Concurrent background confirmation tasks')
M_SEND_RETRIES = Counter('arb_send_retries_total', 'Send retries attempted')
M_SIMULATE_RETRIES = Counter('arb_simulate_retries_total', 'Simulate retries attempted')
M_BACKOFF_SLEEP = Counter('arb_backoff_sleep_total', 'Backoff sleep occurrences')
M_CLIENT_RESTARTS_TOTAL = Counter('arb_client_restarts_total', 'RPC client restarts')

# minimal pyth metrics (defined here so PythCache can reference them)
M_PYTH_LAST_AGE_MS = Gauge('pyth_last_update_age_ms', 'Pyth last update age in ms', ['symbol'])
M_PYTH_CONF_PCT = Gauge('pyth_price_conf_pct', 'Pyth price confidence as fraction of price', ['symbol'])
M_PYTH_WS_RECONNECTS = Counter('pyth_ws_reconnect_count_total', 'Pyth WS reconnects total')

# ======= Persistent RPC client pool (simple health + restart) =======
class RpcClientPool:
    def __init__(self, endpoints, max_errors: int = 3, timeout: int = 10):
        self.endpoints = list(endpoints)
        self.max_errors = int(max_errors)
        self.timeout = int(timeout)
        self.clients = []
        for e in self.endpoints:
            try:
                c = AsyncClient(e, timeout=self.timeout)
            except Exception as exc:
                logging.error(f"Failed to create AsyncClient for {e}: {exc}")
                c = AsyncClient(e)
            self.clients.append({'endpoint': e, 'client': c, 'errors': 0, 'last_ok': 0.0})
        self.index = 0
        self.lock = asyncio.Lock()

    def get_client(self):
        n = len(self.clients)
        if n == 0:
            raise RuntimeError('no rpc endpoints configured')
        for _ in range(n):
            i = self.index
            self.index = (self.index + 1) % n
            entry = self.clients[i]
            if entry.get('errors', 0) < self.max_errors:
                return entry['client'], i
        # fallback
        i = self.index
        self.index = (self.index + 1) % n
        return self.clients[i]['client'], i

    async def report_error(self, idx: int):
        try:
            entry = self.clients[idx]
            entry['errors'] = entry.get('errors', 0) + 1
            if entry['errors'] >= self.max_errors:
                try:
                    await entry['client'].close()
                except Exception as e:
                    logging.debug(f"Client close error: {e}")
                try:
                    entry['client'] = AsyncClient(entry['endpoint'], timeout=self.timeout)
                except Exception as exc:
                    logging.error(f"Failed to restart AsyncClient for {entry['endpoint']}: {exc}")
                    entry['client'] = AsyncClient(entry['endpoint'])
                entry['errors'] = 0
                try:
                    M_CLIENT_RESTARTS_TOTAL.inc()
                except Exception as e:
                    logging.error(f"Metrics error: {e}")
                logging.warning(f"RpcClientPool: restarted client for {entry['endpoint']}")
        except Exception as e:
            logging.debug(f"RpcClientPool.report_error exception: {e}")

    def report_success(self, idx: int):
        try:
            entry = self.clients[idx]
            entry['errors'] = 0
            entry['last_ok'] = time.time()
        except Exception as e:
            logging.debug(f"RpcClientPool.report_success error: {e}")

# create rpc_pool only if RPC_NODES provided
rpc_pool = None
if RPC_NODES:
    rpc_pool = RpcClientPool(RPC_NODES, max_errors=DEFAULTS['RPC_POOL_MAX_ERRORS'], timeout=DEFAULTS['RPC_POOL_TIMEOUT'])

# ======= Pyth price cache (simple) =======
class PythCache:
    def __init__(self, max_age_ms: int = None, max_conf_frac: float = None):
        self.data = {}
        self.max_age_ms = int(os.getenv('PYTH_MAX_AGE_MS', str(max_age_ms or 300000)))
        self.max_conf_frac = float(os.getenv('PYTH_CONF_PCT_MAX', str(max_conf_frac or 0.005)))

    def update(self, symbol: str, price: float, conf: float, ts_ms: int = None):
        if ts_ms is None:
            ts_ms = int(time.time() * 1000)
        self.data[symbol] = {'price': float(price), 'conf': float(conf), 'ts_ms': int(ts_ms)}
        try:
            M_PYTH_LAST_AGE_MS.labels(symbol=symbol).set(0)
            if price:
                M_PYTH_CONF_PCT.labels(symbol=symbol).set((conf / abs(price)) if price else 0.0)
        except Exception as e:
            logging.error(f"Metrics error in Pyth update: {e}")

    def get(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self.data.get(symbol)

    def last_update_age_ms(self, symbol: str) -> float:
        rec = self.get(symbol)
        if not rec:
            return float('inf')
        return max(0.0, (time.time()*1000 - rec['ts_ms']))

    def is_fresh_and_confident(self, symbol: str):
        rec = self.get(symbol)
        if not rec:
            return False, {'reason':'missing', 'symbol': symbol}
        age = self.last_update_age_ms(symbol)
        if age > self.max_age_ms:
            return False, {'reason':'stale', 'age_ms': age, 'max_age_ms': self.max_age_ms}
        price = rec['price']
        conf = rec['conf']
        conf_frac = (conf / abs(price)) if price else 1.0
        if conf_frac > self.max_conf_frac:
            return False, {'reason':'low_confidence', 'conf_frac': conf_frac, 'max_conf_frac': self.max_conf_frac}
        return True, {'age_ms': age, 'conf_frac': conf_frac}

# create global cache instance
PYTH_CACHE = PythCache()

# ======= Pyth WS Loop =======
async def pyth_ws_loop():
    """Subscribe to Pyth WS for SOL/USD updates."""
    base_delay = 1.0
    max_delay = 30.0
    attempt = 0
    while True:
        try:
            logging.info("Pyth WS: connecting...")
            async with websockets.connect(PYTH_WS_ENDPOINT) as ws:
                # Subscribe to SOL/USD
                subscribe_msg = {
                    "type": "subscribe",
                    "symbol": "Crypto.SOL/USD"
                }
                await ws.send(json.dumps(subscribe_msg))
                logging.info("Pyth WS: subscribed to SOL/USD")
                attempt = 0
                async for message in ws:
                    try:
                        msg = json.loads(message)
                        if 'price' in msg and 'conf' in msg:
                            price = float(msg['price'])
                            conf = float(msg['conf'])
                            PYTH_CACHE.update('SOL/USD', price, conf)
                            logging.debug(f"Pyth update: SOL/USD={price} conf={conf}")
                    except Exception as e:
                        logging.debug(f"Pyth message parse error: {e}")
        except Exception as e:
            logging.warning(f"Pyth WS error: {e}")
            try:
                M_PYTH_WS_RECONNECTS.inc()
            except Exception:
                pass
            attempt += 1
            delay = min(base_delay * (2 ** attempt), max_delay)
            logging.info(f"Pyth WS: reconnecting in {delay}s (attempt {attempt})")
            await asyncio.sleep(delay)

# ======= WS Orderbook Client (now updated from RPC fetches) =======
class WSOrderbookClient:
    def __init__(self):
        self.books = {}
        self.last_update = {}

    def update_book(self, market: str, side: str, levels):
        self.books[(market, side)] = levels
        self.last_update[market] = time.time()
        age = self.orderbook_age_ms(market)
        if age is not None:
            try:
                M_ORDERBOOK_AGE.labels(market=market).set(age)
            except Exception as e:
                logging.error(f"Metrics error: {e}")
        top_depth = sum(q for p,q in levels[:ORDERBOOK_TOP_LEVELS]) if levels else 0.0
        try:
            M_ORDERBOOK_TOP_DEPTH.labels(market=market, side=side).set(top_depth)
        except Exception as e:
            logging.error(f"Metrics error: {e}")

    def get_orderbook(self, market: str, side: str):
        return self.books.get((market, side), [])

    def orderbook_age_ms(self, market: str):
        ts = self.last_update.get(market)
        if not ts:
            return None
        return (time.time() - ts) * 1000.0

WS_BOOKS = WSOrderbookClient()

# ======= ProfitFilter (simplified with small fixes) =======
import time as _time

class MovingAverageCostTracker:
    def __init__(self, max_records: int = 50, default_cost: float = 0.00001):
        self.max_records = max_records
        self.history = _deque(maxlen=max_records)
        self.default_cost = default_cost

    def add_cost(self, total_fee_sol: float):
        self.history.append((total_fee_sol, _time.time()))

    def get_average_cost(self) -> float:
        if not self.history:
            return self.default_cost
        return sum(x for x, _ in self.history) / len(self.history)

    def get_count(self) -> int:
        return len(self.history)

class LatencyTracker:
    def __init__(self, window: int = 200):
        self.window = window
        self.decision_latencies = _deque(maxlen=window)
        self.submit_latencies = _deque(maxlen=window)
        self.end_to_end_latencies = _deque(maxlen=window)

    def record_decision_latency(self, ms: float):
        self.decision_latencies.append(ms)

    def record_submit_latency(self, ms: float):
        self.submit_latencies.append(ms)

    def record_end_to_end(self, ms: float):
        self.end_to_end_latencies.append(ms)

    def avg_decision(self) -> float:
        return (sum(self.decision_latencies)/len(self.decision_latencies)) if self.decision_latencies else 0.0

    def avg_submit(self) -> float:
        return (sum(self.submit_latencies)/len(self.submit_latencies)) if self.submit_latencies else 0.0

    def avg_end_to_end(self) -> float:
        return (sum(self.end_to_end_latencies)/len(self.end_to_end_latencies)) if self.end_to_end_latencies else 0.0

    def snapshot(self) -> dict:
        return {
            'decision_ms_avg': round(self.avg_decision(),2),
            'submit_ms_avg': round(self.avg_submit(),2),
            'end_to_end_ms_avg': round(self.avg_end_to_end(),2),
            'decision_count': len(self.decision_latencies),
        }

class ProfitFilter:
    def __init__(self, ws_client, cost_tracker=None, latency_tracker=None, safety_multiplier: float = 1.2, min_executed_share: float = 0.99):
        self.ws = ws_client
        self.cost_tracker = cost_tracker or MovingAverageCostTracker()
        self.latency_tracker = latency_tracker or LatencyTracker()
        self.safety_multiplier = safety_multiplier
        self.min_executed_share = min_executed_share
        self._fail_history = _deque(maxlen=1000)

    @staticmethod
    def walk_book(orderbook: list, size: float):
        remaining = size
        cost = 0.0
        executed = 0.0
        if not orderbook:
            return None,0.0,0.0
        top_price = orderbook[0][0]
        for price, qty in orderbook:
            take = min(qty, remaining)
            cost += take * price
            executed += take
            remaining -= take
            if remaining <= 0:
                break
        if executed == 0:
            return None,0.0,0.0
        avg_price = cost / executed
        impact = abs(avg_price - top_price) / top_price if top_price != 0 else 0.0
        return avg_price, executed, impact

    def _legacy_simple_check(self, market_buy, market_sell, trade_size, min_spread=0.001):  # 0.1% min spread
        buy_book = self.ws.get_orderbook(market_buy, 'asks')
        sell_book = self.ws.get_orderbook(market_sell, 'bids')
        if not buy_book or not sell_book:
            return False
        top_buy = buy_book[0][0]
        top_sell = sell_book[0][0]
        spread = (top_sell - top_buy) / top_buy
        return spread >= min_spread

    def should_execute(self, market_buy: str, market_sell: str, trade_size: float, max_price_impact_pct: float = 0.3):
        start = _time.perf_counter()
        buy_book = self.ws.get_orderbook(market_buy, 'asks')
        sell_book = self.ws.get_orderbook(market_sell, 'bids')
        try:
            age_buy = self.ws.orderbook_age_ms(market_buy)
            age_sell = self.ws.orderbook_age_ms(market_sell)
        except Exception as e:
            logging.debug(f"Orderbook age error: {e}")
            age_buy = age_sell = None

        if age_buy is None or age_buy > ORDERBOOK_MAX_AGE_MS:
            self._record_and_log_latency(start, 'orderbook_stale_buy')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='orderbook_stale_buy').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'orderbook_stale_buy', 'age_ms': age_buy}

        if age_sell is None or age_sell > ORDERBOOK_MAX_AGE_MS:
            self._record_and_log_latency(start, 'orderbook_stale_sell')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='orderbook_stale_sell').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'orderbook_stale_sell', 'age_ms': age_sell}

        if not buy_book or not sell_book:
            self._record_and_log_latency(start, 'missing_book')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='missing_book').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'missing_book'}

        TOP_LEVELS = ORDERBOOK_TOP_LEVELS
        MIN_LIQ_MULT = MIN_LIQUIDITY_MULTIPLIER
        top_depth_buy = sum(q for p,q in (buy_book[:TOP_LEVELS] if buy_book else []))
        top_depth_sell = sum(q for p,q in (sell_book[:TOP_LEVELS] if sell_book else []))
        try:
            M_ORDERBOOK_TOP_DEPTH.labels(market=market_buy, side='asks').set(top_depth_buy)
            M_ORDERBOOK_TOP_DEPTH.labels(market=market_sell, side='bids').set(top_depth_sell)
        except Exception as me:
            logging.error(f"Metrics error: {me}")

        if top_depth_buy < trade_size * MIN_LIQ_MULT or top_depth_sell < trade_size * MIN_LIQ_MULT:
            self._record_and_log_latency(start, 'insufficient_top_depth')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='insufficient_top_depth').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'insufficient_top_depth'}

        buy_avg, buy_exec, buy_impact = self.walk_book(buy_book, trade_size)
        sell_avg, sell_exec, sell_impact = self.walk_book(sell_book, trade_size)

        if buy_avg is None or buy_exec < (trade_size * self.min_executed_share):
            self._record_and_log_latency(start, 'insufficient_liquidity_buy')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='insufficient_liquidity_buy').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'insufficient_liquidity_buy','buy_exec':buy_exec}

        if sell_avg is None or sell_exec < (trade_size * self.min_executed_share):
            self._record_and_log_latency(start, 'insufficient_liquidity_sell')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='insufficient_liquidity_sell').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'insufficient_liquidity_sell','sell_exec':sell_exec}

        gross_profit = (sell_avg - buy_avg) * trade_size
        avg_fee_sol = self.cost_tracker.get_average_cost()
        py_cache = globals().get('PYTH_CACHE', None)
        if py_cache is None:
            self._record_and_log_latency(start, 'missing_pyth_cache')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='missing_pyth_cache').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'missing_pyth_cache'}

        ok, info = py_cache.is_fresh_and_confident('SOL/USD')
        if not ok:
            self._record_and_log_latency(start, f"pyth_unavailable:{info.get('reason')}")
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='pyth_unavailable').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason': 'pyth_unavailable', 'info': info}

        pyrec = py_cache.get('SOL/USD')
        sol_price = pyrec.get('price', 0.0) if pyrec else 0.0
        avg_fee_usdc = avg_fee_sol * sol_price
        threshold_usdc = avg_fee_usdc * self.safety_multiplier
        max_impact_fraction = max_price_impact_pct / 100.0

        if buy_impact > max_impact_fraction or sell_impact > max_impact_fraction:
            self._record_and_log_latency(start, 'price_impact_too_high')
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='price_impact_too_high').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            return False, {'reason':'price_impact_too_high','buy_impact_pct':round(buy_impact*100,4),'sell_impact_pct':round(sell_impact*100,4)}

        net_profit_usdc = gross_profit - avg_fee_usdc
        decision_ms = (time.perf_counter() - start) * 1000.0
        self.latency_tracker.record_decision_latency(decision_ms)
        try:
            M_DECISION_LATENCY.observe(decision_ms)
            M_NET_PROFIT_USDC.observe(max(0.0, net_profit_usdc))
        except Exception as me:
            logging.error(f"Metrics error: {me}")

        approved = net_profit_usdc >= threshold_usdc
        if approved:
            try:
                M_DECISIONS.labels(result='approved').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
        else:
            try:
                M_DECISIONS.labels(result='rejected').inc()
                M_REJECTS.labels(reason='net_profit_below_threshold').inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")

        if PROFIT_FILTER_SHADOW:
            legacy = self._legacy_simple_check(market_buy, market_sell, trade_size)
            if legacy != approved:
                try:
                    M_SHADOW_DISAGREE.inc()
                except Exception as me:
                    logging.error(f"Metrics error: {me}")

        return approved, {'gross_profit': gross_profit, 'avg_fee_sol': avg_fee_sol, 'avg_fee_usdc': avg_fee_usdc, 'threshold_usdc': threshold_usdc, 'net_profit_usdc': net_profit_usdc, 'buy_avg': buy_avg, 'sell_avg': sell_avg}

    def _record_and_log_latency(self, start_time, reason):
        ms = (time.perf_counter() - start_time) * 1000.0
        self.latency_tracker.record_decision_latency(ms)
        try:
            M_DECISION_LATENCY.observe(ms)
        except Exception as me:
            logging.error(f"Metrics error: {me}")
        logging.info(f"[ProfitFilter] skipped ({reason}) decision_latency_ms={ms:.2f}")

    def record_failure(self, reason: str, details: dict = None):
        if details is None:
            details = {}
        entry = {"reason": reason, "details": details, "ts": time.time()}
        self._fail_history.append(entry)
        logging.warning(f"[ProfitFilter][FAIL] {reason} | details={json.dumps(details)}")
        try:
            M_SEND_FAILED.labels(reason=reason).inc()
        except Exception as me:
            logging.error(f"Metrics error: {me}")
        try:
            with open('failure_log.jsonl', 'a') as f:
                f.write(json.dumps(entry) + "\n")
        except Exception as e:
            logging.warning(f"Failed to persist failure: {e}")

    def record_execution(self, total_fee_sol: float, submit_latency_ms: float = None, end_to_end_ms: float = None):
        self.cost_tracker.add_cost(total_fee_sol)
        if submit_latency_ms is not None:
            self.latency_tracker.record_submit_latency(submit_latency_ms)
            try:
                M_SUBMIT_LATENCY.observe(submit_latency_ms)
            except Exception as me:
                logging.error(f"Metrics error: {me}")
        if end_to_end_ms is not None:
            self.latency_tracker.record_end_to_end(end_to_end_ms)
            try:
                M_END2END_LATENCY.observe(end_to_end_ms)
            except Exception as me:
                logging.error(f"Metrics error: {me}")
        try:
            M_FEE_SOL.observe(total_fee_sol)
            py_cache = globals().get('PYTH_CACHE', None)
            pyrec = py_cache.get('SOL/USD') if py_cache else None
            sol_price = pyrec.get('price', 0.0) if pyrec else 0.0
            fee_usdc = total_fee_sol * sol_price
            M_FEE_USDC.observe(fee_usdc)
        except Exception as me:
            logging.error(f"Metrics error: {me}")

PROFIT = ProfitFilter(WS_BOOKS)

# ======= Log subscribers (WS-first, subscribed to program IDs for broader coverage) =======
TRADE_LOG_KEYWORDS = ["NewOrder", "MatchOrders", "Fill", "Swap", "Aggressive"]

async def monitor_logs(queue, program_id):
    """Robust monitor that reconnects and re-subscribes on failure."""
    base = float(os.getenv('WS_RECONNECT_BASE', '0.5'))
    factor = float(os.getenv('WS_RECONNECT_FACTOR', '2.0'))
    max_delay = float(os.getenv('WS_RECONNECT_MAX', '10.0'))
    jitter = float(os.getenv('WS_RECONNECT_JITTER', '0.1'))
    attempt = 0
    while True:
        try:
            logging.info(f"monitor_logs: connecting ws for {program_id} to {WS_ENDPOINT}")
            async with connect(WS_ENDPOINT) as ws:
                try:
                    await ws.logs_subscribe(filter_={"mentions": [program_id]})
                    logging.info(f"monitor_logs: subscribed to logs for {program_id}")
                except Exception as e:
                    logging.warning(f"monitor_logs: subscribe failed for {program_id}: {e}")
                attempt = 0
                async for raw in ws:
                    try:
                        msg = json.loads(raw) if isinstance(raw, str) else raw
                        if msg and 'result' in msg:
                            logs = msg['result'].get('value', {}).get('logs', [])
                            if any(any(kw in l for kw in TRADE_LOG_KEYWORDS) for l in logs):
                                await queue.put(msg['result'])
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        logging.debug(f"monitor_logs: message handling error for {program_id}: {e}")
                        continue
        except asyncio.CancelledError:
            logging.info(f"monitor_logs: cancelled for {program_id}")
            return
        except Exception as e:
            logging.warning(f"monitor_logs: websocket error for {program_id}: {e}")
            attempt += 1
            delay = min(base * (factor ** (attempt - 1)), max_delay)
            delay = max(0.0, delay + random.uniform(-jitter, jitter))
            try:
                M_BACKOFF_SLEEP.inc()
            except Exception as me:
                logging.error(f"Metrics error: {me}")
            logging.info(f"monitor_logs: reconnecting to {program_id} in {delay:.2f}s (attempt {attempt})")
            await asyncio.sleep(delay)


async def monitor_all_logs(queue):
    tasks = []
    tasks.append(asyncio.create_task(monitor_logs(queue, JUPITER_PROGRAM_ID)))
    tasks.append(asyncio.create_task(monitor_logs(queue, OPENBOOK_PROGRAM_ID)))
    tasks.append(asyncio.create_task(monitor_logs(queue, PHOENIX_PROGRAM_ID)))  # Program-level for broader coverage
    await asyncio.gather(*tasks, return_exceptions=True)

# ======= Ledger writer =======
async def ledger_writer():
    header = [
        "ts_utc","signature","status","buy_market","sell_market","trade_size",
        "fee_sol","fee_usdc","submit_ms","end_to_end_ms","slot","blockhash",
        "net_profit_usdc","avg_fee_usdc","decision_latency_ms","reason","metadata"
    ]
    if not os.path.exists(LEDGER_FILE):
        try:
            with open(LEDGER_FILE, "w", newline='') as f:
                writer = csv.writer(f)
                writer.writerow(header)
        except Exception as e:
            logging.warning(f"Failed to create ledger file {LEDGER_FILE}: {e}")
    while True:
        rec = await LEDGER_QUEUE.get()
        try:
            row = [
                rec.get("ts_utc",""),
                rec.get("signature",""),
                rec.get("status",""),
                rec.get("buy_market",""),
                rec.get("sell_market",""),
                rec.get("trade_size",""),
                rec.get("fee_sol",""),
                rec.get("fee_usdc",""),
                rec.get("submit_ms",""),
                rec.get("end_to_end_ms",""),
                rec.get("slot",""),
                rec.get("blockhash",""),
                rec.get("net_profit_usdc",""),
                rec.get("avg_fee_usdc",""),
                rec.get("decision_latency_ms",""),
                rec.get("reason",""),
                json.dumps(rec.get("metadata",{}))
            ]
            with open(LEDGER_FILE, "a", newline='') as f:
                writer = csv.writer(f)
                writer.writerow(row)
        except Exception as e:
            logging.warning(f"Ledger write failed: {e} | rec={rec}")
        finally:
            try:
                LEDGER_QUEUE.task_done()
            except Exception:
                pass

# Robust blockhash extractor and signer
async def _extract_blockhash_from_resp(resp: Any) -> Optional[str]:
    try:
        if resp is None:
            return None
        if hasattr(resp, 'value') and resp.value:
            v = resp.value
            if isinstance(v, dict):
                return v.get('blockhash') or v.get('recentBlockhash')
            return getattr(v, 'blockhash', None) or getattr(v, 'recent_blockhash', None)
        if isinstance(resp, dict):
            return resp.get('result', {}).get('value', {}).get('blockhash') or resp.get('blockhash') or resp.get('recentBlockhash')
    except Exception:
        return None
    return None

async def prepare_and_sign_tx(client: AsyncClient, tx: Transaction, signers: List[Keypair]):
    # Try latest_blockhash and fall back
    bh = None
    try:
        resp = await client.get_latest_blockhash()
        bh = await _extract_blockhash_from_resp(resp)
    except Exception:
        bh = None
    if not bh:
        try:
            resp2 = await client.get_recent_blockhash()
            bh = await _extract_blockhash_from_resp(resp2)
        except Exception:
            bh = None
    if bh:
        try:
            tx.recent_blockhash = bh
        except Exception:
            pass

    if not getattr(tx, 'fee_payer', None):
        try:
            tx.fee_payer = signers[0].public_key if signers else PublicKey("11111111111111111111111111111111")
        except Exception:
            pass

    if signers:
        try:
            tx.sign(*signers)
        except Exception as e:
            logging.debug(f"Transaction sign warning (non-fatal): {e}")
    return tx

# ======= Transaction helpers (robust simulate + send/record) =======
async def simulate_transaction(tx: Transaction):
    """
    Robust simulate with limited retries and exponential backoff + jitter for transient RPC errors.
    Returns the raw simulate response or None on permanent failure.
    """
    try:
        M_SIMULATE_CALLS.inc()
    except Exception:
        pass

    # retry/backoff config (env overrides)
    max_retries = int(os.getenv('SIMULATE_RETRIES', str(DEFAULTS['SIMULATE_RETRIES'])))
    base = float(os.getenv('SIMULATE_BASE_DELAY', str(DEFAULTS['SIMULATE_BASE_DELAY'])))
    factor = float(os.getenv('SIMULATE_BACKOFF_FACTOR', str(DEFAULTS['SIMULATE_BACKOFF_FACTOR'])))
    max_delay = float(os.getenv('SIMULATE_MAX_DELAY', str(DEFAULTS['SIMULATE_MAX_DELAY'])))
    jitter = float(os.getenv('SIMULATE_JITTER', str(DEFAULTS['SIMULATE_JITTER'])))
    attempt = 0
    last_exc = None

    while attempt < max_retries:
        attempt += 1
        if rpc_pool is None:
            logging.warning("simulate_transaction: no rpc_pool available (running in disabled mode?)")
            return None
        client, idx = rpc_pool.get_client()
        # Guard: don't simulate empty tx
        if not getattr(tx, 'instructions', None):
            logging.info("simulate_transaction: empty transaction, skipping simulation")
            return None
        t0 = time.perf_counter()
        try:
            res = await client.simulate_transaction(tx)
        except Exception as e:
            last_exc = e
            logging.warning(f"simulate_transaction RPC error (attempt {attempt}): {e}")
            try:
                M_SIMULATE_ERRORS.inc()
                M_SIMULATE_RETRIES.inc()
            except Exception:
                pass
            try:
                await rpc_pool.report_error(idx)
            except Exception:
                pass
            if attempt >= max_retries:
                try:
                    PROFIT.record_failure("simulate_rpc_error", {"exception": str(e)})
                except Exception:
                    pass
                return None
            delay = min(base * (factor ** (attempt - 1)), max_delay)
            delay = max(0.0, delay + random.uniform(-jitter, jitter))
            try:
                M_BACKOFF_SLEEP.inc()
            except Exception:
                pass
            await asyncio.sleep(delay)
            continue
        dur_ms = (time.perf_counter() - t0) * 1000.0
        try:
            M_SIMULATE_LATENCY.observe(dur_ms)
        except Exception:
            pass
        try:
            rpc_pool.report_success(idx)
        except Exception:
            pass

        # parse common shapes
        err = None
        logs = None
        try:
            if hasattr(res, 'value'):
                err = getattr(res.value, 'err', None)
                logs = getattr(res.value, 'logs', None)
            elif isinstance(res, dict):
                err = res.get('value', {}).get('err')
                logs = res.get('value', {}).get('logs')
        except Exception:
            pass

        if err:
            logging.info(f"simulate_transaction ERROR: {err} | logs={logs}")
            try:
                PROFIT.record_failure("simulation_err", {"err": str(err), "logs": logs})
            except Exception:
                pass
            return None
        return res

# ======= send_transaction_and_record with exponential backoff + jitter =======
async def send_transaction_and_record(tx: Transaction, metadata: dict = None, retries: int = None, confirm_timeout: float = None):
    if metadata is None:
        metadata = {}
    if SEND_AND_RECORD_MODE == 'disabled' or WALLET is None:
        logging.info("Send disabled by mode or WALLET missing — simulating only")
        return None
    if rpc_pool is None:
        raise RuntimeError("No RPC pool available for sending transactions")
    if retries is None:
        retries = int(os.getenv('SEND_MAX_RETRIES', str(DEFAULTS['SEND_MAX_RETRIES'])))
    if confirm_timeout is None:
        confirm_timeout = float(os.getenv('CONFIRM_TIMEOUT', str(DEFAULTS['CONFIRM_TIMEOUT'])))
    base_delay = float(os.getenv('SEND_BASE_DELAY', str(DEFAULTS['SEND_BASE_DELAY'])))
    backoff_factor = float(os.getenv('SEND_BACKOFF_FACTOR', str(DEFAULTS['SEND_BACKOFF_FACTOR'])))
    max_delay = float(os.getenv('SEND_MAX_DELAY', str(DEFAULTS['SEND_MAX_DELAY'])))
    jitter = float(os.getenv('SEND_JITTER', str(DEFAULTS['SEND_JITTER'])))
    try:
        poll_schedule = json.loads(os.getenv('POLL_SCHEDULE', json.dumps(DEFAULTS['POLL_SCHEDULE'])))
    except Exception:
        poll_schedule = DEFAULTS['POLL_SCHEDULE']
    poll_jitter = float(os.getenv('POLL_JITTER', str(DEFAULTS['POLL_JITTER'])))

    # Guard: empty tx
    if not getattr(tx, 'instructions', None):
        logging.info("send_transaction_and_record: empty transaction — skipping send")
        return None

    attempt = 0
    last_exc = None
    sig = None
    start_time = time.perf_counter()
    while attempt < retries + 1:
        attempt += 1
        try:
            M_SEND_ATTEMPTS.inc()
        except Exception:
            pass
        client, idx = rpc_pool.get_client()
        t0 = time.perf_counter()
        try:
            serialized_tx = tx.serialize()
            res = await client.send_raw_transaction(serialized_tx, opts=TxOpts(skip_preflight=True))
            sig = getattr(res, 'value', None) or (res.get('result') if isinstance(res, dict) else None) or res
        except Exception as e:
            last_exc = e
            logging.warning(f"send_transaction error (attempt {attempt}): {e}")
            try:
                M_SEND_FAILED.labels(reason='send_rpc_error').inc()
                M_SEND_RETRIES.inc()
            except Exception:
                pass
            try:
                await rpc_pool.report_error(idx)
            except Exception:
                pass
            if attempt > retries:
                try:
                    PROFIT.record_failure("send_rpc_error", {"exception": str(e)})
                except Exception:
                    pass
                raise RuntimeError(f"Send failed after {retries} retries: {e}")
            delay = min(base_delay * (backoff_factor ** (attempt - 1)), max_delay)
            delay = max(0.0, delay + random.uniform(-jitter, jitter))
            try:
                M_BACKOFF_SLEEP.inc()
            except Exception:
                pass
            await asyncio.sleep(delay)
            continue
        submit_ms = (time.perf_counter() - t0) * 1000.0
        try:
            M_SUBMIT_LATENCY.observe(submit_ms)
        except Exception:
            pass
        try:
            rpc_pool.report_success(idx)
        except Exception:
            pass

        # Backoff-aware confirmation polling
        confirmed = False
        poll_start = time.time()
        confirm_res = None
        for poll_delay in poll_schedule:
            if time.time() - poll_start > confirm_timeout:
                break
            await asyncio.sleep(poll_delay + random.uniform(-poll_jitter, poll_jitter))
            try:
                confirm_res = await client.get_transaction(sig, max_supported_transaction_version=0)
                if confirm_res and getattr(confirm_res, 'value', None):
                    confirmed = True
                    break
            except Exception as e:
                logging.debug(f"Confirmation poll error: {e}")

        if confirmed:
            end_to_end_ms = (time.perf_counter() - start_time) * 1000.0
            try:
                M_SEND_SUCCESS.inc()
            except Exception:
                pass
            # Extract fee robustly
            fee_lamports = None
            try:
                if hasattr(confirm_res, 'value') and hasattr(confirm_res.value, 'transaction') and hasattr(confirm_res.value.transaction, 'meta') and hasattr(confirm_res.value.transaction.meta, 'fee'):
                    fee_lamports = confirm_res.value.transaction.meta.fee
            except Exception:
                fee_lamports = None
            if fee_lamports is None and isinstance(confirm_res, dict):
                value = confirm_res.get('value', {})
                meta = value.get('meta') if isinstance(value, dict) else None
                if isinstance(meta, dict) and 'fee' in meta:
                    fee_lamports = meta.get('fee')
            if fee_lamports is None:
                logging.warning(f"Failed to extract fee for sig {sig}")
                total_fee_sol = 0.0
            else:
                total_fee_sol = fee_lamports / 1_000_000_000
            pyrec = PYTH_CACHE.get('SOL/USD') if PYTH_CACHE else None
            sol_price = pyrec.get('price', 0.0) if pyrec else 0.0
            fee_usdc = total_fee_sol * sol_price
            PROFIT.record_execution(total_fee_sol, submit_ms, end_to_end_ms)
            rec = {
                "ts_utc": time.time(),
                "signature": str(sig),
                "status": "confirmed",
                "fee_sol": total_fee_sol,
                "fee_usdc": fee_usdc,
                "submit_ms": submit_ms,
                "end_to_end_ms": end_to_end_ms,
                "metadata": metadata
            }
            await LEDGER_QUEUE.put(rec)
            return sig
        else:
            try:
                M_SEND_FAILED.labels(reason='confirmation_timeout').inc()
            except Exception:
                pass
            if attempt > retries:
                try:
                    PROFIT.record_failure("confirmation_timeout")
                except Exception:
                    pass
                raise RuntimeError("Confirmation timed out after retries")
    raise RuntimeError(f"Send failed: {last_exc}")

# ======= Jupiter API helpers with timeouts and light retries (migrated to v1 swap API) =======
JUPITER_QUOTE_URL = "https://lite-api.jup.ag/swap/v1/quote"
JUPITER_SWAP_INSTR_URL = "https://lite-api.jup.ag/swap/v1/instructions"

async def get_jupiter_quote(**kwargs):
    params = kwargs.copy()
    if 'dexes' in params and isinstance(params['dexes'], (list, tuple)):
        params['dexes'] = ','.join(params['dexes'])
    timeout = aiohttp.ClientTimeout(total=8)
    retries = 2
    for attempt in range(1, retries+1):
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(JUPITER_QUOTE_URL, params=params) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        text = await resp.text()
                        logging.warning(f"Jupiter quote error: {resp.status} - {text}")
        except Exception as e:
            logging.warning(f"Jupiter quote exception (attempt {attempt}): {e}")
            await asyncio.sleep(0.25 * attempt)
    return None

async def get_swap_instructions(quote_response, compute_unit_price_micro_lamports=100000):
    if not quote_response:
        return None
    data = {
        "quoteResponse": quote_response,
        "wrapAndUnwrapSol": True,
        "computeUnitPriceMicroLamports": compute_unit_price_micro_lamports,
        "feeAccount": str(WALLET.public_key) if WALLET and os.getenv('FEE_ACCOUNT') else None,
    }
    timeout = aiohttp.ClientTimeout(total=8)
    retries = 2
    for attempt in range(1, retries+1):
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(JUPITER_SWAP_INSTR_URL, json=data) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        text = await resp.text()
                        logging.warning(f"Jupiter swap instr error: {resp.status} - {text}")
        except Exception as e:
            logging.warning(f"Jupiter swap instr exception (attempt {attempt}): {e}")
            await asyncio.sleep(0.25 * attempt)
    return None


def instruction_from_dict(instr_dict: Dict[str, Any]) -> TransactionInstruction:
    program_id = PublicKey(instr_dict.get('programId'))
    keys: List[AccountMeta] = []
    for a in instr_dict.get('accounts', []):
        pub = a.get('pubkey')
        if not pub:
            continue
        is_signer = bool(a.get('isSigner', False))
        is_writable = bool(a.get('isWritable', False))
        try:
            keys.append(AccountMeta(pubkey=PublicKey(pub), is_signer=is_signer, is_writable=is_writable))
        except Exception:
            continue
    data_b64 = instr_dict.get('data') or ''
    try:
        data = base64.b64decode(data_b64) if data_b64 else b''
    except Exception:
        data = b''
    return TransactionInstruction(program_id=program_id, data=data, keys=keys)


def extract_jupiter_instructions(resp: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    out = {'setup': [], 'swap': [], 'cleanup': []}
    if not resp:
        return out
    try:
        if isinstance(resp, dict):
            for k in ('otherInstructions', 'setupInstructions', 'setupInstruction'):
                v = resp.get(k)
                if isinstance(v, list):
                    out['setup'].extend(v)
                elif isinstance(v, dict):
                    out['setup'].append(v)
            if 'swapInstruction' in resp and resp.get('swapInstruction'):
                si = resp.get('swapInstruction')
                if isinstance(si, list):
                    out['swap'].extend(si)
                elif isinstance(si, dict):
                    out['swap'].append(si)
            for k in ('cleanupInstruction', 'cleanupInstructions'):
                v = resp.get(k)
                if isinstance(v, list):
                    out['cleanup'].extend(v)
                elif isinstance(v, dict):
                    out['cleanup'].append(v)
    except Exception:
        pass
    return out

# ======= Market to DEX mapping =======
MARKET_TO_DEX = {}
for ph in PHOENIX_MARKETS:
    MARKET_TO_DEX[ph] = 'PhoenixV1'
for ob in OPENBOOK_MARKETS:
    MARKET_TO_DEX[ob] = 'Openbook'

# ======= Process logs and arb detection (defensive) =======
async def process_logs(queue: asyncio.Queue):
    while True:
        log_msg = await queue.get()
        try:
            if rpc_pool is None:
                client = None
            else:
                client, _ = rpc_pool.get_client()
            # Phoenix client instance if available (fixed init)
            phoenix_client = PhoenixClient(rpc_client=client) if PhoenixClient and client else None
            # Fetch Phoenix L2 books
            for ph in PHOENIX_MARKETS:
                if phoenix_client is None:
                    break
                try:
                    pubkey = SolderPubkey.from_string(ph) if SolderPubkey else None
                    l2 = await phoenix_client.get_l2_book(pubkey)
                    if not l2:
                        continue
                    asks = sorted([(float(level['price']), float(level['quantity'])) for level in l2.get('asks', [])])
                    bids = sorted([(float(level['price']), float(level['quantity'])) for level in l2.get('bids', [])], reverse=True)
                    WS_BOOKS.update_book(ph, 'asks', asks)
                    WS_BOOKS.update_book(ph, 'bids', bids)
                except Exception as e:
                    logging.debug(f"Phoenix L2 fetch failed for {ph}: {e}")

            # Fetch OpenBook/Serum using pyserum
            if AsyncMarket is not None and client is not None:
                for ob in OPENBOOK_MARKETS:
                    try:
                        market_addr = SolderPubkey.from_string(ob) if SolderPubkey else None
                        try:
                            market = await AsyncMarket.load(client, market_addr)
                        except TypeError:
                            market = await AsyncMarket.load(market_addr, client)
                        asks_raw = await market.load_asks()
                        asks = sorted([(ask.info.price, ask.info.size) for ask in asks_raw])
                        bids_raw = await market.load_bids()
                        bids = sorted([(bid.info.price, bid.info.size) for bid in bids_raw], reverse=True)
                        WS_BOOKS.update_book(ob, 'asks', asks)
                        WS_BOOKS.update_book(ob, 'bids', bids)
                    except Exception as e:
                        logging.debug(f"OpenBook/pyserum fetch failed for {ob}: {e}")

            # Detect arb across different DEX markets
            for buy_mkt in list(MARKET_TO_DEX.keys()):
                for sell_mkt in list(MARKET_TO_DEX.keys()):
                    if buy_mkt == sell_mkt or MARKET_TO_DEX[buy_mkt] == MARKET_TO_DEX[sell_mkt]:
                        continue
                    if PROFIT_FILTER_ENABLED:
                        approved, info = PROFIT.should_execute(buy_mkt, sell_mkt, TRADE_SIZE, MAX_PRICE_IMPACT_PCT)
                        if not approved:
                            logging.info(f"Arb rejected for {buy_mkt} -> {sell_mkt}: {info.get('reason')}")
                            continue
                    else:
                        info = {}
                    metadata = {"buy_market": buy_mkt, "sell_market": sell_mkt, "trade_size": TRADE_SIZE, "net_profit_usdc": info.get('net_profit_usdc', 0)}
                    buy_dex = MARKET_TO_DEX[buy_mkt]
                    sell_dex = MARKET_TO_DEX[sell_mkt]
                    buy_avg = info.get('buy_avg', 0)
                    input_usdc_lamports = int(TRADE_SIZE * buy_avg * 10**6) if buy_avg else 0
                    if input_usdc_lamports <= 0:
                        continue
                    slippage_bps = 50
                    quote_buy = await get_jupiter_quote(
                        inputMint=QUOTE_MINT,
                        outputMint=BASE_MINT,
                        amount=input_usdc_lamports,
                        slippageBps=slippage_bps,
                        dexes=[buy_dex]
                    )
                    if not quote_buy:
                        continue
                    out_sol_lamports = int(quote_buy.get('outAmount', 0)) if isinstance(quote_buy, dict) else 0
                    if out_sol_lamports < int(TRADE_SIZE * 10**9):
                        continue
                    quote_sell = await get_jupiter_quote(
                        inputMint=BASE_MINT,
                        outputMint=QUOTE_MINT,
                        amount=out_sol_lamports,
                        slippageBps=slippage_bps,
                        dexes=[sell_dex]
                    )
                    if not quote_sell:
                        continue
                    out_usdc_lamports = int(quote_sell.get('outAmount', 0)) if isinstance(quote_sell, dict) else 0
                    if out_usdc_lamports < input_usdc_lamports + int(MIN_NET_PROFIT_QUOTE * 10**6):
                        continue
                    instr_buy = await get_swap_instructions(quote_buy)
                    instr_sell = await get_swap_instructions(quote_sell)
                    if not instr_buy or not instr_sell:
                        continue
                    tx = Transaction()
                    parsed_buy = extract_jupiter_instructions(instr_buy)
                    parsed_sell = extract_jupiter_instructions(instr_sell)
                    for setup in parsed_buy.get('setup', []):
                        try:
                            tx.add(instruction_from_dict(setup))
                        except Exception as e:
                            logging.debug(f"Failed to add buy setup instruction: {e}")
                    for swap in parsed_buy.get('swap', []):
                        try:
                            tx.add(instruction_from_dict(swap))
                        except Exception as e:
                            logging.debug(f"Failed to add buy swap instruction: {e}")
                    for setup in parsed_sell.get('setup', []):
                        try:
                            tx.add(instruction_from_dict(setup))
                        except Exception as e:
                            logging.debug(f"Failed to add sell setup instruction: {e}")
                    for swap in parsed_sell.get('swap', []):
                        try:
                            tx.add(instruction_from_dict(swap))
                        except Exception as e:
                            logging.debug(f"Failed to add sell swap instruction: {e}")
                    for c in parsed_buy.get('cleanup', []):
                        try:
                            tx.add(instruction_from_dict(c))
                        except Exception:
                            pass
                    for c in parsed_sell.get('cleanup', []):
                        try:
                            tx.add(instruction_from_dict(c))
                        except Exception:
                            pass
                    if not getattr(tx, 'instructions', None):
                        logging.debug("Built transaction has no instructions, skipping")
                        continue
                    tx = await prepare_and_sign_tx(client, tx, [WALLET] if WALLET else [])
                    sim_res = await simulate_transaction(tx)
                    if sim_res is None:
                        logging.warning("Simulation failed — skipping")
                        continue
                    if SEND_AND_RECORD_MODE == 'disabled':
                        pyrec = PYTH_CACHE.get('SOL/USD') if PYTH_CACHE else None
                        sol_price = pyrec.get('price', 0.0) if pyrec else 0.0
                        estimated_fee_sol = PROFIT.cost_tracker.get_average_cost()
                        estimated_fee_usdc = estimated_fee_sol * sol_price
                        rec = {
                            "ts_utc": time.time(),
                            "signature": f"simulated_{int(time.time())}",
                            "status": "simulated",
                            "fee_sol": estimated_fee_sol,
                            "fee_usdc": estimated_fee_usdc,
                            "submit_ms": 0,
                            "end_to_end_ms": 0,
                            "metadata": metadata
                        }
                        await LEDGER_QUEUE.put(rec)
                        PROFIT.record_execution(estimated_fee_sol)
                        continue
                    async with INFLIGHT_SEM:
                        sig = await send_transaction_and_record(tx, metadata=metadata)
                        logging.info(f"Tx sent: {sig}")
                    await asyncio.sleep(COOLDOWN_MS / 1000.0)
        except Exception as e:
            logging.error(f"Log processing error: {e}")
        finally:
            queue.task_done()

# ======= Main entry point =======
async def main():
    start_http_server(METRICS_PORT)
    logging.info(f"Prometheus metrics exposed on port {METRICS_PORT}")
    log_queue = asyncio.Queue()
    # Start tasks
    pyth_task = asyncio.create_task(pyth_ws_loop())
    ledger_task = asyncio.create_task(ledger_writer())
    logs_task = asyncio.create_task(monitor_all_logs(log_queue))
    processing_task = asyncio.create_task(process_logs(log_queue))
    try:
        await asyncio.gather(pyth_task, ledger_task, logs_task, processing_task)
    except asyncio.CancelledError:
        logging.info("Main tasks cancelled")
    finally:
        pyth_task.cancel()
        ledger_task.cancel()
        logs_task.cancel()
        processing_task.cancel()
        await asyncio.gather(pyth_task, ledger_task, logs_task, processing_task, return_exceptions=True)
        await LEDGER_QUEUE.join()
        logging.info("Bot shutdown complete")

if __name__ == "__main__":
    asyncio.run(main())
