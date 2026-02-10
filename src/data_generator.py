"""
Generates realistic NSE/BSE-style ticker data for benchmarking.

Produces documents that follow MongoDB time series best practices:
  - Consistent field order across all documents
  - No empty fields, arrays, or strings
  - Numeric data rounded to 2 decimal places (prices) or integers (volume/trades)
  - metaField uses stable identifiers (symbol + exchange)
"""

import random
import string
from collections import OrderedDict
from datetime import datetime, timezone

import numpy as np

# ---------------------------------------------------------------------------
# Well-known NSE symbols (seed list — we pad to the target count)
# ---------------------------------------------------------------------------
_SEED_SYMBOLS = [
    "RELIANCE", "TCS", "HDFCBANK", "INFY", "ICICIBANK", "HINDUNILVR",
    "SBIN", "BHARTIARTL", "ITC", "KOTAKBANK", "LT", "AXISBANK",
    "ASIANPAINT", "MARUTI", "SUNPHARMA", "TITAN", "BAJFINANCE",
    "DMART", "NESTLEIND", "ULTRACEMCO", "WIPRO", "HCLTECH",
    "POWERGRID", "NTPC", "ONGC", "TATAMOTORS", "TATASTEEL",
    "ADANIENT", "ADANIPORTS", "COALINDIA", "JSWSTEEL", "TECHM",
    "BAJAJFINSV", "GRASIM", "INDUSINDBK", "CIPLA", "DRREDDY",
    "BPCL", "EICHERMOT", "DIVISLAB", "APOLLOHOSP", "HEROMOTOCO",
    "SBILIFE", "BRITANNIA", "TATACONSUM", "HINDALCO", "BAJAJ_AUTO",
    "VEDL", "GODREJCP", "DABUR", "HAVELLS", "PIDILITIND",
    "SIEMENS", "AMBUJACEM", "DLF", "BANKBARODA", "PNB",
    "IDFCFIRSTB", "FEDERALBNK", "CANBK", "MUTHOOTFIN", "VOLTAS",
    "TRENT", "ZOMATO", "PAYTM", "NYKAA", "POLICYBZR",
    "IRCTC", "HAL", "BEL", "BHEL", "SAIL", "GAIL",
    "IOC", "PETRONET", "MFSL", "SBICARD", "CHOLAFIN",
    "SHRIRAMFIN", "INDIGO", "PIIND", "NAVINFLUOR", "ATUL",
    "ASTRAL", "POLYCAB", "KPITTECH", "PERSISTENT", "COFORGE",
    "MPHASIS", "LTTS", "LTIM", "TATAELXSI", "SONACOMS",
    "DIXON", "KAYNES", "DEEPAKNTR", "CLEAN", "AFFLE",
]


def generate_symbols(num_symbols: int, exchange: str = "NSE") -> list[dict]:
    """
    Generate a list of symbol metadata dicts.

    Returns a sorted list of dicts like:
        {"symbol": "RELIANCE", "exchange": "NSE"}

    Sorting ensures that when we partition across workers, each worker's
    batch is already sorted by metaField (best practice for insertMany).
    """
    symbols: list[str] = list(_SEED_SYMBOLS[:num_symbols])

    # Pad with synthetic symbols if we need more than the seed list
    existing = set(symbols)
    rng = random.Random(42)  # deterministic for reproducibility

    while len(symbols) < num_symbols:
        # Generate realistic-looking symbols: 3-10 uppercase chars
        length = rng.randint(3, 10)
        sym = "".join(rng.choices(string.ascii_uppercase, k=length))
        if sym not in existing:
            existing.add(sym)
            symbols.append(sym)

    symbols.sort()  # sort for deterministic partitioning

    return [{"symbol": s, "exchange": exchange} for s in symbols]


def generate_base_prices(symbols: list[dict], seed: int = 123) -> np.ndarray:
    """
    Generate realistic base prices for each symbol.

    Indian stocks range from ~₹1 to ~₹50,000.
    We use a log-normal distribution to mimic real price distributions.
    """
    rng = np.random.default_rng(seed)
    # Log-normal: median ~₹500, with a wide spread
    prices = rng.lognormal(mean=6.2, sigma=1.2, size=len(symbols))
    # Clip to realistic range
    prices = np.clip(prices, 1.0, 80000.0)
    return np.round(prices, 2)


class TickDataGenerator:
    """
    Generates batches of tick documents for a given set of symbols.

    Each call to `generate_tick_batch()` produces one document per symbol
    with realistic price movement and volume data.

    Document schema (consistent field order — critical for compression):
    {
        "timestamp":  datetime,       # timeField
        "meta": {                     # metaField (stable identifiers)
            "symbol":   str,
            "exchange": str
        },
        "open":       float,          # Opening price (₹, 2 dp)
        "high":       float,          # Intraday high
        "low":        float,          # Intraday low
        "close":      float,          # Current / last traded price
        "prev_close": float,          # Previous day's close
        "volume":     int,            # Cumulative volume traded
        "turnover":   float,          # Cumulative value traded (₹)
        "trades":     int,            # Number of trades
        "change":     float,          # Price change from prev_close
        "pct_change": float           # Percentage change
    }
    """

    def __init__(self, symbols: list[dict], seed: int = 123):
        self._symbols = symbols
        self._n = len(symbols)
        self._rng = np.random.default_rng(seed)

        # Pre-compute base prices (prev_close) for each symbol
        self._prev_close = generate_base_prices(symbols, seed)
        self._open = self._prev_close * (
            1.0 + self._rng.normal(0, 0.005, self._n)
        )
        self._open = np.round(self._open, 2)

        # Running state for intraday simulation
        self._current_price = self._open.copy()
        self._day_high = self._open.copy()
        self._day_low = self._open.copy()
        self._cum_volume = np.zeros(self._n, dtype=np.int64)
        self._cum_turnover = np.zeros(self._n, dtype=np.float64)
        self._cum_trades = np.zeros(self._n, dtype=np.int64)

    def generate_tick_batch(self, timestamp: datetime) -> list[OrderedDict]:
        """
        Generate one tick document for every symbol at the given timestamp.

        Returns a list of OrderedDicts with consistent field order, sorted
        by metaField (symbol) — following MongoDB insert best practices.
        """
        n = self._n

        # Simulate price movement: small random walk (±0.3% per tick)
        price_change = self._rng.normal(0, 0.003, n)
        self._current_price *= 1.0 + price_change
        self._current_price = np.maximum(self._current_price, 0.05)  # floor

        # Update day high/low
        self._day_high = np.maximum(self._day_high, self._current_price)
        self._day_low = np.minimum(self._day_low, self._current_price)

        # Volume per tick: log-normal, median ~500 shares
        tick_volume = self._rng.lognormal(mean=6.2, sigma=1.5, size=n).astype(
            np.int64
        )
        tick_volume = np.clip(tick_volume, 1, 10_000_000)

        # Tick trades: correlated with volume
        tick_trades = (tick_volume * self._rng.uniform(0.01, 0.1, n)).astype(
            np.int64
        )
        tick_trades = np.maximum(tick_trades, 1)

        # Cumulative
        self._cum_volume += tick_volume
        tick_turnover = self._current_price * tick_volume
        self._cum_turnover += tick_turnover
        self._cum_trades += tick_trades

        # Pre-compute rounded values for all symbols at once
        close_r = np.round(self._current_price, 2)
        high_r = np.round(self._day_high, 2)
        low_r = np.round(self._day_low, 2)
        open_r = np.round(self._open, 2)
        prev_r = np.round(self._prev_close, 2)
        turnover_r = np.round(self._cum_turnover, 2)
        change_r = np.round(close_r - prev_r, 2)

        # Percentage change (avoid division by zero)
        with np.errstate(divide="ignore", invalid="ignore"):
            pct = np.where(prev_r != 0, np.round(change_r / prev_r * 100, 2), 0.0)

        # Build documents with CONSISTENT field order (critical for compression)
        docs = []
        for i in range(n):
            doc = OrderedDict()
            doc["timestamp"] = timestamp
            doc["meta"] = self._symbols[i]  # {"symbol": ..., "exchange": ...}
            doc["open"] = float(open_r[i])
            doc["high"] = float(high_r[i])
            doc["low"] = float(low_r[i])
            doc["close"] = float(close_r[i])
            doc["prev_close"] = float(prev_r[i])
            doc["volume"] = int(self._cum_volume[i])
            doc["turnover"] = float(turnover_r[i])
            doc["trades"] = int(self._cum_trades[i])
            doc["change"] = float(change_r[i])
            doc["pct_change"] = float(pct[i])
            docs.append(doc)

        return docs

    def reset_day(self):
        """Reset intraday state for a new trading day."""
        self._prev_close = self._current_price.copy()
        self._open = self._prev_close * (
            1.0 + self._rng.normal(0, 0.005, self._n)
        )
        self._open = np.round(self._open, 2)
        self._current_price = self._open.copy()
        self._day_high = self._open.copy()
        self._day_low = self._open.copy()
        self._cum_volume = np.zeros(self._n, dtype=np.int64)
        self._cum_turnover = np.zeros(self._n, dtype=np.float64)
        self._cum_trades = np.zeros(self._n, dtype=np.int64)
