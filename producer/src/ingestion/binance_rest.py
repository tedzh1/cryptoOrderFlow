import logging
import time

import requests

from marketdata.common_pb2 import EXCHANGE_BINANCE
from marketdata.orderbook_pb2 import OrderBookSnapshot, PriceLevel
from .config import BINANCE_REST_BASE, SNAPSHOT_DEPTH_LIMIT

logger = logging.getLogger(__name__)


def fetch_snapshot(symbol: str) -> OrderBookSnapshot:
    """Fetch a full order book snapshot from Binance REST API."""
    url = f"{BINANCE_REST_BASE}/api/v3/depth"
    params = {"symbol": symbol.upper(), "limit": SNAPSHOT_DEPTH_LIMIT}

    logger.info("Fetching snapshot for %s (limit=%d)", symbol, SNAPSHOT_DEPTH_LIMIT)
    resp = requests.get(url, params=params, timeout=10)
    resp.raise_for_status()
    data = resp.json()

    snapshot = OrderBookSnapshot()
    snapshot.exchange = EXCHANGE_BINANCE
    snapshot.symbol = symbol.lower()
    snapshot.last_update_id = data["lastUpdateId"]
    snapshot.event_time_ms = int(time.time() * 1000)

    for price_str, qty_str in data["bids"]:
        level = snapshot.bids.add()
        level.price = float(price_str)
        level.quantity = float(qty_str)

    for price_str, qty_str in data["asks"]:
        level = snapshot.asks.add()
        level.price = float(price_str)
        level.quantity = float(qty_str)

    logger.info(
        "Snapshot for %s: lastUpdateId=%d, %d bids, %d asks",
        symbol, snapshot.last_update_id, len(snapshot.bids), len(snapshot.asks),
    )
    return snapshot
