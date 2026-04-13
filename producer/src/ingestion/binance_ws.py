import asyncio
import json
import logging

import websockets

from marketdata.common_pb2 import EXCHANGE_BINANCE
from marketdata.orderbook_pb2 import OrderBookDelta
from marketdata.trade_pb2 import Trade
from .config import BINANCE_WS_BASE

logger = logging.getLogger(__name__)


def _parse_depth_event(data: dict) -> OrderBookDelta:
    """Parse a Binance depth update event into an OrderBookDelta protobuf."""
    delta = OrderBookDelta()
    delta.exchange = EXCHANGE_BINANCE
    delta.symbol = data["s"].lower()
    delta.first_update_id = data["U"]
    delta.final_update_id = data["u"]
    delta.event_time_ms = data["E"]

    for price_str, qty_str in data["b"]:
        level = delta.bids.add()
        level.price = float(price_str)
        level.quantity = float(qty_str)

    for price_str, qty_str in data["a"]:
        level = delta.asks.add()
        level.price = float(price_str)
        level.quantity = float(qty_str)

    return delta


def _parse_trade_event(data: dict) -> Trade:
    """Parse a Binance trade event into a Trade protobuf."""
    trade = Trade()
    trade.exchange = EXCHANGE_BINANCE
    trade.symbol = data["s"].lower()
    trade.trade_id = data["t"]
    trade.price = float(data["p"])
    trade.quantity = float(data["q"])
    trade.event_time_ms = data["E"]
    trade.is_buyer_maker = data["m"]
    return trade


async def stream_depth(symbol: str, callback):
    """Connect to Binance depth WebSocket and pass parsed deltas to callback.

    callback receives (OrderBookDelta) and should not be a coroutine.
    """
    url = f"{BINANCE_WS_BASE}/{symbol}@depth@100ms"
    while True:
        try:
            logger.info("Connecting to depth stream: %s", url)
            async with websockets.connect(url) as ws:
                logger.info("Depth stream connected for %s", symbol)
                async for raw_msg in ws:
                    data = json.loads(raw_msg)
                    delta = _parse_depth_event(data)
                    callback(delta)
        except (websockets.ConnectionClosed, ConnectionError) as e:
            logger.warning("Depth stream disconnected for %s: %s. Reconnecting in 1s...", symbol, e)
            await asyncio.sleep(1)


async def stream_trades(symbol: str, callback):
    """Connect to Binance trade WebSocket and pass parsed trades to callback.

    callback receives (Trade) and should not be a coroutine.
    """
    url = f"{BINANCE_WS_BASE}/{symbol}@trade"
    while True:
        try:
            logger.info("Connecting to trade stream: %s", url)
            async with websockets.connect(url) as ws:
                logger.info("Trade stream connected for %s", symbol)
                async for raw_msg in ws:
                    data = json.loads(raw_msg)
                    trade = _parse_trade_event(data)
                    callback(trade)
        except (websockets.ConnectionClosed, ConnectionError) as e:
            logger.warning("Trade stream disconnected for %s: %s. Reconnecting in 1s...", symbol, e)
            await asyncio.sleep(1)
