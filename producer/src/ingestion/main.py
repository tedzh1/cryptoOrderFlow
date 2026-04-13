import asyncio
import logging
import signal
import sys

from marketdata.orderbook_pb2 import OrderBookDelta, OrderBookSnapshot
from marketdata.trade_pb2 import Trade
from .binance_ws import stream_trades
from .config import SYMBOLS, depth_topic, trades_topic
from .kafka_producer import MarketDataProducer
from .sequencer import DepthSequencer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def main():
    producer = MarketDataProducer()

    def on_snapshot(snapshot: OrderBookSnapshot):
        topic = depth_topic(snapshot.symbol)
        producer.produce(topic, "OrderBookSnapshot", snapshot.SerializeToString())
        logger.info("Published snapshot for %s (lastUpdateId=%d)", snapshot.symbol, snapshot.last_update_id)

    def on_delta(delta: OrderBookDelta):
        topic = depth_topic(delta.symbol)
        producer.produce(topic, "OrderBookDelta", delta.SerializeToString())

    def on_trade(trade: Trade):
        topic = trades_topic(trade.symbol)
        producer.produce(topic, "Trade", trade.SerializeToString())

    async def run():
        tasks = []
        for symbol in SYMBOLS:
            # Depth stream with sequencing
            sequencer = DepthSequencer(symbol, on_snapshot, on_delta)
            tasks.append(asyncio.create_task(sequencer.run()))

            # Trade stream (no sequencing needed)
            tasks.append(asyncio.create_task(stream_trades(symbol, on_trade)))

        logger.info("Streaming started for symbols: %s", SYMBOLS)
        await asyncio.gather(*tasks)

    # Graceful shutdown
    def shutdown(sig, frame):
        logger.info("Shutting down...")
        producer.flush(timeout=10)
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    asyncio.run(run())


if __name__ == "__main__":
    main()
