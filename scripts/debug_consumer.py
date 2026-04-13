"""Debug consumer that reads Kafka messages and prints decoded Protobuf content.

Usage (from producer/ directory):
    python ../scripts/debug_consumer.py [--topic TOPIC] [--max-messages N] [--from-beginning]

Examples:
    python ../scripts/debug_consumer.py --topic market-data.depth.btcusdt --max-messages 10 --from-beginning
    python ../scripts/debug_consumer.py --topic market-data.trades.btcusdt --max-messages 20
"""

import argparse
import sys

from confluent_kafka import Consumer, KafkaError

sys.path.insert(0, ".")  # allow imports from producer/ working directory

from marketdata.orderbook_pb2 import OrderBookSnapshot, OrderBookDelta
from marketdata.trade_pb2 import Trade

MSG_TYPE_MAP = {
    "OrderBookSnapshot": OrderBookSnapshot,
    "OrderBookDelta": OrderBookDelta,
    "Trade": Trade,
}


def format_snapshot(snap: OrderBookSnapshot) -> str:
    best_bid = snap.bids[0] if snap.bids else None
    best_ask = snap.asks[0] if snap.asks else None
    bid_str = f"{best_bid.price:.2f} ({best_bid.quantity})" if best_bid else "n/a"
    ask_str = f"{best_ask.price:.2f} ({best_ask.quantity})" if best_ask else "n/a"
    return (
        f"[OrderBookSnapshot] {snap.symbol} | lastUpdateId={snap.last_update_id} "
        f"| {len(snap.bids)} bids, {len(snap.asks)} asks\n"
        f"  best bid: {bid_str} | best ask: {ask_str}"
    )


def format_delta(delta: OrderBookDelta) -> str:
    return (
        f"[OrderBookDelta] {delta.symbol} | U={delta.first_update_id} "
        f"u={delta.final_update_id} | {len(delta.bids)} bids, {len(delta.asks)} asks"
    )


def format_trade(trade: Trade) -> str:
    side = "buyer_maker" if trade.is_buyer_maker else "seller_maker"
    return (
        f"[Trade] {trade.symbol} | price={trade.price:.2f} qty={trade.quantity} "
        f"| {side} | id={trade.trade_id}"
    )


FORMATTERS = {
    "OrderBookSnapshot": format_snapshot,
    "OrderBookDelta": format_delta,
    "Trade": format_trade,
}


def main():
    parser = argparse.ArgumentParser(description="Debug Kafka Protobuf consumer")
    parser.add_argument("--topic", default="market-data.depth.btcusdt", help="Kafka topic to consume")
    parser.add_argument("--max-messages", type=int, default=10, help="Number of messages to read")
    parser.add_argument("--from-beginning", action="store_true", help="Read from earliest offset")
    parser.add_argument("--brokers", default="localhost:9092", help="Kafka bootstrap servers")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.brokers,
        "group.id": "debug-consumer",
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
    })
    consumer.subscribe([args.topic])

    print(f"Reading up to {args.max_messages} messages from {args.topic}...")
    if not args.from_beginning:
        print("(waiting for new messages, use --from-beginning to read existing)")
    print()

    count = 0
    try:
        while count < args.max_messages:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                if args.from_beginning:
                    print("-- no more messages --")
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print("-- end of partition --")
                    break
                print(f"Error: {msg.error()}")
                continue

            # Read msg_type header
            headers = dict(msg.headers()) if msg.headers() else {}
            msg_type = headers.get("msg_type")
            if isinstance(msg_type, bytes):
                msg_type = msg_type.decode()

            if msg_type not in MSG_TYPE_MAP:
                print(f"[Unknown msg_type: {msg_type}] offset={msg.offset()}")
                count += 1
                continue

            # Deserialize and format
            proto_cls = MSG_TYPE_MAP[msg_type]
            proto_msg = proto_cls()
            proto_msg.ParseFromString(msg.value())

            formatter = FORMATTERS[msg_type]
            print(f"  offset={msg.offset()} | {formatter(proto_msg)}")
            count += 1

    except KeyboardInterrupt:
        print("\nInterrupted.")
    finally:
        consumer.close()

    print(f"\nRead {count} messages.")


if __name__ == "__main__":
    main()
