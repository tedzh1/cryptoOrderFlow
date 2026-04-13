SYMBOLS = ["btcusdt"]

BINANCE_REST_BASE = "https://api.binance.com"
BINANCE_WS_BASE = "wss://stream.binance.com:9443/ws"

SNAPSHOT_DEPTH_LIMIT = 1000

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC_DEPTH_PREFIX = "market-data.depth"
KAFKA_TOPIC_TRADES_PREFIX = "market-data.trades"


def depth_topic(symbol: str) -> str:
    return f"{KAFKA_TOPIC_DEPTH_PREFIX}.{symbol}"


def trades_topic(symbol: str) -> str:
    return f"{KAFKA_TOPIC_TRADES_PREFIX}.{symbol}"
