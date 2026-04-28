# Crypto Order Flow

A learning project that builds a real-time high-frequency trading (HFT) pipeline from scratch. Live market data is ingested from Binance, normalized into a common schema, transported through Kafka, and consumed by a C++ order book engine with real-time analytics.

## Architecture

```
Binance WebSocket API
        │
        ▼
Python Feed Handler
(normalize + sequence)
        │
        ▼
Kafka Producer (Protobuf)
        │
        ▼
  Apache Kafka (Docker)
        │
        ▼
C++ Kafka Consumer
        │
        ▼
C++ Order Book Engine
        │
        ▼
 Metrics & Analysis
```

## Components

### Producer (Python)

Connects to Binance's WebSocket API and produces normalized Protobuf messages to Kafka.

- **Feed Handler** — connects to `@depth@100ms` and `@trade` WebSocket streams, parses exchange-specific JSON into Protobuf messages
- **REST Snapshot Client** — fetches the initial order book state via Binance's REST API
- **Sequencer** — manages the synchronization between the REST snapshot and the WebSocket diff stream using Binance's `lastUpdateId` sequencing protocol. Handles gap detection and automatic re-synchronization
- **Kafka Producer** — publishes serialized Protobuf messages with `msg_type` headers for downstream type discrimination

### Consumer (C++)

Subscribes to Kafka topics, deserializes Protobuf messages, maintains a live order book, and computes real-time analytics.

- **Kafka Consumer** — polls Kafka, reads `msg_type` headers, deserializes into protobuf objects, and dispatches to a `MarketDataHandler` interface
- **Order Book Engine** — `std::map`-based order book that applies snapshots and incremental deltas. Supports queries for best bid/ask, spread, and mid-price
- **Metrics** — real-time analytics computed from the order book state and trade stream (see [Metrics](#metrics))
- **Console Depth Viewer** — live terminal display showing the top N price levels and all computed metrics, refreshing every 500ms

### Shared

- **Protobuf Schemas** — exchange-agnostic message definitions for `OrderBookSnapshot`, `OrderBookDelta`, and `Trade`. Generated for both Python and C++ from a single source of truth
- **Kafka (Docker)** — single-broker Kafka in KRaft mode with persistent storage for message replay

## Metrics

### Book Imbalance

Compares total resting volume on the bid side vs the ask side for the top N price levels.

```
imbalance = (bid_volume - ask_volume) / (bid_volume + ask_volume)
```

Returns **-1 to +1**. Positive means more bid-side volume (buy interest), negative means more ask-side volume (sell interest). If there is significantly more volume on the bid side near the top of book, the price is more "supported" — sellers have more volume to chew through before the price drops. This often predicts short-term price direction.

Only the top N levels are used (default 10) because deeper levels are far from the current price and less relevant to near-term movement.

### Trade Flow Imbalance

The same ratio, but based on executed trades rather than resting orders.

```
flow = (buy_volume - sell_volume) / total_volume
```

"Buy" means the taker was the buyer — they placed an aggressive order that crossed the spread and lifted a resting ask. This is determined by the `is_buyer_maker` field from Binance: when `true`, the resting order was the buyer (passive), so the taker was selling.

The distinction from book imbalance: resting orders can be cancelled at any time and represent intent, not commitment. Trades are irrevocable. One-sided trade flow is a stronger signal than passive resting volume.

Computed over a 60-second rolling window.

### VWAP (Volume-Weighted Average Price)

```
VWAP = sum(price × quantity) / sum(quantity)
```

The average price at which volume actually traded, weighted by quantity. If the current price is above VWAP, recent buyers paid more than average (uptrend). Institutional algorithms often benchmark execution quality against VWAP.

Computed over a 60-second rolling window.

### Depth at N Basis Points

Measures total volume resting within N basis points of the mid-price on each side. A basis point is 1/100th of a percent.

At a BTC price of ~$77,000: 5bps ≈ $3.85, 10bps ≈ $7.70.

This indicates how "thick" or "thin" the book is near the current price. Thin books mean higher volatility — less volume to absorb aggressive orders before the price moves significantly.

## Usage

### Prerequisites

- Docker (for Kafka)
- Python 3.10+ with pip
- Visual Studio 2022+ with C++ workload (includes CMake and vcpkg)
- `protoc` (Protocol Buffer compiler)

### Setup

```bash
# Start Kafka
cd docker
docker compose up -d

# Install Python dependencies
cd producer
pip install -r requirements.txt

# Generate Protobuf bindings
cd ..
bash scripts/generate_proto.sh

# Build C++ consumer
cd consumer
cmake --preset default
cmake --build build --config Release
```

### Running

Terminal 1 — start the producer:
```bash
cd producer
python -m src.ingestion.main
```

Terminal 2 — start the consumer:
```bash
cd consumer/build
./Release/consumer.exe        # default 10 depth levels
./Release/consumer.exe 20     # show 20 levels per side
```

### Debug Consumer

Inspect raw Kafka messages with decoded Protobuf output:
```bash
cd producer
python ../scripts/debug_consumer.py --topic market-data.depth.btcusdt --max-messages 10 --from-beginning
python ../scripts/debug_consumer.py --topic market-data.trades.btcusdt --max-messages 20
```

### Tests

```bash
# C++ tests
cd consumer/build
./Release/consumer_tests.exe
```

## Project Structure

```
cryptoOrderFlow/
├── docker/
│   └── docker-compose.yml           # Kafka (KRaft mode)
├── proto/marketdata/
│   ├── common.proto                 # Side, Exchange enums
│   ├── orderbook.proto              # OrderBookSnapshot, OrderBookDelta
│   └── trade.proto                  # Trade
├── producer/
│   ├── requirements.txt
│   └── src/ingestion/
│       ├── config.py                # Symbols, URLs, topic naming
│       ├── binance_rest.py          # REST snapshot client
│       ├── binance_ws.py            # WebSocket feed handler
│       ├── sequencer.py             # lastUpdateId synchronization
│       ├── kafka_producer.py        # Protobuf → Kafka
│       └── main.py                  # Async orchestration
├── consumer/
│   ├── CMakeLists.txt
│   ├── vcpkg.json                   # C++ dependencies
│   └── src/
│       ├── main.cpp                 # Depth viewer + metrics display
│       ├── kafka_consumer/
│       │   ├── consumer.h/.cpp      # Kafka subscribe + dispatch
│       │   └── market_data_handler.h
│       └── orderbook/
│           ├── order_book.h/.cpp    # Order book engine
│           └── metrics.h            # Imbalance, VWAP, depth
├── scripts/
│   ├── generate_proto.sh            # protoc for Python + C++
│   └── debug_consumer.py            # Kafka message inspector
└── docs/
    └── learnings.md
```

## Design Decisions

- **Kafka for messaging** — adds milliseconds of latency (real HFT systems use shared memory or ring buffers) but provides persistence and replay, which is valuable for a learning context
- **Protobuf for serialization** — compact binary format with schema evolution. Both producer and consumer generate code from the same `.proto` files, guaranteeing type safety across languages
- **Sequencer in the producer** — the C++ consumer receives a clean, gap-free stream. All Binance-specific synchronization complexity is isolated upstream
- **`MarketDataHandler` interface** — decouples the Kafka consumer from the order book engine via an observer pattern, so the consumer never needs to change when adding new downstream consumers
- **`double` for prices** — acceptable for learning. Production systems use fixed-point decimal to avoid floating-point comparison issues
