# Learnings
My learnings from developing this. 

## HFT Architecture Overview

To start, I want to use Binance WebSocket as a real-time order book data source. 

So the architecture initially is as follows: 

Binance WebSocket -> Kafka Producer -> Kafka (Docker) -> Consumer -> Order Book Engine -> Data Analysis 


### Feed Handler vs Market Data Gateway

                        ┌─────────────────────────────────────────────────┐
                        │              Trading Firm Infrastructure        │
                        │                                                 │
Exchange A ──────►  Feed Handler A  ──►                                   │
                                        Market Data    ──►  Order Book    │
Exchange B ──────►  Feed Handler B  ──►  Gateway            Engine        │
                                        (normalizer)        │             │
Exchange C ──────►  Feed Handler C  ──►                     ▼             │
                                                        Strategy /        │
                                                        Execution         │
                        └─────────────────────────────────────────────────┘

Typically, data connections from an exchange feeds into multiple feed handlers, one for each exchange. It handles exchange specific characteristics such as managing the connection, parsing specific data formats, reconnection handling. It produces raw data. 

The raw data forms the input to a market data gateway, which is used to normalise data into a single schema. 

I don't think this additional abstraction is required in this project, as I don't intend to connect to many exchanges. A single program which can connect to a few exchanges, normalise the data and feed protobuf data into Kafka should be sufficient. The order book engine remains exchange agnostic. 

### Why Kafka — Tradeoffs

Kafka presents a persistent, replayable message broker. It should be representative of real infrastructure from an architectural point of view, although it does add significant latency when compared to industry approaches. e.g. in HFT, ring buffers/LMAX disruptor or similar implementations are often employed, using local shared memory to communicate between software components. This is highly optimised can be highly specialised and is very complex. 

I think that for the purposes of this program, having persistent data is very useful for analytics. I may decide to extend the messaging layer to a ring buffer if at some point I want to develop more for latency. 

## Protocol Buffers

### Protobuf

Serialisation format which converts an object into binary, for efficient communications and storage. 

Schema definitions are defined in .proto files and converted into classes in the required programming languages using protoc (protobuf compiler). This provides the involved software components with the correct way to construct, reconstruct and make use of the data. 

### Schema Evolution and Backwards Compatibility



## Order Book Construction

### Snapshots vs Diffs

### Synchronization Problem (REST + WebSocket)

### Binance lastUpdateId Sequencing

## Kafka

### Broker Architecture (KRaft mode)

### Topics and Partitions

### Message Persistence and Replay

### Where Data is Stored
