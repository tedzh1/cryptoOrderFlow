#include <csignal>
#include <string>
#include <vector>

#include <spdlog/spdlog.h>

#include "kafka_consumer/consumer.h"
#include "kafka_consumer/market_data_handler.h"
#include "marketdata/orderbook.pb.h"
#include "marketdata/trade.pb.h"

// Simple logging handler for Phase 2 verification.
// Phase 3 will replace this with the OrderBook engine.
class LoggingHandler : public consumer::MarketDataHandler {
public:
    void on_snapshot(const marketdata::OrderBookSnapshot& snapshot) override {
        spdlog::info("[Snapshot] {} | lastUpdateId={} | {} bids, {} asks | best bid={:.2f} best ask={:.2f}",
                     snapshot.symbol(),
                     snapshot.last_update_id(),
                     snapshot.bids_size(),
                     snapshot.asks_size(),
                     snapshot.bids_size() > 0 ? snapshot.bids(0).price() : 0.0,
                     snapshot.asks_size() > 0 ? snapshot.asks(0).price() : 0.0);
    }

    void on_delta(const marketdata::OrderBookDelta& delta) override {
        spdlog::info("[Delta] {} | U={} u={} | {} bids, {} asks",
                     delta.symbol(),
                     delta.first_update_id(),
                     delta.final_update_id(),
                     delta.bids_size(),
                     delta.asks_size());
    }

    void on_trade(const marketdata::Trade& trade) override {
        spdlog::info("[Trade] {} | price={:.2f} qty={} | {} | id={}",
                     trade.symbol(),
                     trade.price(),
                     trade.quantity(),
                     trade.is_buyer_maker() ? "buyer_maker" : "seller_maker",
                     trade.trade_id());
    }
};

consumer::KafkaConsumer* g_consumer = nullptr;

void signal_handler(int signal) {
    spdlog::info("Received signal {}, shutting down...", signal);
    if (g_consumer) {
        g_consumer->stop();
    }
}

int main() {
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%l] %v");

    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    const std::string brokers = "localhost:9092";
    const std::string group_id = "orderbook-consumer";
    const std::vector<std::string> topics = {
        "market-data.depth.btcusdt",
        "market-data.trades.btcusdt"
    };

    LoggingHandler handler;
    consumer::KafkaConsumer kafka_consumer(brokers, group_id, topics);
    kafka_consumer.set_handler(&handler);

    g_consumer = &kafka_consumer;

    spdlog::info("Starting consumer (brokers={}, group={})", brokers, group_id);
    kafka_consumer.run();

    return 0;
}
