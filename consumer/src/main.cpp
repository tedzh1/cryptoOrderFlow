#include <chrono>
#include <csignal>
#include <cstdint>
#include <string>
#include <vector>

#include <spdlog/spdlog.h>

#include "kafka_consumer/consumer.h"
#include "orderbook/order_book.h"
#include "marketdata/trade.pb.h"

// Wraps OrderBook and prints a dashboard line periodically.
class OrderBookWithDisplay : public orderbook::OrderBook {
public:
    void on_delta(const marketdata::OrderBookDelta& delta) override {
        OrderBook::on_delta(delta);
        maybe_print_dashboard();
    }

    void on_trade(const marketdata::Trade& trade) override {
        OrderBook::on_trade(trade);
        trade_count_++;
    }

private:
    void maybe_print_dashboard() {
        if (!has_snapshot()) return;

        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_print_).count();

        if (elapsed < print_interval_ms_) return;
        last_print_ = now;

        auto [bid_price, bid_qty] = best_bid();
        auto [ask_price, ask_qty] = best_ask();

        spdlog::info("{} | Bid: {:.2f} ({:.5f}) | Ask: {:.2f} ({:.5f}) | Spread: {:.2f} | Mid: {:.2f} | Depths: {}/{} | Trades: {}",
                     symbol(),
                     bid_price, bid_qty,
                     ask_price, ask_qty,
                     spread(),
                     mid_price(),
                     bid_depth(), ask_depth(),
                     trade_count_);
    }

    std::chrono::steady_clock::time_point last_print_ = std::chrono::steady_clock::now();
    int64_t print_interval_ms_ = 500;
    uint64_t trade_count_ = 0;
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

    OrderBookWithDisplay book;
    consumer::KafkaConsumer kafka_consumer(brokers, group_id, topics);
    kafka_consumer.set_handler(&book);

    g_consumer = &kafka_consumer;

    spdlog::info("Starting consumer (brokers={}, group={})", brokers, group_id);
    kafka_consumer.run();

    return 0;
}
