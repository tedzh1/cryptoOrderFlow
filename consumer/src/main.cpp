#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include <spdlog/spdlog.h>

#include "kafka_consumer/consumer.h"
#include "orderbook/order_book.h"
#include "marketdata/trade.pb.h"

// Wraps OrderBook and prints a depth view periodically.
class OrderBookWithDisplay : public orderbook::OrderBook {
public:
    explicit OrderBookWithDisplay(int depth_levels)
        : depth_levels_(depth_levels) {}

    void on_delta(const marketdata::OrderBookDelta& delta) override {
        OrderBook::on_delta(delta);
        maybe_print();
    }

    void on_trade(const marketdata::Trade& trade) override {
        OrderBook::on_trade(trade);
        trade_count_++;
    }

private:
    void maybe_print() {
        if (!has_snapshot()) return;

        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_print_).count();
        if (elapsed < print_interval_ms_) return;
        last_print_ = now;

        print_depth_view();
    }

    void print_depth_view() {
        // Clear screen (ANSI escape)
        std::cout << "\033[2J\033[H";

        auto [bid_price, bid_qty] = best_bid();
        auto [ask_price, ask_qty] = best_ask();

        std::cout << "  " << symbol() << "  |  Mid: " << std::fixed << std::setprecision(2)
                  << mid_price() << "  |  Spread: " << spread()
                  << "  |  Trades: " << trade_count_ << "\n";
        std::cout << std::string(62, '-') << "\n";
        std::cout << "        BIDS                    |         ASKS\n";
        std::cout << "   Price       Qty              |    Price       Qty\n";
        std::cout << std::string(62, '-') << "\n";

        // Collect top N levels from each side
        auto bid_it = bids().begin();
        auto ask_it = asks().begin();

        for (int i = 0; i < depth_levels_; ++i) {
            std::ostringstream line;

            // Bid side
            if (bid_it != bids().end()) {
                line << std::fixed << std::setprecision(2) << std::setw(12) << bid_it->first
                     << "  " << std::setprecision(5) << std::setw(12) << bid_it->second;
                ++bid_it;
            } else {
                line << std::string(26, ' ');
            }

            line << "  |  ";

            // Ask side
            if (ask_it != asks().end()) {
                line << std::fixed << std::setprecision(2) << std::setw(12) << ask_it->first
                     << "  " << std::setprecision(5) << std::setw(12) << ask_it->second;
                ++ask_it;
            }

            std::cout << line.str() << "\n";
        }

        std::cout << std::string(62, '-') << "\n";
        std::cout << "  Depth: " << bid_depth() << " bids / " << ask_depth() << " asks\n";
        std::cout << std::flush;
    }

    std::chrono::steady_clock::time_point last_print_ = std::chrono::steady_clock::now();
    int64_t print_interval_ms_ = 500;
    uint64_t trade_count_ = 0;
    int depth_levels_;
};

consumer::KafkaConsumer* g_consumer = nullptr;

void signal_handler(int signal) {
    spdlog::info("Received signal {}, shutting down...", signal);
    if (g_consumer) {
        g_consumer->stop();
    }
}

int main(int argc, char* argv[]) {
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%l] %v");
    spdlog::set_level(spdlog::level::warn);  // Suppress info logs — depth view is the primary output

    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    int depth_levels = 10;
    if (argc > 1) {
        depth_levels = std::atoi(argv[1]);
        if (depth_levels <= 0) depth_levels = 10;
    }

    const std::string brokers = "localhost:9092";
    const std::string group_id = "orderbook-consumer";
    const std::vector<std::string> topics = {
        "market-data.depth.btcusdt",
        "market-data.trades.btcusdt"
    };

    OrderBookWithDisplay book(depth_levels);
    consumer::KafkaConsumer kafka_consumer(brokers, group_id, topics);
    kafka_consumer.set_handler(&book);

    g_consumer = &kafka_consumer;

    kafka_consumer.run();

    return 0;
}
