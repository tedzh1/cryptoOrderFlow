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
#include "orderbook/metrics.h"
#include "marketdata/trade.pb.h"

// Wraps OrderBook + TradeMetrics and prints a depth view with analytics.
class OrderBookWithDisplay : public orderbook::OrderBook {
public:
    explicit OrderBookWithDisplay(int depth_levels)
        : depth_levels_(depth_levels), trade_metrics_(60000) {}  // 60s rolling window

    void on_delta(const marketdata::OrderBookDelta& delta) override {
        OrderBook::on_delta(delta);
        maybe_print();
    }

    void on_trade(const marketdata::Trade& trade) override {
        OrderBook::on_trade(trade);
        trade_metrics_.on_trade(trade);
        total_trades_++;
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
        std::cout << "\033[2J\033[H";

        // Header
        std::cout << std::fixed;
        std::cout << "  " << symbol() << "  |  Mid: " << std::setprecision(2)
                  << mid_price() << "  |  Spread: " << spread()
                  << "  |  Trades: " << total_trades_ << "\n";
        std::cout << std::string(62, '=') << "\n";

        // Depth view
        std::cout << "        BIDS                    |         ASKS\n";
        std::cout << "   Price       Qty              |    Price       Qty\n";
        std::cout << std::string(62, '-') << "\n";

        auto bid_it = bids().begin();
        auto ask_it = asks().begin();

        for (int i = 0; i < depth_levels_; ++i) {
            std::ostringstream line;

            if (bid_it != bids().end()) {
                line << std::fixed << std::setprecision(2) << std::setw(12) << bid_it->first
                     << "  " << std::setprecision(5) << std::setw(12) << bid_it->second;
                ++bid_it;
            } else {
                line << std::string(26, ' ');
            }

            line << "  |  ";

            if (ask_it != asks().end()) {
                line << std::fixed << std::setprecision(2) << std::setw(12) << ask_it->first
                     << "  " << std::setprecision(5) << std::setw(12) << ask_it->second;
                ++ask_it;
            }

            std::cout << line.str() << "\n";
        }

        std::cout << std::string(62, '-') << "\n";
        std::cout << "  Depth: " << bid_depth() << " bids / " << ask_depth() << " asks\n";

        // Metrics section
        std::cout << std::string(62, '=') << "\n";
        std::cout << "  METRICS (60s rolling window)\n";
        std::cout << std::string(62, '-') << "\n";

        double imbalance = orderbook::book_imbalance(*this, 10);
        double vwap = trade_metrics_.vwap();
        double flow = trade_metrics_.trade_flow_imbalance();
        auto [bid_depth_5bps, ask_depth_5bps] = orderbook::depth_at_bps(*this, 5.0);
        auto [bid_depth_10bps, ask_depth_10bps] = orderbook::depth_at_bps(*this, 10.0);

        std::cout << std::fixed;
        std::cout << "  Book Imbalance (top 10):  " << std::setprecision(4)
                  << std::setw(8) << imbalance << "  "
                  << imbalance_bar(imbalance) << "\n";
        std::cout << "  Trade Flow Imbalance:     " << std::setprecision(4)
                  << std::setw(8) << flow << "  "
                  << imbalance_bar(flow) << "\n";
        std::cout << "  VWAP (60s):               " << std::setprecision(2)
                  << std::setw(12) << vwap << "\n";
        std::cout << "  Depth  5bps from mid:     "
                  << std::setprecision(5) << bid_depth_5bps << " bid / "
                  << ask_depth_5bps << " ask\n";
        std::cout << "  Depth 10bps from mid:     "
                  << std::setprecision(5) << bid_depth_10bps << " bid / "
                  << ask_depth_10bps << " ask\n";
        std::cout << "  Trades in window:         " << trade_metrics_.trade_count() << "\n";

        std::cout << std::flush;
    }

    // Simple ASCII bar for [-1, 1] range imbalance values.
    static std::string imbalance_bar(double value) {
        const int half_width = 15;
        int pos = static_cast<int>(std::round(value * half_width));
        if (pos > half_width) pos = half_width;
        if (pos < -half_width) pos = -half_width;

        std::string bar(half_width * 2 + 1, ' ');
        bar[half_width] = '|';

        if (pos > 0) {
            for (int i = half_width + 1; i <= half_width + pos; ++i) bar[i] = '#';
        } else if (pos < 0) {
            for (int i = half_width + pos; i < half_width; ++i) bar[i] = '#';
        }

        return "[" + bar + "]";
    }

    std::chrono::steady_clock::time_point last_print_ = std::chrono::steady_clock::now();
    int64_t print_interval_ms_ = 500;
    uint64_t total_trades_ = 0;
    int depth_levels_;
    orderbook::TradeMetrics trade_metrics_;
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
    spdlog::set_level(spdlog::level::warn);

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
