#pragma once

#include <cmath>
#include <cstdint>
#include <deque>
#include <utility>

#include "order_book.h"
#include "marketdata/trade.pb.h"

namespace orderbook {

// Book imbalance: (bid_volume - ask_volume) / (bid_volume + ask_volume)
// for the top N price levels. Returns [-1, 1].
// Positive = more bid pressure, negative = more ask pressure.
inline double book_imbalance(const OrderBook& book, int top_n) {
    double bid_vol = 0.0;
    double ask_vol = 0.0;
    int count = 0;

    for (const auto& [price, qty] : book.bids()) {
        bid_vol += qty;
        if (++count >= top_n) break;
    }

    count = 0;
    for (const auto& [price, qty] : book.asks()) {
        ask_vol += qty;
        if (++count >= top_n) break;
    }

    double total = bid_vol + ask_vol;
    if (total == 0.0) return 0.0;
    return (bid_vol - ask_vol) / total;
}

// Total volume within N basis points of mid-price on each side.
// Returns {bid_volume, ask_volume}.
inline std::pair<double, double> depth_at_bps(const OrderBook& book, double bps) {
    double mid = book.mid_price();
    if (std::isnan(mid)) return {0.0, 0.0};

    double threshold = mid * bps / 10000.0;

    double bid_vol = 0.0;
    for (const auto& [price, qty] : book.bids()) {
        if (mid - price > threshold) break;
        bid_vol += qty;
    }

    double ask_vol = 0.0;
    for (const auto& [price, qty] : book.asks()) {
        if (price - mid > threshold) break;
        ask_vol += qty;
    }

    return {bid_vol, ask_vol};
}

// Rolling window for trade-based metrics (VWAP, trade flow imbalance).
class TradeMetrics {
public:
    explicit TradeMetrics(int64_t window_ms) : window_ms_(window_ms) {}

    void on_trade(const marketdata::Trade& trade) {
        int64_t ts = trade.event_time_ms();
        double price = trade.price();
        double qty = trade.quantity();
        bool buyer_maker = trade.is_buyer_maker();

        trades_.push_back({ts, price, qty, buyer_maker});
        evict(ts);
    }

    // Volume-Weighted Average Price over the rolling window.
    double vwap() const {
        double sum_pv = 0.0;
        double sum_v = 0.0;
        for (const auto& t : trades_) {
            sum_pv += t.price * t.quantity;
            sum_v += t.quantity;
        }
        if (sum_v == 0.0) return 0.0;
        return sum_pv / sum_v;
    }

    // Trade flow imbalance: (buy_volume - sell_volume) / total_volume.
    // "buy" = taker is buyer (seller is maker, is_buyer_maker = true means
    // the maker is the buyer, so the taker is the seller — selling pressure).
    // Convention: is_buyer_maker=false means buyer was the aggressor (buy pressure).
    double trade_flow_imbalance() const {
        double buy_vol = 0.0;
        double sell_vol = 0.0;
        for (const auto& t : trades_) {
            if (t.buyer_maker) {
                sell_vol += t.quantity;  // taker sold into the bid
            } else {
                buy_vol += t.quantity;   // taker bought from the ask
            }
        }
        double total = buy_vol + sell_vol;
        if (total == 0.0) return 0.0;
        return (buy_vol - sell_vol) / total;
    }

    size_t trade_count() const { return trades_.size(); }

private:
    struct TradeRecord {
        int64_t timestamp_ms;
        double price;
        double quantity;
        bool buyer_maker;
    };

    void evict(int64_t now) {
        int64_t cutoff = now - window_ms_;
        while (!trades_.empty() && trades_.front().timestamp_ms < cutoff) {
            trades_.pop_front();
        }
    }

    std::deque<TradeRecord> trades_;
    int64_t window_ms_;
};

}  // namespace orderbook
