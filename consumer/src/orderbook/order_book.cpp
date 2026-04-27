#include "order_book.h"

#include <limits>
#include <spdlog/spdlog.h>

namespace orderbook {

void OrderBook::on_snapshot(const marketdata::OrderBookSnapshot& snapshot) {
    bids_.clear();
    asks_.clear();

    symbol_ = snapshot.symbol();
    last_update_id_ = snapshot.last_update_id();

    for (const auto& level : snapshot.bids()) {
        bids_[level.price()] = level.quantity();
    }
    for (const auto& level : snapshot.asks()) {
        asks_[level.price()] = level.quantity();
    }

    has_snapshot_ = true;

    spdlog::info("[OrderBook] Snapshot applied for {} | lastUpdateId={} | {} bids, {} asks | spread={:.2f}",
                 symbol_, last_update_id_, bids_.size(), asks_.size(), spread());
}

void OrderBook::on_delta(const marketdata::OrderBookDelta& delta) {
    if (!has_snapshot_) {
        spdlog::debug("[OrderBook] Ignoring delta before snapshot");
        return;
    }

    apply_levels(bids_, delta.bids());
    apply_levels(asks_, delta.asks());
    last_update_id_ = delta.final_update_id();
}

void OrderBook::on_trade(const marketdata::Trade& /*trade*/) {
    // Order book state is maintained via depth stream only.
    // Trades are passed through for use by the analysis layer (Phase 4).
}

void OrderBook::apply_levels(std::map<double, double, std::greater<>>& side,
                             const google::protobuf::RepeatedPtrField<marketdata::PriceLevel>& levels) {
    for (const auto& level : levels) {
        if (level.quantity() == 0.0) {
            side.erase(level.price());
        } else {
            side[level.price()] = level.quantity();
        }
    }
}

void OrderBook::apply_levels(std::map<double, double>& side,
                             const google::protobuf::RepeatedPtrField<marketdata::PriceLevel>& levels) {
    for (const auto& level : levels) {
        if (level.quantity() == 0.0) {
            side.erase(level.price());
        } else {
            side[level.price()] = level.quantity();
        }
    }
}

std::pair<double, double> OrderBook::best_bid() const {
    if (bids_.empty()) return {0.0, 0.0};
    return {bids_.begin()->first, bids_.begin()->second};
}

std::pair<double, double> OrderBook::best_ask() const {
    if (asks_.empty()) return {0.0, 0.0};
    return {asks_.begin()->first, asks_.begin()->second};
}

double OrderBook::spread() const {
    if (bids_.empty() || asks_.empty()) return std::numeric_limits<double>::quiet_NaN();
    return best_ask().first - best_bid().first;
}

double OrderBook::mid_price() const {
    if (bids_.empty() || asks_.empty()) return std::numeric_limits<double>::quiet_NaN();
    return (best_bid().first + best_ask().first) / 2.0;
}

}  // namespace orderbook
