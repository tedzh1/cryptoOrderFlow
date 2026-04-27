#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <functional>
#include <utility>

#include "marketdata/orderbook.pb.h"
#include "kafka_consumer/market_data_handler.h"

namespace orderbook {

class OrderBook : public consumer::MarketDataHandler {
public:
    // Queries
    std::pair<double, double> best_bid() const;  // {price, quantity}
    std::pair<double, double> best_ask() const;
    double spread() const;
    double mid_price() const;

    int64_t last_update_id() const { return last_update_id_; }
    const std::string& symbol() const { return symbol_; }
    bool has_snapshot() const { return has_snapshot_; }

    size_t bid_depth() const { return bids_.size(); }
    size_t ask_depth() const { return asks_.size(); }

    // Iterate over price levels (for metrics, display, etc.)
    const std::map<double, double, std::greater<>>& bids() const { return bids_; }
    const std::map<double, double>& asks() const { return asks_; }

    // MarketDataHandler interface
    void on_snapshot(const marketdata::OrderBookSnapshot& snapshot) override;
    void on_delta(const marketdata::OrderBookDelta& delta) override;
    void on_trade(const marketdata::Trade& trade) override;

private:
    void apply_levels(std::map<double, double, std::greater<>>& side,
                      const google::protobuf::RepeatedPtrField<marketdata::PriceLevel>& levels);
    void apply_levels(std::map<double, double>& side,
                      const google::protobuf::RepeatedPtrField<marketdata::PriceLevel>& levels);

    std::map<double, double, std::greater<>> bids_;  // descending by price
    std::map<double, double> asks_;                    // ascending by price
    int64_t last_update_id_ = 0;
    std::string symbol_;
    bool has_snapshot_ = false;
};

}  // namespace orderbook
