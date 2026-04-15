#pragma once

#include "marketdata/orderbook.pb.h"
#include "marketdata/trade.pb.h"

namespace consumer {

class MarketDataHandler {
public:
    virtual ~MarketDataHandler() = default;

    virtual void on_snapshot(const marketdata::OrderBookSnapshot& snapshot) = 0;
    virtual void on_delta(const marketdata::OrderBookDelta& delta) = 0;
    virtual void on_trade(const marketdata::Trade& trade) = 0;
};

}  // namespace consumer
