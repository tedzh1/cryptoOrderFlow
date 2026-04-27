#include <gtest/gtest.h>
#include <cmath>

#include "orderbook/order_book.h"
#include "marketdata/orderbook.pb.h"
#include "marketdata/common.pb.h"

class OrderBookTest : public ::testing::Test {
protected:
    orderbook::OrderBook book;

    marketdata::OrderBookSnapshot make_snapshot(
        int64_t last_update_id,
        std::vector<std::pair<double, double>> bids,
        std::vector<std::pair<double, double>> asks)
    {
        marketdata::OrderBookSnapshot snap;
        snap.set_exchange(marketdata::EXCHANGE_BINANCE);
        snap.set_symbol("btcusdt");
        snap.set_last_update_id(last_update_id);
        snap.set_event_time_ms(1700000000000);
        for (auto& [price, qty] : bids) {
            auto* level = snap.add_bids();
            level->set_price(price);
            level->set_quantity(qty);
        }
        for (auto& [price, qty] : asks) {
            auto* level = snap.add_asks();
            level->set_price(price);
            level->set_quantity(qty);
        }
        return snap;
    }

    marketdata::OrderBookDelta make_delta(
        int64_t first_id, int64_t final_id,
        std::vector<std::pair<double, double>> bids,
        std::vector<std::pair<double, double>> asks)
    {
        marketdata::OrderBookDelta delta;
        delta.set_exchange(marketdata::EXCHANGE_BINANCE);
        delta.set_symbol("btcusdt");
        delta.set_first_update_id(first_id);
        delta.set_final_update_id(final_id);
        delta.set_event_time_ms(1700000000100);
        for (auto& [price, qty] : bids) {
            auto* level = delta.add_bids();
            level->set_price(price);
            level->set_quantity(qty);
        }
        for (auto& [price, qty] : asks) {
            auto* level = delta.add_asks();
            level->set_price(price);
            level->set_quantity(qty);
        }
        return delta;
    }
};

TEST_F(OrderBookTest, SnapshotApplied) {
    auto snap = make_snapshot(100,
        {{70000.0, 1.0}, {69999.0, 2.0}, {69998.0, 3.0}},
        {{70001.0, 1.5}, {70002.0, 2.5}});

    book.on_snapshot(snap);

    EXPECT_TRUE(book.has_snapshot());
    EXPECT_EQ(book.last_update_id(), 100);
    EXPECT_EQ(book.bid_depth(), 3);
    EXPECT_EQ(book.ask_depth(), 2);
    EXPECT_DOUBLE_EQ(book.best_bid().first, 70000.0);
    EXPECT_DOUBLE_EQ(book.best_bid().second, 1.0);
    EXPECT_DOUBLE_EQ(book.best_ask().first, 70001.0);
    EXPECT_DOUBLE_EQ(book.best_ask().second, 1.5);
}

TEST_F(OrderBookTest, SpreadAndMidPrice) {
    auto snap = make_snapshot(100,
        {{70000.0, 1.0}},
        {{70002.0, 1.0}});

    book.on_snapshot(snap);

    EXPECT_DOUBLE_EQ(book.spread(), 2.0);
    EXPECT_DOUBLE_EQ(book.mid_price(), 70001.0);
}

TEST_F(OrderBookTest, DeltaUpdatesQuantity) {
    auto snap = make_snapshot(100,
        {{70000.0, 1.0}},
        {{70001.0, 1.5}});
    book.on_snapshot(snap);

    // Update bid quantity at existing price
    auto delta = make_delta(101, 102,
        {{70000.0, 3.0}},
        {});
    book.on_delta(delta);

    EXPECT_DOUBLE_EQ(book.best_bid().second, 3.0);
    EXPECT_EQ(book.last_update_id(), 102);
}

TEST_F(OrderBookTest, DeltaAddsNewLevel) {
    auto snap = make_snapshot(100,
        {{70000.0, 1.0}},
        {{70001.0, 1.5}});
    book.on_snapshot(snap);

    // Add a better bid
    auto delta = make_delta(101, 102,
        {{70000.50, 2.0}},
        {});
    book.on_delta(delta);

    EXPECT_EQ(book.bid_depth(), 2);
    EXPECT_DOUBLE_EQ(book.best_bid().first, 70000.50);
    EXPECT_DOUBLE_EQ(book.best_bid().second, 2.0);
}

TEST_F(OrderBookTest, DeltaRemovesLevel) {
    auto snap = make_snapshot(100,
        {{70000.0, 1.0}, {69999.0, 2.0}},
        {{70001.0, 1.5}});
    book.on_snapshot(snap);

    // Remove the best bid (quantity = 0)
    auto delta = make_delta(101, 102,
        {{70000.0, 0.0}},
        {});
    book.on_delta(delta);

    EXPECT_EQ(book.bid_depth(), 1);
    EXPECT_DOUBLE_EQ(book.best_bid().first, 69999.0);
}

TEST_F(OrderBookTest, DeltaIgnoredBeforeSnapshot) {
    auto delta = make_delta(101, 102,
        {{70000.0, 1.0}},
        {});
    book.on_delta(delta);

    EXPECT_FALSE(book.has_snapshot());
    EXPECT_EQ(book.bid_depth(), 0);
}

TEST_F(OrderBookTest, SnapshotResetsBook) {
    auto snap1 = make_snapshot(100,
        {{70000.0, 1.0}, {69999.0, 2.0}},
        {{70001.0, 1.5}});
    book.on_snapshot(snap1);
    EXPECT_EQ(book.bid_depth(), 2);

    // New snapshot with different levels
    auto snap2 = make_snapshot(200,
        {{71000.0, 5.0}},
        {{71001.0, 3.0}});
    book.on_snapshot(snap2);

    EXPECT_EQ(book.bid_depth(), 1);
    EXPECT_EQ(book.last_update_id(), 200);
    EXPECT_DOUBLE_EQ(book.best_bid().first, 71000.0);
}

TEST_F(OrderBookTest, EmptyBookSpreadIsNaN) {
    EXPECT_TRUE(std::isnan(book.spread()));
    EXPECT_TRUE(std::isnan(book.mid_price()));
}

TEST_F(OrderBookTest, EmptyBookBestBidAskZero) {
    EXPECT_DOUBLE_EQ(book.best_bid().first, 0.0);
    EXPECT_DOUBLE_EQ(book.best_ask().first, 0.0);
}
