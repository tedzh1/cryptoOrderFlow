#include <gtest/gtest.h>
#include <cmath>

#include "orderbook/order_book.h"
#include "orderbook/metrics.h"
#include "marketdata/orderbook.pb.h"
#include "marketdata/trade.pb.h"
#include "marketdata/common.pb.h"

class MetricsTest : public ::testing::Test {
protected:
    orderbook::OrderBook book;

    void apply_snapshot(
        std::vector<std::pair<double, double>> bids,
        std::vector<std::pair<double, double>> asks)
    {
        marketdata::OrderBookSnapshot snap;
        snap.set_exchange(marketdata::EXCHANGE_BINANCE);
        snap.set_symbol("btcusdt");
        snap.set_last_update_id(100);
        snap.set_event_time_ms(1700000000000);
        for (auto& [p, q] : bids) {
            auto* l = snap.add_bids();
            l->set_price(p);
            l->set_quantity(q);
        }
        for (auto& [p, q] : asks) {
            auto* l = snap.add_asks();
            l->set_price(p);
            l->set_quantity(q);
        }
        book.on_snapshot(snap);
    }

    marketdata::Trade make_trade(double price, double qty, bool buyer_maker, int64_t ts) {
        marketdata::Trade t;
        t.set_exchange(marketdata::EXCHANGE_BINANCE);
        t.set_symbol("btcusdt");
        t.set_price(price);
        t.set_quantity(qty);
        t.set_is_buyer_maker(buyer_maker);
        t.set_event_time_ms(ts);
        t.set_trade_id(0);
        return t;
    }
};

// --- Book Imbalance ---

TEST_F(MetricsTest, SymmetricBookImbalanceIsZero) {
    apply_snapshot(
        {{70000.0, 1.0}, {69999.0, 1.0}},
        {{70001.0, 1.0}, {70002.0, 1.0}});

    EXPECT_NEAR(orderbook::book_imbalance(book, 2), 0.0, 1e-9);
}

TEST_F(MetricsTest, BidHeavyImbalancePositive) {
    apply_snapshot(
        {{70000.0, 5.0}, {69999.0, 5.0}},
        {{70001.0, 1.0}, {70002.0, 1.0}});

    double imb = orderbook::book_imbalance(book, 2);
    EXPECT_GT(imb, 0.0);
    // (10 - 2) / (10 + 2) = 8/12 = 0.6667
    EXPECT_NEAR(imb, 0.6667, 0.001);
}

TEST_F(MetricsTest, AskHeavyImbalanceNegative) {
    apply_snapshot(
        {{70000.0, 1.0}},
        {{70001.0, 5.0}});

    double imb = orderbook::book_imbalance(book, 1);
    EXPECT_LT(imb, 0.0);
    // (1 - 5) / (1 + 5) = -4/6 = -0.6667
    EXPECT_NEAR(imb, -0.6667, 0.001);
}

TEST_F(MetricsTest, ImbalanceTopNLimitsLevels) {
    apply_snapshot(
        {{70000.0, 1.0}, {69999.0, 100.0}},  // second level is huge
        {{70001.0, 1.0}, {70002.0, 100.0}});

    // top 1: symmetric
    EXPECT_NEAR(orderbook::book_imbalance(book, 1), 0.0, 1e-9);
    // top 2: still symmetric
    EXPECT_NEAR(orderbook::book_imbalance(book, 2), 0.0, 1e-9);
}

// --- Depth at BPS ---

TEST_F(MetricsTest, DepthAtBps) {
    // mid = 70000.5, 5bps = 70000.5 * 5/10000 = 35.00025
    apply_snapshot(
        {{70000.0, 1.0}, {69990.0, 2.0}, {69950.0, 3.0}},
        {{70001.0, 1.5}, {70010.0, 2.5}, {70050.0, 3.5}});

    auto [bid_vol, ask_vol] = orderbook::depth_at_bps(book, 5.0);
    // Within 35bps of mid: bids at 70000 and 69990 are within range, 69950 is not
    EXPECT_GT(bid_vol, 0.0);
    EXPECT_GT(ask_vol, 0.0);
}

TEST_F(MetricsTest, DepthAtBpsNarrow) {
    // mid = 70000.5, 1bps = 7.00005
    apply_snapshot(
        {{70000.0, 1.0}, {69990.0, 2.0}},
        {{70001.0, 1.5}, {70010.0, 2.5}});

    auto [bid_vol, ask_vol] = orderbook::depth_at_bps(book, 1.0);
    // Only the top level on each side should be within 1bps
    EXPECT_DOUBLE_EQ(bid_vol, 1.0);
    EXPECT_DOUBLE_EQ(ask_vol, 1.5);
}

// --- VWAP ---

TEST_F(MetricsTest, VwapCalculation) {
    orderbook::TradeMetrics metrics(60000);

    // Trade 1: 2.0 @ 70000
    // Trade 2: 3.0 @ 70010
    // VWAP = (2*70000 + 3*70010) / (2+3) = (140000 + 210030) / 5 = 350030/5 = 70006
    metrics.on_trade(make_trade(70000.0, 2.0, false, 1000));
    metrics.on_trade(make_trade(70010.0, 3.0, true, 2000));

    EXPECT_NEAR(metrics.vwap(), 70006.0, 0.01);
}

TEST_F(MetricsTest, VwapEmptyIsZero) {
    orderbook::TradeMetrics metrics(60000);
    EXPECT_DOUBLE_EQ(metrics.vwap(), 0.0);
}

// --- Trade Flow Imbalance ---

TEST_F(MetricsTest, TradeFlowAllBuys) {
    orderbook::TradeMetrics metrics(60000);

    // buyer_maker=false means taker was buyer (buy pressure)
    metrics.on_trade(make_trade(70000.0, 1.0, false, 1000));
    metrics.on_trade(make_trade(70000.0, 1.0, false, 2000));

    EXPECT_DOUBLE_EQ(metrics.trade_flow_imbalance(), 1.0);
}

TEST_F(MetricsTest, TradeFlowAllSells) {
    orderbook::TradeMetrics metrics(60000);

    // buyer_maker=true means taker was seller (sell pressure)
    metrics.on_trade(make_trade(70000.0, 1.0, true, 1000));
    metrics.on_trade(make_trade(70000.0, 1.0, true, 2000));

    EXPECT_DOUBLE_EQ(metrics.trade_flow_imbalance(), -1.0);
}

TEST_F(MetricsTest, TradeFlowBalanced) {
    orderbook::TradeMetrics metrics(60000);

    metrics.on_trade(make_trade(70000.0, 1.0, false, 1000));
    metrics.on_trade(make_trade(70000.0, 1.0, true, 2000));

    EXPECT_NEAR(metrics.trade_flow_imbalance(), 0.0, 1e-9);
}

// --- Rolling Window Eviction ---

TEST_F(MetricsTest, RollingWindowEvictsOldTrades) {
    orderbook::TradeMetrics metrics(5000);  // 5 second window

    metrics.on_trade(make_trade(70000.0, 1.0, false, 1000));   // t=1s
    metrics.on_trade(make_trade(70010.0, 1.0, true, 3000));    // t=3s

    EXPECT_EQ(metrics.trade_count(), 2);

    // t=7s: first trade should be evicted (older than 5s window)
    metrics.on_trade(make_trade(70020.0, 1.0, false, 7000));

    EXPECT_EQ(metrics.trade_count(), 2);  // only t=3s and t=7s remain
}
