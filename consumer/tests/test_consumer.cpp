#include <gtest/gtest.h>

#include "marketdata/orderbook.pb.h"
#include "marketdata/trade.pb.h"
#include "marketdata/common.pb.h"

TEST(ProtobufTest, SerializeDeserializeSnapshot) {
    // Build a snapshot
    marketdata::OrderBookSnapshot snapshot;
    snapshot.set_exchange(marketdata::EXCHANGE_BINANCE);
    snapshot.set_symbol("btcusdt");
    snapshot.set_last_update_id(12345);
    snapshot.set_event_time_ms(1700000000000);

    auto* bid = snapshot.add_bids();
    bid->set_price(70000.50);
    bid->set_quantity(1.5);

    auto* ask = snapshot.add_asks();
    ask->set_price(70001.00);
    ask->set_quantity(2.0);

    // Serialize
    std::string bytes = snapshot.SerializeAsString();
    ASSERT_FALSE(bytes.empty());

    // Deserialize
    marketdata::OrderBookSnapshot parsed;
    ASSERT_TRUE(parsed.ParseFromString(bytes));

    EXPECT_EQ(parsed.exchange(), marketdata::EXCHANGE_BINANCE);
    EXPECT_EQ(parsed.symbol(), "btcusdt");
    EXPECT_EQ(parsed.last_update_id(), 12345);
    EXPECT_EQ(parsed.bids_size(), 1);
    EXPECT_DOUBLE_EQ(parsed.bids(0).price(), 70000.50);
    EXPECT_DOUBLE_EQ(parsed.bids(0).quantity(), 1.5);
    EXPECT_EQ(parsed.asks_size(), 1);
    EXPECT_DOUBLE_EQ(parsed.asks(0).price(), 70001.00);
}

TEST(ProtobufTest, SerializeDeserializeDelta) {
    marketdata::OrderBookDelta delta;
    delta.set_exchange(marketdata::EXCHANGE_BINANCE);
    delta.set_symbol("btcusdt");
    delta.set_first_update_id(100);
    delta.set_final_update_id(105);

    auto* bid = delta.add_bids();
    bid->set_price(70000.00);
    bid->set_quantity(0.0);  // removal

    std::string bytes = delta.SerializeAsString();
    marketdata::OrderBookDelta parsed;
    ASSERT_TRUE(parsed.ParseFromString(bytes));

    EXPECT_EQ(parsed.first_update_id(), 100);
    EXPECT_EQ(parsed.final_update_id(), 105);
    EXPECT_EQ(parsed.bids_size(), 1);
    EXPECT_DOUBLE_EQ(parsed.bids(0).quantity(), 0.0);
}

TEST(ProtobufTest, SerializeDeserializeTrade) {
    marketdata::Trade trade;
    trade.set_exchange(marketdata::EXCHANGE_BINANCE);
    trade.set_symbol("btcusdt");
    trade.set_trade_id(999);
    trade.set_price(70000.25);
    trade.set_quantity(0.1);
    trade.set_event_time_ms(1700000000000);
    trade.set_is_buyer_maker(true);

    std::string bytes = trade.SerializeAsString();
    marketdata::Trade parsed;
    ASSERT_TRUE(parsed.ParseFromString(bytes));

    EXPECT_EQ(parsed.trade_id(), 999);
    EXPECT_DOUBLE_EQ(parsed.price(), 70000.25);
    EXPECT_TRUE(parsed.is_buyer_maker());
}
