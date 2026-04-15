#include "consumer.h"

#include <spdlog/spdlog.h>

#include "marketdata/orderbook.pb.h"
#include "marketdata/trade.pb.h"

namespace consumer {

KafkaConsumer::KafkaConsumer(const std::string& brokers,
                             const std::string& group_id,
                             const std::vector<std::string>& topics)
    : consumer_(cppkafka::Configuration{
          {"metadata.broker.list", brokers},
          {"group.id", group_id},
          {"auto.offset.reset", "earliest"},
          {"enable.auto.commit", true}
      })
{
    consumer_.subscribe(topics);
    spdlog::info("Kafka consumer subscribed to {} topic(s)", topics.size());
}

void KafkaConsumer::set_handler(MarketDataHandler* handler) {
    handler_ = handler;
}

void KafkaConsumer::run() {
    if (!handler_) {
        spdlog::error("No handler set — call set_handler() before run()");
        return;
    }

    running_ = true;
    spdlog::info("Consumer polling started");

    while (running_) {
        auto msg = consumer_.poll(std::chrono::milliseconds(100));
        if (!msg) continue;
        if (msg.get_error()) {
            if (!msg.is_eof()) {
                spdlog::error("Consumer error: {}", msg.get_error().to_string());
            }
            continue;
        }
        dispatch(msg);
    }

    spdlog::info("Consumer polling stopped");
}

void KafkaConsumer::stop() {
    running_ = false;
}

void KafkaConsumer::dispatch(const cppkafka::Message& msg) {
    // Read msg_type header
    std::string msg_type;
    auto header_list = msg.get_header_list();
    for (const auto& header : header_list) {
        if (header.get_name() == "msg_type") {
            const auto& value = header.get_value();
            msg_type.assign(
                reinterpret_cast<const char*>(value.get_data()),
                value.get_size()
            );
            break;
        }
    }

    if (msg_type.empty()) {
        spdlog::warn("Message at offset {} has no msg_type header, skipping",
                      msg.get_offset());
        return;
    }

    const auto& payload = msg.get_payload();
    const std::string data(
        reinterpret_cast<const char*>(payload.get_data()),
        payload.get_size()
    );

    if (msg_type == "OrderBookSnapshot") {
        marketdata::OrderBookSnapshot snapshot;
        if (snapshot.ParseFromString(data)) {
            handler_->on_snapshot(snapshot);
        } else {
            spdlog::error("Failed to parse OrderBookSnapshot at offset {}", msg.get_offset());
        }
    } else if (msg_type == "OrderBookDelta") {
        marketdata::OrderBookDelta delta;
        if (delta.ParseFromString(data)) {
            handler_->on_delta(delta);
        } else {
            spdlog::error("Failed to parse OrderBookDelta at offset {}", msg.get_offset());
        }
    } else if (msg_type == "Trade") {
        marketdata::Trade trade;
        if (trade.ParseFromString(data)) {
            handler_->on_trade(trade);
        } else {
            spdlog::error("Failed to parse Trade at offset {}", msg.get_offset());
        }
    } else {
        spdlog::warn("Unknown msg_type '{}' at offset {}", msg_type, msg.get_offset());
    }
}

}  // namespace consumer
