#pragma once

#include <string>
#include <vector>
#include <atomic>

#include <cppkafka/consumer.h>
#include <cppkafka/configuration.h>

#include "market_data_handler.h"

namespace consumer {

class KafkaConsumer {
public:
    KafkaConsumer(const std::string& brokers,
                  const std::string& group_id,
                  const std::vector<std::string>& topics);

    void set_handler(MarketDataHandler* handler);
    void run();
    void stop();

private:
    void dispatch(const cppkafka::Message& msg);

    cppkafka::Consumer consumer_;
    MarketDataHandler* handler_ = nullptr;
    std::atomic<bool> running_{false};
};

}  // namespace consumer
