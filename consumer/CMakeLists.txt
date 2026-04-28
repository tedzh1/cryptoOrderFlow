cmake_minimum_required(VERSION 3.20)
project(orderbook-consumer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find vcpkg-installed packages
find_package(CppKafka REQUIRED)
find_package(Protobuf REQUIRED)
find_package(spdlog REQUIRED)

# Protobuf generated sources
set(PROTO_GENERATED_DIR ${CMAKE_SOURCE_DIR}/generated/marketdata)
set(PROTO_SOURCES
    ${PROTO_GENERATED_DIR}/common.pb.cc
    ${PROTO_GENERATED_DIR}/orderbook.pb.cc
    ${PROTO_GENERATED_DIR}/trade.pb.cc
)
set(PROTO_HEADERS
    ${PROTO_GENERATED_DIR}/common.pb.h
    ${PROTO_GENERATED_DIR}/orderbook.pb.h
    ${PROTO_GENERATED_DIR}/trade.pb.h
)

# Consumer library (shared between main and tests)
add_library(consumer_lib STATIC
    src/kafka_consumer/consumer.cpp
    src/orderbook/order_book.cpp
    ${PROTO_SOURCES}
)
target_include_directories(consumer_lib PUBLIC
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/generated
)
target_link_libraries(consumer_lib PUBLIC
    CppKafka::cppkafka
    protobuf::libprotobuf
    spdlog::spdlog
)

# Main executable
add_executable(consumer src/main.cpp)
target_link_libraries(consumer PRIVATE consumer_lib)

# Tests
find_package(GTest REQUIRED)
enable_testing()
add_executable(consumer_tests
    tests/test_consumer.cpp
    tests/test_order_book.cpp
    tests/test_metrics.cpp
)
target_link_libraries(consumer_tests PRIVATE
    consumer_lib
    GTest::gtest_main
)
add_test(NAME consumer_tests COMMAND consumer_tests)
