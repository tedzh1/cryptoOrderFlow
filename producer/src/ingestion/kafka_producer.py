import logging

from confluent_kafka import Producer

from .config import KAFKA_BOOTSTRAP_SERVERS

logger = logging.getLogger(__name__)


class MarketDataProducer:
    """Wraps confluent_kafka.Producer to publish serialized Protobuf messages."""

    def __init__(self):
        self._producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "linger.ms": 5,
            "batch.num.messages": 100,
        })
        logger.info("Kafka producer initialized (brokers: %s)", KAFKA_BOOTSTRAP_SERVERS)

    def produce(self, topic: str, msg_type: str, payload: bytes):
        """Publish a serialized protobuf message to a Kafka topic.

        Args:
            topic: Kafka topic name (e.g. "market-data.depth.btcusdt").
            msg_type: Protobuf message type name used as a Kafka header
                      so the consumer knows which message to deserialize
                      (e.g. "OrderBookSnapshot", "OrderBookDelta", "Trade").
            payload: Serialized protobuf bytes.
        """
        self._producer.produce(
            topic=topic,
            value=payload,
            headers={"msg_type": msg_type},
            callback=self._delivery_callback,
        )
        self._producer.poll(0)

    def flush(self, timeout=5):
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            logger.warning("%d messages still in queue after flush", remaining)

    @staticmethod
    def _delivery_callback(err, msg):
        if err is not None:
            logger.error("Delivery failed for %s: %s", msg.topic(), err)
