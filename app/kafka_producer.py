import json
import logging
from kafka import KafkaProducer
from app.config import settings

logger = logging.getLogger(__name__)
_producer = None


def get_producer():
    global _producer
    if _producer is None:
        try:
            _producer = KafkaProducer(
                bootstrap_servers=settings.kafka_bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                request_timeout_ms=3000,
                retries=1,
            )
        except Exception as e:
            logger.warning(f"Kafka unavailable: {e}")
    return _producer


def publish(topic: str, message: dict, key: str = None):
    producer = get_producer()
    if producer:
        try:
            producer.send(topic, value=message, key=key)
            producer.flush(timeout=2)
        except Exception as e:
            logger.error(f"Kafka publish failed [{topic}]: {e}")
