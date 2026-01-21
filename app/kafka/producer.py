import logging
import time
from typing import Any, Dict, Optional

from .client import KafkaClientBase
from app.utils.config import Config
from app.utils.logger import Logger
from app.utils.serializer import JsonSerializer



class KafkaProducerPOC(KafkaClientBase):
    """Object-oriented wrapper around kafka.KafkaProducer for POC purposes.

    If no `config` is provided the base class will create one from environment
    variables (via `Config`).
    """

    def __init__(self, config: Optional[Config] = None):
        super().__init__(config)
        self.logger = Logger.get_logger()
        self.producer = self.make_producer(value_serializer=lambda v: JsonSerializer.serialize(v))

    def send_message(self, value: Dict[str, Any], key: bytes = None) -> None:
        future = self.producer.send(self.config.topic, value=value, key=key)
        try:
            record_metadata = future.get(timeout=10)
            self.logger.info("Sent message to %s partition=%s offset=%s",
                        record_metadata.topic, record_metadata.partition, record_metadata.offset)
        except Exception as exc:
            self.logger.exception("Failed to send message: %s", exc)

    def produce_batch(self, count: int = 10, interval_seconds: float = 0.5) -> None:
        """Produce a simple batch of JSON messages."""
        for i in range(count):
            payload = {"id": i, "message": f"hello-{i}", "timestamp": int(time.time())}
            self.send_message(payload)
            time.sleep(interval_seconds)

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()
