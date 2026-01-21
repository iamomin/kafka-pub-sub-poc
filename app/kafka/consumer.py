import json
import logging
import threading
from typing import Callable, Optional

from .client import KafkaClientBase
from app.utils.config import Config
from app.utils.logger import Logger
from app.utils.serializer import JsonSerializer


class KafkaConsumerPOC(KafkaClientBase):
    """Object-oriented wrapper around kafka.KafkaConsumer for POC purposes."""

    def __init__(self, config: Optional[Config] = None, on_message: Optional[Callable] = None, auto_offset_reset: str = "earliest"):
        super().__init__(config)
        self.logger = Logger.get_logger()
        self.on_message = on_message or self._default_on_message
        self._stop_event = threading.Event()
        self.consumer = self.make_consumer(
            self.config.topic,
            value_deserializer=lambda m: JsonSerializer.deserialize(m),
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=False,
        )

    def _default_on_message(self, message):
        if isinstance(message, str):
            message = json.loads(message)

        self.logger.debug("consumed message, EventLogID: %s", message.get("EventLogID"))

        # Process messages with MediaURLs
        # Implement your code logic here
        if "MediaURLs" in message and isinstance(message["MediaURLs"], list) and len(message["MediaURLs"]) > 0:
            event_id = message.get("EventLogID", "unknown")
            self.logger.info("Event %s contains %d MediaURLs", event_id, len(message["MediaURLs"]))

            for item in message["MediaURLs"]:
                self.logger.info('   %s', item.get("URL"))
        else:
            self.logger.debug("ignoring device event")

    def start_consuming(self, timeout_ms: int = 1000) -> None:
        """Start consuming messages until `stop()` is called."""
        self.logger.debug("Starting consumer for topic %s", self.config.topic)
        try:
            while not self._stop_event.is_set():
                msgs = self.consumer.poll(timeout_ms=timeout_ms)
                for tp, records in msgs.items():
                    for record in records:
                        try:
                            self.on_message(record.value)
                        except Exception:
                            self.logger.exception("Error processing message")
        except Exception:
            self.logger.exception("Consumer stopped due to error")
        finally:
            # Manually commit offsets before closing the consumer
            # self.consumer.commit()

            self.consumer.close()
            self.logger.debug("Consumer closed")

    def stop(self) -> None:
        self._stop_event.set()
