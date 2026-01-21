from typing import Optional, Dict, Any

from kafka import KafkaProducer, KafkaConsumer

from app.utils.config import Config
from app.utils.logger import Logger


class KafkaClientBase:
    """Base class that initializes `Config` and provides helpers to create kafka clients.

    Subclasses can rely on `self.config` being available and call `make_producer`/
    `make_consumer` to obtain configured `kafka-python` clients.
    """

    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()

    def make_producer(self, **kwargs) -> KafkaProducer:
        params: Dict[str, Any] = {"bootstrap_servers": self.config.bootstrap()}
        params.update(self.config.kafka_security())
        params.update(kwargs)
        return KafkaProducer(**params)

    def make_consumer(self, *topics, **kwargs) -> KafkaConsumer:
        params: Dict[str, Any] = {"bootstrap_servers": self.config.bootstrap(), "group_id": self.config.group_id}
        params.update(self.config.kafka_security())
        params.update(kwargs)
        return KafkaConsumer(*topics, **params)
