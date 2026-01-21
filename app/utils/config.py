import os
from typing import List, Dict, Any, Optional

from dotenv import load_dotenv


load_dotenv()


class Config:
    """Configuration holder for Kafka POC reading from environment variables (or defaults).

    Environment variables used:
      - KAFKA_BOOTSTRAP_SERVERS (comma-separated)
      - KAFKA_TOPIC
      - KAFKA_GROUP_ID
      - KAFKA_SECURITY_PROTOCOL (e.g., PLAINTEXT, SASL_PLAINTEXT, SASL_SSL)
      - KAFKA_SASL_MECHANISM (e.g., PLAIN)
      - KAFKA_SASL_USERNAME
      - KAFKA_SASL_PASSWORD
    """

    def __init__(self,
                 bootstrap_servers: Optional[List[str]] = None,
                 topic: Optional[str] = None,
                 group_id: Optional[str] = None):
        bs = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        if isinstance(bs, str):
            self.bootstrap_servers = [s.strip() for s in bs.split(",") if s.strip()]
        else:
            self.bootstrap_servers = bs

        self.topic = topic or os.getenv("KAFKA_TOPIC", "poc-topic")
        self.group_id = group_id or os.getenv("KAFKA_GROUP_ID", "poc-group")

        # Security / SASL settings (optional)
        self.security_protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
        self.sasl_mechanism = os.getenv("KAFKA_SASL_MECHANISM") or None
        self.sasl_username = os.getenv("KAFKA_SASL_USERNAME") or None
        self.sasl_password = os.getenv("KAFKA_SASL_PASSWORD") or None

    def bootstrap(self) -> str:
        return ",".join(self.bootstrap_servers)

    def kafka_security(self) -> Dict[str, Any]:
        """Return optional security-related kwargs for kafka-python constructors."""
        security: Dict[str, Any] = {}
        if self.security_protocol:
            security["security_protocol"] = self.security_protocol
        if self.sasl_mechanism:
            security["sasl_mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            security["sasl_plain_username"] = self.sasl_username
        if self.sasl_password:
            security["sasl_plain_password"] = self.sasl_password
        return security

