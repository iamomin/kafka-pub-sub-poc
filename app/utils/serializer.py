import json
from typing import Any


class JsonSerializer:
    """Simple JSON serializer/deserializer for message payloads."""

    @staticmethod
    def serialize(obj: Any) -> bytes:
        return json.dumps(obj).encode("utf-8")

    @staticmethod
    def deserialize(payload: bytes) -> Any:
        if payload is None:
            return None
        return json.loads(payload.decode("utf-8"))
