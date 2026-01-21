import logging
import threading
import time

from app.utils.config import Config
from app.kafka.producer import KafkaProducerPOC
from app.kafka.consumer import KafkaConsumerPOC
from app.api.controller import app
from app.utils.logger import Logger


def main():
    """Run the POC with REST API enabled and consumer running in background."""

    logger = Logger.get_logger()

    consumer = KafkaConsumerPOC()
    consumer_thread = threading.Thread(target=consumer.start_consuming, daemon=True)
    consumer_thread.start()

    # Start Flask API in background
    api_thread = threading.Thread(target=lambda: app.run(host='0.0.0.0', port=5000, debug=False), daemon=True)
    api_thread.start()

    logger.info("REST API running on http://0.0.0.0:5000")
    logger.info("Endpoints: POST /produce (JSON event log), GET /health")
    logger.info("Consumer running in background for topic %s", consumer.config.topic)

    try:
        # Keep main thread alive
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        consumer.stop()
        consumer_thread.join(timeout=5)
        logger.info("Shutting down")


if __name__ == "__main__":
        main()
