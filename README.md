Kafka POC
================

POC demonstrating a simple Kafka producer and consumer in Python using object-oriented classes.

Quick start
-----------

1. Install dependencies:

```bash
# Install pip if not available
sudo apt update && sudo apt install -y python3-pip

# Create virtual environment
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
```

2. Configure environment:

Copy `.env.example` to `.env` and update with your AWS MSK settings.

3. Run the demo runner:

```bash
python run.py
```

This starts the REST API on http://localhost:5000 and consumer in background.

Or run the original demo with producer and consumer:

```bash
python run.py --demo
```

The API will be available at http://localhost:5000

- GET /: HTML form to submit JSON event data
- POST /produce: Send a JSON message directly, e.g., `curl -X POST -H "Content-Type: application/json" -d '{"EventLogID": "60e98866-0265-4479-bc61-a5635e77fd83", ...}' http://localhost:5000/produce`
- GET /health: Health check

What the demo does
------------------
- `run.py` starts a `KafkaConsumerPOC` in a background thread, then runs a `KafkaProducerPOC` that sends sample JSON messages to `poc-topic`.
- Consumer prints received messages to stdout.

Files
-----
- `run.py` - orchestrates API + consumer.
- `app/kafka/client.py` - base Kafka client class.
- `app/kafka/producer.py` - `KafkaProducerPOC` class.
- `app/kafka/consumer.py` - `KafkaConsumerPOC` class.
- `app/api/controller.py` - Flask REST API controller.
- `app/utils/config.py` - configuration class.
- `app/utils/serializer.py` - JSON serializer class.
- `app/utils/logger.py` - logging utilities.

Notes
-----
- This POC uses `kafka-python`. Ensure Kafka is reachable at `localhost:9092`.
- The producer and consumer are minimal; extend as needed for real projects.

Author
------
Imran Momin <iamomin@yahoo.co.in> — contact for questions or issues.

Environment variables
---------------------
You can configure the demo using a `.env` file placed next to `run.py`. See `.env.example` for variables. Key names:

- `KAFKA_BOOTSTRAP_SERVERS`: comma-separated list (default `localhost:9092`)
- `KAFKA_TOPIC`: topic name (default `poc-topic`)
- `KAFKA_GROUP_ID`: consumer group id (default `poc-group`)
- `KAFKA_SECURITY_PROTOCOL`: e.g., `PLAINTEXT`, `SASL_PLAINTEXT`, `SASL_SSL` (default `PLAINTEXT`)
- `KAFKA_SASL_MECHANISM`: SASL mechanism when using SASL (optional)
- `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD`: credentials for SASL (optional)

Example:

```bash
# copy example
cp .env.example .env
# edit .env, then run
python run.py
```
