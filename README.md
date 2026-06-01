# Food Delivery Events Backend

A small learning project for publishing and consuming food-delivery order events with Apache Kafka.

The project uses a local single-node Kafka broker through Docker Compose and two Python scripts:

- `producer.py` creates one sample order event and publishes it to the `orders` topic.
- `tracker.py` subscribes to the `orders` topic and prints incoming order events.

## Tech Stack

- Python
- Apache Kafka
- `confluent-kafka`
- Docker Compose

## Project Structure

```text
.
+-- docker-compose.yaml
+-- producer.py
`-- tracker.py
```

## Prerequisites

- Docker and Docker Compose
- Python 3.10 or newer

## Setup

Create and activate a virtual environment:

```bash
python -m venv .venv
```

On Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install the Kafka client:

```bash
pip install confluent-kafka
```

Start Kafka:

```bash
docker compose up -d
```

Kafka is exposed on:

```text
localhost:9092
```

## Running the Project

Start the consumer in one terminal:

```bash
python tracker.py
```

Run the producer in another terminal:

```bash
python producer.py
```

The producer sends a sample order event to the `orders` topic. The consumer reads from the same topic and prints the order details.

## Current Behavior

The producer sends one hard-coded order payload with:

- a generated `order_id`
- user name
- item name
- quantity

The consumer continuously polls Kafka and prints each valid order message until stopped with `Ctrl+C`.

## Notes

- This is intentionally a minimal Kafka learning project.
- The Kafka broker runs in KRaft mode through `docker-compose.yaml`.
- The `orders` topic is created automatically by Kafka when the producer first writes to it, if topic auto-creation is enabled.

## Stop Kafka

```bash
docker compose down
```

To also remove the Kafka volume:

```bash
docker compose down -v
```
