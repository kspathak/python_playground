# Kafka Weather Pipeline

A data pipeline that fetches weather data from the OpenWeatherMap API, publishes it to Apache Kafka, consumes it, and persists it to a PostgreSQL database.

## Architecture

```
OpenWeatherMap API --> [Producer] --> Kafka Topic --> [Consumer] --> PostgreSQL
```

- **Producer**: Periodically fetches weather data for configured cities and publishes JSON messages to a Kafka topic.
- **Consumer**: Reads messages from the Kafka topic, validates them, and persists weather records to PostgreSQL.
- **Database**: Stores weather records with deduplication via a unique constraint on `(city, timestamp)`.

## Prerequisites

- Python 3.11+
- Docker and Docker Compose (for Kafka, Zookeeper, PostgreSQL)
- OpenWeatherMap API key ([get one free](https://openweathermap.org/api))

## Quick Start

### 1. Start Infrastructure

```bash
docker compose up -d
```

This starts Zookeeper, Kafka, and PostgreSQL.

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure Environment

```bash
cp .env.example .env
# Edit .env with your OpenWeatherMap API key
```

### 4. Run the Producer

```bash
python -m kafka_weather_pipeline.producer.kafka_producer
```

### 5. Run the Consumer

```bash
python -m kafka_weather_pipeline.consumer.kafka_consumer
```

## Running Tests

```bash
pytest
```

With coverage:

```bash
pytest --cov=kafka_weather_pipeline --cov-report=term-missing
```

## Configuration

All configuration is via environment variables (or `.env` file):

| Variable | Default | Description |
|---|---|---|
| `WEATHER_API_KEY` | `demo` | OpenWeatherMap API key |
| `WEATHER_CITIES` | `London,New York,Tokyo` | Comma-separated city list |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `weather_data` | Kafka topic name |
| `KAFKA_GROUP_ID` | `weather_consumer_group` | Consumer group ID |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5432/weather_db` | Database connection string |
| `FETCH_INTERVAL_SECONDS` | `300` | Seconds between fetch cycles |

## Project Structure

```
kafka_weather_pipeline/
├── config/
│   └── settings.py          # Pydantic settings with validation
├── producer/
│   ├── weather_api.py        # Weather API client with Pydantic validation
│   └── kafka_producer.py     # Kafka producer logic
├── consumer/
│   └── kafka_consumer.py     # Kafka consumer with DB persistence
├── database/
│   ├── models.py             # SQLAlchemy ORM models
│   ├── session.py            # Database engine and session management
│   └── repository.py         # Data access layer
└── tests/
    ├── test_weather_api.py   # API client and validation tests
    ├── test_database.py      # Repository and model tests
    ├── test_consumer.py      # Consumer message processing tests
    ├── test_producer.py      # Producer publish logic tests
    └── test_settings.py      # Configuration tests
```
