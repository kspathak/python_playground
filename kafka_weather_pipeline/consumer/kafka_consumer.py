import json
import logging

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from kafka_weather_pipeline.config.settings import settings
from kafka_weather_pipeline.database.repository import WeatherRepository
from kafka_weather_pipeline.database.session import get_session_factory, init_db

logger = logging.getLogger(__name__)


def create_consumer(
    bootstrap_servers: str | None = None,
    topic: str | None = None,
    group_id: str | None = None,
) -> KafkaConsumer:
    servers = bootstrap_servers or settings.kafka_bootstrap_servers
    t = topic or settings.kafka_topic
    gid = group_id or settings.kafka_group_id

    return KafkaConsumer(
        t,
        bootstrap_servers=servers,
        group_id=gid,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=5000,
    )


def process_message(weather_data: dict, repo: WeatherRepository) -> bool:
    required_fields = [
        "city", "country", "temperature", "feels_like",
        "humidity", "pressure", "wind_speed",
        "weather_main", "weather_description", "timestamp",
    ]
    missing = [f for f in required_fields if f not in weather_data]
    if missing:
        logger.error("Message missing required fields: %s", missing)
        return False

    record = repo.save(weather_data)
    return record is not None


def run_consumer():
    """Main consumer loop: read from Kafka and persist to database."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    )

    logger.info("Starting weather consumer...")
    logger.info("Kafka: %s, Topic: %s", settings.kafka_bootstrap_servers, settings.kafka_topic)
    logger.info("Database: %s", settings.database_url.split("@")[-1])

    init_db()
    session_factory = get_session_factory()
    consumer = create_consumer()

    try:
        processed = 0
        errors = 0

        for message in consumer:
            logger.info(
                "Received message from partition=%d offset=%d",
                message.partition,
                message.offset,
            )
            session = session_factory()
            try:
                repo = WeatherRepository(session)
                if process_message(message.value, repo):
                    processed += 1
                else:
                    errors += 1
            except Exception:
                logger.exception("Error processing message")
                errors += 1
            finally:
                session.close()

            if (processed + errors) % 10 == 0:
                logger.info("Stats: processed=%d errors=%d", processed, errors)

    except KeyboardInterrupt:
        logger.info("Consumer shutting down...")
    except KafkaError as e:
        logger.error("Kafka error: %s", e)
    finally:
        consumer.close()
        logger.info("Final stats: processed=%d errors=%d", processed, errors)


if __name__ == "__main__":
    run_consumer()
