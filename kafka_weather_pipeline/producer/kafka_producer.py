import json
import logging
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

from kafka_weather_pipeline.config.settings import settings
from kafka_weather_pipeline.producer.weather_api import fetch_weather

logger = logging.getLogger(__name__)


def create_producer(bootstrap_servers: str | None = None) -> KafkaProducer:
    servers = bootstrap_servers or settings.kafka_bootstrap_servers
    return KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )


def publish_weather(producer: KafkaProducer, topic: str, weather_data: dict) -> bool:
    try:
        future = producer.send(
            topic,
            key=weather_data["city"],
            value=weather_data,
        )
        record_metadata = future.get(timeout=10)
        logger.info(
            "Published weather for %s to %s [partition=%d offset=%d]",
            weather_data["city"],
            record_metadata.topic,
            record_metadata.partition,
            record_metadata.offset,
        )
        return True
    except KafkaError as e:
        logger.error("Failed to publish weather data: %s", e)
        return False


def run_producer():
    """Main producer loop: fetch weather for configured cities and publish to Kafka."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    )

    logger.info("Starting weather producer...")
    logger.info("Cities: %s", settings.city_list)
    logger.info("Kafka: %s, Topic: %s", settings.kafka_bootstrap_servers, settings.kafka_topic)

    producer = create_producer()

    try:
        while True:
            for city in settings.city_list:
                weather = fetch_weather(city, settings.weather_api_key)
                if weather:
                    publish_weather(producer, settings.kafka_topic, weather.model_dump())
                else:
                    logger.warning("Skipping %s due to fetch failure", city)

            producer.flush()
            logger.info("Sleeping %d seconds...", settings.fetch_interval_seconds)
            time.sleep(settings.fetch_interval_seconds)
    except KeyboardInterrupt:
        logger.info("Producer shutting down...")
    finally:
        producer.close()


if __name__ == "__main__":
    run_producer()
