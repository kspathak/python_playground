import os

import pytest

from kafka_weather_pipeline.config.settings import Settings


class TestSettings:
    def test_default_values(self):
        settings = Settings(
            _env_file=None,
            weather_api_key="test_key",
        )
        assert settings.kafka_topic == "weather_data"
        assert settings.kafka_group_id == "weather_consumer_group"
        assert settings.fetch_interval_seconds == 300

    def test_city_list_parsing(self):
        settings = Settings(
            _env_file=None,
            weather_api_key="test_key",
            weather_cities="London, Tokyo , Berlin",
        )
        cities = settings.city_list
        assert cities == ["London", "Tokyo", "Berlin"]

    def test_city_list_single_city(self):
        settings = Settings(
            _env_file=None,
            weather_api_key="test_key",
            weather_cities="London",
        )
        assert settings.city_list == ["London"]

    def test_empty_cities_filtered(self):
        settings = Settings(
            _env_file=None,
            weather_api_key="test_key",
            weather_cities="London,,Tokyo,",
        )
        assert settings.city_list == ["London", "Tokyo"]

    def test_custom_kafka_config(self):
        settings = Settings(
            _env_file=None,
            weather_api_key="key",
            kafka_bootstrap_servers="broker:9093",
            kafka_topic="my_topic",
            kafka_group_id="my_group",
        )
        assert settings.kafka_bootstrap_servers == "broker:9093"
        assert settings.kafka_topic == "my_topic"
        assert settings.kafka_group_id == "my_group"
