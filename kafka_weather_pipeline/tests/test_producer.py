import json
import time
from unittest.mock import MagicMock, patch

import pytest
import responses

from kafka_weather_pipeline.producer.kafka_producer import publish_weather
from kafka_weather_pipeline.producer.weather_api import OPENWEATHERMAP_URL, fetch_weather


def _sample_weather_dict():
    return {
        "city": "London",
        "country": "GB",
        "temperature": 15.5,
        "feels_like": 14.0,
        "humidity": 72,
        "pressure": 1013,
        "wind_speed": 3.5,
        "weather_main": "Clouds",
        "weather_description": "overcast clouds",
        "timestamp": int(time.time()),
    }


class TestPublishWeather:
    def test_successful_publish(self):
        mock_producer = MagicMock()
        mock_metadata = MagicMock()
        mock_metadata.topic = "weather_data"
        mock_metadata.partition = 0
        mock_metadata.offset = 42
        mock_producer.send.return_value.get.return_value = mock_metadata

        result = publish_weather(mock_producer, "weather_data", _sample_weather_dict())

        assert result is True
        mock_producer.send.assert_called_once()
        call_args = mock_producer.send.call_args
        assert call_args[0][0] == "weather_data"
        assert call_args[1]["key"] == "London"
        assert call_args[1]["value"]["temperature"] == 15.5

    def test_publish_kafka_error(self):
        from kafka.errors import KafkaError

        mock_producer = MagicMock()
        mock_producer.send.return_value.get.side_effect = KafkaError("Connection failed")

        result = publish_weather(mock_producer, "weather_data", _sample_weather_dict())
        assert result is False

    def test_publish_uses_city_as_key(self):
        mock_producer = MagicMock()
        mock_metadata = MagicMock()
        mock_metadata.topic = "weather_data"
        mock_metadata.partition = 0
        mock_metadata.offset = 0
        mock_producer.send.return_value.get.return_value = mock_metadata

        data = _sample_weather_dict()
        data["city"] = "Tokyo"
        publish_weather(mock_producer, "weather_data", data)

        call_args = mock_producer.send.call_args
        assert call_args[1]["key"] == "Tokyo"


class TestProducerIntegration:
    @responses.activate
    def test_fetch_and_prepare_for_publish(self):
        api_response = {
            "name": "London",
            "sys": {"country": "GB"},
            "main": {
                "temp": 15.5, "feels_like": 14.0,
                "humidity": 72, "pressure": 1013,
            },
            "wind": {"speed": 3.5},
            "weather": [{"main": "Clouds", "description": "overcast clouds"}],
            "dt": int(time.time()),
        }
        responses.add(
            responses.GET, OPENWEATHERMAP_URL, json=api_response, status=200,
        )

        weather = fetch_weather("London", "test_key")
        assert weather is not None

        data = weather.model_dump()
        assert isinstance(data, dict)
        serialized = json.dumps(data)
        deserialized = json.loads(serialized)
        assert deserialized["city"] == "London"
        assert deserialized["temperature"] == 15.5
