import time

import pytest
import responses
from pydantic import ValidationError

from kafka_weather_pipeline.producer.weather_api import (
    OPENWEATHERMAP_URL,
    WeatherData,
    fetch_weather,
)


def _make_api_response(
    city="London",
    country="GB",
    temp=15.5,
    feels_like=14.0,
    humidity=72,
    pressure=1013,
    wind_speed=3.5,
    weather_main="Clouds",
    weather_desc="overcast clouds",
    dt=None,
):
    return {
        "name": city,
        "sys": {"country": country},
        "main": {
            "temp": temp,
            "feels_like": feels_like,
            "humidity": humidity,
            "pressure": pressure,
        },
        "wind": {"speed": wind_speed},
        "weather": [{"main": weather_main, "description": weather_desc}],
        "dt": dt or int(time.time()),
    }


class TestWeatherDataValidation:
    def test_valid_weather_data(self):
        data = WeatherData(
            city="London",
            country="GB",
            temperature=15.5,
            feels_like=14.0,
            humidity=72,
            pressure=1013,
            wind_speed=3.5,
            weather_main="Clouds",
            weather_description="overcast clouds",
            timestamp=int(time.time()),
        )
        assert data.city == "London"
        assert data.temperature == 15.5

    def test_temperature_rounding(self):
        data = WeatherData(
            city="London",
            country="GB",
            temperature=15.556,
            feels_like=14.126,
            humidity=72,
            pressure=1013,
            wind_speed=3.567,
            weather_main="Clouds",
            weather_description="overcast",
            timestamp=int(time.time()),
        )
        assert data.temperature == 15.56
        assert data.feels_like == 14.13
        assert data.wind_speed == 3.57

    def test_temperature_too_high(self):
        with pytest.raises(ValidationError, match="plausible range"):
            WeatherData(
                city="X", country="XX", temperature=80.0, feels_like=14.0,
                humidity=50, pressure=1013, wind_speed=1.0,
                weather_main="Hot", weather_description="hot",
                timestamp=int(time.time()),
            )

    def test_temperature_too_low(self):
        with pytest.raises(ValidationError, match="plausible range"):
            WeatherData(
                city="X", country="XX", temperature=-110.0, feels_like=-110.0,
                humidity=50, pressure=1013, wind_speed=1.0,
                weather_main="Cold", weather_description="cold",
                timestamp=int(time.time()),
            )

    def test_humidity_out_of_range(self):
        with pytest.raises(ValidationError, match="valid range"):
            WeatherData(
                city="X", country="XX", temperature=20.0, feels_like=19.0,
                humidity=150, pressure=1013, wind_speed=1.0,
                weather_main="Rain", weather_description="rain",
                timestamp=int(time.time()),
            )

    def test_pressure_out_of_range(self):
        with pytest.raises(ValidationError, match="plausible range"):
            WeatherData(
                city="X", country="XX", temperature=20.0, feels_like=19.0,
                humidity=50, pressure=500, wind_speed=1.0,
                weather_main="Clear", weather_description="clear",
                timestamp=int(time.time()),
            )

    def test_negative_wind_speed(self):
        with pytest.raises(ValidationError, match="cannot be negative"):
            WeatherData(
                city="X", country="XX", temperature=20.0, feels_like=19.0,
                humidity=50, pressure=1013, wind_speed=-5.0,
                weather_main="Wind", weather_description="windy",
                timestamp=int(time.time()),
            )

    def test_future_timestamp(self):
        future_ts = int(time.time()) + 7200
        with pytest.raises(ValidationError, match="future"):
            WeatherData(
                city="X", country="XX", temperature=20.0, feels_like=19.0,
                humidity=50, pressure=1013, wind_speed=1.0,
                weather_main="Clear", weather_description="clear",
                timestamp=future_ts,
            )

    def test_model_dump(self):
        data = WeatherData(
            city="Tokyo", country="JP", temperature=25.0, feels_like=26.0,
            humidity=65, pressure=1010, wind_speed=2.0,
            weather_main="Clear", weather_description="clear sky",
            timestamp=int(time.time()),
        )
        d = data.model_dump()
        assert isinstance(d, dict)
        assert d["city"] == "Tokyo"
        assert "timestamp" in d


class TestFetchWeather:
    @responses.activate
    def test_successful_fetch(self):
        api_response = _make_api_response()
        responses.add(
            responses.GET, OPENWEATHERMAP_URL, json=api_response, status=200
        )

        result = fetch_weather("London", "test_key")

        assert result is not None
        assert result.city == "London"
        assert result.country == "GB"
        assert result.temperature == 15.5

    @responses.activate
    def test_api_http_error(self):
        responses.add(
            responses.GET, OPENWEATHERMAP_URL,
            json={"message": "city not found"}, status=404,
        )

        result = fetch_weather("NonExistentCity", "test_key")
        assert result is None

    @responses.activate
    def test_api_timeout(self):
        responses.add(
            responses.GET, OPENWEATHERMAP_URL,
            body=responses.ConnectionError("timeout"),
        )

        result = fetch_weather("London", "test_key")
        assert result is None

    @responses.activate
    def test_malformed_response(self):
        responses.add(
            responses.GET, OPENWEATHERMAP_URL,
            json={"incomplete": "data"}, status=200,
        )

        result = fetch_weather("London", "test_key")
        assert result is None

    @responses.activate
    def test_invalid_weather_values(self):
        api_response = _make_api_response(temp=999.0)
        responses.add(
            responses.GET, OPENWEATHERMAP_URL, json=api_response, status=200
        )

        result = fetch_weather("London", "test_key")
        assert result is None

    @responses.activate
    def test_request_params(self):
        api_response = _make_api_response()
        responses.add(
            responses.GET, OPENWEATHERMAP_URL, json=api_response, status=200
        )

        fetch_weather("Berlin", "my_api_key")

        assert len(responses.calls) == 1
        request = responses.calls[0].request
        assert "q=Berlin" in request.url
        assert "appid=my_api_key" in request.url
        assert "units=metric" in request.url
