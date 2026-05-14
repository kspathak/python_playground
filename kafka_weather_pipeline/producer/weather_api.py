import logging
from datetime import datetime, timezone

import requests
from pydantic import BaseModel, field_validator

logger = logging.getLogger(__name__)

OPENWEATHERMAP_URL = "https://api.openweathermap.org/data/2.5/weather"


class WeatherData(BaseModel):
    city: str
    country: str
    temperature: float
    feels_like: float
    humidity: int
    pressure: int
    wind_speed: float
    weather_main: str
    weather_description: str
    timestamp: int

    @field_validator("temperature", "feels_like")
    @classmethod
    def temperature_within_range(cls, v: float) -> float:
        if not -100 <= v <= 70:
            raise ValueError(f"Temperature {v}°C is outside plausible range [-100, 70]")
        return round(v, 2)

    @field_validator("humidity")
    @classmethod
    def humidity_within_range(cls, v: int) -> int:
        if not 0 <= v <= 100:
            raise ValueError(f"Humidity {v}% is outside valid range [0, 100]")
        return v

    @field_validator("pressure")
    @classmethod
    def pressure_within_range(cls, v: int) -> int:
        if not 800 <= v <= 1200:
            raise ValueError(f"Pressure {v} hPa is outside plausible range [800, 1200]")
        return v

    @field_validator("wind_speed")
    @classmethod
    def wind_speed_non_negative(cls, v: float) -> float:
        if v < 0:
            raise ValueError(f"Wind speed {v} m/s cannot be negative")
        return round(v, 2)

    @field_validator("timestamp")
    @classmethod
    def timestamp_not_future(cls, v: int) -> int:
        if v > datetime.now(timezone.utc).timestamp() + 3600:
            raise ValueError("Timestamp is too far in the future")
        return v


def fetch_weather(city: str, api_key: str) -> WeatherData | None:
    """Fetch current weather data for a city from OpenWeatherMap."""
    params = {"q": city, "appid": api_key, "units": "metric"}

    try:
        response = requests.get(OPENWEATHERMAP_URL, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        weather = WeatherData(
            city=data["name"],
            country=data["sys"]["country"],
            temperature=data["main"]["temp"],
            feels_like=data["main"]["feels_like"],
            humidity=data["main"]["humidity"],
            pressure=data["main"]["pressure"],
            wind_speed=data["wind"]["speed"],
            weather_main=data["weather"][0]["main"],
            weather_description=data["weather"][0]["description"],
            timestamp=data["dt"],
        )
        logger.info("Fetched weather for %s: %.1f°C", city, weather.temperature)
        return weather

    except requests.RequestException as e:
        logger.error("HTTP error fetching weather for %s: %s", city, e)
        return None
    except (KeyError, IndexError) as e:
        logger.error("Malformed API response for %s: %s", city, e)
        return None
    except ValueError as e:
        logger.error("Validation error for %s: %s", city, e)
        return None
