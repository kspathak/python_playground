from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    weather_api_key: str = Field(default="demo", description="OpenWeatherMap API key")
    weather_cities: str = Field(
        default="London,New York,Tokyo",
        description="Comma-separated list of cities to fetch weather for",
    )

    kafka_bootstrap_servers: str = Field(default="localhost:9092")
    kafka_topic: str = Field(default="weather_data")
    kafka_group_id: str = Field(default="weather_consumer_group")

    database_url: str = Field(
        default="postgresql://postgres:postgres@localhost:5432/weather_db"
    )

    fetch_interval_seconds: int = Field(default=300)

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}

    @property
    def city_list(self) -> list[str]:
        return [c.strip() for c in self.weather_cities.split(",") if c.strip()]


settings = Settings()
