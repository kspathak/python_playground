import logging
from datetime import datetime, timezone

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from kafka_weather_pipeline.database.models import WeatherRecord

logger = logging.getLogger(__name__)


class WeatherRepository:
    def __init__(self, session: Session):
        self.session = session

    def save(self, weather_data: dict) -> WeatherRecord | None:
        record = WeatherRecord(
            city=weather_data["city"],
            country=weather_data["country"],
            temperature=weather_data["temperature"],
            feels_like=weather_data["feels_like"],
            humidity=weather_data["humidity"],
            pressure=weather_data["pressure"],
            wind_speed=weather_data["wind_speed"],
            weather_main=weather_data["weather_main"],
            weather_description=weather_data["weather_description"],
            timestamp=datetime.fromtimestamp(weather_data["timestamp"]),
            fetched_at=datetime.now(timezone.utc),
        )
        try:
            self.session.add(record)
            self.session.commit()
            logger.info("Saved weather record for %s", record.city)
            return record
        except IntegrityError:
            self.session.rollback()
            logger.warning(
                "Duplicate record for city=%s timestamp=%s, skipping",
                weather_data["city"],
                weather_data["timestamp"],
            )
            return None

    def get_latest(self, city: str) -> WeatherRecord | None:
        return (
            self.session.query(WeatherRecord)
            .filter(WeatherRecord.city == city)
            .order_by(WeatherRecord.timestamp.desc())
            .first()
        )

    def get_all(self, limit: int = 100) -> list[WeatherRecord]:
        return (
            self.session.query(WeatherRecord)
            .order_by(WeatherRecord.timestamp.desc())
            .limit(limit)
            .all()
        )
