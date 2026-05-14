from datetime import datetime

from sqlalchemy import Column, Integer, String, Float, DateTime, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


class WeatherRecord(Base):
    __tablename__ = "weather_records"

    id = Column(Integer, primary_key=True, autoincrement=True)
    city = Column(String(128), nullable=False, index=True)
    country = Column(String(8), nullable=False)
    temperature = Column(Float, nullable=False)
    feels_like = Column(Float, nullable=False)
    humidity = Column(Integer, nullable=False)
    pressure = Column(Integer, nullable=False)
    wind_speed = Column(Float, nullable=False)
    weather_main = Column(String(64), nullable=False)
    weather_description = Column(String(256), nullable=False)
    timestamp = Column(DateTime, nullable=False, index=True)
    fetched_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint("city", "timestamp", name="uq_city_timestamp"),
    )

    def __repr__(self) -> str:
        return (
            f"<WeatherRecord(city={self.city!r}, temp={self.temperature}, "
            f"time={self.timestamp})>"
        )
