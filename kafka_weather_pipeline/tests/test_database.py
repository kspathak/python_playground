import time

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from kafka_weather_pipeline.database.models import Base, WeatherRecord
from kafka_weather_pipeline.database.repository import WeatherRepository


@pytest.fixture
def db_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine)
    session = session_factory()
    yield session
    session.close()


@pytest.fixture
def repo(db_session):
    return WeatherRepository(db_session)


def _sample_weather(city="London", ts=None):
    return {
        "city": city,
        "country": "GB",
        "temperature": 15.5,
        "feels_like": 14.0,
        "humidity": 72,
        "pressure": 1013,
        "wind_speed": 3.5,
        "weather_main": "Clouds",
        "weather_description": "overcast clouds",
        "timestamp": ts or int(time.time()),
    }


class TestWeatherRecord:
    def test_repr(self, db_session):
        record = WeatherRecord(
            city="London", country="GB", temperature=15.5, feels_like=14.0,
            humidity=72, pressure=1013, wind_speed=3.5,
            weather_main="Clouds", weather_description="overcast",
            timestamp="2024-01-01T00:00:00",
        )
        assert "London" in repr(record)


class TestWeatherRepository:
    def test_save_record(self, repo, db_session):
        data = _sample_weather()
        record = repo.save(data)

        assert record is not None
        assert record.id is not None
        assert record.city == "London"
        assert record.temperature == 15.5

    def test_save_duplicate_skipped(self, repo):
        ts = int(time.time())
        data = _sample_weather(ts=ts)

        first = repo.save(data)
        second = repo.save(data)

        assert first is not None
        assert second is None

    def test_save_different_cities(self, repo):
        ts = int(time.time())
        r1 = repo.save(_sample_weather("London", ts))
        r2 = repo.save(_sample_weather("Tokyo", ts))

        assert r1 is not None
        assert r2 is not None
        assert r1.city == "London"
        assert r2.city == "Tokyo"

    def test_get_latest(self, repo):
        ts = int(time.time())
        repo.save(_sample_weather("London", ts - 100))
        repo.save(_sample_weather("London", ts))

        latest = repo.get_latest("London")
        assert latest is not None
        assert latest.city == "London"

    def test_get_latest_nonexistent_city(self, repo):
        result = repo.get_latest("NonExistent")
        assert result is None

    def test_get_all(self, repo):
        ts = int(time.time())
        repo.save(_sample_weather("London", ts))
        repo.save(_sample_weather("Tokyo", ts))
        repo.save(_sample_weather("Berlin", ts))

        results = repo.get_all()
        assert len(results) == 3

    def test_get_all_with_limit(self, repo):
        ts = int(time.time())
        for i in range(5):
            repo.save(_sample_weather(f"City{i}", ts + i))

        results = repo.get_all(limit=3)
        assert len(results) == 3

    def test_get_all_empty(self, repo):
        results = repo.get_all()
        assert results == []
