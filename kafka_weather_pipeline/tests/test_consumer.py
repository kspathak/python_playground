import time

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from kafka_weather_pipeline.consumer.kafka_consumer import process_message
from kafka_weather_pipeline.database.models import Base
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


def _valid_message():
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


class TestProcessMessage:
    def test_valid_message(self, repo):
        result = process_message(_valid_message(), repo)
        assert result is True

    def test_missing_city(self, repo):
        msg = _valid_message()
        del msg["city"]
        result = process_message(msg, repo)
        assert result is False

    def test_missing_multiple_fields(self, repo):
        msg = {"city": "London"}
        result = process_message(msg, repo)
        assert result is False

    def test_empty_message(self, repo):
        result = process_message({}, repo)
        assert result is False

    def test_duplicate_message(self, repo):
        msg = _valid_message()
        first = process_message(msg, repo)
        second = process_message(msg, repo)
        assert first is True
        assert second is False

    def test_all_required_fields_present(self, repo):
        msg = _valid_message()
        msg["extra_field"] = "should be ignored"
        result = process_message(msg, repo)
        assert result is True
