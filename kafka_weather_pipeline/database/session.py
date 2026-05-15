from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from kafka_weather_pipeline.config.settings import settings
from kafka_weather_pipeline.database.models import Base


def get_engine(database_url: str | None = None):
    url = database_url or settings.database_url
    return create_engine(url, echo=False, pool_pre_ping=True)


def get_session_factory(database_url: str | None = None):
    engine = get_engine(database_url)
    return sessionmaker(bind=engine)


def init_db(database_url: str | None = None):
    engine = get_engine(database_url)
    Base.metadata.create_all(engine)
    return engine
