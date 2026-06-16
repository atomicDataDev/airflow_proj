"""Service for loading processed data into MongoDB."""

import logging

import pandas as pd

from src.config import settings
from src.services.mongo_repo import MongoRepository

logger = logging.getLogger(__name__)


def load_to_mongo(**kwargs) -> None:
    """Reads the processed CSV and loads the validated records into MongoDB.

    :param kwargs: Airflow context arguments.
    """
    logger.info("Reading processed data from %s", settings.processed_data_path)
    df = pd.read_csv(settings.processed_data_path)
    records = df.to_dict(orient="records")
    logger.info("Loaded %s records. Starting upsert to MongoDB.", len(records))

    repo = MongoRepository()
    repo.upsert_validated_reviews(records)
    logger.info("MongoDB load completed.")
