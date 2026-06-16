"""
DAG for loading processed review data into MongoDB using TaskFlow API.
"""

import logging
from datetime import datetime

from airflow.decorators import dag, task
from airflow import Dataset
from src import settings
from src.services import load_to_mongo


PROCESSED_DATASET = Dataset(settings.processed_data_dir)

logger = logging.getLogger(__name__)


@dag(
    dag_id="load_reviews_to_mongo_taskflow",
    start_date=datetime(2026, 6, 15),
    schedule=[PROCESSED_DATASET],
    catchup=False,
    tags=["reviews", "mongodb", "taskflow"],
)
def load_reviews_to_mongo_pipeline():

    @task(task_id="load_processed_data_to_mongo")
    def load_processed_data_to_mongo_step():
        logger.info("Starting TaskFlow worker for MongoDB load.")
        load_to_mongo()

    load_processed_data_to_mongo_step()


load_reviews_to_mongo_pipeline()