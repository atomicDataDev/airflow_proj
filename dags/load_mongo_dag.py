"""
DAG for loading processed review data into MongoDB.
"""

import logging
from datetime import datetime

from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator
from src import settings
from src.services import load_to_mongo

PROCESSED_DATASET = Dataset(settings.processed_data_dir)

logger = logging.getLogger(__name__)


with DAG(
    dag_id="load_reviews_to_mongo",
    start_date=datetime(2026, 6, 15),
    schedule=[PROCESSED_DATASET],
    catchup=False,
    tags=["reviews", "mongodb"],
) as dag:
    load_task = PythonOperator(
        task_id="load_processed_data_to_mongo",
        python_callable=load_to_mongo,
    )
