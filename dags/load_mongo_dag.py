"""
DAG for loading processed review data into MongoDB.
"""

import logging
import os
import sys
from datetime import datetime

from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src import settings
from src.services import load_to_mongo

PROCESSED_DATASET = Dataset(settings.processed_data_path)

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
