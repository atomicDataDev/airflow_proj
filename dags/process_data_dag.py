"""
DAG for processing raw review data.
"""

import logging
import os
import sys
from datetime import datetime

from airflow import DAG, Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src import settings
from src.services import ReviewDataTransformer, check_file_empty

PROCESSED_DATASET = Dataset(settings.processed_data_path)

logger = logging.getLogger(__name__)


def run_prepare_data():
    transformer = ReviewDataTransformer()
    transformer.prepare_data()

def run_replace_nulls():
    transformer = ReviewDataTransformer()
    transformer.replace_nulls()

def run_sort_by_date():
    transformer = ReviewDataTransformer()
    transformer.sort_by_date()

def run_clean_content():
    transformer = ReviewDataTransformer()
    transformer.clean_content()


with DAG(
    dag_id="process_reviews_data",
    start_date=datetime(2026, 6, 15),
    schedule_interval=None,
    catchup=False,
    tags=["reviews", "etl"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        fs_conn_id="fs_default",
        filepath=settings.raw_data_path,
        poke_interval=60,
        timeout=600,
        mode="reschedule",
    )

    branch_check = BranchPythonOperator(
        task_id="branch_check_empty",
        python_callable=check_file_empty,
    )

    log_empty = BashOperator(
        task_id="log_empty_file",
        bash_command='echo "$(date): File is empty or contains no data" >> %s' % settings.empty_files_log_path,
    )

    with TaskGroup(group_id="transform_group") as transform_group:

        prepare = PythonOperator(
            task_id="prepare_data",
            python_callable=run_prepare_data,
        )

        replace = PythonOperator(
            task_id="replace_nulls",
            python_callable=run_replace_nulls,
        )

        sort = PythonOperator(
            task_id="sort_by_date",
            python_callable=run_sort_by_date,
        )

        clean = PythonOperator(
            task_id="clean_content",
            python_callable=run_clean_content,
            outlets=[PROCESSED_DATASET],
        )

        prepare >> replace >> sort >> clean

    wait_for_file >> branch_check >> [log_empty, transform_group]