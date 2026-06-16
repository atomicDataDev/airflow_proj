"""
DAG for processing raw review data.
"""

import logging
import os
import shutil
from datetime import datetime, timedelta

from airflow import DAG, Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup
from src import settings
from src.services import ReviewDataTransformer, check_file_empty

PROCESSED_DATASET = Dataset(settings.processed_data_dir)

logger = logging.getLogger(__name__)


def run_prepare_data(**kwargs):
    ti = kwargs['ti']
    input_path = ti.xcom_pull(task_ids='branch_check_empty', key='current_file')
    filename = os.path.basename(input_path)
    output_path = os.path.join(settings.processed_data_dir, f"processed_{filename}")
    ti.xcom_push(key="processed_file", value=output_path)
    transformer = ReviewDataTransformer(input_path=input_path, output_path=output_path)
    transformer.prepare_data()

def run_replace_nulls(**kwargs):
    ti = kwargs['ti']
    output_path = ti.xcom_pull(task_ids='transform_group.prepare_data', key='processed_file')
    transformer = ReviewDataTransformer(output_path=output_path)
    transformer.replace_nulls()

def run_sort_by_date(**kwargs):
    ti = kwargs['ti']
    output_path = ti.xcom_pull(task_ids='transform_group.prepare_data', key='processed_file')
    transformer = ReviewDataTransformer(output_path=output_path)
    transformer.sort_by_date()

def run_clean_content(**kwargs):
    ti = kwargs['ti']
    input_path = ti.xcom_pull(task_ids='branch_check_empty', key='current_file')
    output_path = ti.xcom_pull(task_ids='transform_group.prepare_data', key='processed_file')
    transformer = ReviewDataTransformer(output_path=output_path)
    transformer.clean_content()

    if os.path.exists(input_path):
        filename = os.path.basename(input_path)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        archive_filename = f"{timestamp}_{filename}"
        archive_path = os.path.join(settings.archive_raw_dir, archive_filename)
        
        shutil.move(input_path, archive_path)
        print(f"Original file archived securely to: {archive_path}")

with DAG(
    dag_id="process_reviews_data",
    start_date=datetime(2026, 6, 15),
    schedule_interval=timedelta(minutes=1), 
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["reviews", "etl"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        fs_conn_id="fs_default",
        filepath=f"{settings.raw_data_dir}/*.csv",
        poke_interval=60,
        mode="reschedule",
    )

    branch_check = BranchPythonOperator(
        task_id="branch_check_empty",
        python_callable=check_file_empty,
    )

    log_empty = BashOperator(
        task_id="log_empty_file",
        bash_command="""
    FILE_PATH="{{ ti.xcom_pull(task_ids='branch_check_empty', key='current_file') }}"
    FILENAME=$(basename "$FILE_PATH")
    TIMESTAMP=$(date +%Y%m%d_%H%M%S)
    ARCHIVE_PATH="/opt/airflow/data/archive/empty_${TIMESTAMP}_${FILENAME}"
    
    echo "$(date): File $FILENAME is empty or invalid" >> /opt/airflow/logs/empty_files.log
    
    mv "$FILE_PATH" "$ARCHIVE_PATH"
    """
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