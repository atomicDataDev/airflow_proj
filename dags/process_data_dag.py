"""
DAG for processing raw review data using TaskFlow API.
"""

import glob
import logging
import os
import shutil
from datetime import datetime, timedelta

import pandas as pd
from airflow import Dataset
from airflow.decorators import dag, task, task_group
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor

from src import settings
from src.services import ReviewDataTransformer

PROCESSED_DATASET = Dataset(f"file://{settings.processed_data_dir}")
logger = logging.getLogger(__name__)

@dag(
    dag_id="process_reviews_data_taskflow",
    start_date=datetime(2026, 6, 15),
    schedule=timedelta(minutes=1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["reviews", "etl", "taskflow"],
)
def process_reviews_pipeline():
    """Main DAG for processing raw review data.

    This pipeline monitors the raw data directory for incoming CSV files,
    checks if they contain valid data, transforms the data in multiple steps,
    and finally triggers the downstream dataset to load into MongoDB.

    :return: None
    :rtype: None
    """

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        fs_conn_id="fs_default",
        filepath=f"{settings.raw_data_dir}/*.csv",
        allow_wildcards=True,
        poke_interval=60,
        mode="reschedule",
    )

    @task.branch(task_id="branch_check_empty")
    def check_file_empty_tf() -> str:
        """Checks if the raw data file is empty to determine the next branch.

        Finds the first available CSV in the raw directory. If it is empty
        or missing, it routes to `log_empty_file`. Otherwise, it proceeds
        to `transform_group.prepare_data`.

        :return: Task ID of the next task to execute.
        :rtype: str
        """
        raw_data_dir = settings.raw_data_dir
        files = glob.glob(os.path.join(raw_data_dir, "*.csv"))

        if not files:
            from airflow.exceptions import AirflowSkipException
            raise AirflowSkipException("No files found to process.")
            
        target_file = files[0]
        
        from airflow.operators.python import get_current_context
        context = get_current_context()
        context['ti'].xcom_push(key="current_file", value=target_file)
        
        if os.path.getsize(target_file) == 0:
            return "log_empty_file"
            
        try:
            if pd.read_csv(target_file, nrows=1).empty:
                return "log_empty_file"
        except pd.errors.EmptyDataError:
            return "log_empty_file"
            
        return "transform_group.prepare_data"

    log_empty = BashOperator(
        task_id="log_empty_file",
        env={
            "LOG_PATH": settings.empty_files_log_path,
            "ARCHIVE_DIR": settings.archive_raw_dir,
        },
        bash_command="""
        FILE_PATH="{{ ti.xcom_pull(task_ids='branch_check_empty', key='current_file') }}"
        FILENAME=$(basename "$FILE_PATH")
        ARCHIVE_PATH="${ARCHIVE_DIR}/$(date +%Y%m%d_%H%M%S)_${FILENAME}"

        echo "$(date): File $FILENAME is empty or invalid. Moved to $ARCHIVE_PATH" >> "$LOG_PATH"
        mv "$FILE_PATH" "$ARCHIVE_PATH"
        """
    )

    @task_group(group_id="transform_group")
    def transform_group_tf():
        """Groups all data transformation tasks into a single TaskGroup.

        Includes data preparation, null replacement, chronological sorting,
        and content cleaning.

        :return: None
        :rtype: None
        """

        @task(task_id="prepare_data")
        def prepare_data_step() -> str:
            """Initializes data preparation by loading the file and renaming columns.

            :return: The absolute path to the processed output file.
            :rtype: str
            """
            from airflow.operators.python import get_current_context
            ti = get_current_context()['ti']
            input_path = ti.xcom_pull(task_ids='branch_check_empty', key='current_file')
            
            filename = os.path.basename(input_path)
            processed_dir = settings.processed_data_dir
            output_path = os.path.join(processed_dir, f"processed_{filename}")
            
            transformer = ReviewDataTransformer(input_path=input_path, output_path=output_path)
            transformer.prepare_data()
            
            return output_path

        @task(task_id="replace_nulls")
        def replace_nulls_step(output_path: str) -> str:
            """Replaces null values and NaNs with a standardized replacement string.

            :param output_path: Path to the processed CSV file.
            :type output_path: str
            :return: The absolute path to the processed output file.
            :rtype: str
            """
            transformer = ReviewDataTransformer(output_path=output_path)
            transformer.replace_nulls()
            return output_path

        @task(task_id="sort_by_date")
        def sort_by_date_step(output_path: str) -> str:
            """Sorts the dataset chronologically based on the created_date column.

            :param output_path: Path to the processed CSV file.
            :type output_path: str
            :return: The absolute path to the processed output file.
            :rtype: str
            """
            transformer = ReviewDataTransformer(output_path=output_path)
            transformer.sort_by_date()
            return output_path

        @task(task_id="clean_content", outlets=[PROCESSED_DATASET])
        def clean_content_step(output_path: str):
            """Cleans the review content by removing emojis and special characters.
            
            After successful cleaning, the original raw file is archived.

            :param output_path: Path to the processed CSV file.
            :type output_path: str
            :return: None
            :rtype: None
            """
            from airflow.operators.python import get_current_context
            ti = get_current_context()['ti']
            input_path = ti.xcom_pull(task_ids='branch_check_empty', key='current_file')
            
            transformer = ReviewDataTransformer(output_path=output_path)
            transformer.clean_content()
            
            if os.path.exists(input_path):
                filename = os.path.basename(input_path)
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                archive_path = os.path.join(settings.archive_raw_dir, f"{timestamp}_{filename}")
                shutil.move(input_path, archive_path)

        path_prep = prepare_data_step()
        path_nulls = replace_nulls_step(path_prep)
        path_sorted = sort_by_date_step(path_nulls)
        clean_content_step(path_sorted)

    wait_for_file >> check_file_empty_tf() >> [log_empty, transform_group_tf()]

process_reviews_pipeline()