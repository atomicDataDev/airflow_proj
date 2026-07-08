"""Validation utilities for Airflow DAG branching logic."""

import logging
import glob
import os

import pandas as pd
from airflow.exceptions import AirflowSkipException

from src.config import settings

logger = logging.getLogger(__name__)


def check_file_empty(ti, **kwargs) -> str:
    """Checks if the raw data file is empty.

    :param ti: The task instance, automatically injected by Airflow.
    :type ti: airflow.models.TaskInstance
    :param kwargs: Airflow context arguments.
    :return: Identifier of the next task for branching (task_id).
    :rtype: str
    """

    files = glob.glob(os.path.join(settings.raw_data_dir, "*.csv"))
    
    if not files:
        raise AirflowSkipException("No CSV files found in raw directory.")

    target_file = files[0]
    
    ti.xcom_push(key="current_file", value=target_file)

    if os.path.getsize(target_file) == 0:
        logger.warning(
            "File %s is empty (0 bytes). Branching to log_empty_file.",
            target_file,
        )
        return "log_empty_file"

    try:
        df = pd.read_csv(target_file, nrows=1)
        if df.empty:
            logger.warning(
                "File %s contains no data rows. Branching to log_empty_file.",
                target_file,
            )
            return "log_empty_file"
    except pd.errors.EmptyDataError:
        logger.warning(
            "File %s raised EmptyDataError. Branching to log_empty_file.",
            target_file,
        )
        return "log_empty_file"

    logger.info("File %s is not empty. Proceeding to transformation.", target_file)
    return "transform_group.prepare_data"
