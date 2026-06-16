"""Validation utilities for Airflow DAG branching logic."""

import logging
import os

import pandas as pd

from src.config import settings

logger = logging.getLogger(__name__)


def check_file_empty(**kwargs) -> str:
    """Checks if the raw data file is empty.

    :param kwargs: Airflow context arguments.
    :return: Identifier of the next task for branching (task_id).
    :rtype: str
    """
    file_path = settings.raw_data_path

    if os.path.getsize(file_path) == 0:
        logger.warning(
            "File %s is empty (0 bytes). Branching to log_empty_file.",
            file_path,
        )
        return "log_empty_file"

    df = pd.read_csv(file_path, nrows=1)
    if df.empty:
        logger.warning(
            "File %s contains no data rows. Branching to log_empty_file.",
            file_path,
        )
        return "log_empty_file"

    logger.info("File %s is not empty. Proceeding to transformation.", file_path)
    return "transform_group.prepare_data"
