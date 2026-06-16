"""
Module containing the project configuration.
"""

import os
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Project configuration. Loads values from the .env file."""

    mongo_uri: str
    mongo_db_name: str
    mongo_collection_name: str

    raw_data_dir: str 
    processed_data_dir: str
    archive_raw_dir: str
    archive_processed_dir: str

    empty_files_log_path: str = "/opt/airflow/logs/empty_files.log"

    null_replacement_value: str = "-"

    _base_dir: str = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    model_config = SettingsConfigDict(
        env_file=os.path.join(_base_dir, ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()
