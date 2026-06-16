"""Service for loading processed data into MongoDB."""

import glob
import logging
import os
import shutil
from datetime import datetime
import pandas as pd

from src.config import settings
from src.services.mongo_repo import MongoRepository

logger = logging.getLogger(__name__)


def load_to_mongo(**kwargs) -> None:
    """Scans the processed directory, reads all processed CSVs, 
    loads validated records into MongoDB, and archives the files.

    :param kwargs: Airflow context arguments.
    :type kwargs: dict
    :return: None
    :rtype: None
    """
    processed_dir = settings.processed_data_dir
    archive_dir = settings.archive_processed_dir
    logger.info("Scanning processed data directory: %s", processed_dir)

    files = glob.glob(os.path.join(processed_dir, "processed_*.csv"))

    if not files:
        logger.info("No processed CSV files found to load into MongoDB.")
        return

    repo = MongoRepository()

    for file_path in files:
        filename = os.path.basename(file_path)
        logger.info("Reading processed data from file: %s", filename)
        
        df = pd.read_csv(file_path)
        records = df.to_dict(orient="records")
        logger.info("Loaded %s records from %s. Starting upsert to MongoDB.", len(records), filename)

        repo.upsert_validated_reviews(records)

        if os.path.exists(file_path):
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            archive_filename = f"{timestamp}_{filename}"
            archive_path = os.path.join(archive_dir, archive_filename)
            
            shutil.move(file_path, archive_path)
            logger.info("Successfully archived processed file to: %s", archive_path)

    logger.info("MongoDB load and archiving completed for all available files.")