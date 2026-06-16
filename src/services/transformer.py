"""
Module containing the transformer class for review data.
"""

import logging
import re
import pandas as pd
from src.config import settings

logger = logging.getLogger(__name__)


class ReviewDataTransformer:
    """Transformer for reviews data: loading, cleaning, sorting, and saving.

    :ivar input_path: Path to the raw CSV file.
    :vartype input_path: str
    :ivar output_path: Path to save the processed CSV file.
    :vartype output_path: str
    """

    def __init__(self, input_path: str | None = None, output_path: str | None = None):
        """Initializes the transformer.

        :param input_path: Path to the input file. If None, uses path from settings.
        :type input_path: str or None, optional
        :param output_path: Path to the output file. If None, uses path from settings.
        :type output_path: str or None, optional
        """
        self.input_path = input_path or settings.raw_data_path
        self.output_path = output_path or settings.processed_data_path

    def prepare_data(self) -> None:
        """Loads the CSV file into a DataFrame. Renames the 'at' column to 'created_date'.

        :return: None
        """

        logger.info("Loading data from %s", self.input_path)
        df = pd.read_csv(self.input_path)

        if "at" in df.columns:
            df.rename(columns={"at": "created_date"}, inplace=True)
            logger.info("Column 'at' successfully renamed to 'created_date'.")

        df.to_csv(self.output_path, index=False)
        logger.info("Prepared data saved to %s.", self.output_path)

    def replace_nulls(self) -> None:
        """Replaces string 'null' and NaN values with the replacement character from settings.

        :return: None
        """
        df = pd.read_csv(self.output_path)
        df.replace("null", settings.null_replacement_value, inplace=True)
        df.fillna(settings.null_replacement_value, inplace=True)
        logger.info(
            "All null values replaced with '%s'.", settings.null_replacement_value
        )
        df.to_csv(self.output_path, index=False)

    def sort_by_date(self) -> None:
        """Sorts the DataFrame by the 'created_date' column in chronological order.

        :return: None
        """

        df = pd.read_csv(self.output_path)

        df["created_date"] = pd.to_datetime(df["created_date"], errors="coerce")
        df.sort_values(by="created_date", inplace=True)

        df.to_csv(self.output_path, index=False)

        logger.info("Data sorted by 'created_date'.")

    def clean_content(self) -> None:
        """Removes emojis and special characters from the 'content' column, keeping only text and punctuation.

        :return: None
        """

        df = pd.read_csv(self.output_path)
        pattern = re.compile(r'[^\w\s.,!?\'"-]')
        df["content"] = (
            df["content"]
            .astype(str)
            .apply(lambda text: pattern.sub("", text).strip())
        )

        df.to_csv(self.output_path, index=False)
        logger.info("Column 'content' cleaned of garbage characters and emojis.")
