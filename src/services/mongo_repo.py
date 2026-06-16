"""
Module for interacting with MongoDB.
"""

import logging
from typing import Any
from airflow.providers.mongo.hooks.mongo import MongoHook
from pymongo import ReplaceOne
from pydantic import ValidationError
from src.config import settings
from src.models import ReviewModel

logger = logging.getLogger(__name__)


class MongoRepository:
    """Repository for interacting with the reviews collection in MongoDB.
    """

    def __init__(self, conn_id: str = "mongo_default", batch_size: int = 1000) -> None:
        """Initializes the MongoDB collection from the Airflow connection.

        :param conn_id: The Airflow connection ID for MongoDB, defaults to "mongo_default"
        :type conn_id: str
        :param batch_size: The number of documents to upsert in a single batch, defaults to 1000
        :type batch_size: int
        """
        self.batch_size = batch_size
        self.hook = MongoHook(conn_id=conn_id)
        self.collection = self.hook.get_collection(
            mongo_collection=settings.mongo_collection_name,
            mongo_db=settings.mongo_db_name,
        )
        self.collection.create_index("reviewId", unique=True)

    def upsert_validated_reviews(self, raw_records: list[dict[str, Any]]) -> None:
        """Validates records and upserts them into MongoDB by reviewId.

        :param raw_records: List of raw records as dictionaries.
        :type raw_records: list[dict[str, Any]]
        """

        valid_documents_by_review_id: dict[str, dict[str, Any]] = {}
        error_count = 0

        for record in raw_records:
            try:
                validated_review = ReviewModel(**record)
                document = validated_review.model_dump(exclude_none=True)
                valid_documents_by_review_id[document["reviewId"]] = document
            except ValidationError as e:
                error_count += 1
                logger.warning(
                    "Record %s failed validation: %s",
                    record.get("reviewId", "Unknown"),
                    e.errors(),
                )

        valid_documents = list(valid_documents_by_review_id.values())

        if not valid_documents:
            logger.warning("No valid data to load into the database.")
            return

        total_upserted = 0
        total_modified = 0
        total_matched = 0

        for batch in self._chunked(valid_documents):
            operations = [
                ReplaceOne(
                    {"reviewId": document["reviewId"]},
                    document,
                    upsert=True,
                )
                for document in batch
            ]

            result = self.collection.bulk_write(operations, ordered=False)
            total_upserted += result.upserted_count
            total_modified += result.modified_count
            total_matched += result.matched_count

        logger.info(
            "MongoDB upsert completed. Added: %s, matched: %s, modified: %s.",
            total_upserted,
            total_matched,
            total_modified,
        )

        if error_count > 0:
            logger.warning("Total rejected records: %s", error_count)

    def insert_validated_reviews(self, raw_records: list[dict[str, Any]]) -> None:
        """Backward-compatible alias for idempotent loading.

        :param raw_records: List of raw records as dictionaries.
        :type raw_records: list[dict[str, Any]]
        """
        self.upsert_validated_reviews(raw_records)

    def _chunked(self, documents: list[dict[str, Any]]):
        """Yields successive chunks of documents of size batch_size.

        :param documents: The list of documents to chunk.
        :type documents: list[dict[str, Any]]
        :yield: A chunk of documents.
        :rtype: Iterator[list[dict[str, Any]]]
        """
        for index in range(0, len(documents), self.batch_size):
            yield documents[index : index + self.batch_size]
