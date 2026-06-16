"""
Module for data models used in the project.
"""

from datetime import datetime
import math
from typing import Any
from pydantic import BaseModel, ConfigDict, Field, model_validator
from src.config import settings


class ReviewModel(BaseModel):
    """Pydantic model for a review. Validates data before loading into MongoDB."""

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    reviewId: str = Field(..., min_length=1)
    userName: str = Field(..., min_length=1)
    userImage: str | None = None
    content: str = Field(..., min_length=1)
    score: int = Field(..., ge=1, le=5)
    thumbsUpCount: int = Field(default=0, ge=0)
    reviewCreatedVersion: str | None = None
    created_date: datetime
    replyContent: str | None = None
    repliedAt: datetime | None = None

    @model_validator(mode="before")
    @classmethod
    def normalize_empty_values(cls, data: Any) -> Any:
        """Converts CSV placeholder values to None before validation.

        :param data: Input data for validation.
        :type data: Any
        :return: Data with normalized empty values.
        :rtype: Any
        """

        if isinstance(data, dict):
            return {
                key: None if cls._is_empty_value(value) else value
                for key, value in data.items()
            }
        return data

    @staticmethod
    def _is_empty_value(value: Any) -> bool:
        """Checks if a value is considered empty.

        :param value: The value to check.
        :type value: Any
        :return: True if the value is empty, False otherwise.
        :rtype: bool
        """
        if value in ("", settings.null_replacement_value):
            return True
        if isinstance(value, float) and math.isnan(value):
            return True
        return False
