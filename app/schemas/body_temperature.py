"""
Pydantic v2 request/response schemas for body temperature ingestion.
Aligned with contracts/ingestion-api.yaml (TEST123PUB-28).
"""
from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, model_validator


class TemperatureUnit(str, Enum):
    CELSIUS = "CELSIUS"
    FAHRENHEIT = "FAHRENHEIT"


class IngestionSource(str, Enum):
    DEVICE = "DEVICE"
    API = "API"
    MANUAL = "MANUAL"


class MeasurementMethod(str, Enum):
    ORAL = "ORAL"
    AXILLARY = "AXILLARY"
    TYMPANIC = "TYMPANIC"
    TEMPORAL = "TEMPORAL"
    RECTAL = "RECTAL"


class BodyTemperatureIngestionRequest(BaseModel):
    """Single body temperature reading submitted for ingestion."""

    device_id: str = Field(..., max_length=128, alias="deviceId")
    ingestion_source: IngestionSource = Field(..., alias="ingestionSource")
    value: float = Field(..., description="Temperature value in the specified unit")
    unit: TemperatureUnit
    timestamp: datetime = Field(..., description="ISO 8601 measurement timestamp (UTC)")
    measurement_method: Optional[MeasurementMethod] = Field(None, alias="measurementMethod")

    model_config = {"populate_by_name": True}

    @field_validator("timestamp")
    @classmethod
    def timestamp_not_future(cls, v: datetime) -> datetime:
        """Reject timestamps more than 60 s in the future (clock-skew tolerance)."""
        now = datetime.now(tz=timezone.utc)
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        diff = (v - now).total_seconds()
        if diff > 60:
            raise ValueError(
                "timestamp must not be more than 60 seconds in the future"
            )
        return v


class BodyTemperatureBatchRequest(BaseModel):
    """Batch of up to 500 body temperature readings."""

    readings: list[BodyTemperatureIngestionRequest] = Field(
        ..., min_length=1, max_length=500
    )


class IngestionAcceptedResponse(BaseModel):
    """Returned on successful single-record ingestion (HTTP 202)."""

    event_id: UUID = Field(default_factory=uuid4, alias="eventId")
    status: str = Field(default="ACCEPTED")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(tz=timezone.utc), alias="timestamp"
    )

    model_config = {"populate_by_name": True}


class BatchRecordResult(BaseModel):
    """Per-record result in a batch ingestion response."""

    index: int
    status: str = Field(..., pattern="^(ACCEPTED|REJECTED)$")
    event_id: Optional[UUID] = Field(None, alias="eventId")
    error: Optional[str] = None

    model_config = {"populate_by_name": True}


class BatchIngestionResponse(BaseModel):
    """HTTP 207 multi-status response for batch ingestion."""

    accepted: int
    rejected: int
    results: list[BatchRecordResult]


class ValidationErrorResponse(BaseModel):
    """HTTP 400 body for validation failures."""

    code: str
    message: str
    field: Optional[str] = None


class RateLimitErrorResponse(BaseModel):
    """HTTP 429 body when rate limit is exceeded."""

    code: str = Field(default="RATE_LIMIT_EXCEEDED")
    message: str
    retry_after: int = Field(..., alias="retryAfter", description="Seconds until retry permitted")

    model_config = {"populate_by_name": True}


# Made with Bob
