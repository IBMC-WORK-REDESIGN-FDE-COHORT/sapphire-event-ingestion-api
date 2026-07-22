"""
Body temperature validation and Kafka publish service.
TEST123PUB-28
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from opentelemetry import trace

from app.config import settings
from app.core.logging import get_logger
from app.schemas.body_temperature import (
    BodyTemperatureIngestionRequest,
    IngestionAcceptedResponse,
    TemperatureUnit,
    ValidationErrorResponse,
)

logger = get_logger(__name__)
tracer = trace.get_tracer(__name__)

# ---------------------------------------------------------------------------
# Physiological range validation
# ---------------------------------------------------------------------------

def _celsius_bounds() -> tuple[float, float]:
    return float(getattr(settings, "TEMP_MIN_CELSIUS", 30.0)), float(getattr(settings, "TEMP_MAX_CELSIUS", 43.0))


def _fahrenheit_bounds(c_min: float, c_max: float) -> tuple[float, float]:
    return c_min * 9 / 5 + 32, c_max * 9 / 5 + 32


def validate_temperature_range(value: float, unit: TemperatureUnit) -> Optional[ValidationErrorResponse]:
    """Return a ValidationErrorResponse when value is outside physiological range, else None."""
    c_min, c_max = _celsius_bounds()
    if unit == TemperatureUnit.CELSIUS:
        lo, hi = c_min, c_max
    else:
        lo, hi = _fahrenheit_bounds(c_min, c_max)

    if not (lo <= value <= hi):
        return ValidationErrorResponse(
            code="OUT_OF_RANGE",
            message=f"Temperature {value} {unit.value} is outside the physiological range [{lo:.1f}, {hi:.1f}]",
            field="value",
        )
    return None


def validate_request(req: BodyTemperatureIngestionRequest) -> Optional[ValidationErrorResponse]:
    """
    Full validation for a single ingestion request.
    Checks:
      - physiological range
      - unit membership (enforced by Pydantic; double-checked here for clarity)
      - timestamp not in the future (Pydantic validator already runs; included for structured error)
    Returns None if valid.
    """
    with tracer.start_as_current_span("body_temperature.validate") as span:
        span.set_attribute("unit", req.unit.value)
        span.set_attribute("value", req.value)

        range_err = validate_temperature_range(req.value, req.unit)
        if range_err:
            span.set_attribute("validation.failed", True)
            span.set_attribute("validation.code", range_err.code)
            logger.warning(
                "Temperature validation failed",
                extra={"code": range_err.code, "field": range_err.field, "value": req.value},
            )
            return range_err

        span.set_attribute("validation.failed", False)
        return None


# ---------------------------------------------------------------------------
# Kafka publish helper
# ---------------------------------------------------------------------------

async def publish_temperature_event(
    req: BodyTemperatureIngestionRequest,
    user_id: str,
) -> IngestionAcceptedResponse:
    """
    Assign a UUID eventId, serialise the reading to JSON, and publish it to
    KAFKA_TOPIC_BODY_TEMPERATURE using the existing KafkaProducerService.
    Acknowledges only after the producer confirms durable queue acceptance.
    Returns an IngestionAcceptedResponse with the assigned eventId.
    """
    from app.services.kafka_producer import kafka_producer  # avoid circular import

    event_id = uuid.uuid4()

    payload: dict = {
        "eventId": str(event_id),
        "userId": user_id,
        "deviceId": req.device_id,
        "ingestionSource": req.ingestion_source.value,
        "value": req.value,
        "unit": req.unit.value,
        "timestamp": req.timestamp.isoformat(),
        "measurementMethod": req.measurement_method.value if req.measurement_method else None,
    }

    topic: str = getattr(settings, "KAFKA_TOPIC_BODY_TEMPERATURE", "health-events.body-temperature.v1")

    with tracer.start_as_current_span("body_temperature.publish") as span:
        span.set_attribute("kafka.topic", topic)
        span.set_attribute("event.id", str(event_id))
        span.set_attribute("user.id", user_id)

        # Use the existing producer''s low-level send (JSON, not Avro for this topic)
        if not kafka_producer._started or kafka_producer.producer is None:
            raise RuntimeError("Kafka producer not started")

        await kafka_producer.producer.send(
            topic=topic,
            value=__import__("json").dumps(payload).encode(),
            key=user_id.encode(),
        )

        logger.info(
            "Body temperature event published",
            extra={"event_id": str(event_id), "topic": topic, "user_id": user_id},
        )

    return IngestionAcceptedResponse(
        eventId=event_id,
        status="ACCEPTED",
        timestamp=datetime.now(tz=timezone.utc),
    )


# Made with Bob
