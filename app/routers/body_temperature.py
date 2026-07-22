"""
Body temperature ingestion route handlers.
POST  /health-events/body-temperature         — single reading
POST  /health-events/body-temperature/batch   — batch (max 500)
TEST123PUB-28
"""
from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, status
from opentelemetry import metrics, trace

from app.core.logging import get_logger
from app.middleware.auth import get_current_user
from app.schemas.body_temperature import (
    BatchIngestionResponse,
    BatchRecordResult,
    BodyTemperatureBatchRequest,
    BodyTemperatureIngestionRequest,
    IngestionAcceptedResponse,
)
from app.services.body_temperature import publish_temperature_event, validate_request
from app.services.rate_limiter import check_rate_limits

logger = get_logger(__name__)
tracer = trace.get_tracer(__name__)
meter = metrics.get_meter(__name__)

# OTEL counters
_records_ingested = meter.create_counter(
    "records_ingested_total",
    description="Total body temperature records accepted for ingestion",
)
_records_rejected = meter.create_counter(
    "records_rejected_total",
    description="Total body temperature records rejected at validation",
)
_batch_size_histogram = meter.create_histogram(
    "batch_size",
    description="Distribution of batch ingestion request sizes",
    unit="records",
)

router = APIRouter(
    prefix="/health-events/body-temperature",
    tags=["Body Temperature"],
)


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=IngestionAcceptedResponse,
    summary="Ingest a single body temperature reading",
)
async def ingest_single(
    req: BodyTemperatureIngestionRequest,
    user: dict = Depends(get_current_user),
) -> IngestionAcceptedResponse:
    """
    Validate → rate-limit check → publish to Kafka → return 202.
    Emits OTEL span and structured log on validation failure.
    """
    user_id: str = user.get("sub") or user.get("id") or user.get("email", "unknown")

    with tracer.start_as_current_span("body_temperature.ingest_single") as span:
        span.set_attribute("user.id", user_id)
        span.set_attribute("device.id", req.device_id)
        span.set_attribute("value", req.value)
        span.set_attribute("unit", req.unit.value)

        # 1. Validate
        with tracer.start_as_current_span("body_temperature.validate"):
            err = validate_request(req)
            if err:
                _records_rejected.add(1, {"reason": err.code})
                logger.warning(
                    "Validation failed for single ingestion",
                    extra={"code": err.code, "field": err.field, "user_id": user_id},
                )
                raise HTTPException(status_code=400, detail=err.model_dump(by_alias=True))

        # 2. Rate limit
        with tracer.start_as_current_span("body_temperature.rate_limit"):
            await check_rate_limits(user_id, req.device_id)

        # 3. Publish
        with tracer.start_as_current_span("body_temperature.publish"):
            response = await publish_temperature_event(req, user_id)

        _records_ingested.add(1)
        span.set_attribute("event.id", str(response.event_id))
        return response


@router.post(
    "/batch",
    status_code=status.HTTP_207_MULTI_STATUS,
    response_model=BatchIngestionResponse,
    summary="Ingest a batch of body temperature readings (max 500)",
)
async def ingest_batch(
    batch: BodyTemperatureBatchRequest,
    user: dict = Depends(get_current_user),
) -> BatchIngestionResponse:
    """
    Validate each record independently → publish valid ones → return 207.
    Rate-limit check is performed once per batch (worst-case charge = batch size).
    """
    user_id: str = user.get("sub") or user.get("id") or user.get("email", "unknown")
    count = len(batch.readings)
    _batch_size_histogram.record(count)

    with tracer.start_as_current_span("body_temperature.ingest_batch") as span:
        span.set_attribute("user.id", user_id)
        span.set_attribute("batch.size", count)

        # Single rate-limit check for the batch (charged once per request)
        first = batch.readings[0]
        await check_rate_limits(user_id, first.device_id)

        results: list[BatchRecordResult] = []
        accepted = 0
        rejected = 0

        for idx, reading in enumerate(batch.readings):
            with tracer.start_as_current_span(f"body_temperature.batch_record[{idx}]"):
                err = validate_request(reading)
                if err:
                    _records_rejected.add(1, {"reason": err.code})
                    results.append(BatchRecordResult(index=idx, status="REJECTED", error=err.message))
                    rejected += 1
                    continue

                try:
                    resp = await publish_temperature_event(reading, user_id)
                    _records_ingested.add(1)
                    results.append(BatchRecordResult(index=idx, status="ACCEPTED", eventId=resp.event_id))
                    accepted += 1
                except Exception as exc:
                    _records_rejected.add(1, {"reason": "PUBLISH_ERROR"})
                    logger.error("Batch publish failed for index %d: %s", idx, exc)
                    results.append(BatchRecordResult(index=idx, status="REJECTED", error="Publish error"))
                    rejected += 1

        span.set_attribute("batch.accepted", accepted)
        span.set_attribute("batch.rejected", rejected)
        return BatchIngestionResponse(accepted=accepted, rejected=rejected, results=results)


# Made with Bob
