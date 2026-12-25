import asyncio
import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db import AsyncSessionLocal
from app.logging_config import configure_logging
from app.models import Delivery, DeliveryAttempt, Endpoint, WebhookEvent
from app.security import Resolver, SSRFBlockedError, validate_outbound_url
from app.signing import build_webhook_headers, serialize_payload

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT = httpx.Timeout(connect=3.0, read=5.0, write=5.0, pool=3.0)
DEFAULT_MAX_ATTEMPTS = 5
MAX_BACKOFF_SECONDS = 300
ERROR_MESSAGE_MAX_LENGTH = 1024
POLL_INTERVAL_SECONDS = 1.0


def compute_next_attempt_at(
    attempt_number: int,
    now: datetime,
    rng: Callable[[float, float], float] = random.uniform,
) -> datetime:
    base_delay = min(MAX_BACKOFF_SECONDS, 2**attempt_number)
    jitter = rng(0.0, float(base_delay))
    return now + timedelta(seconds=jitter)


def is_retryable_status(http_status: int | None) -> bool:
    return http_status is None or http_status >= 500 or http_status in (408, 429)


@dataclass(frozen=True)
class ClaimedDelivery:
    delivery_id: UUID
    attempt_number: int
    endpoint_url: str
    signing_secret: str
    event_type: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class DispatchResult:
    delivery_id: UUID
    attempt_number: int
    http_status: int | None
    latency_ms: int
    error_message: str | None
    final_status: str
    next_attempt_at: datetime | None = None


async def _claim_due_deliveries(
    session_factory: async_sessionmaker[AsyncSession],
    batch_size: int,
) -> list[ClaimedDelivery]:
    async with session_factory() as session:
        claim_cte = (
            select(Delivery.id)
            .where(Delivery.status == "pending", Delivery.next_attempt_at <= func.now())
            .order_by(Delivery.next_attempt_at.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
            .cte("claimed_deliveries")
        )
        update_stmt = (
            update(Delivery)
            .where(Delivery.id == claim_cte.c.id)
            .values(
                status="processing",
                attempt_count=Delivery.attempt_count + 1,
                updated_at=func.now(),
            )
            .returning(
                Delivery.id,
                Delivery.attempt_count,
                Delivery.endpoint_id,
                Delivery.event_id,
            )
        )
        updated_rows = (await session.execute(update_stmt)).all()
        if not updated_rows:
            await session.commit()
            return []

        endpoint_ids = {row.endpoint_id for row in updated_rows}
        event_ids = {row.event_id for row in updated_rows}

        ep_rows = (
            await session.execute(select(Endpoint).where(Endpoint.id.in_(endpoint_ids)))
        ).scalars().all()
        endpoints_by_id = {ep.id: ep for ep in ep_rows}

        ev_rows = (
            await session.execute(select(WebhookEvent).where(WebhookEvent.id.in_(event_ids)))
        ).scalars().all()
        events_by_id = {ev.id: ev for ev in ev_rows}

        claimed = [
            ClaimedDelivery(
                delivery_id=row.id,
                attempt_number=row.attempt_count,
                endpoint_url=endpoints_by_id[row.endpoint_id].url,
                signing_secret=endpoints_by_id[row.endpoint_id].signing_secret,
                event_type=events_by_id[row.event_id].event_type,
                payload=events_by_id[row.event_id].payload,
            )
            for row in updated_rows
        ]
        await session.commit()
        return claimed


async def _dispatch_delivery(
    item: ClaimedDelivery,
    http_client: httpx.AsyncClient,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    url_resolver: Resolver | None = None,
) -> DispatchResult:
    try:
        validate_outbound_url(item.endpoint_url, resolver=url_resolver)
    except SSRFBlockedError as exc:
        error_text = f"SSRF blocked: {exc}"
        return DispatchResult(
            delivery_id=item.delivery_id,
            attempt_number=item.attempt_number,
            http_status=None,
            latency_ms=0,
            error_message=error_text[:ERROR_MESSAGE_MAX_LENGTH],
            final_status="dead",
        )

    raw_body = serialize_payload(item.payload)
    headers = build_webhook_headers(
        delivery_id=item.delivery_id,
        event_type=item.event_type,
        signing_secret=item.signing_secret,
        raw_body_bytes=raw_body,
    )

    start = time.perf_counter()
    http_status: int | None = None
    error_message: str | None = None
    try:
        response = await http_client.post(
            item.endpoint_url,
            content=raw_body,
            headers=headers,
            timeout=DEFAULT_TIMEOUT,
            follow_redirects=False,
        )
        latency_ms = int((time.perf_counter() - start) * 1000)
        http_status = response.status_code
        if 200 <= response.status_code < 300:
            return DispatchResult(
                delivery_id=item.delivery_id,
                attempt_number=item.attempt_number,
                http_status=http_status,
                latency_ms=latency_ms,
                error_message=None,
                final_status="delivered",
            )
        error_text = f"HTTP {response.status_code}: {response.text}".strip()
        error_message = error_text[:ERROR_MESSAGE_MAX_LENGTH]
    except httpx.HTTPError as exc:
        latency_ms = int((time.perf_counter() - start) * 1000)
        error_text = str(exc) or exc.__class__.__name__
        error_message = error_text[:ERROR_MESSAGE_MAX_LENGTH]

    if is_retryable_status(http_status) and item.attempt_number < max_attempts:
        return DispatchResult(
            delivery_id=item.delivery_id,
            attempt_number=item.attempt_number,
            http_status=http_status,
            latency_ms=latency_ms,
            error_message=error_message,
            final_status="pending",
            next_attempt_at=compute_next_attempt_at(item.attempt_number, datetime.now(UTC)),
        )

    return DispatchResult(
        delivery_id=item.delivery_id,
        attempt_number=item.attempt_number,
        http_status=http_status,
        latency_ms=latency_ms,
        error_message=error_message,
        final_status="dead",
    )


async def _record_result(
    session_factory: async_sessionmaker[AsyncSession],
    result: DispatchResult,
) -> None:
    async with session_factory() as session:
        # Preserve attempt history across DLQ replays where attempt_count resets to 0.
        last_attempt = (
            await session.execute(
                select(func.max(DeliveryAttempt.attempt_number)).where(
                    DeliveryAttempt.delivery_id == result.delivery_id
                )
            )
        ).scalar_one_or_none()
        next_attempt_number = (last_attempt or 0) + 1

        session.add(
            DeliveryAttempt(
                delivery_id=result.delivery_id,
                attempt_number=next_attempt_number,
                http_status=result.http_status,
                latency_ms=result.latency_ms,
                error_message=result.error_message,
            )
        )
        update_values: dict[str, Any] = {
            "status": result.final_status,
            "updated_at": func.now(),
        }
        if result.next_attempt_at is not None:
            update_values["next_attempt_at"] = result.next_attempt_at

        await session.execute(
            update(Delivery)
            .where(Delivery.id == result.delivery_id)
            .values(**update_values)
        )
        await session.commit()


async def process_due_deliveries(
    session_factory: async_sessionmaker[AsyncSession],
    http_client: httpx.AsyncClient,
    batch_size: int = 10,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    url_resolver: Resolver | None = None,
) -> int:
    claimed = await _claim_due_deliveries(session_factory, batch_size=batch_size)
    if not claimed:
        return 0

    for item in claimed:
        result = await _dispatch_delivery(
            item,
            http_client,
            max_attempts=max_attempts,
            url_resolver=url_resolver,
        )
        await _record_result(session_factory, result)
        logger.info(
            "delivery_finished",
            extra={
                "event": "delivery_finished",
                "delivery_id": str(result.delivery_id),
                "attempt_number": result.attempt_number,
                "status": result.final_status,
                "http_status": result.http_status,
                "latency_ms": result.latency_ms,
            },
        )

    return len(claimed)


async def run_worker(
    poll_interval: float = POLL_INTERVAL_SECONDS,
    batch_size: int = 10,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> None:
    async with httpx.AsyncClient(
        timeout=DEFAULT_TIMEOUT,
        follow_redirects=False,
    ) as http_client:
        logger.info("Webhook delivery worker started (poll_interval=%.2fs)", poll_interval)
        while True:
            processed = await process_due_deliveries(
                AsyncSessionLocal,
                http_client,
                batch_size=batch_size,
                max_attempts=max_attempts,
            )
            if processed == 0:
                await asyncio.sleep(poll_interval)


if __name__ == "__main__":
    configure_logging()
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        logger.info("Webhook delivery worker stopped")
