import asyncio
import hashlib
import hmac
from collections import Counter
from uuid import UUID, uuid4

import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.models import Delivery, DeliveryAttempt
from app.signing import build_webhook_headers, serialize_payload
from app.worker import process_due_deliveries

TEST_DB_URL = settings.test_database_url or settings.database_url


def test_signing_produces_valid_hmac_header() -> None:
    delivery_id = uuid4()
    secret = "whsec_test_secret_123"
    timestamp = 1700000000
    raw_body = serialize_payload({"order_id": "ord_42", "amount": 1500})

    headers = build_webhook_headers(
        delivery_id=delivery_id,
        event_type="order.created",
        signing_secret=secret,
        raw_body_bytes=raw_body,
        timestamp=timestamp,
    )

    expected_signed = f"{timestamp}.{raw_body.decode('utf-8')}"
    expected_hex = hmac.new(
        secret.encode("utf-8"),
        expected_signed.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()

    assert headers["Content-Type"] == "application/json"
    assert headers["X-Webhook-Id"] == str(delivery_id)
    assert headers["X-Webhook-Event"] == "order.created"
    assert headers["X-Webhook-Timestamp"] == str(timestamp)
    assert headers["X-Webhook-Signature"] == f"v1={expected_hex}"


@pytest.mark.asyncio
async def test_worker_delivers_and_records_attempt(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    ep_resp = await client.post(
        "/endpoints",
        json={"url": "https://receiver.example.com/webhooks"},
    )
    assert ep_resp.status_code == 201
    endpoint = ep_resp.json()
    assert endpoint["signing_secret"].startswith("whsec_")
    assert len(endpoint["signing_secret"]) == len("whsec_") + 64

    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.created", "payload": {"order_id": "ord_100"}},
    )
    assert ev_resp.status_code == 201
    delivery_id = ev_resp.json()["deliveries"][0]["id"]

    received: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        received.append(request)
        return httpx.Response(200, json={"ok": True})

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        processed = await process_due_deliveries(session_factory, http_client, batch_size=10)

    assert processed == 1
    assert len(received) == 1

    req = received[0]
    assert req.headers["X-Webhook-Id"] == delivery_id
    assert req.headers["X-Webhook-Event"] == "order.created"
    assert req.headers["Content-Type"] == "application/json"

    ts = req.headers["X-Webhook-Timestamp"]
    expected_signed = f"{ts}.{req.content.decode('utf-8')}"
    expected_sig = hmac.new(
        endpoint["signing_secret"].encode("utf-8"),
        expected_signed.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    assert req.headers["X-Webhook-Signature"] == f"v1={expected_sig}"

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == UUID(delivery_id)))
    ).scalar_one()
    assert delivery.status == "delivered"
    assert delivery.attempt_count == 1

    attempts = (
        await db_session.execute(
            select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == UUID(delivery_id))
        )
    ).scalars().all()
    assert len(attempts) == 1
    assert attempts[0].attempt_number == 1
    assert attempts[0].http_status == 200
    assert attempts[0].latency_ms is not None
    assert attempts[0].error_message is None


@pytest.mark.asyncio
async def test_worker_handles_timeout_cleanly(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://slow.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.updated", "payload": {"order_id": "ord_timeout"}},
    )
    delivery_id = ev_resp.json()["deliveries"][0]["id"]

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out reading response", request=request)

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        processed = await process_due_deliveries(session_factory, http_client, batch_size=10)

    assert processed == 1

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == UUID(delivery_id)))
    ).scalar_one()
    assert delivery.status == "pending"
    assert delivery.attempt_count == 1

    attempts = (
        await db_session.execute(
            select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == UUID(delivery_id))
        )
    ).scalars().all()
    assert len(attempts) == 1
    assert attempts[0].http_status is None
    assert attempts[0].error_message
    assert "timed out" in attempts[0].error_message


@pytest.mark.asyncio
async def test_worker_handles_non_2xx_response(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://broken.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "invoice.failed", "payload": {"invoice_id": "inv_500"}},
    )
    delivery_id = ev_resp.json()["deliveries"][0]["id"]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="internal server error")

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        processed = await process_due_deliveries(session_factory, http_client, batch_size=10)

    assert processed == 1

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == UUID(delivery_id)))
    ).scalar_one()
    assert delivery.status == "pending"
    assert delivery.status != "processing"
    assert delivery.attempt_count == 1

    attempts = (
        await db_session.execute(
            select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == UUID(delivery_id))
        )
    ).scalars().all()
    assert len(attempts) == 1
    assert attempts[0].http_status == 500
    assert attempts[0].error_message is not None


@pytest.mark.asyncio
async def test_two_concurrent_workers_no_duplicate_delivery(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://fanout.example.com/hook"})

    for i in range(20):
        resp = await client.post(
            "/events",
            json={"event_type": "batch.item", "payload": {"index": i}},
        )
        assert resp.status_code == 201

    dispatched_ids: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.01)
        dispatched_ids.append(request.headers["X-Webhook-Id"])
        return httpx.Response(200, json={"ok": True})

    engine_a = create_async_engine(TEST_DB_URL, poolclass=NullPool, echo=False)
    engine_b = create_async_engine(TEST_DB_URL, poolclass=NullPool, echo=False)
    factory_a = async_sessionmaker(bind=engine_a, class_=AsyncSession, expire_on_commit=False)
    factory_b = async_sessionmaker(bind=engine_b, class_=AsyncSession, expire_on_commit=False)

    async def run_until_empty(factory: async_sessionmaker[AsyncSession]) -> int:
        total = 0
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
            while True:
                count = await process_due_deliveries(factory, http_client, batch_size=5)
                if count == 0:
                    return total
                total += count

    try:
        count_a, count_b = await asyncio.gather(
            run_until_empty(factory_a),
            run_until_empty(factory_b),
        )
    finally:
        await engine_a.dispose()
        await engine_b.dispose()

    assert count_a + count_b == 20
    assert len(dispatched_ids) == 20
    assert all(c == 1 for c in Counter(dispatched_ids).values())

    deliveries = (await db_session.execute(select(Delivery))).scalars().all()
    assert len(deliveries) == 20
    assert all(d.status == "delivered" for d in deliveries)
    assert all(d.attempt_count == 1 for d in deliveries)

    attempts = (await db_session.execute(select(DeliveryAttempt))).scalars().all()
    assert len(attempts) == 20
