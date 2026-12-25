from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Delivery, DeliveryAttempt
from app.worker import compute_next_attempt_at, process_due_deliveries


def test_compute_next_attempt_at_caps_and_applies_jitter() -> None:
    now = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)

    # Full-range deterministic RNG returning the upper bound verifies base delay progression
    upper = lambda low, high: high  # noqa: E731
    assert compute_next_attempt_at(1, now, rng=upper) == now + timedelta(seconds=2)
    assert compute_next_attempt_at(2, now, rng=upper) == now + timedelta(seconds=4)
    assert compute_next_attempt_at(3, now, rng=upper) == now + timedelta(seconds=8)
    assert compute_next_attempt_at(4, now, rng=upper) == now + timedelta(seconds=16)
    assert compute_next_attempt_at(10, now, rng=upper) == now + timedelta(seconds=300)


async def _make_due_now(db_session: AsyncSession, delivery_id: UUID) -> None:
    await db_session.execute(
        update(Delivery)
        .where(Delivery.id == delivery_id)
        .values(next_attempt_at=datetime.now(UTC) - timedelta(seconds=1))
    )
    await db_session.commit()


@pytest.mark.asyncio
async def test_worker_retries_then_delivers(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://flaky.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.created", "payload": {"order_id": "ord_retry"}},
    )
    delivery_id = UUID(ev_resp.json()["deliveries"][0]["id"])

    call_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return httpx.Response(500, text="temporary failure")
        if call_count == 2:
            raise httpx.ReadTimeout("read timed out", request=request)
        return httpx.Response(200, json={"ok": True})

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 1
        await _make_due_now(db_session, delivery_id)

        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 1
        await _make_due_now(db_session, delivery_id)

        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 1

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == delivery_id))
    ).scalar_one()
    assert delivery.status == "delivered"
    assert delivery.attempt_count == 3

    attempts = (
        await db_session.execute(
            select(DeliveryAttempt)
            .where(DeliveryAttempt.delivery_id == delivery_id)
            .order_by(DeliveryAttempt.attempt_number.asc())
        )
    ).scalars().all()
    assert [a.attempt_number for a in attempts] == [1, 2, 3]
    assert [a.http_status for a in attempts] == [500, None, 200]


@pytest.mark.asyncio
async def test_worker_marks_dead_after_max_attempts(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://always500.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.failed", "payload": {"order_id": "ord_dead"}},
    )
    delivery_id = UUID(ev_resp.json()["deliveries"][0]["id"])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="still broken")

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        for _ in range(3):
            await _make_due_now(db_session, delivery_id)
            assert await process_due_deliveries(session_factory, http_client, max_attempts=3) == 1

        # 4th pass must claim 0 rows because delivery is now dead
        assert await process_due_deliveries(session_factory, http_client, max_attempts=3) == 0

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == delivery_id))
    ).scalar_one()
    assert delivery.status == "dead"
    assert delivery.attempt_count == 3


@pytest.mark.asyncio
async def test_worker_does_not_retry_permanent_4xx(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://gone.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.created", "payload": {"order_id": "ord_404"}},
    )
    delivery_id = UUID(ev_resp.json()["deliveries"][0]["id"])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="not found")

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 1
        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 0

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == delivery_id))
    ).scalar_one()
    assert delivery.status == "dead"
    assert delivery.attempt_count == 1


@pytest.mark.asyncio
async def test_replay_dead_delivery_requeues_and_delivers(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://replay.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.created", "payload": {"order_id": "ord_replay"}},
    )
    delivery_id = UUID(ev_resp.json()["deliveries"][0]["id"])

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    def fail_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="endpoint missing")

    async with httpx.AsyncClient(transport=httpx.MockTransport(fail_handler)) as http_client:
        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 1

    replay_resp = await client.post(f"/deliveries/{delivery_id}/replay")
    assert replay_resp.status_code == 200
    replayed = replay_resp.json()
    assert replayed["status"] == "pending"
    assert replayed["attempt_count"] == 0

    def ok_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_handler)) as http_client:
        assert await process_due_deliveries(session_factory, http_client, max_attempts=5) == 1

    delivery = (
        await db_session.execute(select(Delivery).where(Delivery.id == delivery_id))
    ).scalar_one()
    assert delivery.status == "delivered"
    assert delivery.attempt_count == 1

    attempts = (
        await db_session.execute(
            select(DeliveryAttempt)
            .where(DeliveryAttempt.delivery_id == delivery_id)
            .order_by(DeliveryAttempt.attempt_number.asc())
        )
    ).scalars().all()
    assert [a.http_status for a in attempts] == [404, 200]


@pytest.mark.asyncio
async def test_replay_rejects_non_dead_and_missing(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://check.example.com/hook"})
    ev_resp = await client.post(
        "/events",
        json={"event_type": "order.created", "payload": {"order_id": "ord_check"}},
    )
    delivery_id = UUID(ev_resp.json()["deliveries"][0]["id"])

    # Pending delivery -> 409 Conflict
    pending_resp = await client.post(f"/deliveries/{delivery_id}/replay")
    assert pending_resp.status_code == 409
    assert pending_resp.json()["detail"] == "Only dead deliveries can be replayed"

    # Deliver it -> 409 Conflict on delivered
    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(200))
    ) as http_client:
        assert await process_due_deliveries(session_factory, http_client) == 1

    delivered_resp = await client.post(f"/deliveries/{delivery_id}/replay")
    assert delivered_resp.status_code == 409
    assert delivered_resp.json()["detail"] == "Only dead deliveries can be replayed"

    # Missing UUID -> 404 Not Found
    missing_resp = await client.post(f"/deliveries/{uuid4()}/replay")
    assert missing_resp.status_code == 404
