import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Delivery, DeliveryAttempt, Endpoint, WebhookEvent
from app.security import SSRFBlockedError, validate_outbound_url
from app.worker import process_due_deliveries


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/hook",
        "http://169.254.169.254/latest/meta-data",
        "http://10.0.0.5/hook",
        "http://localhost:8000/health",
    ],
)
def test_ssrf_blocks_private_and_loopback_ips(url: str) -> None:
    with pytest.raises(SSRFBlockedError):
        validate_outbound_url(url)


def test_ssrf_allows_public_ip() -> None:
    validate_outbound_url(
        "https://public.example.com/webhooks",
        resolver=lambda host: ["93.184.216.34"],
    )


@pytest.mark.asyncio
async def test_create_endpoint_rejects_ssrf_url(client: AsyncClient) -> None:
    response = await client.post("/endpoints", json={"url": "http://127.0.0.1:9000/hook"})
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_worker_blocks_ssrf_without_http_call_and_marks_dead(
    db_session: AsyncSession,
) -> None:
    endpoint = Endpoint(
        url="http://169.254.169.254/latest/meta-data",
        signing_secret="whsec_ssrf_test_secret",
        is_active=True,
    )
    event = WebhookEvent(
        event_type="security.probe",
        payload={"test": True},
        request_hash="0" * 64,
    )
    db_session.add_all([endpoint, event])
    await db_session.flush()

    delivery = Delivery(
        event_id=event.id,
        endpoint_id=endpoint.id,
        status="pending",
        attempt_count=0,
    )
    db_session.add(delivery)
    await db_session.commit()
    delivery_id = delivery.id

    http_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200)

    session_factory = async_sessionmaker(
        bind=db_session.bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
        follow_redirects=False,
    ) as http_client:
        processed = await process_due_deliveries(session_factory, http_client)

    assert processed == 1
    assert http_calls == 0

    await db_session.refresh(delivery)
    assert delivery.status == "dead"
    assert delivery.attempt_count == 1

    attempts = (
        await db_session.execute(
            select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == delivery_id)
        )
    ).scalars().all()
    assert len(attempts) == 1
    assert attempts[0].http_status is None
    assert attempts[0].error_message is not None
    assert "SSRF" in attempts[0].error_message
