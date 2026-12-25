import asyncio
from datetime import datetime
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
async def test_health(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.asyncio
async def test_schema_uses_uuid_pks_and_timestamptz(db_session: AsyncSession) -> None:
    result = await db_session.execute(
        text(
            """
            SELECT table_name, column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name IN ('endpoints', 'webhook_events', 'deliveries')
              AND column_name IN ('id', 'created_at', 'updated_at')
            """
        )
    )
    rows = {(row.table_name, row.column_name): row.data_type for row in result}

    for table in ("endpoints", "webhook_events", "deliveries"):
        assert rows[(table, "id")] == "uuid"
        assert rows[(table, "created_at")] == "timestamp with time zone"

    assert rows[("endpoints", "updated_at")] == "timestamp with time zone"
    assert rows[("deliveries", "updated_at")] == "timestamp with time zone"


@pytest.mark.asyncio
async def test_endpoint_crud(client: AsyncClient) -> None:
    create_resp = await client.post(
        "/endpoints",
        json={
            "url": "https://example.com/webhooks",
            "description": "Primary receiver",
            "is_active": True,
        },
    )
    assert create_resp.status_code == 201
    created = create_resp.json()

    endpoint_id = UUID(created["id"])
    assert created["url"] == "https://example.com/webhooks"
    assert created["description"] == "Primary receiver"
    assert created["is_active"] is True
    assert datetime.fromisoformat(created["created_at"]).tzinfo is not None
    assert datetime.fromisoformat(created["updated_at"]).tzinfo is not None

    list_resp = await client.get("/endpoints")
    assert list_resp.status_code == 200
    assert len(list_resp.json()) == 1

    get_resp = await client.get(f"/endpoints/{endpoint_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["id"] == str(endpoint_id)

    patch_resp = await client.patch(
        f"/endpoints/{endpoint_id}",
        json={"description": "Updated receiver", "is_active": False},
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["description"] == "Updated receiver"
    assert patch_resp.json()["is_active"] is False

    delete_resp = await client.delete(f"/endpoints/{endpoint_id}")
    assert delete_resp.status_code == 204

    missing_resp = await client.get(f"/endpoints/{endpoint_id}")
    assert missing_resp.status_code == 404


@pytest.mark.asyncio
async def test_endpoint_validation_rejects_invalid_url(client: AsyncClient) -> None:
    response = await client.post("/endpoints", json={"url": "not-a-valid-url"})
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_ingest_event_fans_out_to_active_endpoints_only(client: AsyncClient) -> None:
    active_ep = (
        await client.post("/endpoints", json={"url": "https://a.example.com/hook", "is_active": True})
    ).json()
    inactive_ep = (
        await client.post("/endpoints", json={"url": "https://b.example.com/hook", "is_active": False})
    ).json()

    event_resp = await client.post(
        "/events",
        json={
            "event_type": "order.created",
            "payload": {"order_id": "ord_123", "amount": 4900},
            "idempotency_key": "idem-order-123",
        },
    )
    assert event_resp.status_code == 201
    event = event_resp.json()

    UUID(event["id"])
    assert event["event_type"] == "order.created"
    assert event["payload"] == {"order_id": "ord_123", "amount": 4900}
    assert event["idempotency_key"] == "idem-order-123"
    assert len(event["deliveries"]) == 1

    delivery = event["deliveries"][0]
    UUID(delivery["id"])
    assert delivery["endpoint_id"] == active_ep["id"]
    assert delivery["endpoint_id"] != inactive_ep["id"]
    assert delivery["status"] == "pending"
    assert delivery["attempt_count"] == 0

    replay_resp = await client.post(
        "/events",
        json={
            "event_type": "order.created",
            "payload": {"order_id": "ord_123", "amount": 4900},
            "idempotency_key": "idem-order-123",
        },
    )
    assert replay_resp.status_code == 200
    assert replay_resp.json()["id"] == event["id"]
    assert len(replay_resp.json()["deliveries"]) == 1

    deliveries_resp = await client.get(
        "/deliveries",
        params={"event_id": event["id"], "status": "pending"},
    )
    assert deliveries_resp.status_code == 200
    assert len(deliveries_resp.json()) == 1


@pytest.mark.asyncio
async def test_ingest_event_with_explicit_endpoint_ids(client: AsyncClient) -> None:
    ep1 = (await client.post("/endpoints", json={"url": "https://one.example.com/hook"})).json()
    await client.post("/endpoints", json={"url": "https://two.example.com/hook"})

    resp = await client.post(
        "/events",
        json={
            "event_type": "invoice.paid",
            "payload": {"invoice_id": "inv_1"},
            "endpoint_ids": [ep1["id"]],
        },
    )
    assert resp.status_code == 201
    event = resp.json()
    assert len(event["deliveries"]) == 1
    assert event["deliveries"][0]["endpoint_id"] == ep1["id"]

    missing_resp = await client.post(
        "/events",
        json={
            "event_type": "invoice.paid",
            "payload": {"invoice_id": "inv_2"},
            "endpoint_ids": [str(uuid4())],
        },
    )
    assert missing_resp.status_code == 404


@pytest.mark.asyncio
async def test_deleting_endpoint_cascades_deliveries(client: AsyncClient) -> None:
    ep = (await client.post("/endpoints", json={"url": "https://cascade.example.com/hook"})).json()
    event = (
        await client.post(
            "/events",
            json={"event_type": "user.created", "payload": {"user_id": "u_1"}},
        )
    ).json()
    delivery_id = event["deliveries"][0]["id"]

    del_resp = await client.delete(f"/endpoints/{ep['id']}")
    assert del_resp.status_code == 204

    get_delivery = await client.get(f"/deliveries/{delivery_id}")
    assert get_delivery.status_code == 404


@pytest.mark.asyncio
async def test_ingest_event_idempotency_key_conflict(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://conflict.example.com/hook"})

    first_resp = await client.post(
        "/events",
        json={
            "event_type": "order.created",
            "payload": {"order_id": "123"},
            "idempotency_key": "idem-conflict-1",
        },
    )
    assert first_resp.status_code == 201
    original_event = first_resp.json()

    conflict_resp = await client.post(
        "/events",
        json={
            "event_type": "order.created",
            "payload": {"order_id": "999"},
            "idempotency_key": "idem-conflict-1",
        },
    )
    assert conflict_resp.status_code == 409
    assert (
        conflict_resp.json()["detail"]
        == "Idempotency-Key reused with different request payload"
    )

    count = (await db_session.execute(text("SELECT COUNT(*) FROM webhook_events"))).scalar_one()
    assert count == 1

    stored_resp = await client.get(f"/events/{original_event['id']}")
    assert stored_resp.status_code == 200
    assert stored_resp.json()["payload"] == {"order_id": "123"}


@pytest.mark.asyncio
async def test_ingest_event_concurrent_same_key(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    await client.post("/endpoints", json={"url": "https://concurrent.example.com/hook"})

    body = {
        "event_type": "order.created",
        "payload": {"order_id": "concurrent-1"},
        "idempotency_key": "idem-concurrent-key",
    }
    responses = await asyncio.gather(*(client.post("/events", json=body) for _ in range(5)))

    status_codes = sorted(r.status_code for r in responses)
    assert status_codes == [200, 200, 200, 200, 201]

    event_ids = {r.json()["id"] for r in responses}
    assert len(event_ids) == 1

    count = (await db_session.execute(text("SELECT COUNT(*) FROM webhook_events"))).scalar_one()
    assert count == 1
