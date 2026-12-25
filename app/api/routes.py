import hashlib
import json
import secrets
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.db import get_db
from app.models import Delivery, Endpoint, WebhookEvent
from app.security import Resolver, SSRFBlockedError, get_url_resolver, validate_outbound_url
from app.schemas import (
    DeliveryRead,
    DeliveryStatus,
    EndpointCreate,
    EndpointCreatedRead,
    EndpointRead,
    EndpointUpdate,
    EventCreate,
    EventDetailRead,
    EventRead,
)

router = APIRouter()


@router.get("/health", tags=["health"])
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.post(
    "/endpoints",
    response_model=EndpointCreatedRead,
    status_code=status.HTTP_201_CREATED,
    tags=["endpoints"],
)
async def create_endpoint(
    payload: EndpointCreate,
    db: AsyncSession = Depends(get_db),
    url_resolver: Resolver = Depends(get_url_resolver),
) -> Endpoint:
    try:
        validate_outbound_url(str(payload.url), resolver=url_resolver)
    except SSRFBlockedError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        ) from exc

    endpoint = Endpoint(
        url=str(payload.url),
        description=payload.description,
        signing_secret=f"whsec_{secrets.token_hex(32)}",
        is_active=payload.is_active,
    )
    db.add(endpoint)
    await db.commit()
    await db.refresh(endpoint)
    return endpoint


@router.get("/endpoints", response_model=list[EndpointRead], tags=["endpoints"])
async def list_endpoints(
    is_active: bool | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Endpoint]:
    stmt = select(Endpoint).order_by(Endpoint.created_at.desc()).limit(limit).offset(offset)
    if is_active is not None:
        stmt = stmt.where(Endpoint.is_active == is_active)
    result = await db.execute(stmt)
    return list(result.scalars().all())


@router.get(
    "/endpoints/{endpoint_id}",
    response_model=EndpointRead,
    tags=["endpoints"],
)
async def get_endpoint(
    endpoint_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> Endpoint:
    endpoint = await db.get(Endpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")
    return endpoint


@router.patch(
    "/endpoints/{endpoint_id}",
    response_model=EndpointRead,
    tags=["endpoints"],
)
async def update_endpoint(
    endpoint_id: UUID,
    payload: EndpointUpdate,
    db: AsyncSession = Depends(get_db),
    url_resolver: Resolver = Depends(get_url_resolver),
) -> Endpoint:
    endpoint = await db.get(Endpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")

    update_data = payload.model_dump(exclude_unset=True)
    if "url" in update_data and update_data["url"] is not None:
        validated_url = str(update_data["url"])
        try:
            validate_outbound_url(validated_url, resolver=url_resolver)
        except SSRFBlockedError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=str(exc),
            ) from exc
        update_data["url"] = validated_url

    for field, value in update_data.items():
        setattr(endpoint, field, value)

    await db.commit()
    await db.refresh(endpoint)
    return endpoint


@router.delete(
    "/endpoints/{endpoint_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    tags=["endpoints"],
)
async def delete_endpoint(
    endpoint_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> Response:
    endpoint = await db.get(Endpoint, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")

    await db.delete(endpoint)
    await db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


def _compute_request_hash(event_type: str, payload: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"event_type": event_type, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _resolve_idempotency_conflict(
    existing_event: WebhookEvent,
    request_hash: str,
    response: Response,
) -> WebhookEvent:
    if existing_event.request_hash != request_hash:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Idempotency-Key reused with different request payload",
        )
    response.status_code = status.HTTP_200_OK
    return existing_event


@router.post(
    "/events",
    response_model=EventDetailRead,
    status_code=status.HTTP_201_CREATED,
    tags=["events"],
)
async def ingest_event(
    payload: EventCreate,
    response: Response,
    db: AsyncSession = Depends(get_db),
) -> WebhookEvent:
    request_hash = _compute_request_hash(payload.event_type, payload.payload)

    if payload.endpoint_ids is not None:
        unique_ids = list(dict.fromkeys(payload.endpoint_ids))
        if unique_ids:
            ep_stmt = select(Endpoint).where(Endpoint.id.in_(unique_ids))
            endpoints = list((await db.execute(ep_stmt)).scalars().all())
            found_ids = {ep.id for ep in endpoints}
            missing = [str(eid) for eid in unique_ids if eid not in found_ids]
            if missing:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Endpoints not found: {', '.join(missing)}",
                )
            target_endpoints = [ep for ep in endpoints if ep.is_active]
        else:
            target_endpoints = []
    else:
        ep_stmt = select(Endpoint).where(Endpoint.is_active.is_(True))
        target_endpoints = list((await db.execute(ep_stmt)).scalars().all())

    insert_stmt = (
        pg_insert(WebhookEvent)
        .values(
            event_type=payload.event_type,
            payload=payload.payload,
            idempotency_key=payload.idempotency_key,
            request_hash=request_hash,
        )
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
        .returning(WebhookEvent.id)
    )
    inserted_event_id = (await db.execute(insert_stmt)).scalar_one_or_none()

    if inserted_event_id is None:
        await db.rollback()
        existing_stmt = (
            select(WebhookEvent)
            .options(selectinload(WebhookEvent.deliveries))
            .where(WebhookEvent.idempotency_key == payload.idempotency_key)
        )
        existing_event = (await db.execute(existing_stmt)).scalar_one()
        return _resolve_idempotency_conflict(existing_event, request_hash, response)

    for endpoint in target_endpoints:
        db.add(
            Delivery(
                event_id=inserted_event_id,
                endpoint_id=endpoint.id,
                status="pending",
                attempt_count=0,
            )
        )

    await db.commit()

    reload_stmt = (
        select(WebhookEvent)
        .options(selectinload(WebhookEvent.deliveries))
        .where(WebhookEvent.id == inserted_event_id)
    )
    return (await db.execute(reload_stmt)).scalar_one()


@router.get("/events", response_model=list[EventRead], tags=["events"])
async def list_events(
    event_type: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[WebhookEvent]:
    stmt = (
        select(WebhookEvent)
        .order_by(WebhookEvent.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    if event_type is not None:
        stmt = stmt.where(WebhookEvent.event_type == event_type)
    result = await db.execute(stmt)
    return list(result.scalars().all())


@router.get(
    "/events/{event_id}",
    response_model=EventDetailRead,
    tags=["events"],
)
async def get_event(
    event_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> WebhookEvent:
    stmt = (
        select(WebhookEvent)
        .options(selectinload(WebhookEvent.deliveries))
        .where(WebhookEvent.id == event_id)
    )
    event = (await db.execute(stmt)).scalar_one_or_none()
    if event is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")
    return event


@router.get("/deliveries", response_model=list[DeliveryRead], tags=["deliveries"])
async def list_deliveries(
    event_id: UUID | None = None,
    endpoint_id: UUID | None = None,
    delivery_status: DeliveryStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Delivery]:
    stmt = select(Delivery).order_by(Delivery.created_at.desc()).limit(limit).offset(offset)
    if event_id is not None:
        stmt = stmt.where(Delivery.event_id == event_id)
    if endpoint_id is not None:
        stmt = stmt.where(Delivery.endpoint_id == endpoint_id)
    if delivery_status is not None:
        stmt = stmt.where(Delivery.status == delivery_status)
    result = await db.execute(stmt)
    return list(result.scalars().all())


@router.get(
    "/deliveries/{delivery_id}",
    response_model=DeliveryRead,
    tags=["deliveries"],
)
async def get_delivery(
    delivery_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> Delivery:
    delivery = await db.get(Delivery, delivery_id)
    if delivery is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Delivery not found")
    return delivery


@router.post(
    "/deliveries/{delivery_id}/replay",
    response_model=DeliveryRead,
    tags=["deliveries"],
)
async def replay_delivery(
    delivery_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> Delivery:
    stmt = (
        update(Delivery)
        .where(Delivery.id == delivery_id, Delivery.status == "dead")
        .values(
            status="pending",
            attempt_count=0,
            next_attempt_at=func.now(),
            updated_at=func.now(),
        )
        .returning(Delivery)
    )
    updated = (await db.execute(stmt)).scalar_one_or_none()
    if updated is not None:
        await db.commit()
        return updated

    existing = await db.get(Delivery, delivery_id)
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Delivery not found",
        )
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="Only dead deliveries can be replayed",
    )
