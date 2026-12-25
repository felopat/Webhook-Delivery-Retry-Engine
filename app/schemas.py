from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

DeliveryStatus = Literal["pending", "processing", "delivered", "failed", "dead"]


class EndpointCreate(BaseModel):
    url: HttpUrl
    description: str | None = Field(default=None, max_length=1000)
    is_active: bool = True


class EndpointUpdate(BaseModel):
    url: HttpUrl | None = None
    description: str | None = Field(default=None, max_length=1000)
    is_active: bool | None = None


class EndpointRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    url: str
    description: str | None
    is_active: bool
    created_at: datetime
    updated_at: datetime


class EndpointCreatedRead(EndpointRead):
    signing_secret: str


class DeliveryRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_id: UUID
    endpoint_id: UUID
    status: DeliveryStatus
    attempt_count: int
    next_attempt_at: datetime
    created_at: datetime
    updated_at: datetime


class EventCreate(BaseModel):
    event_type: str = Field(min_length=1, max_length=255)
    payload: dict[str, Any]
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=255)
    endpoint_ids: list[UUID] | None = None


class EventRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_type: str
    payload: dict[str, Any]
    idempotency_key: str | None
    created_at: datetime


class EventDetailRead(EventRead):
    deliveries: list[DeliveryRead] = Field(default_factory=list)
