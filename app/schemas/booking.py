import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    email: str
    name: str


class EventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    title: str
    category: str
    venue: str
    starts_at: datetime
    total_seats: int


class SeatOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_id: uuid.UUID
    section: str
    row_label: str
    seat_number: str
    price_cents: int
    status: str
    version: int


class HoldCreateRequest(BaseModel):
    user_id: uuid.UUID
    ttl_seconds: int | None = Field(default=None, ge=1, le=900)


class HoldOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_id: uuid.UUID
    seat_id: uuid.UUID
    user_id: uuid.UUID
    fencing_token: int
    status: str
    expires_at: datetime
    created_at: datetime
    lock_backend: str = "redis+postgres"


class BookingCreateRequest(BaseModel):
    user_id: uuid.UUID
    event_id: uuid.UUID
    seat_id: uuid.UUID
    hold_id: uuid.UUID | None = None
    fencing_token: int | None = None


class BookingOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    user_id: uuid.UUID
    event_id: uuid.UUID
    seat_id: uuid.UUID
    hold_id: uuid.UUID | None = None
    fencing_token: int | None = None
    status: str
    amount_cents: int
    idempotency_key: str | None = None
    created_at: datetime
    confirmed_at: datetime | None = None


class BookingDetailOut(BookingOut):
    payment_status: str | None = None
    refund_reason: str | None = None
