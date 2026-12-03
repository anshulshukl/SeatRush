import json
import uuid
from pathlib import Path
from typing import Annotated

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response, status
from fastapi.responses import HTMLResponse, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.db import get_db_session
from app.core.logging import get_request_id
from app.core.redis_client import (
    event_seats_cache_key,
    events_cache_key,
    get_redis_client,
    is_redis_outage,
)
from app.models import Booking, Event, Payment, Seat, User
from app.schemas.booking import (
    BookingCreateRequest,
    BookingDetailOut,
    BookingOut,
    EventOut,
    HoldCreateRequest,
    HoldOut,
    SeatOut,
    UserOut,
)
from app.services.booking_service import book_held_seat, book_seat
from app.services.hold_service import acquire_seat_hold, release_seat_hold
from app.services.idempotency_service import acquire_idempotency_slot, compute_request_hash

router = APIRouter()
DbSession = Annotated[AsyncSession, Depends(get_db_session)]
RedisClient = Annotated[aioredis.Redis | None, Depends(get_redis_client)]
UI_INDEX_HTML = (Path(__file__).resolve().parent.parent / "static" / "index.html").read_text(
    encoding="utf-8"
)


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
async def ui_index() -> HTMLResponse:
    return HTMLResponse(content=UI_INDEX_HTML)


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "strategy": settings.booking_strategy}


@router.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


async def _invalidate_seats_cache(
    redis_client: aioredis.Redis | None,
    event_id: uuid.UUID,
) -> None:
    if redis_client is None or not settings.read_cache_enabled:
        return
    try:
        await redis_client.delete(event_seats_cache_key(str(event_id)))
    except Exception as exc:
        if not is_redis_outage(exc):
            raise


@router.get("/users", response_model=list[UserOut])
async def list_users(
    session: DbSession,
    limit: Annotated[int, Query(ge=1, le=500)] = 200,
) -> list[User]:
    stmt = select(User).order_by(User.created_at).limit(limit)
    return list((await session.execute(stmt)).scalars().all())


@router.get("/events", response_model=list[EventOut])
async def list_events(
    response: Response,
    session: DbSession,
    redis_client: RedisClient,
) -> Response | list[EventOut]:
    cache_key = events_cache_key()
    if settings.read_cache_enabled and redis_client is not None:
        try:
            cached = await redis_client.get(cache_key)
            if cached is not None:
                return JSONResponse(
                    content=json.loads(cached),
                    headers={"X-Cache": "HIT"},
                )
        except Exception as exc:
            if not is_redis_outage(exc):
                raise

    stmt = select(Event).order_by(Event.starts_at)
    events = [EventOut.model_validate(e) for e in (await session.execute(stmt)).scalars().all()]

    if settings.read_cache_enabled and redis_client is not None:
        try:
            serialized = json.dumps([e.model_dump(mode="json") for e in events])
            await redis_client.set(cache_key, serialized, ex=settings.read_cache_ttl_seconds)
            response.headers["X-Cache"] = "MISS"
        except Exception as exc:
            if not is_redis_outage(exc):
                raise
            response.headers["X-Cache"] = "BYPASS"
    else:
        response.headers["X-Cache"] = "BYPASS"

    return events


@router.get("/events/{event_id}/seats", response_model=list[SeatOut])
async def list_event_seats(
    event_id: uuid.UUID,
    response: Response,
    session: DbSession,
    redis_client: RedisClient,
) -> Response | list[SeatOut]:
    cache_key = event_seats_cache_key(str(event_id))
    if settings.read_cache_enabled and redis_client is not None:
        try:
            cached = await redis_client.get(cache_key)
            if cached is not None:
                return JSONResponse(
                    content=json.loads(cached),
                    headers={"X-Cache": "HIT"},
                )
        except Exception as exc:
            if not is_redis_outage(exc):
                raise

    event = await session.get(Event, event_id)
    if event is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")
    stmt = (
        select(Seat)
        .where(Seat.event_id == event_id)
        .order_by(Seat.section, Seat.row_label, Seat.seat_number)
    )
    seats = [SeatOut.model_validate(s) for s in (await session.execute(stmt)).scalars().all()]

    if settings.read_cache_enabled and redis_client is not None:
        try:
            serialized = json.dumps([s.model_dump(mode="json") for s in seats])
            await redis_client.set(cache_key, serialized, ex=settings.read_cache_ttl_seconds)
            response.headers["X-Cache"] = "MISS"
        except Exception as exc:
            if not is_redis_outage(exc):
                raise
            response.headers["X-Cache"] = "BYPASS"
    else:
        response.headers["X-Cache"] = "BYPASS"

    return seats


@router.post(
    "/events/{event_id}/seats/{seat_id}/hold",
    response_model=HoldOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_hold(
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    payload: HoldCreateRequest,
    session: DbSession,
    redis_client: RedisClient,
) -> HoldOut:
    hold, lock_backend = await acquire_seat_hold(
        session,
        redis_client,
        user_id=payload.user_id,
        event_id=event_id,
        seat_id=seat_id,
        ttl_seconds=payload.ttl_seconds,
    )
    await _invalidate_seats_cache(redis_client, event_id)
    out = HoldOut.model_validate(hold)
    out.lock_backend = lock_backend
    return out


@router.delete("/holds/{hold_id}", response_model=HoldOut)
async def delete_hold(
    hold_id: uuid.UUID,
    session: DbSession,
    redis_client: RedisClient,
    user_id: Annotated[uuid.UUID, Query()],
) -> HoldOut:
    hold = await release_seat_hold(
        session,
        redis_client,
        hold_id=hold_id,
        user_id=user_id,
    )
    await _invalidate_seats_cache(redis_client, hold.event_id)
    return HoldOut.model_validate(hold)


@router.post("/bookings", response_model=BookingOut, status_code=status.HTTP_201_CREATED)
async def create_booking(
    payload: BookingCreateRequest,
    session: DbSession,
    redis_client: RedisClient,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    x_request_id: Annotated[str | None, Header(alias="X-Request-ID")] = None,
) -> Response | BookingOut:
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Idempotency-Key header is required",
        )

    clean_key = idempotency_key.strip()
    req_hash = compute_request_hash(payload.model_dump(mode="json"))
    slot_or_replay = await acquire_idempotency_slot(
        session,
        user_id=payload.user_id,
        endpoint="POST /bookings",
        idempotency_key=clean_key,
        request_hash=req_hash,
    )
    if isinstance(slot_or_replay, tuple):
        replay_status, replay_body = slot_or_replay
        return JSONResponse(
            status_code=replay_status,
            content=replay_body,
            headers={"X-Idempotency-Replayed": "true"},
        )

    slot_id = slot_or_replay

    if payload.hold_id is not None:
        if payload.fencing_token is None:
            await session.rollback()
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="fencing_token is required when booking a held seat",
            )
        booking = await book_held_seat(
            session,
            redis_client,
            user_id=payload.user_id,
            event_id=payload.event_id,
            seat_id=payload.seat_id,
            hold_id=payload.hold_id,
            fencing_token=payload.fencing_token,
            idempotency_key=clean_key,
            idempotency_slot_id=slot_id,
            request_id=x_request_id or get_request_id(),
        )
        await _invalidate_seats_cache(redis_client, payload.event_id)
        return BookingOut.model_validate(booking)

    booking = await book_seat(
        session,
        strategy=settings.booking_strategy,
        user_id=payload.user_id,
        event_id=payload.event_id,
        seat_id=payload.seat_id,
        idempotency_key=clean_key,
        idempotency_slot_id=slot_id,
    )
    await _invalidate_seats_cache(redis_client, payload.event_id)
    return BookingOut.model_validate(booking)


@router.get("/bookings/{booking_id}", response_model=BookingDetailOut)
async def get_booking(booking_id: uuid.UUID, session: DbSession) -> BookingDetailOut:
    booking = await session.get(Booking, booking_id)
    if booking is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Booking not found")

    pay_stmt = (
        select(Payment)
        .where(Payment.booking_id == booking_id)
        .order_by(Payment.created_at.desc())
        .limit(1)
    )
    payment = (await session.execute(pay_stmt)).scalar_one_or_none()
    out = BookingDetailOut.model_validate(booking)
    if payment is not None:
        out.payment_status = payment.status
        out.refund_reason = payment.refund_reason
    return out
