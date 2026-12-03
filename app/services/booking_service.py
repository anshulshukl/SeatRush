import asyncio
import random
import uuid
from datetime import UTC, datetime

import redis.asyncio as aioredis
from fastapi import HTTPException, status
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.metrics import BOOKINGS_TOTAL
from app.models import Booking, Hold, OutboxEvent, Payment, Seat, User
from app.schemas.booking import BookingOut
from app.services.hold_service import _best_effort_release_redis
from app.services.idempotency_service import complete_idempotency_slot


def _build_confirmed_records(
    *,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    amount_cents: int,
    gateway_prefix: str,
    hold_id: uuid.UUID | None = None,
    fencing_token: int | None = None,
    idempotency_key: str | None = None,
) -> tuple[Booking, Payment]:
    """Build a confirmed Booking and matching Succeeded Payment in the same transaction."""
    now = datetime.now(UTC)
    booking = Booking(
        id=uuid.uuid4(),
        user_id=user_id,
        event_id=event_id,
        seat_id=seat_id,
        hold_id=hold_id,
        fencing_token=fencing_token,
        idempotency_key=idempotency_key,
        status="CONFIRMED",
        amount_cents=amount_cents,
        confirmed_at=now,
    )
    payment = Payment(
        id=uuid.uuid4(),
        booking_id=booking.id,
        user_id=user_id,
        amount_cents=amount_cents,
        status="SUCCEEDED",
        gateway_ref=f"{gateway_prefix}-{uuid.uuid4().hex[:10]}",
        idempotency_key=f"{gateway_prefix}-{booking.id}",
    )
    return booking, payment


async def _ensure_user_exists(session: AsyncSession, user_id: uuid.UUID) -> None:
    user = await session.get(User, user_id)
    if user is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")


async def _finalize_commit(
    session: AsyncSession,
    *,
    booking: Booking,
    idempotency_slot_id: uuid.UUID | None,
    strategy_label: str = "direct",
) -> Booking:
    if idempotency_slot_id is not None:
        await session.flush()
        await session.refresh(booking)
        payload = BookingOut.model_validate(booking).model_dump(mode="json")
        await complete_idempotency_slot(
            session,
            slot_id=idempotency_slot_id,
            response_status=status.HTTP_201_CREATED,
            response_body=payload,
        )
    await session.commit()
    await session.refresh(booking)
    BOOKINGS_TOTAL.labels(strategy=strategy_label, outcome=booking.status.lower()).inc()
    return booking


async def book_seat_naive(
    session: AsyncSession,
    *,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    idempotency_key: str | None = None,
    idempotency_slot_id: uuid.UUID | None = None,
) -> Booking:
    """Deliberately broken read-then-write booking implementation (Phase 1 baseline)."""
    await _ensure_user_exists(session, user_id)

    stmt = select(Seat).where(Seat.id == seat_id, Seat.event_id == event_id)
    seat = (await session.execute(stmt)).scalar_one_or_none()
    if seat is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Seat not found")

    if seat.status != "AVAILABLE":
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Seat is not available")

    if settings.naive_race_delay_ms > 0:
        await asyncio.sleep(settings.naive_race_delay_ms / 1000.0)

    seat.status = "BOOKED"

    booking = Booking(
        id=uuid.uuid4(),
        user_id=user_id,
        event_id=event_id,
        seat_id=seat_id,
        idempotency_key=idempotency_key,
        status="PENDING_PAYMENT",
        amount_cents=seat.price_cents,
    )
    payment = Payment(
        id=uuid.uuid4(),
        booking_id=booking.id,
        user_id=user_id,
        amount_cents=seat.price_cents,
        status="SUCCEEDED",
        gateway_ref=f"naive-gw-{uuid.uuid4().hex[:10]}",
        idempotency_key=f"naive-{booking.id}",
    )
    session.add(booking)
    await session.flush()
    session.add(payment)
    return await _finalize_commit(
        session,
        booking=booking,
        idempotency_slot_id=idempotency_slot_id,
    )


async def book_seat_pessimistic(
    session: AsyncSession,
    *,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    idempotency_key: str | None = None,
    idempotency_slot_id: uuid.UUID | None = None,
) -> Booking:
    """Book a seat using PostgreSQL row-level pessimistic locking (`SELECT ... FOR UPDATE`)."""
    await _ensure_user_exists(session, user_id)

    stmt = (
        select(Seat)
        .where(Seat.id == seat_id, Seat.event_id == event_id)
        .with_for_update()
    )
    seat = (await session.execute(stmt)).scalar_one_or_none()
    if seat is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Seat not found")

    if seat.status != "AVAILABLE":
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Seat is not available")

    seat.status = "BOOKED"
    seat.version += 1

    booking, payment = _build_confirmed_records(
        user_id=user_id,
        event_id=event_id,
        seat_id=seat_id,
        amount_cents=seat.price_cents,
        gateway_prefix="pess-gw",
        idempotency_key=idempotency_key,
    )
    session.add(booking)
    await session.flush()
    session.add(payment)

    try:
        return await _finalize_commit(
            session,
            booking=booking,
            idempotency_slot_id=idempotency_slot_id,
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Seat already booked",
        ) from exc


async def book_seat_optimistic(
    session: AsyncSession,
    *,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    idempotency_key: str | None = None,
    idempotency_slot_id: uuid.UUID | None = None,
) -> Booking:
    """Book a seat using optimistic concurrency control (`version` column + bounded retry)."""
    await _ensure_user_exists(session, user_id)

    for attempt in range(settings.optimistic_max_retries + 1):
        stmt = (
            select(Seat)
            .where(Seat.id == seat_id, Seat.event_id == event_id)
            .execution_options(populate_existing=True)
        )
        seat = (await session.execute(stmt)).scalar_one_or_none()
        if seat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Seat not found")

        if seat.status != "AVAILABLE":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT, detail="Seat is not available"
            )

        expected_version = seat.version
        price_cents = seat.price_cents

        upd = (
            update(Seat)
            .where(
                Seat.id == seat_id,
                Seat.event_id == event_id,
                Seat.status == "AVAILABLE",
                Seat.version == expected_version,
            )
            .values(status="BOOKED", version=expected_version + 1)
            .returning(Seat.id)
        )
        updated_id = (await session.execute(upd)).scalar_one_or_none()

        if updated_id is not None:
            booking, payment = _build_confirmed_records(
                user_id=user_id,
                event_id=event_id,
                seat_id=seat_id,
                amount_cents=price_cents,
                gateway_prefix="opt-gw",
                idempotency_key=idempotency_key,
            )
            session.add(booking)
            await session.flush()
            session.add(payment)
            try:
                return await _finalize_commit(
                    session,
                    booking=booking,
                    idempotency_slot_id=idempotency_slot_id,
                )
            except IntegrityError as exc:
                await session.rollback()
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Seat already booked",
                ) from exc

        if idempotency_slot_id is None:
            await session.rollback()
        else:
            session.expire_all()

        if attempt < settings.optimistic_max_retries:
            base_delay = min(
                settings.optimistic_max_backoff_ms,
                settings.optimistic_base_backoff_ms * (2**attempt),
            )
            jittered_ms = base_delay * random.uniform(0.5, 1.5)
            await asyncio.sleep(jittered_ms / 1000.0)

    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="Concurrent modification conflict; please retry",
    )


async def book_held_seat(
    session: AsyncSession,
    redis_client: aioredis.Redis | None,
    *,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    hold_id: uuid.UUID,
    fencing_token: int,
    idempotency_key: str | None = None,
    idempotency_slot_id: uuid.UUID | None = None,
    request_id: str | None = None,
) -> Booking:
    """Book a held seat after verifying ownership and fencing token.

    When `settings.async_payments_enabled` is True, persists Booking (`PENDING_PAYMENT`),
    Payment (`INITIATED`), and an OutboxEvent (`payment.requested`) in one transaction.
    """
    await _ensure_user_exists(session, user_id)

    seat_stmt = (
        select(Seat)
        .where(Seat.id == seat_id, Seat.event_id == event_id)
        .with_for_update()
    )
    seat = (await session.execute(seat_stmt)).scalar_one_or_none()
    if seat is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Seat not found")

    hold_stmt = select(Hold).where(Hold.id == hold_id).with_for_update()
    hold = (await session.execute(hold_stmt)).scalar_one_or_none()
    if hold is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Hold not found")

    if hold.user_id != user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Hold belongs to a different user",
        )
    if hold.event_id != event_id or hold.seat_id != seat_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Hold does not match requested event/seat",
        )

    if fencing_token != hold.fencing_token or fencing_token < seat.last_fencing_token:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Stale or invalid fencing token",
        )

    now = datetime.now(UTC)
    if hold.status != "ACTIVE":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Hold is not active (status={hold.status})",
        )

    if hold.expires_at <= now:
        hold.status = "EXPIRED"
        hold.released_at = now
        if seat.status == "HELD" and seat.last_fencing_token == hold.fencing_token:
            seat.status = "AVAILABLE"
            seat.version += 1
        await session.commit()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Hold expired before confirmation",
        )

    if seat.status != "HELD":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Seat is not held (status={seat.status})",
        )

    if settings.async_payments_enabled:
        booking = Booking(
            id=uuid.uuid4(),
            user_id=user_id,
            event_id=event_id,
            seat_id=seat_id,
            hold_id=hold.id,
            fencing_token=fencing_token,
            idempotency_key=idempotency_key,
            status="PENDING_PAYMENT",
            amount_cents=seat.price_cents,
        )
        payment = Payment(
            id=uuid.uuid4(),
            booking_id=booking.id,
            user_id=user_id,
            amount_cents=seat.price_cents,
            status="INITIATED",
            idempotency_key=f"pay:{booking.id}",
        )
        outbox = OutboxEvent(
            id=uuid.uuid4(),
            aggregate_type="booking",
            aggregate_id=booking.id,
            event_type="payment.requested",
            routing_key="payment.requested",
            payload={
                "booking_id": str(booking.id),
                "payment_id": str(payment.id),
                "user_id": str(user_id),
                "event_id": str(event_id),
                "seat_id": str(seat_id),
                "hold_id": str(hold.id),
                "fencing_token": fencing_token,
                "amount_cents": seat.price_cents,
            },
            headers={"request_id": request_id} if request_id else {},
        )
        session.add(booking)
        await session.flush()
        session.add(payment)
        session.add(outbox)
        try:
            return await _finalize_commit(
                session,
                booking=booking,
                idempotency_slot_id=idempotency_slot_id,
            )
        except IntegrityError as exc:
            await session.rollback()
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Booking already exists for this request",
            ) from exc

    hold.status = "CONFIRMED"
    seat.status = "BOOKED"
    seat.version += 1

    booking, payment = _build_confirmed_records(
        user_id=user_id,
        event_id=event_id,
        seat_id=seat_id,
        amount_cents=seat.price_cents,
        gateway_prefix="hold-gw",
        hold_id=hold.id,
        fencing_token=fencing_token,
        idempotency_key=idempotency_key,
    )
    session.add(booking)
    await session.flush()
    session.add(payment)

    try:
        committed = await _finalize_commit(
            session,
            booking=booking,
            idempotency_slot_id=idempotency_slot_id,
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Seat already booked",
        ) from exc

    await _best_effort_release_redis(
        redis_client,
        event_id=event_id,
        seat_id=seat_id,
        user_id=user_id,
        hold_id=hold.id,
    )
    return committed


async def book_seat(
    session: AsyncSession,
    *,
    strategy: str,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    idempotency_key: str | None = None,
    idempotency_slot_id: uuid.UUID | None = None,
) -> Booking:
    """Dispatch seat booking according to the configured concurrency strategy."""
    if strategy == "naive":
        return await book_seat_naive(
            session,
            user_id=user_id,
            event_id=event_id,
            seat_id=seat_id,
            idempotency_key=idempotency_key,
            idempotency_slot_id=idempotency_slot_id,
        )
    if strategy == "pessimistic":
        return await book_seat_pessimistic(
            session,
            user_id=user_id,
            event_id=event_id,
            seat_id=seat_id,
            idempotency_key=idempotency_key,
            idempotency_slot_id=idempotency_slot_id,
        )
    if strategy == "optimistic":
        return await book_seat_optimistic(
            session,
            user_id=user_id,
            event_id=event_id,
            seat_id=seat_id,
            idempotency_key=idempotency_key,
            idempotency_slot_id=idempotency_slot_id,
        )
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=f"Unsupported booking strategy: {strategy}",
    )
