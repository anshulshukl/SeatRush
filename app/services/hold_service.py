import logging
import uuid
from datetime import UTC, datetime, timedelta

import redis.asyncio as aioredis
from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.metrics import HOLDS_TOTAL
from app.core.redis_client import (
    acquire_hold_in_redis,
    hold_owner_value,
    is_redis_outage,
    release_hold_in_redis,
)
from app.models import Hold, Seat, User

logger = logging.getLogger(__name__)


async def _best_effort_release_redis(
    redis_client: aioredis.Redis | None,
    *,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    user_id: uuid.UUID,
    hold_id: uuid.UUID,
) -> None:
    if redis_client is None:
        return
    try:
        await release_hold_in_redis(
            redis_client,
            event_id=str(event_id),
            seat_id=str(seat_id),
            expected_owner_value=hold_owner_value(str(user_id), str(hold_id)),
        )
    except Exception as exc:
        if is_redis_outage(exc):
            logger.warning("Redis unavailable during hold release: %s", exc)
        else:
            raise


async def acquire_seat_hold(
    session: AsyncSession,
    redis_client: aioredis.Redis | None,
    *,
    user_id: uuid.UUID,
    event_id: uuid.UUID,
    seat_id: uuid.UUID,
    ttl_seconds: int | None = None,
) -> tuple[Hold, str]:
    """Acquire an exclusive seat hold backed by Redis Lua + PostgreSQL source of truth.

    If Redis is unreachable or times out, degrades safely to Postgres-only locking
    (`SELECT ... FOR UPDATE` + `uq_holds_active_seat`), never failing open.
    """
    hold_id = uuid.uuid4()
    effective_ttl = ttl_seconds if ttl_seconds is not None else settings.hold_ttl_seconds
    ttl_ms = effective_ttl * 1000
    owner_val = hold_owner_value(str(user_id), str(hold_id))

    used_redis = False
    redis_token = 0

    if redis_client is not None:
        try:
            redis_res = await acquire_hold_in_redis(
                redis_client,
                event_id=str(event_id),
                seat_id=str(seat_id),
                owner_value=owner_val,
                ttl_ms=ttl_ms,
            )
            if not redis_res.acquired:
                HOLDS_TOTAL.labels(outcome="conflict").inc()
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Seat is currently held",
                )
            used_redis = True
            redis_token = redis_res.fencing_token
        except HTTPException:
            raise
        except Exception as exc:
            if not is_redis_outage(exc):
                raise
            HOLDS_TOTAL.labels(outcome="redis_fallback").inc()
            logger.warning(
                "Redis unavailable during hold acquire; falling back to Postgres: %s",
                exc,
            )

    try:
        user = await session.get(User, user_id)
        if user is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")

        seat_stmt = (
            select(Seat)
            .where(Seat.id == seat_id, Seat.event_id == event_id)
            .with_for_update()
        )
        seat = (await session.execute(seat_stmt)).scalar_one_or_none()
        if seat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Seat not found")

        now = datetime.now(UTC)
        if seat.status == "BOOKED":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Seat is already booked",
            )

        if seat.status == "HELD":
            active_hold_stmt = (
                select(Hold)
                .where(
                    Hold.event_id == event_id,
                    Hold.seat_id == seat_id,
                    Hold.status == "ACTIVE",
                )
                .with_for_update()
            )
            active_hold = (await session.execute(active_hold_stmt)).scalar_one_or_none()
            if active_hold is not None and active_hold.expires_at > now:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Seat is currently held",
                )
            if active_hold is not None:
                active_hold.status = "EXPIRED"
                active_hold.released_at = now
            seat.status = "AVAILABLE"

        # Guarantee strict monotonicity even if Redis restarted and reset its INCR key.
        effective_token = max(redis_token, seat.last_fencing_token + 1)
        seat.status = "HELD"
        seat.version += 1
        seat.last_fencing_token = effective_token

        hold = Hold(
            id=hold_id,
            event_id=event_id,
            seat_id=seat_id,
            user_id=user_id,
            fencing_token=effective_token,
            status="ACTIVE",
            expires_at=now + timedelta(milliseconds=ttl_ms),
        )
        session.add(hold)
        await session.commit()
        await session.refresh(hold)
    except HTTPException as exc:
        if exc.status_code == status.HTTP_409_CONFLICT:
            HOLDS_TOTAL.labels(outcome="conflict").inc()
        await session.rollback()
        if used_redis:
            await _best_effort_release_redis(
                redis_client,
                event_id=event_id,
                seat_id=seat_id,
                user_id=user_id,
                hold_id=hold_id,
            )
        raise
    except IntegrityError as exc:
        await session.rollback()
        if used_redis:
            await _best_effort_release_redis(
                redis_client,
                event_id=event_id,
                seat_id=seat_id,
                user_id=user_id,
                hold_id=hold_id,
            )
        HOLDS_TOTAL.labels(outcome="conflict").inc()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Seat is currently held",
        ) from exc

    HOLDS_TOTAL.labels(outcome="acquired").inc()
    lock_backend = "redis+postgres" if used_redis else "postgres_fallback"
    return hold, lock_backend


async def release_seat_hold(
    session: AsyncSession,
    redis_client: aioredis.Redis | None,
    *,
    hold_id: uuid.UUID,
    user_id: uuid.UUID,
) -> Hold:
    """Release an active hold owned by `user_id`, updating Postgres then Redis."""
    hold_stmt = select(Hold).where(Hold.id == hold_id).with_for_update()
    hold = (await session.execute(hold_stmt)).scalar_one_or_none()
    if hold is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Hold not found")

    if hold.user_id != user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cannot release a hold owned by another user",
        )

    if hold.status != "ACTIVE":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Hold is already {hold.status}",
        )

    seat_stmt = select(Seat).where(Seat.id == hold.seat_id).with_for_update()
    seat = (await session.execute(seat_stmt)).scalar_one_or_none()

    now = datetime.now(UTC)
    hold.status = "RELEASED"
    hold.released_at = now

    if seat is not None and seat.status == "HELD" and seat.last_fencing_token == hold.fencing_token:
        seat.status = "AVAILABLE"
        seat.version += 1

    await session.commit()
    await session.refresh(hold)
    HOLDS_TOTAL.labels(outcome="released").inc()

    await _best_effort_release_redis(
        redis_client,
        event_id=hold.event_id,
        seat_id=hold.seat_id,
        user_id=hold.user_id,
        hold_id=hold.id,
    )
    return hold
