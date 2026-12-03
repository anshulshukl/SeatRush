import asyncio
import logging
from datetime import UTC, datetime

from prometheus_client import start_http_server
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.db import get_session_factory
from app.core.logging import configure_logging
from app.core.metrics import HOLDS_TOTAL
from app.models import Booking, Hold, Seat

logger = logging.getLogger(__name__)


async def sweep_expired_holds(session: AsyncSession, *, batch_size: int = 200) -> int:
    """Reconcile expired ACTIVE holds in PostgreSQL and free their seats.

    This runs independently of Redis TTL so DB state always converges even if
    Redis evicts keys, loses connectivity, or restarts.
    """
    now = datetime.now(UTC)
    stmt = (
        select(Hold)
        .where(Hold.status == "ACTIVE", Hold.expires_at <= now)
        .order_by(Hold.expires_at.asc())
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    expired_holds = list((await session.execute(stmt)).scalars().all())
    if not expired_holds:
        return 0

    # Lock seats in deterministic order by seat_id to prevent deadlocks.
    seat_ids = sorted({h.seat_id for h in expired_holds})
    seats_stmt = select(Seat).where(Seat.id.in_(seat_ids)).order_by(Seat.id).with_for_update()
    seats_by_id = {s.id: s for s in (await session.execute(seats_stmt)).scalars().all()}

    expired_hold_ids: list[object] = []
    for hold in expired_holds:
        hold.status = "EXPIRED"
        hold.released_at = now
        expired_hold_ids.append(hold.id)

        seat = seats_by_id.get(hold.seat_id)
        if (
            seat is not None
            and seat.status == "HELD"
            and seat.last_fencing_token == hold.fencing_token
        ):
            seat.status = "AVAILABLE"
            seat.version += 1

    # Also mark any unconfirmed pending bookings tied to these expired holds.
    await session.execute(
        update(Booking)
        .where(
            Booking.hold_id.in_(expired_hold_ids),
            Booking.status == "PENDING_PAYMENT",
        )
        .values(status="EXPIRED", updated_at=now)
    )

    await session.commit()
    HOLDS_TOTAL.labels(outcome="expired").inc(len(expired_holds))
    return len(expired_holds)


async def run_sweeper_loop() -> None:
    """Daemon loop periodically sweeping expired holds."""
    configure_logging(service_name="hold-sweeper", level=settings.log_level)
    start_http_server(settings.metrics_port)
    session_factory = get_session_factory()
    logger.info("Hold sweeper started (interval=%ss)", settings.hold_sweep_interval_seconds)
    while True:
        try:
            async with session_factory() as session:
                cleaned = await sweep_expired_holds(session)
                if cleaned > 0:
                    logger.info("Swept %d expired holds", cleaned)
        except Exception:
            logger.exception("Error in hold sweeper iteration")
        await asyncio.sleep(settings.hold_sweep_interval_seconds)


if __name__ == "__main__":
    logging.basicConfig(level=settings.log_level)
    asyncio.run(run_sweeper_loop())
