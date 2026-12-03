import argparse
import asyncio
import json
import sys
from dataclasses import asdict, dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db import get_session_factory


@dataclass
class InvariantReport:
    double_confirmed_bookings: int
    duplicate_active_holds: int
    confirmed_without_booked_seat: int
    unbacked_succeeded_payments: int
    duplicate_active_payments: int
    duplicate_idempotency_bookings: int
    pending_bookings: int
    pending_outbox: int
    total_confirmed_bookings: int
    total_refunded_payments: int
    total_failed_bookings: int
    total_notifications: int

    def violations(self, *, strict_drained: bool) -> list[str]:
        issues: list[str] = []
        if self.double_confirmed_bookings > 0:
            issues.append(f"VIOLATION: double_confirmed_bookings={self.double_confirmed_bookings}")
        if self.duplicate_active_holds > 0:
            issues.append(f"VIOLATION: duplicate_active_holds={self.duplicate_active_holds}")
        if self.confirmed_without_booked_seat > 0:
            issues.append(
                f"VIOLATION: confirmed_without_booked_seat={self.confirmed_without_booked_seat}"
            )
        if self.unbacked_succeeded_payments > 0:
            issues.append(
                f"VIOLATION: unbacked_succeeded_payments={self.unbacked_succeeded_payments}"
            )
        if self.duplicate_active_payments > 0:
            issues.append(f"VIOLATION: duplicate_active_payments={self.duplicate_active_payments}")
        if self.duplicate_idempotency_bookings > 0:
            issues.append(
                f"VIOLATION: duplicate_idempotency_bookings={self.duplicate_idempotency_bookings}"
            )
        if strict_drained:
            if self.pending_bookings > 0:
                issues.append(f"VIOLATION: undrained pending_bookings={self.pending_bookings}")
            if self.pending_outbox > 0:
                issues.append(f"VIOLATION: undrained pending_outbox={self.pending_outbox}")
        return issues


async def check_invariants(session: AsyncSession) -> InvariantReport:
    """Query PostgreSQL for all SeatRush correctness invariants."""

    async def scalar(sql: str) -> int:
        res = await session.execute(text(sql))
        return int(res.scalar_one())

    return InvariantReport(
        double_confirmed_bookings=await scalar(
            "SELECT COUNT(*) FROM ("
            "  SELECT event_id, seat_id FROM bookings "
            "  WHERE status = 'CONFIRMED' GROUP BY event_id, seat_id HAVING COUNT(*) > 1"
            ") t"
        ),
        duplicate_active_holds=await scalar(
            "SELECT COUNT(*) FROM ("
            "  SELECT event_id, seat_id FROM holds "
            "  WHERE status = 'ACTIVE' GROUP BY event_id, seat_id HAVING COUNT(*) > 1"
            ") t"
        ),
        confirmed_without_booked_seat=await scalar(
            "SELECT COUNT(*) FROM bookings b "
            "JOIN seats s ON s.id = b.seat_id "
            "WHERE b.status = 'CONFIRMED' AND s.status != 'BOOKED'"
        ),
        unbacked_succeeded_payments=await scalar(
            "SELECT COUNT(*) FROM payments p "
            "JOIN bookings b ON b.id = p.booking_id "
            "WHERE p.status = 'SUCCEEDED' AND b.status != 'CONFIRMED'"
        ),
        duplicate_active_payments=await scalar(
            "SELECT COUNT(*) FROM ("
            "  SELECT booking_id FROM payments "
            "  WHERE status IN ('INITIATED', 'SUCCEEDED') "
            "  GROUP BY booking_id HAVING COUNT(*) > 1"
            ") t"
        ),
        duplicate_idempotency_bookings=await scalar(
            "SELECT COUNT(*) FROM ("
            "  SELECT user_id, idempotency_key FROM bookings "
            "  WHERE idempotency_key IS NOT NULL "
            "  GROUP BY user_id, idempotency_key HAVING COUNT(*) > 1"
            ") t"
        ),
        pending_bookings=await scalar(
            "SELECT COUNT(*) FROM bookings WHERE status = 'PENDING_PAYMENT'"
        ),
        pending_outbox=await scalar(
            "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'"
        ),
        total_confirmed_bookings=await scalar(
            "SELECT COUNT(*) FROM bookings WHERE status = 'CONFIRMED'"
        ),
        total_refunded_payments=await scalar(
            "SELECT COUNT(*) FROM payments WHERE status = 'REFUNDED'"
        ),
        total_failed_bookings=await scalar(
            "SELECT COUNT(*) FROM bookings WHERE status = 'FAILED'"
        ),
        total_notifications=await scalar("SELECT COUNT(*) FROM notifications"),
    )


async def _main(*, strict_drained: bool) -> int:
    session_factory = get_session_factory()
    async with session_factory() as session:
        report = await check_invariants(session)

    print(json.dumps(asdict(report), indent=2))
    violations = report.violations(strict_drained=strict_drained)
    if violations:
        for item in violations:
            print(item, file=sys.stderr)
        return 1
    print("ALL POSTGRES INVARIANTS PASSED")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Verify SeatRush invariants in PostgreSQL")
    parser.add_argument(
        "--allow-inflight",
        action="store_true",
        help="Allow undrained PENDING_PAYMENT bookings and PENDING outbox events",
    )
    args = parser.parse_args()
    raise SystemExit(asyncio.run(_main(strict_drained=not args.allow_inflight)))
