import asyncio
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from app.core.db import get_engine, get_session_factory
from app.models import Event, Seat, User

SEED_USERS = [
    ("alice@example.com", "Alice"),
    ("bob@example.com", "Bob"),
    ("charlie@example.com", "Charlie"),
    ("dana@example.com", "Dana"),
] + [(f"loaduser{i}@example.com", f"Load User {i}") for i in range(1, 197)]

SEED_EVENTS = [
    ("Neon Skyline Tour", "concert", "National Arena", 50, 7500),
    ("Midnight Premiere: Orbit", "movie", "Grand IMAX Hall 1", 40, 1800),
    ("Express 101: Coastal Rail", "train", "Central Terminal", 60, 4200),
]


async def seed_database() -> None:
    """Populate initial demo users, events, and seats if the database is empty."""
    async with get_session_factory()() as session:
        user_count = (await session.execute(select(func.count()).select_from(User))).scalar_one()
        if user_count == 0:
            for email, name in SEED_USERS:
                session.add(User(id=uuid.uuid4(), email=email, name=name))

        event_count = (await session.execute(select(func.count()).select_from(Event))).scalar_one()
        if event_count == 0:
            now = datetime.now(UTC)
            for idx, (title, category, venue, total_seats, price_cents) in enumerate(SEED_EVENTS):
                event = Event(
                    id=uuid.uuid4(),
                    title=title,
                    category=category,
                    venue=venue,
                    starts_at=now + timedelta(days=idx + 1),
                    total_seats=total_seats,
                )
                session.add(event)
                await session.flush()

                for seat_idx in range(1, total_seats + 1):
                    row_idx = (seat_idx - 1) // 10
                    row_label = chr(ord("A") + row_idx)
                    seat_num = str(((seat_idx - 1) % 10) + 1)
                    session.add(
                        Seat(
                            id=uuid.uuid4(),
                            event_id=event.id,
                            section="Main",
                            row_label=row_label,
                            seat_number=seat_num,
                            price_cents=price_cents,
                            status="AVAILABLE",
                        )
                    )

        await session.commit()
    await get_engine().dispose()


if __name__ == "__main__":
    asyncio.run(seed_database())
