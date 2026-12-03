import uuid
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from app.core.config import settings
from app.models import Booking, Seat, User
from app.services.booking_service import book_seat, book_seat_optimistic, book_seat_pessimistic


class _ScalarResult:
    def __init__(self, value: object) -> None:
        self._value = value

    def scalar_one_or_none(self) -> object:
        return self._value


class _FakeAsyncSession:
    """Minimal fake AsyncSession for unit-testing locking and retry paths."""

    def __init__(
        self,
        *,
        user: User | None,
        execute_results: list[object],
    ) -> None:
        self._user = user
        self._execute_results = list(execute_results)
        self.executed_statements: list[object] = []
        self.added: list[object] = []
        self.commit_count = 0
        self.rollback_count = 0

    async def get(self, model: type[object], pk: uuid.UUID) -> object:
        if model is User:
            return self._user
        return None

    async def execute(self, stmt: object) -> _ScalarResult:
        self.executed_statements.append(stmt)
        return _ScalarResult(self._execute_results.pop(0))

    def add(self, obj: object) -> None:
        self.added.append(obj)

    async def flush(self) -> None:
        return None

    async def commit(self) -> None:
        self.commit_count += 1

    async def rollback(self) -> None:
        self.rollback_count += 1

    async def refresh(self, obj: object) -> None:
        return None


async def test_pessimistic_uses_for_update_and_confirms() -> None:
    uid, eid, sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    user = User(id=uid, email="u@example.com", name="U")
    seat = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="AVAILABLE",
        version=1,
    )
    session = _FakeAsyncSession(user=user, execute_results=[seat])

    booking = await book_seat_pessimistic(
        session,  # type: ignore[arg-type]
        user_id=uid,
        event_id=eid,
        seat_id=sid,
    )

    assert isinstance(booking, Booking)
    assert booking.status == "CONFIRMED"
    assert seat.status == "BOOKED"
    assert seat.version == 2
    assert session.commit_count == 1
    sql = str(session.executed_statements[0])
    assert "FOR UPDATE" in sql


async def test_optimistic_retries_on_version_conflict_then_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    uid, eid, sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    user = User(id=uid, email="u@example.com", name="U")
    seat_v1 = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="AVAILABLE",
        version=1,
    )
    seat_v2 = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="AVAILABLE",
        version=2,
    )
    # Attempt 1: SELECT returns seat_v1, UPDATE RETURNING returns None (lost race)
    # Attempt 2: SELECT returns seat_v2, UPDATE RETURNING returns sid (won race)
    session = _FakeAsyncSession(
        user=user,
        execute_results=[seat_v1, None, seat_v2, sid],
    )
    sleep_mock = AsyncMock()
    monkeypatch.setattr("app.services.booking_service.asyncio.sleep", sleep_mock)

    booking = await book_seat_optimistic(
        session,  # type: ignore[arg-type]
        user_id=uid,
        event_id=eid,
        seat_id=sid,
    )

    assert booking.status == "CONFIRMED"
    assert session.rollback_count == 1
    assert session.commit_count == 1
    assert sleep_mock.await_count == 1


async def test_optimistic_stops_immediately_when_seat_becomes_booked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    uid, eid, sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    user = User(id=uid, email="u@example.com", name="U")
    seat_avail = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="AVAILABLE",
        version=1,
    )
    seat_booked = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="BOOKED",
        version=2,
    )
    session = _FakeAsyncSession(
        user=user,
        execute_results=[seat_avail, None, seat_booked],
    )
    monkeypatch.setattr("app.services.booking_service.asyncio.sleep", AsyncMock())

    with pytest.raises(HTTPException) as exc_info:
        await book_seat_optimistic(
            session,  # type: ignore[arg-type]
            user_id=uid,
            event_id=eid,
            seat_id=sid,
        )

    assert exc_info.value.status_code == 409
    assert session.rollback_count == 1


async def test_optimistic_exhausts_retries_and_returns_409(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    uid, eid, sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    user = User(id=uid, email="u@example.com", name="U")
    monkeypatch.setattr(settings, "optimistic_max_retries", 2)
    monkeypatch.setattr("app.services.booking_service.asyncio.sleep", AsyncMock())

    execute_results: list[object] = []
    for v in range(1, 4):
        execute_results.append(
            Seat(
                id=sid,
                event_id=eid,
                section="A",
                row_label="1",
                seat_number="1",
                price_cents=5000,
                status="AVAILABLE",
                version=v,
            )
        )
        execute_results.append(None)

    session = _FakeAsyncSession(user=user, execute_results=execute_results)
    with pytest.raises(HTTPException) as exc_info:
        await book_seat_optimistic(
            session,  # type: ignore[arg-type]
            user_id=uid,
            event_id=eid,
            seat_id=sid,
        )

    assert exc_info.value.status_code == 409
    assert session.rollback_count == 3


async def test_strategy_switch_rejects_unknown_strategy() -> None:
    session = _FakeAsyncSession(user=None, execute_results=[])
    with pytest.raises(HTTPException) as exc_info:
        await book_seat(
            session,  # type: ignore[arg-type]
            strategy="unknown",
            user_id=uuid.uuid4(),
            event_id=uuid.uuid4(),
            seat_id=uuid.uuid4(),
        )
    assert exc_info.value.status_code == 500
