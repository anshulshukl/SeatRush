import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fastapi import HTTPException
from redis.exceptions import ConnectionError as RedisConnectionError

from app.core.redis_client import HOLD_ACQUIRE_LUA, HOLD_RELEASE_LUA
from app.main import app
from app.models import Hold, Seat, User
from app.services.booking_service import book_held_seat
from app.services.hold_service import acquire_seat_hold, release_seat_hold


class _ScalarResult:
    def __init__(self, value: object) -> None:
        self._value = value

    def scalar_one_or_none(self) -> object:
        return self._value


class _FakeAsyncSession:
    def __init__(self, *, user: User | None, execute_results: list[object]) -> None:
        self._user = user
        self._execute_results = list(execute_results)
        self.added: list[object] = []
        self.commit_count = 0
        self.rollback_count = 0

    async def get(self, model: type[object], pk: uuid.UUID) -> object:
        if model is User:
            return self._user
        return None

    async def execute(self, stmt: object) -> _ScalarResult:
        return _ScalarResult(self._execute_results.pop(0))

    def add(self, obj: object) -> None:
        self.added.append(obj)

    async def commit(self) -> None:
        self.commit_count += 1

    async def rollback(self) -> None:
        self.rollback_count += 1

    async def refresh(self, obj: object) -> None:
        return None


class _FakeBrokenRedis:
    async def eval(self, *args: object, **kwargs: object) -> object:
        raise RedisConnectionError("Redis connection refused")


class _FakeWorkingRedis:
    def __init__(self) -> None:
        self.locks: dict[str, str] = {}
        self.fences: dict[str, int] = {}

    async def eval(self, script: str, numkeys: int, *args: str) -> object:
        if "SET" in script and "INCR" in script:
            lock_key, fence_key, owner, _ttl_ms = args[0], args[1], args[2], args[3]
            if lock_key in self.locks:
                return [0, 0, 300000]
            self.locks[lock_key] = owner
            self.fences[fence_key] = self.fences.get(fence_key, 0) + 1
            return [1, self.fences[fence_key], int(_ttl_ms)]
        lock_key, expected_owner = args[0], args[1]
        current = self.locks.get(lock_key)
        if current is None:
            return 0
        if current != expected_owner:
            return -1
        del self.locks[lock_key]
        return 1


def test_lua_scripts_contain_atomic_primitives() -> None:
    assert "NX" in HOLD_ACQUIRE_LUA
    assert "PX" in HOLD_ACQUIRE_LUA
    assert "INCR" in HOLD_ACQUIRE_LUA
    assert "GET" in HOLD_RELEASE_LUA
    assert "DEL" in HOLD_RELEASE_LUA


def test_hold_routes_registered() -> None:
    paths = set(app.openapi()["paths"].keys())
    assert "/events/{event_id}/seats/{seat_id}/hold" in paths
    assert "/holds/{hold_id}" in paths


async def test_acquire_hold_degrades_safely_when_redis_is_down() -> None:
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
        last_fencing_token=4,
    )
    session = _FakeAsyncSession(user=user, execute_results=[seat])

    hold, backend = await acquire_seat_hold(
        session,  # type: ignore[arg-type]
        _FakeBrokenRedis(),  # type: ignore[arg-type]
        user_id=uid,
        event_id=eid,
        seat_id=sid,
    )

    assert backend == "postgres_fallback"
    assert hold.fencing_token == 5
    assert seat.status == "HELD"
    assert seat.last_fencing_token == 5
    assert session.commit_count == 1


async def test_acquire_hold_uses_redis_and_releases_on_db_rejection() -> None:
    uid, eid, sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    user = User(id=uid, email="u@example.com", name="U")
    seat_booked = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="BOOKED",
        version=2,
        last_fencing_token=1,
    )
    redis_fake = _FakeWorkingRedis()
    session = _FakeAsyncSession(user=user, execute_results=[seat_booked])

    with pytest.raises(HTTPException) as exc_info:
        await acquire_seat_hold(
            session,  # type: ignore[arg-type]
            redis_fake,  # type: ignore[arg-type]
            user_id=uid,
            event_id=eid,
            seat_id=sid,
        )

    assert exc_info.value.status_code == 409
    assert session.rollback_count == 1
    assert redis_fake.locks == {}


async def test_release_hold_rejects_foreign_user() -> None:
    owner_id, attacker_id = uuid.uuid4(), uuid.uuid4()
    hold = Hold(
        id=uuid.uuid4(),
        event_id=uuid.uuid4(),
        seat_id=uuid.uuid4(),
        user_id=owner_id,
        fencing_token=1,
        status="ACTIVE",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    session = _FakeAsyncSession(user=None, execute_results=[hold])

    with pytest.raises(HTTPException) as exc_info:
        await release_seat_hold(
            session,  # type: ignore[arg-type]
            _FakeWorkingRedis(),  # type: ignore[arg-type]
            hold_id=hold.id,
            user_id=attacker_id,
        )

    assert exc_info.value.status_code == 403


async def test_book_held_seat_rejects_stale_fencing_token() -> None:
    uid, eid, sid, hid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    user = User(id=uid, email="u@example.com", name="U")
    seat = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="HELD",
        version=3,
        last_fencing_token=2,
    )
    stale_hold = Hold(
        id=hid,
        event_id=eid,
        seat_id=sid,
        user_id=uid,
        fencing_token=1,
        status="EXPIRED",
        expires_at=datetime.now(UTC) - timedelta(seconds=10),
    )
    session = _FakeAsyncSession(user=user, execute_results=[seat, stale_hold])

    with pytest.raises(HTTPException) as exc_info:
        await book_held_seat(
            session,  # type: ignore[arg-type]
            _FakeWorkingRedis(),  # type: ignore[arg-type]
            user_id=uid,
            event_id=eid,
            seat_id=sid,
            hold_id=hid,
            fencing_token=1,
        )

    assert exc_info.value.status_code == 409
