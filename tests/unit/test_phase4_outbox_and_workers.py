import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import httpx
from fastapi import FastAPI

from app.api.routes import router
from app.core.config import settings
from app.core.db import get_db_session
from app.core.redis_client import get_redis_client
from app.models import (
    Booking,
    Hold,
    IdempotencyKey,
    OutboxEvent,
    Payment,
    ProcessedMessage,
    Seat,
    User,
)
from app.services.booking_service import book_held_seat
from app.services.idempotency_service import acquire_idempotency_slot, compute_request_hash
from app.services.payment_gateway import (
    PermanentPaymentError,
    SimulatedPaymentGateway,
    TransientGatewayError,
)
from app.workers.notification_worker import handle_notification_message
from app.workers.outbox_relay import relay_outbox_batch
from app.workers.payment_worker import handle_payment_message


class _ScalarResult:
    def __init__(self, value: object) -> None:
        self._value = value

    def scalar_one_or_none(self) -> object:
        return self._value

    def scalar_one(self) -> object:
        return self._value

    def scalars(self) -> "_ScalarResult":
        return self

    def all(self) -> list[object]:
        if isinstance(self._value, list):
            return self._value
        return []


class _FakeSession:
    def __init__(
        self,
        *,
        gets: dict[tuple[type[object], object], object] | None = None,
        execute_results: list[object] | None = None,
    ) -> None:
        self._gets = gets or {}
        self._execute_results = list(execute_results or [])
        self.added: list[object] = []
        self.executed: list[object] = []
        self.commit_count = 0

    async def get(self, model: type[object], pk: object) -> object:
        return self._gets.get((model, pk))

    async def execute(self, stmt: object) -> _ScalarResult:
        self.executed.append(stmt)
        value = self._execute_results.pop(0) if self._execute_results else None
        return _ScalarResult(value)

    def add(self, obj: object) -> None:
        self.added.append(obj)

    def expire_all(self) -> None:
        return None

    async def flush(self) -> None:
        for obj in self.added:
            if isinstance(obj, Booking) and getattr(obj, "created_at", None) is None:
                obj.created_at = datetime.now(UTC)

    async def commit(self) -> None:
        await self.flush()
        self.commit_count += 1

    async def rollback(self) -> None:
        return None

    async def refresh(self, obj: object) -> None:
        return None


def test_request_hash_is_order_independent() -> None:
    h1 = compute_request_hash({"a": 1, "b": "x"})
    h2 = compute_request_hash({"b": "x", "a": 1})
    assert h1 == h2
    assert h1 != compute_request_hash({"a": 2, "b": "x"})


async def test_post_bookings_requires_idempotency_key_header() -> None:
    test_app = FastAPI()
    test_app.include_router(router)
    test_app.dependency_overrides[get_db_session] = lambda: _FakeSession()
    test_app.dependency_overrides[get_redis_client] = lambda: None

    transport = httpx.ASGITransport(app=test_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/bookings",
            json={
                "user_id": str(uuid.uuid4()),
                "event_id": str(uuid.uuid4()),
                "seat_id": str(uuid.uuid4()),
            },
        )
    assert resp.status_code == 400
    assert "Idempotency-Key" in resp.json()["detail"]


async def test_payment_worker_skips_duplicate_message() -> None:
    msg_id = str(uuid.uuid4())
    proc = ProcessedMessage(consumer_name="payment-worker", message_id=msg_id)
    session = _FakeSession(gets={(ProcessedMessage, ("payment-worker", msg_id)): proc})
    gateway = SimulatedPaymentGateway(min_delay_ms=0, max_delay_ms=0, failure_rate=0.0)
    gateway.charge = AsyncMock()  # type: ignore[method-assign]

    outcome = await handle_payment_message(
        session,  # type: ignore[arg-type]
        None,
        gateway,
        message_id=msg_id,
        payload={"booking_id": str(uuid.uuid4()), "payment_id": str(uuid.uuid4())},
        headers={},
    )
    assert outcome == "duplicate"
    assert gateway.charge.await_count == 0


async def test_payment_worker_confirms_valid_hold_and_emits_outbox() -> None:
    msg_id = str(uuid.uuid4())
    uid, eid, sid, hid, bid, pid = (uuid.uuid4() for _ in range(6))
    booking = Booking(
        id=bid,
        user_id=uid,
        event_id=eid,
        seat_id=sid,
        hold_id=hid,
        fencing_token=1,
        status="PENDING_PAYMENT",
        amount_cents=5000,
    )
    payment = Payment(
        id=pid,
        booking_id=bid,
        user_id=uid,
        amount_cents=5000,
        status="INITIATED",
        idempotency_key=f"pay:{bid}",
    )
    seat = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="HELD",
        version=2,
        last_fencing_token=1,
    )
    hold = Hold(
        id=hid,
        event_id=eid,
        seat_id=sid,
        user_id=uid,
        fencing_token=1,
        status="ACTIVE",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    session = _FakeSession(
        gets={(Payment, pid): payment, (Booking, bid): booking},
        execute_results=[booking, payment, seat, hold, None],
    )
    gateway = SimulatedPaymentGateway(min_delay_ms=0, max_delay_ms=0, failure_rate=0.0)

    outcome = await handle_payment_message(
        session,  # type: ignore[arg-type]
        None,
        gateway,
        message_id=msg_id,
        payload={"booking_id": str(bid), "payment_id": str(pid)},
        headers={"request_id": "req-123"},
    )
    assert outcome == "confirmed"
    assert booking.status == "CONFIRMED"
    assert payment.status == "SUCCEEDED"
    assert seat.status == "BOOKED"
    assert hold.status == "CONFIRMED"
    outbox_events = [o for o in session.added if isinstance(o, OutboxEvent)]
    assert len(outbox_events) == 1
    assert outbox_events[0].event_type == "booking.confirmed"
    assert outbox_events[0].headers == {"request_id": "req-123"}


async def test_payment_worker_auto_refunds_when_hold_expired() -> None:
    msg_id = str(uuid.uuid4())
    uid, eid, sid, hid, bid, pid = (uuid.uuid4() for _ in range(6))
    booking = Booking(
        id=bid,
        user_id=uid,
        event_id=eid,
        seat_id=sid,
        hold_id=hid,
        fencing_token=1,
        status="PENDING_PAYMENT",
        amount_cents=5000,
    )
    payment = Payment(
        id=pid,
        booking_id=bid,
        user_id=uid,
        amount_cents=5000,
        status="INITIATED",
        idempotency_key=f"pay:{bid}",
    )
    seat = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="AVAILABLE",
        version=3,
        last_fencing_token=1,
    )
    expired_hold = Hold(
        id=hid,
        event_id=eid,
        seat_id=sid,
        user_id=uid,
        fencing_token=1,
        status="EXPIRED",
        expires_at=datetime.now(UTC) - timedelta(seconds=10),
    )
    session = _FakeSession(
        gets={(Payment, pid): payment, (Booking, bid): booking},
        execute_results=[booking, payment, seat, expired_hold, None],
    )
    gateway = SimulatedPaymentGateway(min_delay_ms=0, max_delay_ms=0, failure_rate=0.0)
    gateway.refund = AsyncMock(return_value="refund-1")  # type: ignore[method-assign]

    outcome = await handle_payment_message(
        session,  # type: ignore[arg-type]
        None,
        gateway,
        message_id=msg_id,
        payload={"booking_id": str(bid), "payment_id": str(pid)},
        headers={},
    )
    assert outcome == "refunded"
    assert payment.status == "REFUNDED"
    assert payment.refund_reason == "HOLD_EXPIRED"
    assert booking.status == "EXPIRED"
    assert gateway.refund.await_count == 1
    outbox_events = [o for o in session.added if isinstance(o, OutboxEvent)]
    assert outbox_events[0].event_type == "booking.refunded"


async def test_payment_worker_releases_seat_on_permanent_failure() -> None:
    msg_id = str(uuid.uuid4())
    uid, eid, sid, hid, bid, pid = (uuid.uuid4() for _ in range(6))
    booking = Booking(
        id=bid,
        user_id=uid,
        event_id=eid,
        seat_id=sid,
        hold_id=hid,
        fencing_token=1,
        status="PENDING_PAYMENT",
        amount_cents=5000,
    )
    payment = Payment(
        id=pid,
        booking_id=bid,
        user_id=uid,
        amount_cents=5000,
        status="INITIATED",
        idempotency_key=f"pay:{bid}",
    )
    seat = Seat(
        id=sid,
        event_id=eid,
        section="A",
        row_label="1",
        seat_number="1",
        price_cents=5000,
        status="HELD",
        version=2,
        last_fencing_token=1,
    )
    hold = Hold(
        id=hid,
        event_id=eid,
        seat_id=sid,
        user_id=uid,
        fencing_token=1,
        status="ACTIVE",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    session = _FakeSession(
        gets={(Payment, pid): payment, (Booking, bid): booking},
        execute_results=[booking, payment, seat, hold, None],
    )
    gateway = SimulatedPaymentGateway(min_delay_ms=0, max_delay_ms=0, failure_rate=1.0)

    outcome = await handle_payment_message(
        session,  # type: ignore[arg-type]
        None,
        gateway,
        message_id=msg_id,
        payload={"booking_id": str(bid), "payment_id": str(pid)},
        headers={},
    )
    assert outcome == "failed"
    assert payment.status == "FAILED"
    assert booking.status == "FAILED"
    assert hold.status == "RELEASED"
    assert seat.status == "AVAILABLE"


async def test_payment_worker_retries_then_routes_to_dlq() -> None:
    msg_id = str(uuid.uuid4())
    uid, bid, pid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    booking = Booking(
        id=bid,
        user_id=uid,
        event_id=uuid.uuid4(),
        seat_id=uuid.uuid4(),
        status="PENDING_PAYMENT",
        amount_cents=5000,
    )
    payment = Payment(
        id=pid,
        booking_id=bid,
        user_id=uid,
        amount_cents=5000,
        status="INITIATED",
        idempotency_key=f"pay:{bid}",
    )
    session = _FakeSession(gets={(Payment, pid): payment, (Booking, bid): booking})
    gateway = SimulatedPaymentGateway(
        min_delay_ms=0,
        max_delay_ms=0,
        failure_rate=0.0,
        transient_error_rate=1.0,
    )
    retry_ex = AsyncMock()
    dlx_ex = AsyncMock()

    first_try = await handle_payment_message(
        session,  # type: ignore[arg-type]
        None,
        gateway,
        message_id=msg_id,
        payload={"booking_id": str(bid), "payment_id": str(pid)},
        headers={},
        retry_exchange=retry_ex,
        dlx_exchange=dlx_ex,
        max_retries=2,
    )
    assert first_try == "retried"
    assert retry_ex.publish.call_args.kwargs["routing_key"] == "payment.retry.1"

    exhausted = await handle_payment_message(
        session,  # type: ignore[arg-type]
        None,
        gateway,
        message_id=msg_id,
        payload={"booking_id": str(bid), "payment_id": str(pid)},
        headers={"x-retry-count": 2},
        retry_exchange=retry_ex,
        dlx_exchange=dlx_ex,
        max_retries=2,
    )
    assert exhausted == "dlq"
    assert dlx_ex.publish.call_args.kwargs["routing_key"] == "payment.dlq"


async def test_notification_worker_idempotent_on_duplicate() -> None:
    msg_id = str(uuid.uuid4())
    uid, bid, eid, sid = (uuid.uuid4() for _ in range(4))
    user = User(id=uid, email="alice@example.com", name="Alice")
    session = _FakeSession(gets={(User, uid): user})

    result = await handle_notification_message(
        session,  # type: ignore[arg-type]
        message_id=msg_id,
        event_type="booking.confirmed",
        payload={
            "booking_id": str(bid),
            "user_id": str(uid),
            "event_id": str(eid),
            "seat_id": str(sid),
        },
    )
    assert result == "sent"
    assert session.commit_count == 1

    proc = ProcessedMessage(consumer_name="notification-worker", message_id=msg_id)
    dup_session = _FakeSession(gets={(ProcessedMessage, ("notification-worker", msg_id)): proc})
    dup_result = await handle_notification_message(
        dup_session,  # type: ignore[arg-type]
        message_id=msg_id,
        event_type="booking.confirmed",
        payload={"booking_id": str(bid), "user_id": str(uid)},
    )
    assert dup_result == "duplicate"


def test_gateway_exceptions_distinct() -> None:
    assert issubclass(TransientGatewayError, Exception)
    assert issubclass(PermanentPaymentError, Exception)


async def test_idempotency_slot_handles_replay_in_progress_and_mismatch() -> None:
    import pytest
    from fastapi import HTTPException

    uid = uuid.uuid4()
    completed = IdempotencyKey(
        id=uuid.uuid4(),
        user_id=uid,
        endpoint="POST /bookings",
        idempotency_key="k1",
        request_hash="hash-a",
        status="COMPLETED",
        response_status=201,
        response_body={"id": "b1"},
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )
    replay_session = _FakeSession(execute_results=[None, completed])
    res = await acquire_idempotency_slot(
        replay_session,  # type: ignore[arg-type]
        user_id=uid,
        endpoint="POST /bookings",
        idempotency_key="k1",
        request_hash="hash-a",
    )
    assert res == (201, {"id": "b1"})

    mismatch_session = _FakeSession(execute_results=[None, completed])
    with pytest.raises(HTTPException) as exc_mismatch:
        await acquire_idempotency_slot(
            mismatch_session,  # type: ignore[arg-type]
            user_id=uid,
            endpoint="POST /bookings",
            idempotency_key="k1",
            request_hash="hash-different",
        )
    assert exc_mismatch.value.status_code == 422

    in_prog = IdempotencyKey(
        id=uuid.uuid4(),
        user_id=uid,
        endpoint="POST /bookings",
        idempotency_key="k2",
        request_hash="hash-a",
        status="IN_PROGRESS",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )
    prog_session = _FakeSession(execute_results=[None, in_prog])
    with pytest.raises(HTTPException) as exc_prog:
        await acquire_idempotency_slot(
            prog_session,  # type: ignore[arg-type]
            user_id=uid,
            endpoint="POST /bookings",
            idempotency_key="k2",
            request_hash="hash-a",
        )
    assert exc_prog.value.status_code == 409


async def test_book_held_seat_async_writes_outbox_in_same_tx(
    monkeypatch: object,
) -> None:
    import pytest

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    monkeypatch.setattr(settings, "async_payments_enabled", True)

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
        version=2,
        last_fencing_token=1,
    )
    hold = Hold(
        id=hid,
        event_id=eid,
        seat_id=sid,
        user_id=uid,
        fencing_token=1,
        status="ACTIVE",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    session = _FakeSession(gets={(User, uid): user}, execute_results=[seat, hold])

    booking = await book_held_seat(
        session,  # type: ignore[arg-type]
        None,
        user_id=uid,
        event_id=eid,
        seat_id=sid,
        hold_id=hid,
        fencing_token=1,
        idempotency_key="idem-async",
        idempotency_slot_id=uuid.uuid4(),
        request_id="req-99",
    )

    assert booking.status == "PENDING_PAYMENT"
    assert session.commit_count == 1
    outbox = [o for o in session.added if isinstance(o, OutboxEvent)]
    payments = [o for o in session.added if isinstance(o, Payment)]
    assert len(outbox) == 1
    assert outbox[0].event_type == "payment.requested"
    assert outbox[0].headers == {"request_id": "req-99"}
    assert len(payments) == 1
    assert payments[0].status == "INITIATED"


async def test_outbox_relay_publishes_and_handles_failures() -> None:
    ev_ok = OutboxEvent(
        id=uuid.uuid4(),
        aggregate_type="booking",
        aggregate_id=uuid.uuid4(),
        event_type="payment.requested",
        routing_key="payment.requested",
        payload={"booking_id": "1"},
        headers={"request_id": "r1"},
        status="PENDING",
        retry_count=0,
    )
    ev_fail = OutboxEvent(
        id=uuid.uuid4(),
        aggregate_type="booking",
        aggregate_id=uuid.uuid4(),
        event_type="payment.requested",
        routing_key="payment.requested",
        payload={"booking_id": "2"},
        headers={},
        status="PENDING",
        retry_count=0,
    )

    exchange = AsyncMock()
    exchange.publish.side_effect = [None, RuntimeError("broker down")]
    session = _FakeSession(execute_results=[[ev_ok, ev_fail], 1])

    published = await relay_outbox_batch(session, exchange)
    assert published == 1
    assert ev_ok.status == "PUBLISHED"
    assert ev_ok.published_at is not None
    assert ev_fail.status == "PENDING"
    assert ev_fail.retry_count == 1
    assert session.commit_count == 1
