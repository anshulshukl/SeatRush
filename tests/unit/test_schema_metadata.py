import app.models  # noqa: F401
from app.core.db import Base
from app.main import app


def test_phase1_tables_present() -> None:
    expected_tables = {
        "users",
        "events",
        "seats",
        "holds",
        "bookings",
        "payments",
        "outbox_events",
        "idempotency_keys",
        "processed_messages",
        "notifications",
    }
    assert expected_tables.issubset(set(Base.metadata.tables.keys()))


def test_partial_unique_indexes_present() -> None:
    bookings_indexes = {idx.name: idx for idx in Base.metadata.tables["bookings"].indexes}
    assert "uq_bookings_confirmed_seat" in bookings_indexes
    confirmed_idx = bookings_indexes["uq_bookings_confirmed_seat"]
    assert confirmed_idx.unique is True
    assert [col.name for col in confirmed_idx.columns] == ["event_id", "seat_id"]

    holds_indexes = {idx.name: idx for idx in Base.metadata.tables["holds"].indexes}
    assert "uq_holds_active_seat" in holds_indexes
    assert holds_indexes["uq_holds_active_seat"].unique is True

    payments_indexes = {idx.name: idx for idx in Base.metadata.tables["payments"].indexes}
    assert "uq_payments_active_booking" in payments_indexes
    assert payments_indexes["uq_payments_active_booking"].unique is True


def test_phase1_routes_registered() -> None:
    paths = set(app.openapi()["paths"].keys())
    assert "/health" in paths
    assert "/events" in paths
    assert "/events/{event_id}/seats" in paths
    assert "/bookings" in paths
    assert "/bookings/{booking_id}" in paths
